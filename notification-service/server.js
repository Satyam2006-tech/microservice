const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');
const { Pool } = require('pg');
const Joi = require('joi');
const { Kafka } = require('kafkajs');
const amqp = require('amqplib');
const redis = require('redis');
const client = require('prom-client');
const winston = require('winston');
const nodemailer = require('nodemailer');
const twilio = require('twilio');
const webpush = require('web-push');
const handlebars = require('handlebars');
const Queue = require('bull');
const IORedis = require('ioredis');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 8082;

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: 'notification-service.log' })
  ]
});

// Prometheus metrics
const register = new client.Registry();
client.collectDefaultMetrics({ register });

const httpRequestDuration = new client.Histogram({
  name: 'http_request_duration_seconds',
  help: 'Duration of HTTP requests in seconds',
  labelNames: ['method', 'route', 'status_code'],
  buckets: [0.1, 0.5, 1, 2, 5]
});

const notificationsSent = new client.Counter({
  name: 'notifications_sent_total',
  help: 'Total number of notifications sent',
  labelNames: ['type', 'status']
});

register.registerMetric(httpRequestDuration);
register.registerMetric(notificationsSent);

// Database connection
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

// Redis clients
const redisClient = redis.createClient({
  url: process.env.REDIS_URL
});

const redisQueue = new IORedis(process.env.REDIS_URL);

// Queue setup
const emailQueue = new Queue('email notifications', {
  redis: { port: 6379, host: 'redis' }
});

const smsQueue = new Queue('sms notifications', {
  redis: { port: 6379, host: 'redis' }
});

const pushQueue = new Queue('push notifications', {
  redis: { port: 6379, host: 'redis' }
});

// Kafka setup
const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: process.env.KAFKA_BROKERS.split(',')
});

const consumer = kafka.consumer({ groupId: 'notification-group' });
let rabbitConnection = null;
let rabbitChannel = null;

// Email transporter
const emailTransporter = nodemailer.createTransport({
  host: process.env.SMTP_HOST,
  port: process.env.SMTP_PORT,
  secure: false,
  auth: {
    user: process.env.SMTP_USER,
    pass: process.env.SMTP_PASS
  }
});

// Twilio client (only initialize if credentials are provided)
let twilioClient = null;
if (process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN) {
  twilioClient = twilio(
    process.env.TWILIO_ACCOUNT_SID,
    process.env.TWILIO_AUTH_TOKEN
  );
}

// Web Push setup (only initialize if VAPID keys are provided)
if (process.env.VAPID_PUBLIC_KEY && process.env.VAPID_PRIVATE_KEY) {
  webpush.setVapidDetails(
    'mailto:your-email@example.com',
    process.env.VAPID_PUBLIC_KEY,
    process.env.VAPID_PRIVATE_KEY
  );
}

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '10mb' }));

// Rate limiting
const limiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 200
});
app.use(limiter);

// Metrics middleware
app.use((req, res, next) => {
  const start = Date.now();
  res.on('finish', () => {
    const duration = (Date.now() - start) / 1000;
    httpRequestDuration
      .labels(req.method, req.route?.path || req.path, res.statusCode)
      .observe(duration);
  });
  next();
});

// Validation schemas
const notificationSchema = Joi.object({
  userId: Joi.number().integer().positive().required(),
  type: Joi.string().valid('email', 'sms', 'push').required(),
  title: Joi.string().max(200).required(),
  message: Joi.string().required(),
  templateName: Joi.string().optional(),
  templateData: Joi.object().optional(),
  priority: Joi.string().valid('low', 'normal', 'high').default('normal'),
  scheduledAt: Joi.date().optional()
});

const subscriptionSchema = Joi.object({
  userId: Joi.number().integer().positive().required(),
  endpoint: Joi.string().uri().required(),
  keys: Joi.object({
    p256dh: Joi.string().required(),
    auth: Joi.string().required()
  }).required()
});

// Template engine helpers
const compileTemplate = (template, data) => {
  const compiledTemplate = handlebars.compile(template);
  return compiledTemplate(data);
};

// Notification handlers
const sendEmailNotification = async (notification, user, template) => {
  try {
    let subject = notification.title;
    let htmlContent = notification.message;

    if (template) {
      subject = template.subject ? compileTemplate(template.subject, notification.templateData || {}) : subject;
      htmlContent = compileTemplate(template.template, { 
        ...notification.templateData || {}, 
        username: user.username,
        message: notification.message 
      });
    }

    const mailOptions = {
      from: process.env.SMTP_USER,
      to: user.email,
      subject: subject,
      html: htmlContent
    };

    await emailTransporter.sendMail(mailOptions);
    
    await pool.query(
      'UPDATE notifications SET status = $1, sent_at = CURRENT_TIMESTAMP WHERE id = $2',
      ['sent', notification.id]
    );

    notificationsSent.labels('email', 'success').inc();
    logger.info(`Email sent successfully to user ${user.id}`);
    
    return { success: true };
  } catch (error) {
    await pool.query(
      'UPDATE notifications SET status = $1 WHERE id = $2',
      ['failed', notification.id]
    );

    notificationsSent.labels('email', 'failed').inc();
    logger.error(`Email sending failed for user ${user.id}:`, error);
    
    return { success: false, error: error.message };
  }
};

const sendSMSNotification = async (notification, user, template) => {
  try {
    if (!twilioClient) {
      throw new Error('Twilio client not configured');
    }

    if (!user.phone) {
      throw new Error('User phone number not available');
    }

    let messageContent = notification.message;

    if (template) {
      messageContent = compileTemplate(template.template, {
        ...notification.templateData || {},
        username: user.username,
        message: notification.message
      });
    }

    await twilioClient.messages.create({
      body: messageContent,
      from: process.env.TWILIO_PHONE_NUMBER,
      to: user.phone
    });

    await pool.query(
      'UPDATE notifications SET status = $1, sent_at = CURRENT_TIMESTAMP WHERE id = $2',
      ['sent', notification.id]
    );

    notificationsSent.labels('sms', 'success').inc();
    logger.info(`SMS sent successfully to user ${user.id}`);
    
    return { success: true };
  } catch (error) {
    await pool.query(
      'UPDATE notifications SET status = $1 WHERE id = $2',
      ['failed', notification.id]
    );

    notificationsSent.labels('sms', 'failed').inc();
    logger.error(`SMS sending failed for user ${user.id}:`, error);
    
    return { success: false, error: error.message };
  }
};

const sendPushNotification = async (notification, user, template) => {
  try {
    // Get user's push subscriptions
    const subscriptions = await pool.query(
      'SELECT endpoint, p256dh_key, auth_key FROM push_subscriptions WHERE user_id = $1',
      [user.id]
    );

    if (subscriptions.rows.length === 0) {
      throw new Error('No push subscriptions found for user');
    }

    let title = notification.title;
    let body = notification.message;

    if (template) {
      title = template.subject ? compileTemplate(template.subject, notification.templateData || {}) : title;
      body = compileTemplate(template.template, {
        ...notification.templateData || {},
        username: user.username,
        message: notification.message
      });
    }

    const payload = JSON.stringify({
      title: title,
      body: body,
      icon: '/icon-192x192.png',
      badge: '/badge-72x72.png'
    });

    const promises = subscriptions.rows.map(sub => {
      const pushSubscription = {
        endpoint: sub.endpoint,
        keys: {
          p256dh: sub.p256dh_key,
          auth: sub.auth_key
        }
      };

      return webpush.sendNotification(pushSubscription, payload);
    });

    await Promise.all(promises);

    await pool.query(
      'UPDATE notifications SET status = $1, sent_at = CURRENT_TIMESTAMP WHERE id = $2',
      ['sent', notification.id]
    );

    notificationsSent.labels('push', 'success').inc();
    logger.info(`Push notification sent successfully to user ${user.id}`);
    
    return { success: true };
  } catch (error) {
    await pool.query(
      'UPDATE notifications SET status = $1 WHERE id = $2',
      ['failed', notification.id]
    );

    notificationsSent.labels('push', 'failed').inc();
    logger.error(`Push notification sending failed for user ${user.id}:`, error);
    
    return { success: false, error: error.message };
  }
};

// Queue processors
emailQueue.process(async (job) => {
  const { notificationId } = job.data;
  
  const notificationResult = await pool.query(
    'SELECT n.*, u.username, u.email, u.phone FROM notifications n JOIN users u ON n.user_id = u.id WHERE n.id = $1',
    [notificationId]
  );

  if (notificationResult.rows.length === 0) {
    throw new Error('Notification not found');
  }

  const notification = notificationResult.rows[0];
  const user = {
    id: notification.user_id,
    username: notification.username,
    email: notification.email,
    phone: notification.phone
  };

  let template = null;
  if (notification.template_name) {
    const templateResult = await pool.query(
      'SELECT * FROM notification_templates WHERE name = $1 AND type = $2',
      [notification.template_name, 'email']
    );
    template = templateResult.rows[0];
  }

  return await sendEmailNotification(notification, user, template);
});

smsQueue.process(async (job) => {
  const { notificationId } = job.data;
  
  const notificationResult = await pool.query(
    'SELECT n.*, u.username, u.email, u.phone FROM notifications n JOIN users u ON n.user_id = u.id WHERE n.id = $1',
    [notificationId]
  );

  if (notificationResult.rows.length === 0) {
    throw new Error('Notification not found');
  }

  const notification = notificationResult.rows[0];
  const user = {
    id: notification.user_id,
    username: notification.username,
    email: notification.email,
    phone: notification.phone
  };

  let template = null;
  if (notification.template_name) {
    const templateResult = await pool.query(
      'SELECT * FROM notification_templates WHERE name = $1 AND type = $2',
      [notification.template_name, 'sms']
    );
    template = templateResult.rows[0];
  }

  return await sendSMSNotification(notification, user, template);
});

pushQueue.process(async (job) => {
  const { notificationId } = job.data;
  
  const notificationResult = await pool.query(
    'SELECT n.*, u.username, u.email, u.phone FROM notifications n JOIN users u ON n.user_id = u.id WHERE n.id = $1',
    [notificationId]
  );

  if (notificationResult.rows.length === 0) {
    throw new Error('Notification not found');
  }

  const notification = notificationResult.rows[0];
  const user = {
    id: notification.user_id,
    username: notification.username,
    email: notification.email,
    phone: notification.phone
  };

  let template = null;
  if (notification.template_name) {
    const templateResult = await pool.query(
      'SELECT * FROM notification_templates WHERE name = $1 AND type = $2',
      [notification.template_name, 'push']
    );
    template = templateResult.rows[0];
  }

  return await sendPushNotification(notification, user, template);
});

// Routes
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'notification-service', timestamp: new Date().toISOString() });
});

app.get('/actuator/prometheus', (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(register.metrics());
});

// Send notification
app.post('/api/notifications/send', async (req, res) => {
  try {
    const { error, value } = notificationSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const { userId, type, title, message, templateName, templateData, priority, scheduledAt } = value;

    // Check user preferences
    const preferencesResult = await pool.query(
      'SELECT * FROM notification_preferences WHERE user_id = $1',
      [userId]
    );

    if (preferencesResult.rows.length === 0) {
      return res.status(404).json({ error: 'User preferences not found' });
    }

    const preferences = preferencesResult.rows[0];
    const isEnabled = preferences[`${type}_enabled`];

    if (!isEnabled) {
      return res.status(400).json({ error: `${type} notifications are disabled for this user` });
    }

    // Create notification record
    const notificationResult = await pool.query(
      'INSERT INTO notifications (user_id, type, title, message, status) VALUES ($1, $2, $3, $4, $5) RETURNING id',
      [userId, type, title, message, 'pending']
    );

    const notificationId = notificationResult.rows[0].id;

    // Add to appropriate queue
    const jobOptions = {
      priority: priority === 'high' ? 1 : priority === 'normal' ? 5 : 10,
      delay: scheduledAt ? new Date(scheduledAt).getTime() - Date.now() : 0
    };

    switch (type) {
      case 'email':
        await emailQueue.add({ notificationId }, jobOptions);
        break;
      case 'sms':
        await smsQueue.add({ notificationId }, jobOptions);
        break;
      case 'push':
        await pushQueue.add({ notificationId }, jobOptions);
        break;
    }

    logger.info(`Notification queued: ${notificationId} (${type})`);

    res.status(201).json({
      message: 'Notification queued successfully',
      notificationId,
      type,
      scheduledAt: scheduledAt || 'immediate'
    });
  } catch (error) {
    logger.error('Send notification error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Subscribe to push notifications
app.post('/api/notifications/push/subscribe', async (req, res) => {
  try {
    const { error, value } = subscriptionSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const { userId, endpoint, keys } = value;

    // Check if subscription already exists
    const existingSubscription = await pool.query(
      'SELECT id FROM push_subscriptions WHERE user_id = $1 AND endpoint = $2',
      [userId, endpoint]
    );

    if (existingSubscription.rows.length > 0) {
      return res.status(409).json({ error: 'Subscription already exists' });
    }

    // Create push_subscriptions table if it doesn't exist
    await pool.query(`
      CREATE TABLE IF NOT EXISTS push_subscriptions (
        id SERIAL PRIMARY KEY,
        user_id INTEGER REFERENCES users(id) ON DELETE CASCADE,
        endpoint TEXT NOT NULL,
        p256dh_key TEXT NOT NULL,
        auth_key TEXT NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);

    await pool.query(
      'INSERT INTO push_subscriptions (user_id, endpoint, p256dh_key, auth_key) VALUES ($1, $2, $3, $4)',
      [userId, endpoint, keys.p256dh, keys.auth]
    );

    logger.info(`Push subscription created for user ${userId}`);

    res.status(201).json({ message: 'Push subscription created successfully' });
  } catch (error) {
    logger.error('Push subscription error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get notification history
app.get('/api/notifications/history/:userId', async (req, res) => {
  try {
    const userId = parseInt(req.params.userId);
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 20;
    const offset = (page - 1) * limit;

    const result = await pool.query(
      'SELECT id, type, title, message, status, sent_at, created_at FROM notifications WHERE user_id = $1 ORDER BY created_at DESC LIMIT $2 OFFSET $3',
      [userId, limit, offset]
    );

    const countResult = await pool.query(
      'SELECT COUNT(*) FROM notifications WHERE user_id = $1',
      [userId]
    );

    const total = parseInt(countResult.rows[0].count);

    res.json({
      notifications: result.rows,
      pagination: {
        page,
        limit,
        total,
        pages: Math.ceil(total / limit)
      }
    });
  } catch (error) {
    logger.error('Notification history error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Kafka consumer for user events
const consumeUserEvents = async () => {
  await consumer.subscribe({ topic: 'user-events' });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const event = JSON.parse(message.value.toString());
        logger.info(`Received user event: ${event.eventType}`);

        if (event.eventType === 'USER_CREATED') {
          // Send welcome notification
          const welcomeNotification = {
            userId: event.userId,
            type: 'email',
            title: 'Welcome to Our Service!',
            message: `Hello ${event.userData.username}, welcome to our notification service!`,
            templateName: 'welcome_email',
            templateData: { username: event.userData.username }
          };

          const notificationResult = await pool.query(
            'INSERT INTO notifications (user_id, type, title, message, status) VALUES ($1, $2, $3, $4, $5) RETURNING id',
            [welcomeNotification.userId, welcomeNotification.type, welcomeNotification.title, welcomeNotification.message, 'pending']
          );

          await emailQueue.add({ notificationId: notificationResult.rows[0].id });
        }
      } catch (error) {
        logger.error('Error processing user event:', error);
      }
    },
  });
};

// RabbitMQ consumer for notification requests
const consumeNotificationRequests = async () => {
  if (rabbitChannel) {
    await rabbitChannel.assertQueue('user-notifications', { durable: true });
    
    rabbitChannel.consume('user-notifications', async (msg) => {
      if (msg) {
        try {
          const notificationRequest = JSON.parse(msg.content.toString());
          logger.info(`Received notification request: ${notificationRequest.type}`);

          // Process the notification request
          const notification = {
            userId: notificationRequest.userId,
            type: notificationRequest.type,
            title: notificationRequest.title || 'Notification',
            message: notificationRequest.message || 'You have a new notification',
            templateName: notificationRequest.templateName,
            templateData: notificationRequest.templateData
          };

          const notificationResult = await pool.query(
            'INSERT INTO notifications (user_id, type, title, message, status) VALUES ($1, $2, $3, $4, $5) RETURNING id',
            [notification.userId, notification.type, notification.title, notification.message, 'pending']
          );

          const notificationId = notificationResult.rows[0].id;

          switch (notification.type) {
            case 'email':
              await emailQueue.add({ notificationId });
              break;
            case 'sms':
              await smsQueue.add({ notificationId });
              break;
            case 'push':
              await pushQueue.add({ notificationId });
              break;
          }

          rabbitChannel.ack(msg);
        } catch (error) {
          logger.error('Error processing notification request:', error);
          rabbitChannel.nack(msg, false, false);
        }
      }
    });
  }
};

// Initialize connections
const initializeConnections = async () => {
  try {
    // Connect to Redis
    await redisClient.connect();
    logger.info('Connected to Redis');

    // Connect to Kafka
    await consumer.connect();
    logger.info('Connected to Kafka');

    // Connect to RabbitMQ
    rabbitConnection = await amqp.connect(process.env.RABBITMQ_URL);
    rabbitChannel = await rabbitConnection.createChannel();
    logger.info('Connected to RabbitMQ');

    // Test database connection
    await pool.query('SELECT NOW()');
    logger.info('Connected to PostgreSQL');

    // Start consuming messages
    await consumeUserEvents();
    await consumeNotificationRequests();

  } catch (error) {
    logger.error('Connection initialization error:', error);
    process.exit(1);
  }
};

// Graceful shutdown
const gracefulShutdown = async () => {
  logger.info('Shutting down gracefully...');
  
  try {
    await consumer.disconnect();
    if (rabbitConnection) await rabbitConnection.close();
    await redisClient.quit();
    await pool.end();
    
    await emailQueue.close();
    await smsQueue.close();
    await pushQueue.close();
    
    logger.info('All connections closed');
    process.exit(0);
  } catch (error) {
    logger.error('Error during shutdown:', error);
    process.exit(1);
  }
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Start server
const startServer = async () => {
  await initializeConnections();
  
  app.listen(PORT, () => {
    logger.info(`Notification Service running on port ${PORT}`);
  });
};

startServer().catch(error => {
  logger.error('Failed to start server:', error);
  process.exit(1);
});