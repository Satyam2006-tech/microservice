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
const { v4: uuidv4 } = require('uuid');
const cron = require('cron');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 8083;

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: 'event-service.log' })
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

const eventsPublished = new client.Counter({
  name: 'events_published_total',
  help: 'Total number of events published',
  labelNames: ['event_type', 'destination']
});

const eventsProcessed = new client.Counter({
  name: 'events_processed_total',
  help: 'Total number of events processed',
  labelNames: ['event_type', 'status']
});

register.registerMetric(httpRequestDuration);
register.registerMetric(eventsPublished);
register.registerMetric(eventsProcessed);

// Database connection
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 2000,
});

// Redis client
const redisClient = redis.createClient({
  url: process.env.REDIS_URL
});

// Kafka setup
const kafka = new Kafka({
  clientId: 'event-service',
  brokers: process.env.KAFKA_BROKERS.split(',')
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'event-processing-group' });

let rabbitConnection = null;
let rabbitChannel = null;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '10mb' }));

// Rate limiting
const limiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 500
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
const eventSchema = Joi.object({
  eventType: Joi.string().required(),
  eventData: Joi.object().required(),
  userId: Joi.number().integer().positive().optional(),
  correlationId: Joi.string().optional(),
  metadata: Joi.object().optional(),
  publishToKafka: Joi.boolean().default(true),
  publishToRabbitMQ: Joi.boolean().default(true),
  kafkaTopic: Joi.string().optional(),
  rabbitMQQueue: Joi.string().optional()
});

const bulkEventSchema = Joi.object({
  events: Joi.array().items(eventSchema).min(1).max(100).required()
});

// Event publishing functions
const publishToKafka = async (topic, event) => {
  try {
    await producer.send({
      topic,
      messages: [{
        key: event.correlationId || event.eventId,
        value: JSON.stringify(event),
        headers: {
          eventType: event.eventType,
          timestamp: event.timestamp,
          correlationId: event.correlationId || ''
        }
      }]
    });

    eventsPublished.labels(event.eventType, 'kafka').inc();
    logger.info(`Event published to Kafka topic ${topic}: ${event.eventId}`);
    return true;
  } catch (error) {
    logger.error(`Error publishing to Kafka topic ${topic}:`, error);
    return false;
  }
};

const publishToRabbitMQ = async (queue, event) => {
  try {
    if (rabbitChannel) {
      await rabbitChannel.assertQueue(queue, { durable: true });
      
      const message = Buffer.from(JSON.stringify(event));
      const options = {
        persistent: true,
        headers: {
          eventType: event.eventType,
          timestamp: event.timestamp,
          correlationId: event.correlationId || ''
        }
      };

      rabbitChannel.sendToQueue(queue, message, options);
      
      eventsPublished.labels(event.eventType, 'rabbitmq').inc();
      logger.info(`Event published to RabbitMQ queue ${queue}: ${event.eventId}`);
      return true;
    }
    return false;
  } catch (error) {
    logger.error(`Error publishing to RabbitMQ queue ${queue}:`, error);
    return false;
  }
};

// Event processing functions
const processEvent = async (event) => {
  try {
    // Store event in database
    await pool.query(
      'INSERT INTO events (event_type, event_data, user_id, processed, created_at) VALUES ($1, $2, $3, $4, $5)',
      [event.eventType, event.eventData, event.userId, false, new Date(event.timestamp)]
    );

    // Determine topics/queues based on event type
    let kafkaTopic = event.kafkaTopic || getDefaultKafkaTopic(event.eventType);
    let rabbitMQQueue = event.rabbitMQQueue || getDefaultRabbitMQQueue(event.eventType);

    const results = {
      kafka: false,
      rabbitmq: false
    };

    // Publish to Kafka if enabled
    if (event.publishToKafka) {
      results.kafka = await publishToKafka(kafkaTopic, event);
    }

    // Publish to RabbitMQ if enabled
    if (event.publishToRabbitMQ) {
      results.rabbitmq = await publishToRabbitMQ(rabbitMQQueue, event);
    }

    // Update event as processed if at least one destination succeeded
    if (results.kafka || results.rabbitmq) {
      await pool.query(
        'UPDATE events SET processed = true WHERE event_type = $1 AND event_data = $2 AND created_at = $3',
        [event.eventType, event.eventData, new Date(event.timestamp)]
      );
      
      eventsProcessed.labels(event.eventType, 'success').inc();
    } else {
      eventsProcessed.labels(event.eventType, 'failed').inc();
    }

    return results;
  } catch (error) {
    logger.error('Error processing event:', error);
    eventsProcessed.labels(event.eventType, 'error').inc();
    throw error;
  }
};

// Helper functions for default routing
const getDefaultKafkaTopic = (eventType) => {
  const topicMap = {
    'USER_CREATED': 'user-events',
    'USER_UPDATED': 'user-events',
    'USER_DELETED': 'user-events',
    'USER_LOGIN': 'user-events',
    'NOTIFICATION_SENT': 'notification-events',
    'NOTIFICATION_FAILED': 'notification-events',
    'ORDER_CREATED': 'order-events',
    'ORDER_UPDATED': 'order-events',
    'PAYMENT_PROCESSED': 'payment-events',
    'SYSTEM_ALERT': 'system-events'
  };
  
  return topicMap[eventType] || 'general-events';
};

const getDefaultRabbitMQQueue = (eventType) => {
  const queueMap = {
    'USER_CREATED': 'user-notifications',
    'USER_UPDATED': 'user-notifications',
    'ORDER_CREATED': 'order-notifications',
    'ORDER_UPDATED': 'order-notifications',
    'PAYMENT_PROCESSED': 'payment-notifications',
    'NOTIFICATION_SENT': 'notification-tracking',
    'NOTIFICATION_FAILED': 'notification-tracking',
    'SYSTEM_ALERT': 'system-alerts'
  };
  
  return queueMap[eventType] || 'general-notifications';
};

// Routes
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'event-service', timestamp: new Date().toISOString() });
});

app.get('/actuator/prometheus', (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(register.metrics());
});

// Publish single event
app.post('/api/events/publish', async (req, res) => {
  try {
    const { error, value } = eventSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    // Enrich event with metadata
    const event = {
      ...value,
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      correlationId: value.correlationId || uuidv4(),
      source: 'event-service',
      version: '1.0'
    };

    const results = await processEvent(event);

    logger.info(`Event published: ${event.eventId} (${event.eventType})`);

    res.status(201).json({
      message: 'Event published successfully',
      eventId: event.eventId,
      eventType: event.eventType,
      timestamp: event.timestamp,
      results
    });
  } catch (error) {
    logger.error('Publish event error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Publish multiple events
app.post('/api/events/publish/bulk', async (req, res) => {
  try {
    const { error, value } = bulkEventSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const results = [];
    const correlationId = uuidv4();

    for (const eventData of value.events) {
      try {
        const event = {
          ...eventData,
          eventId: uuidv4(),
          timestamp: new Date().toISOString(),
          correlationId: eventData.correlationId || correlationId,
          source: 'event-service',
          version: '1.0'
        };

        const publishResults = await processEvent(event);
        
        results.push({
          eventId: event.eventId,
          eventType: event.eventType,
          status: 'success',
          results: publishResults
        });
      } catch (error) {
        results.push({
          eventId: null,
          eventType: eventData.eventType,
          status: 'failed',
          error: error.message
        });
      }
    }

    const successCount = results.filter(r => r.status === 'success').length;
    const failedCount = results.filter(r => r.status === 'failed').length;

    logger.info(`Bulk events published: ${successCount} success, ${failedCount} failed`);

    res.status(201).json({
      message: 'Bulk events processed',
      correlationId,
      summary: {
        total: results.length,
        success: successCount,
        failed: failedCount
      },
      results
    });
  } catch (error) {
    logger.error('Bulk publish error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get event history
app.get('/api/events/history', async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 50;
    const eventType = req.query.eventType;
    const userId = req.query.userId;
    const processed = req.query.processed;
    const offset = (page - 1) * limit;

    let query = 'SELECT * FROM events WHERE 1=1';
    let countQuery = 'SELECT COUNT(*) FROM events WHERE 1=1';
    const params = [];
    let paramCount = 1;

    if (eventType) {
      query += ` AND event_type = $${paramCount}`;
      countQuery += ` AND event_type = $${paramCount}`;
      params.push(eventType);
      paramCount++;
    }

    if (userId) {
      query += ` AND user_id = $${paramCount}`;
      countQuery += ` AND user_id = $${paramCount}`;
      params.push(parseInt(userId));
      paramCount++;
    }

    if (processed !== undefined) {
      query += ` AND processed = $${paramCount}`;
      countQuery += ` AND processed = $${paramCount}`;
      params.push(processed === 'true');
      paramCount++;
    }

    query += ` ORDER BY created_at DESC LIMIT $${paramCount} OFFSET $${paramCount + 1}`;
    params.push(limit, offset);

    const [eventsResult, countResult] = await Promise.all([
      pool.query(query, params),
      pool.query(countQuery, params.slice(0, -2))
    ]);

    const total = parseInt(countResult.rows[0].count);

    res.json({
      events: eventsResult.rows,
      pagination: {
        page,
        limit,
        total,
        pages: Math.ceil(total / limit)
      }
    });
  } catch (error) {
    logger.error('Event history error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get event statistics
app.get('/api/events/stats', async (req, res) => {
  try {
    const timeframe = req.query.timeframe || '24h';
    
    let timeCondition = '';
    switch (timeframe) {
      case '1h':
        timeCondition = "created_at >= NOW() - INTERVAL '1 hour'";
        break;
      case '24h':
        timeCondition = "created_at >= NOW() - INTERVAL '24 hours'";
        break;
      case '7d':
        timeCondition = "created_at >= NOW() - INTERVAL '7 days'";
        break;
      case '30d':
        timeCondition = "created_at >= NOW() - INTERVAL '30 days'";
        break;
      default:
        timeCondition = "created_at >= NOW() - INTERVAL '24 hours'";
    }

    const [totalResult, processedResult, typeStatsResult] = await Promise.all([
      pool.query(`SELECT COUNT(*) as total FROM events WHERE ${timeCondition}`),
      pool.query(`SELECT COUNT(*) as processed FROM events WHERE ${timeCondition} AND processed = true`),
      pool.query(`SELECT event_type, COUNT(*) as count FROM events WHERE ${timeCondition} GROUP BY event_type ORDER BY count DESC`)
    ]);

    const total = parseInt(totalResult.rows[0].total);
    const processed = parseInt(processedResult.rows[0].processed);

    res.json({
      timeframe,
      summary: {
        total,
        processed,
        pending: total - processed,
        processedPercentage: total > 0 ? Math.round((processed / total) * 100) : 0
      },
      eventTypes: typeStatsResult.rows
    });
  } catch (error) {
    logger.error('Event stats error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Replay failed events
app.post('/api/events/replay', async (req, res) => {
  try {
    const { eventIds, eventType, timeframe } = req.body;

    let query = 'SELECT * FROM events WHERE processed = false';
    const params = [];
    let paramCount = 1;

    if (eventIds && eventIds.length > 0) {
      query += ` AND id = ANY($${paramCount})`;
      params.push(eventIds);
      paramCount++;
    }

    if (eventType) {
      query += ` AND event_type = $${paramCount}`;
      params.push(eventType);
      paramCount++;
    }

    if (timeframe) {
      query += ` AND created_at >= NOW() - INTERVAL '${timeframe}'`;
    }

    const eventsResult = await pool.query(query, params);
    const events = eventsResult.rows;

    const replayResults = [];

    for (const dbEvent of events) {
      try {
        const event = {
          eventId: uuidv4(),
          eventType: dbEvent.event_type,
          eventData: dbEvent.event_data,
          userId: dbEvent.user_id,
          timestamp: new Date().toISOString(),
          correlationId: uuidv4(),
          source: 'event-service-replay',
          version: '1.0',
          publishToKafka: true,
          publishToRabbitMQ: true
        };

        const results = await processEvent(event);
        
        replayResults.push({
          originalEventId: dbEvent.id,
          newEventId: event.eventId,
          eventType: event.eventType,
          status: 'success',
          results
        });
      } catch (error) {
        replayResults.push({
          originalEventId: dbEvent.id,
          eventType: dbEvent.event_type,
          status: 'failed',
          error: error.message
        });
      }
    }

    const successCount = replayResults.filter(r => r.status === 'success').length;
    const failedCount = replayResults.filter(r => r.status === 'failed').length;

    logger.info(`Event replay completed: ${successCount} success, ${failedCount} failed`);

    res.json({
      message: 'Event replay completed',
      summary: {
        total: replayResults.length,
        success: successCount,
        failed: failedCount
      },
      results: replayResults
    });
  } catch (error) {
    logger.error('Event replay error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Kafka consumer for processing events from other services
const consumeEvents = async () => {
  await consumer.subscribe({ topics: ['user-events', 'notification-events', 'order-events', 'payment-events', 'system-events'] });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const event = JSON.parse(message.value.toString());
        logger.info(`Received event from Kafka topic ${topic}: ${event.eventType}`);

        // Process the event (store in database, forward to other systems, etc.)
        await pool.query(
          'INSERT INTO events (event_type, event_data, user_id, processed, created_at) VALUES ($1, $2, $3, $4, $5)',
          [event.eventType, event.eventData, event.userId, true, new Date(event.timestamp)]
        );

        eventsProcessed.labels(event.eventType, 'consumed').inc();
      } catch (error) {
        logger.error('Error processing consumed event:', error);
      }
    },
  });
};

// Scheduled job to clean up old events
const cleanupJob = new cron.CronJob('0 2 * * *', async () => {
  try {
    logger.info('Starting event cleanup job');
    
    const result = await pool.query(
      "DELETE FROM events WHERE created_at < NOW() - INTERVAL '30 days' AND processed = true"
    );
    
    logger.info(`Cleanup job completed: ${result.rowCount} events deleted`);
  } catch (error) {
    logger.error('Error in cleanup job:', error);
  }
});

// Initialize connections
const initializeConnections = async () => {
  try {
    // Connect to Redis
    await redisClient.connect();
    logger.info('Connected to Redis');

    // Connect to Kafka
    await producer.connect();
    await consumer.connect();
    logger.info('Connected to Kafka');

    // Connect to RabbitMQ
    rabbitConnection = await amqp.connect(process.env.RABBITMQ_URL);
    rabbitChannel = await rabbitConnection.createChannel();
    logger.info('Connected to RabbitMQ');

    // Test database connection
    await pool.query('SELECT NOW()');
    logger.info('Connected to PostgreSQL');

    // Start consuming events
    await consumeEvents();

    // Start cleanup job
    cleanupJob.start();
    logger.info('Cleanup job scheduled');

  } catch (error) {
    logger.error('Connection initialization error:', error);
    process.exit(1);
  }
};

// Graceful shutdown
const gracefulShutdown = async () => {
  logger.info('Shutting down gracefully...');
  
  try {
    cleanupJob.stop();
    await producer.disconnect();
    await consumer.disconnect();
    if (rabbitConnection) await rabbitConnection.close();
    await redisClient.quit();
    await pool.end();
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
    logger.info(`Event Service running on port ${PORT}`);
  });
};

startServer().catch(error => {
  logger.error('Failed to start server:', error);
  process.exit(1);
});