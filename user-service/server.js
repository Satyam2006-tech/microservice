const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');
const { Pool } = require('pg');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const Joi = require('joi');
const { Kafka } = require('kafkajs');
const amqp = require('amqplib');
const redis = require('redis');
const client = require('prom-client');
const winston = require('winston');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 8081;

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: 'user-service.log' })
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

const userRegistrations = new client.Counter({
  name: 'user_registrations_total',
  help: 'Total number of user registrations'
});

register.registerMetric(httpRequestDuration);
register.registerMetric(userRegistrations);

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
  clientId: 'user-service',
  brokers: process.env.KAFKA_BROKERS.split(',')
});

const producer = kafka.producer();
let rabbitConnection = null;
let rabbitChannel = null;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '10mb' }));

// Rate limiting
const limiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 100 // limit each IP to 100 requests per windowMs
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
const userRegistrationSchema = Joi.object({
  username: Joi.string().alphanum().min(3).max(30).required(),
  email: Joi.string().email().required(),
  password: Joi.string().min(6).required(),
  phone: Joi.string().pattern(/^\+?[1-9]\d{1,14}$/).optional()
});

const userLoginSchema = Joi.object({
  email: Joi.string().email().required(),
  password: Joi.string().required()
});

const userUpdateSchema = Joi.object({
  username: Joi.string().alphanum().min(3).max(30).optional(),
  email: Joi.string().email().optional(),
  phone: Joi.string().pattern(/^\+?[1-9]\d{1,14}$/).optional()
});

// JWT middleware
const authenticateToken = (req, res, next) => {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1];

  if (!token) {
    return res.status(401).json({ error: 'Access token required' });
  }

  jwt.verify(token, process.env.JWT_SECRET || 'fallback-secret', (err, user) => {
    if (err) {
      return res.status(403).json({ error: 'Invalid token' });
    }
    req.user = user;
    next();
  });
};

// Helper functions
const publishToKafka = async (topic, message) => {
  try {
    await producer.send({
      topic,
      messages: [{ value: JSON.stringify(message) }]
    });
    logger.info(`Message published to Kafka topic: ${topic}`);
  } catch (error) {
    logger.error('Error publishing to Kafka:', error);
  }
};

const publishToRabbitMQ = async (queue, message) => {
  try {
    if (rabbitChannel) {
      await rabbitChannel.assertQueue(queue, { durable: true });
      rabbitChannel.sendToQueue(queue, Buffer.from(JSON.stringify(message)), {
        persistent: true
      });
      logger.info(`Message published to RabbitMQ queue: ${queue}`);
    }
  } catch (error) {
    logger.error('Error publishing to RabbitMQ:', error);
  }
};

// Routes
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'user-service', timestamp: new Date().toISOString() });
});

app.get('/actuator/prometheus', (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(register.metrics());
});

// User registration
app.post('/api/users/register', async (req, res) => {
  try {
    const { error, value } = userRegistrationSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const { username, email, password, phone } = value;

    // Check if user already exists
    const existingUser = await pool.query(
      'SELECT id FROM users WHERE email = $1 OR username = $2',
      [email, username]
    );

    if (existingUser.rows.length > 0) {
      return res.status(409).json({ error: 'User already exists' });
    }

    // Hash password
    const hashedPassword = await bcrypt.hash(password, 12);

    // Insert user
    const result = await pool.query(
      'INSERT INTO users (username, email, phone) VALUES ($1, $2, $3) RETURNING id, username, email, phone, created_at',
      [username, email, phone]
    );

    const user = result.rows[0];

    // Create default notification preferences
    await pool.query(
      'INSERT INTO notification_preferences (user_id) VALUES ($1)',
      [user.id]
    );

    // Publish events
    const userCreatedEvent = {
      eventType: 'USER_CREATED',
      userId: user.id,
      userData: { username, email, phone },
      timestamp: new Date().toISOString()
    };

    await publishToKafka('user-events', userCreatedEvent);
    await publishToRabbitMQ('user-notifications', {
      type: 'welcome',
      userId: user.id,
      email: email,
      username: username
    });

    // Cache user data
    await redisClient.setEx(`user:${user.id}`, 3600, JSON.stringify(user));

    userRegistrations.inc();
    logger.info(`User registered: ${user.id}`);

    res.status(201).json({
      message: 'User registered successfully',
      user: { id: user.id, username: user.username, email: user.email, phone: user.phone }
    });
  } catch (error) {
    logger.error('Registration error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// User login
app.post('/api/users/login', async (req, res) => {
  try {
    const { error, value } = userLoginSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const { email, password } = value;

    const result = await pool.query(
      'SELECT id, username, email, phone FROM users WHERE email = $1',
      [email]
    );

    if (result.rows.length === 0) {
      return res.status(401).json({ error: 'Invalid credentials' });
    }

    const user = result.rows[0];

    // Generate JWT token
    const token = jwt.sign(
      { userId: user.id, email: user.email },
      process.env.JWT_SECRET || 'fallback-secret',
      { expiresIn: '24h' }
    );

    // Publish login event
    await publishToKafka('user-events', {
      eventType: 'USER_LOGIN',
      userId: user.id,
      timestamp: new Date().toISOString()
    });

    logger.info(`User logged in: ${user.id}`);

    res.json({
      message: 'Login successful',
      token,
      user: { id: user.id, username: user.username, email: user.email, phone: user.phone }
    });
  } catch (error) {
    logger.error('Login error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get user profile
app.get('/api/users/profile', authenticateToken, async (req, res) => {
  try {
    // Try to get from cache first
    const cachedUser = await redisClient.get(`user:${req.user.userId}`);
    if (cachedUser) {
      return res.json({ user: JSON.parse(cachedUser) });
    }

    const result = await pool.query(
      'SELECT id, username, email, phone, created_at FROM users WHERE id = $1',
      [req.user.userId]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'User not found' });
    }

    const user = result.rows[0];
    
    // Cache the user data
    await redisClient.setEx(`user:${user.id}`, 3600, JSON.stringify(user));

    res.json({ user });
  } catch (error) {
    logger.error('Profile fetch error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Update user profile
app.put('/api/users/profile', authenticateToken, async (req, res) => {
  try {
    const { error, value } = userUpdateSchema.validate(req.body);
    if (error) {
      return res.status(400).json({ error: error.details[0].message });
    }

    const updates = [];
    const values = [];
    let paramCount = 1;

    Object.entries(value).forEach(([key, val]) => {
      if (val !== undefined) {
        updates.push(`${key} = $${paramCount}`);
        values.push(val);
        paramCount++;
      }
    });

    if (updates.length === 0) {
      return res.status(400).json({ error: 'No valid fields to update' });
    }

    values.push(req.user.userId);
    const query = `UPDATE users SET ${updates.join(', ')}, updated_at = CURRENT_TIMESTAMP WHERE id = $${paramCount} RETURNING id, username, email, phone, updated_at`;

    const result = await pool.query(query, values);
    const user = result.rows[0];

    // Update cache
    await redisClient.setEx(`user:${user.id}`, 3600, JSON.stringify(user));

    // Publish update event
    await publishToKafka('user-events', {
      eventType: 'USER_UPDATED',
      userId: user.id,
      updatedFields: Object.keys(value),
      timestamp: new Date().toISOString()
    });

    logger.info(`User updated: ${user.id}`);

    res.json({ message: 'Profile updated successfully', user });
  } catch (error) {
    logger.error('Profile update error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Get all users (admin endpoint)
app.get('/api/users', authenticateToken, async (req, res) => {
  try {
    const page = parseInt(req.query.page) || 1;
    const limit = parseInt(req.query.limit) || 10;
    const offset = (page - 1) * limit;

    const result = await pool.query(
      'SELECT id, username, email, phone, created_at FROM users ORDER BY created_at DESC LIMIT $1 OFFSET $2',
      [limit, offset]
    );

    const countResult = await pool.query('SELECT COUNT(*) FROM users');
    const total = parseInt(countResult.rows[0].count);

    res.json({
      users: result.rows,
      pagination: {
        page,
        limit,
        total,
        pages: Math.ceil(total / limit)
      }
    });
  } catch (error) {
    logger.error('Users fetch error:', error);
    res.status(500).json({ error: 'Internal server error' });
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
    logger.info('Connected to Kafka');

    // Connect to RabbitMQ
    rabbitConnection = await amqp.connect(process.env.RABBITMQ_URL);
    rabbitChannel = await rabbitConnection.createChannel();
    logger.info('Connected to RabbitMQ');

    // Test database connection
    await pool.query('SELECT NOW()');
    logger.info('Connected to PostgreSQL');

  } catch (error) {
    logger.error('Connection initialization error:', error);
    process.exit(1);
  }
};

// Graceful shutdown
const gracefulShutdown = async () => {
  logger.info('Shutting down gracefully...');
  
  try {
    await producer.disconnect();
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
  
  // Only start server if not in test environment
  if (process.env.NODE_ENV !== 'test') {
    app.listen(PORT, () => {
      logger.info(`User Service running on port ${PORT}`);
    });
  }
};

startServer().catch(error => {
  logger.error('Failed to start server:', error);
  process.exit(1);
});

// Export app for testing
module.exports = app;