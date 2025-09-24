const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const rateLimit = require('express-rate-limit');
const { createProxyMiddleware } = require('http-proxy-middleware');
const jwt = require('jsonwebtoken');
const Joi = require('joi');
const redis = require('redis');
const client = require('prom-client');
const winston = require('winston');
const axios = require('axios');
const swaggerUi = require('swagger-ui-express');
require('dotenv').config();

const app = express();
const PORT = process.env.PORT || 8080;

// Logger setup
const logger = winston.createLogger({
  level: 'info',
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.json()
  ),
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: 'api-gateway.log' })
  ]
});

// Prometheus metrics
const register = new client.Registry();
client.collectDefaultMetrics({ register });

const httpRequestDuration = new client.Histogram({
  name: 'http_request_duration_seconds',
  help: 'Duration of HTTP requests in seconds',
  labelNames: ['method', 'route', 'status_code', 'service'],
  buckets: [0.1, 0.5, 1, 2, 5]
});

const requestsTotal = new client.Counter({
  name: 'http_requests_total',
  help: 'Total number of HTTP requests',
  labelNames: ['method', 'route', 'status_code', 'service']
});

const serviceHealthStatus = new client.Gauge({
  name: 'service_health_status',
  help: 'Health status of microservices (1 = healthy, 0 = unhealthy)',
  labelNames: ['service']
});

register.registerMetric(httpRequestDuration);
register.registerMetric(requestsTotal);
register.registerMetric(serviceHealthStatus);

// Redis client for caching and session management
const redisClient = redis.createClient({
  url: process.env.REDIS_URL || 'redis://redis:6379'
});

// Service configuration
const services = {
  'user-service': {
    url: process.env.USER_SERVICE_URL || 'http://user-service:8081',
    healthPath: '/health',
    timeout: 5000
  },
  'notification-service': {
    url: process.env.NOTIFICATION_SERVICE_URL || 'http://notification-service:8082',
    healthPath: '/health',
    timeout: 5000
  },
  'event-service': {
    url: process.env.EVENT_SERVICE_URL || 'http://event-service:8083',
    healthPath: '/health',
    timeout: 5000
  }
};

// Middleware
app.use(helmet());
app.use(cors({
  origin: process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(',') : '*',
  credentials: true
}));
app.use(express.json({ limit: '10mb' }));

// Rate limiting with different tiers
const createRateLimiter = (windowMs, max, message) => {
  return rateLimit({
    windowMs,
    max,
    message: { error: message },
    standardHeaders: true,
    legacyHeaders: false,
  });
};

// Different rate limits for different endpoints
const generalLimiter = createRateLimiter(15 * 60 * 1000, 1000, 'Too many requests');
const authLimiter = createRateLimiter(15 * 60 * 1000, 50, 'Too many authentication attempts');
const notificationLimiter = createRateLimiter(60 * 1000, 100, 'Too many notification requests');

app.use('/api/users/login', authLimiter);
app.use('/api/users/register', authLimiter);
app.use('/api/notifications', notificationLimiter);
app.use(generalLimiter);

// Metrics middleware
app.use((req, res, next) => {
  const start = Date.now();
  
  res.on('finish', () => {
    const duration = (Date.now() - start) / 1000;
    const service = getServiceFromPath(req.path);
    
    httpRequestDuration
      .labels(req.method, req.route?.path || req.path, res.statusCode, service)
      .observe(duration);
    
    requestsTotal
      .labels(req.method, req.route?.path || req.path, res.statusCode, service)
      .inc();
  });
  
  next();
});

// Helper function to determine service from path
const getServiceFromPath = (path) => {
  if (path.startsWith('/api/users')) return 'user-service';
  if (path.startsWith('/api/notifications')) return 'notification-service';
  if (path.startsWith('/api/events')) return 'event-service';
  return 'api-gateway';
};

// JWT Authentication middleware
const authenticateToken = async (req, res, next) => {
  try {
    const authHeader = req.headers['authorization'];
    const token = authHeader && authHeader.split(' ')[1];

    if (!token) {
      return res.status(401).json({ error: 'Access token required' });
    }

    // Check if token is blacklisted
    const isBlacklisted = await redisClient.get(`blacklist:${token}`);
    if (isBlacklisted) {
      return res.status(401).json({ error: 'Token has been revoked' });
    }

    jwt.verify(token, process.env.JWT_SECRET || 'fallback-secret', (err, user) => {
      if (err) {
        return res.status(403).json({ error: 'Invalid token' });
      }
      req.user = user;
      next();
    });
  } catch (error) {
    logger.error('Authentication error:', error);
    res.status(500).json({ error: 'Authentication service error' });
  }
};

// Optional authentication middleware (for endpoints that work with or without auth)
const optionalAuth = async (req, res, next) => {
  try {
    const authHeader = req.headers['authorization'];
    const token = authHeader && authHeader.split(' ')[1];

    if (token) {
      const isBlacklisted = await redisClient.get(`blacklist:${token}`);
      if (!isBlacklisted) {
        jwt.verify(token, process.env.JWT_SECRET || 'fallback-secret', (err, user) => {
          if (!err) {
            req.user = user;
          }
        });
      }
    }
    next();
  } catch (error) {
    // Continue without authentication
    next();
  }
};

// Health check for services
const checkServiceHealth = async (serviceName, serviceConfig) => {
  try {
    const response = await axios.get(`${serviceConfig.url}${serviceConfig.healthPath}`, {
      timeout: serviceConfig.timeout
    });
    
    const isHealthy = response.status === 200;
    serviceHealthStatus.labels(serviceName).set(isHealthy ? 1 : 0);
    
    return {
      service: serviceName,
      status: isHealthy ? 'healthy' : 'unhealthy',
      url: serviceConfig.url,
      responseTime: response.headers['x-response-time'] || 'N/A'
    };
  } catch (error) {
    serviceHealthStatus.labels(serviceName).set(0);
    return {
      service: serviceName,
      status: 'unhealthy',
      url: serviceConfig.url,
      error: error.message
    };
  }
};

// Swagger documentation
const swaggerDocument = {
  openapi: '3.0.0',
  info: {
    title: 'Microservices Notification API',
    version: '1.0.0',
    description: 'API Gateway for microservices-based notification application'
  },
  servers: [
    {
      url: `http://localhost:${PORT}`,
      description: 'Development server'
    }
  ],
  components: {
    securitySchemes: {
      bearerAuth: {
        type: 'http',
        scheme: 'bearer',
        bearerFormat: 'JWT'
      }
    }
  },
  paths: {
    '/health': {
      get: {
        summary: 'Health check',
        responses: {
          '200': {
            description: 'Service is healthy'
          }
        }
      }
    },
    '/api/users/register': {
      post: {
        summary: 'Register a new user',
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                properties: {
                  username: { type: 'string' },
                  email: { type: 'string' },
                  password: { type: 'string' },
                  phone: { type: 'string' }
                }
              }
            }
          }
        }
      }
    },
    '/api/users/login': {
      post: {
        summary: 'User login',
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                properties: {
                  email: { type: 'string' },
                  password: { type: 'string' }
                }
              }
            }
          }
        }
      }
    },
    '/api/notifications/send': {
      post: {
        summary: 'Send notification',
        security: [{ bearerAuth: [] }],
        requestBody: {
          required: true,
          content: {
            'application/json': {
              schema: {
                type: 'object',
                properties: {
                  userId: { type: 'number' },
                  type: { type: 'string', enum: ['email', 'sms', 'push'] },
                  title: { type: 'string' },
                  message: { type: 'string' }
                }
              }
            }
          }
        }
      }
    }
  }
};

// Routes
app.get('/health', async (req, res) => {
  try {
    const healthChecks = await Promise.all(
      Object.entries(services).map(([name, config]) => 
        checkServiceHealth(name, config)
      )
    );

    const allHealthy = healthChecks.every(check => check.status === 'healthy');

    res.status(allHealthy ? 200 : 503).json({
      status: allHealthy ? 'healthy' : 'degraded',
      service: 'api-gateway',
      timestamp: new Date().toISOString(),
      services: healthChecks
    });
  } catch (error) {
    logger.error('Health check error:', error);
    res.status(500).json({
      status: 'unhealthy',
      service: 'api-gateway',
      error: error.message
    });
  }
});

app.get('/actuator/prometheus', async (req, res) => {
  res.set('Content-Type', register.contentType);
  const metrics = await register.metrics();
  res.end(metrics);
});

// API Documentation
app.use('/api-docs', swaggerUi.serve, swaggerUi.setup(swaggerDocument));

// Token blacklist endpoint
app.post('/api/auth/logout', authenticateToken, async (req, res) => {
  try {
    const token = req.headers['authorization'].split(' ')[1];
    
    // Add token to blacklist with expiration
    const decoded = jwt.decode(token);
    const expirationTime = decoded.exp - Math.floor(Date.now() / 1000);
    
    if (expirationTime > 0) {
      await redisClient.setEx(`blacklist:${token}`, expirationTime, 'true');
    }

    logger.info(`User logged out: ${req.user.userId}`);
    res.json({ message: 'Logged out successfully' });
  } catch (error) {
    logger.error('Logout error:', error);
    res.status(500).json({ error: 'Logout failed' });
  }
});

// Proxy configuration with authentication
const createAuthenticatedProxy = (target, requireAuth = true) => {
  return createProxyMiddleware({
    target,
    changeOrigin: true,
    timeout: 10000,
    onProxyReq: (proxyReq, req, res) => {
      // Add user information to headers if authenticated
      if (req.user) {
        proxyReq.setHeader('X-User-ID', req.user.userId);
        proxyReq.setHeader('X-User-Email', req.user.email);
      }
      
      // Add correlation ID for tracing
      const correlationId = req.headers['x-correlation-id'] || 
                           `gw-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
      proxyReq.setHeader('X-Correlation-ID', correlationId);
      
      logger.info(`Proxying ${req.method} ${req.path} to ${target}`);
    },
    onProxyRes: (proxyRes, req, res) => {
      // Add CORS headers
      proxyRes.headers['Access-Control-Allow-Origin'] = '*';
      proxyRes.headers['Access-Control-Allow-Methods'] = 'GET,PUT,POST,DELETE,OPTIONS';
      proxyRes.headers['Access-Control-Allow-Headers'] = 'Content-Type, Authorization, Content-Length, X-Requested-With';
    },
    onError: (err, req, res) => {
      logger.error(`Proxy error for ${req.path}:`, err);
      res.status(503).json({
        error: 'Service temporarily unavailable',
        service: target,
        path: req.path
      });
    }
  });
};

// User Service routes
app.use('/api/users/register', createAuthenticatedProxy(services['user-service'].url, false));
app.use('/api/users/login', createAuthenticatedProxy(services['user-service'].url, false));
app.use('/api/users/profile', authenticateToken, createAuthenticatedProxy(services['user-service'].url));
app.use('/api/users', authenticateToken, createAuthenticatedProxy(services['user-service'].url));

// Notification Service routes
app.use('/api/notifications/send', authenticateToken, createAuthenticatedProxy(services['notification-service'].url));
app.use('/api/notifications/push/subscribe', authenticateToken, createAuthenticatedProxy(services['notification-service'].url));
app.use('/api/notifications/history', authenticateToken, createAuthenticatedProxy(services['notification-service'].url));
app.use('/api/notifications', optionalAuth, createAuthenticatedProxy(services['notification-service'].url, false));

// Event Service routes
app.use('/api/events/publish', authenticateToken, createAuthenticatedProxy(services['event-service'].url));
app.use('/api/events/history', authenticateToken, createAuthenticatedProxy(services['event-service'].url));
app.use('/api/events/stats', authenticateToken, createAuthenticatedProxy(services['event-service'].url));
app.use('/api/events/replay', authenticateToken, createAuthenticatedProxy(services['event-service'].url));
app.use('/api/events', optionalAuth, createAuthenticatedProxy(services['event-service'].url, false));

// Catch-all route for undefined endpoints
app.use('*', (req, res) => {
  res.status(404).json({
    error: 'Endpoint not found',
    path: req.originalUrl,
    method: req.method,
    availableEndpoints: [
      'GET /health',
      'GET /actuator/prometheus',
      'GET /api-docs',
      'POST /api/users/register',
      'POST /api/users/login',
      'GET /api/users/profile',
      'POST /api/notifications/send',
      'POST /api/events/publish'
    ]
  });
});

// Error handling middleware
app.use((error, req, res, next) => {
  logger.error('Unhandled error:', error);
  res.status(500).json({
    error: 'Internal server error',
    message: process.env.NODE_ENV === 'development' ? error.message : 'Something went wrong'
  });
});

// Initialize connections
const initializeConnections = async () => {
  try {
    // Connect to Redis
    await redisClient.connect();
    logger.info('Connected to Redis');

    // Perform initial health checks
    const healthChecks = await Promise.all(
      Object.entries(services).map(([name, config]) => 
        checkServiceHealth(name, config)
      )
    );

    logger.info('Initial health check results:', healthChecks);

  } catch (error) {
    logger.error('Connection initialization error:', error);
    // Don't exit - API Gateway should still work even if some services are down
  }
};

// Periodic health checks
const startHealthCheckScheduler = () => {
  setInterval(async () => {
    try {
      await Promise.all(
        Object.entries(services).map(([name, config]) => 
          checkServiceHealth(name, config)
        )
      );
    } catch (error) {
      logger.error('Scheduled health check error:', error);
    }
  }, 30000); // Check every 30 seconds
};

// Graceful shutdown
const gracefulShutdown = async () => {
  logger.info('Shutting down gracefully...');
  
  try {
    await redisClient.quit();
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
  startHealthCheckScheduler();
  
  app.listen(PORT, () => {
    logger.info(`API Gateway running on port ${PORT}`);
    logger.info(`API Documentation available at http://localhost:${PORT}/api-docs`);
  });
};

startServer().catch(error => {
  logger.error('Failed to start server:', error);
  process.exit(1);
});