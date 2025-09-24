# API Documentation

This document provides comprehensive documentation for all API endpoints in the Microservices E-commerce Platform.

## Base URLs

- **API Gateway**: `http://localhost:8080`
- **User Service**: `http://localhost:8081`
- **Notification Service**: `http://localhost:8082`
- **Event Service**: `http://localhost:8083`

## Authentication

Most endpoints require JWT authentication. Include the token in the Authorization header:

```
Authorization: Bearer <jwt-token>
```

## User Service API

### Health Check

**GET** `/health`

Check service health status.

**Response:**
```json
{
  "status": "healthy",
  "service": "user-service"
}
```

### User Registration

**POST** `/api/users/register`

Register a new user account.

**Request Body:**
```json
{
  "username": "johndoe",
  "email": "john@example.com",
  "password": "securepassword123"
}
```

**Response (201 Created):**
```json
{
  "message": "User registered successfully",
  "userId": 1
}
```

**Error Response (400 Bad Request):**
```json
{
  "error": "Email already exists"
}
```

### User Login

**POST** `/api/users/login`

Authenticate user and receive JWT token.

**Request Body:**
```json
{
  "email": "john@example.com",
  "password": "securepassword123"
}
```

**Response (200 OK):**
```json
{
  "message": "Login successful",
  "token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "user": {
    "id": 1,
    "username": "johndoe",
    "email": "john@example.com"
  }
}
```

**Error Response (401 Unauthorized):**
```json
{
  "error": "Invalid credentials"
}
```

### Get User Profile

**GET** `/api/users/profile`

Get authenticated user's profile information.

**Headers:**
```
Authorization: Bearer <jwt-token>
```

**Response (200 OK):**
```json
{
  "id": 1,
  "username": "johndoe",
  "email": "john@example.com",
  "created_at": "2025-09-24T10:30:00.000Z"
}
```

**Error Response (401 Unauthorized):**
```json
{
  "error": "Access denied. No token provided."
}
```

## Notification Service API

### Health Check

**GET** `/health`

Check service health status.

**Response:**
```json
{
  "status": "healthy",
  "service": "notification-service"
}
```

### Send Email Notification

**POST** `/api/notifications/email`

Send an email notification to a user.

**Headers:**
```
Authorization: Bearer <jwt-token>
Content-Type: application/json
```

**Request Body:**
```json
{
  "userId": 1,
  "subject": "Welcome to our platform!",
  "message": "Thank you for registering with us."
}
```

**Response (201 Created):**
```json
{
  "message": "Email notification queued successfully",
  "notificationId": "email_123456"
}
```

**Error Response (400 Bad Request):**
```json
{
  "error": "userId is required"
}
```

### Send SMS Notification

**POST** `/api/notifications/sms`

Send an SMS notification to a user.

**Headers:**
```
Authorization: Bearer <jwt-token>
Content-Type: application/json
```

**Request Body:**
```json
{
  "userId": 1,
  "message": "Your order has been confirmed!"
}
```

**Response (201 Created):**
```json
{
  "message": "SMS notification queued successfully",
  "notificationId": "sms_123456"
}
```

### Send Push Notification

**POST** `/api/notifications/push`

Send a push notification to a user's device.

**Headers:**
```
Authorization: Bearer <jwt-token>
Content-Type: application/json
```

**Request Body:**
```json
{
  "userId": 1,
  "title": "New Message",
  "message": "You have received a new message!"
}
```

**Response (201 Created):**
```json
{
  "message": "Push notification queued successfully",
  "notificationId": "push_123456"
}
```

## Event Service API

### Health Check

**GET** `/health`

Check service health status.

**Response:**
```json
{
  "status": "healthy",
  "service": "event-service"
}
```

### Publish Event

**POST** `/api/events/publish`

Publish an event to the event stream.

**Headers:**
```
Authorization: Bearer <jwt-token>
Content-Type: application/json
```

**Request Body:**
```json
{
  "eventType": "user.registered",
  "eventData": {
    "username": "johndoe",
    "email": "john@example.com"
  },
  "userId": 1
}
```

**Response (201 Created):**
```json
{
  "message": "Event published successfully",
  "eventId": 1,
  "kafkaResult": {
    "topic": "user-events",
    "partition": 0,
    "offset": 123
  },
  "rabbitmqResult": {
    "exchange": "events",
    "routingKey": "user.registered"
  }
}
```

**Error Response (400 Bad Request):**
```json
{
  "error": "\"eventData\" is required"
}
```

### Get Event History

**GET** `/api/events/history`

Get event history for a user.

**Headers:**
```
Authorization: Bearer <jwt-token>
```

**Query Parameters:**
- `userId` (required): User ID to get events for
- `limit` (optional): Number of events to return (default: 50)
- `offset` (optional): Number of events to skip (default: 0)

**Example Request:**
```
GET /api/events/history?userId=1&limit=10&offset=0
```

**Response (200 OK):**
```json
{
  "events": [
    {
      "id": 1,
      "event_type": "user.registered",
      "event_data": {
        "username": "johndoe",
        "email": "john@example.com"
      },
      "user_id": 1,
      "processed": true,
      "created_at": "2025-09-24T10:30:00.000Z"
    }
  ],
  "pagination": {
    "total": 1,
    "limit": 10,
    "offset": 0,
    "hasMore": false
  }
}
```

## API Gateway Endpoints

The API Gateway acts as a reverse proxy and routes requests to appropriate services:

### Health Check

**GET** `/health`

Check API Gateway and connected services health.

**Response:**
```json
{
  "status": "healthy",
  "services": {
    "api-gateway": "healthy",
    "user-service": "healthy",
    "notification-service": "healthy",
    "event-service": "healthy"
  }
}
```

### Prometheus Metrics

**GET** `/actuator/prometheus`

Get Prometheus metrics for monitoring.

**Response:**
```
# HELP nodejs_version_info Node.js version info
# TYPE nodejs_version_info gauge
nodejs_version_info{version="v18.17.0",major="18",minor="17",patch="0"} 1
...
```

### Proxied Endpoints

All service endpoints are available through the API Gateway with the following routing:

- `/api/users/*` → User Service
- `/api/notifications/*` → Notification Service  
- `/api/events/*` → Event Service

## Error Handling

All services follow consistent error response formats:

### Validation Errors (400 Bad Request)
```json
{
  "error": "Validation failed",
  "details": [
    {
      "field": "email",
      "message": "Email is required"
    }
  ]
}
```

### Authentication Errors (401 Unauthorized)
```json
{
  "error": "Access denied. No token provided."
}
```

### Authorization Errors (403 Forbidden)
```json
{
  "error": "Access denied. Insufficient permissions."
}
```

### Not Found Errors (404 Not Found)
```json
{
  "error": "Resource not found"
}
```

### Server Errors (500 Internal Server Error)
```json
{
  "error": "Internal server error",
  "message": "An unexpected error occurred"
}
```

## Rate Limiting

API endpoints are rate-limited to prevent abuse:

- **User Registration**: 5 requests per minute per IP
- **User Login**: 10 requests per minute per IP
- **Notification Endpoints**: 100 requests per minute per user
- **Event Publishing**: 50 requests per minute per user

Rate limit headers are included in responses:
```
X-RateLimit-Limit: 100
X-RateLimit-Remaining: 95
X-RateLimit-Reset: 1632150000
```

## WebSocket Support

Real-time notifications are supported via WebSocket connections:

### Connect to WebSocket
```javascript
const ws = new WebSocket('ws://localhost:8082/ws');
ws.onmessage = (event) => {
  const notification = JSON.parse(event.data);
  console.log('Received notification:', notification);
};
```

### WebSocket Message Format
```json
{
  "type": "notification",
  "data": {
    "id": "notif_123",
    "userId": 1,
    "title": "New Message",
    "message": "You have a new message!",
    "timestamp": "2025-09-24T10:30:00.000Z"
  }
}
```

## Testing Examples

### Using cURL

```bash
# Register a user
curl -X POST http://localhost:8080/api/users/register \
  -H "Content-Type: application/json" \
  -d '{"username":"testuser","email":"test@example.com","password":"password123"}'

# Login
curl -X POST http://localhost:8080/api/users/login \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"password123"}'

# Send notification (replace TOKEN with actual JWT)
curl -X POST http://localhost:8080/api/notifications/email \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer TOKEN" \
  -d '{"userId":1,"subject":"Test","message":"Hello World"}'
```

### Using PowerShell (Windows)

```powershell
# Register a user
Invoke-WebRequest -Uri "http://localhost:8080/api/users/register" `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"username":"testuser","email":"test@example.com","password":"password123"}'

# Login
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/users/login" `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"email":"test@example.com","password":"password123"}'

# Extract token from response
$token = ($response.Content | ConvertFrom-Json).token

# Send notification
Invoke-WebRequest -Uri "http://localhost:8080/api/notifications/email" `
  -Method POST `
  -ContentType "application/json" `
  -Headers @{"Authorization"="Bearer $token"} `
  -Body '{"userId":1,"subject":"Test","message":"Hello World"}'
```

## Monitoring and Observability

### Health Check Endpoints

All services provide health check endpoints that return service status and dependencies:

- `/health` - Basic health status
- `/actuator/prometheus` - Detailed metrics for Prometheus

### Metrics Available

- Request count and duration
- Error rates by endpoint
- Database connection status
- Queue depths (Kafka, RabbitMQ)
- Memory and CPU usage

### Logging

All services use structured JSON logging with the following levels:
- `ERROR`: Error conditions
- `WARN`: Warning conditions  
- `INFO`: Informational messages
- `DEBUG`: Debug-level messages

Log format:
```json
{
  "timestamp": "2025-09-24T10:30:00.000Z",
  "level": "INFO",
  "service": "user-service",
  "message": "User registered successfully",
  "userId": 1,
  "requestId": "req_123456"
}
```