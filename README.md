# Microservices E-commerce Platform

A comprehensive microservices-based e-commerce platform built with Node.js, featuring user management, notifications, event-driven architecture, and comprehensive monitoring.

## 🏗️ Architecture Overview

This platform consists of the following microservices:

- **API Gateway** (Port 8080): Central entry point for all client requests
- **User Service** (Port 8081): User registration, authentication, and profile management
- **Notification Service** (Port 8082): Email, SMS, and push notification handling
- **Event Service** (Port 8083): Event publishing and consumption via Kafka

### Infrastructure Components

- **PostgreSQL**: Primary database for user and event data
- **Redis**: Caching and session management
- **Kafka**: Event streaming and message queuing
- **RabbitMQ**: Message broker for notifications
- **Prometheus**: Metrics collection and monitoring
- **Grafana**: Monitoring dashboards and visualization
- **Zookeeper**: Kafka cluster coordination

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- Node.js 18+ (for local development)
- Git

### Setup Instructions

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd microservices-ecommerce
   ```

2. **Environment Configuration**
   ```bash
   cp .env.example .env
   # Edit .env file with your configuration
   ```

3. **Start all services**
   ```bash
   docker-compose up -d
   ```

4. **Verify services are running**
   ```bash
   docker-compose ps
   ```

### Service Health Checks

- API Gateway: http://localhost:8080/health
- User Service: http://localhost:8081/health
- Notification Service: http://localhost:8082/health
- Event Service: http://localhost:8083/health
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

## 📊 Monitoring

### Prometheus Metrics
Access Prometheus at http://localhost:9090 to view:
- Service uptime and health
- Request rates and response times
- Custom business metrics

### Grafana Dashboards
Access Grafana at http://localhost:3000 (admin/admin) for:
- Service performance dashboards
- Infrastructure monitoring
- Custom alerts and notifications

## 🔧 Development

### Local Development Setup

1. **Install dependencies for each service**
   ```bash
   cd api-gateway && npm install
   cd ../user-service && npm install
   cd ../notification-service && npm install
   cd ../event-service && npm install
   ```

2. **Start infrastructure services**
   ```bash
   docker-compose up -d postgres redis kafka rabbitmq zookeeper prometheus grafana
   ```

3. **Run services locally**
   ```bash
   # Terminal 1 - API Gateway
   cd api-gateway && npm start

   # Terminal 2 - User Service
   cd user-service && npm start

   # Terminal 3 - Notification Service
   cd notification-service && npm start

   # Terminal 4 - Event Service
   cd event-service && npm start
   ```

### Testing

Run the test suite for each service:
```bash
npm test
```

## 🌐 API Documentation

### Authentication
Most endpoints require JWT authentication. Obtain a token by logging in:

```bash
POST /api/users/login
Content-Type: application/json

{
  "email": "user@example.com",
  "password": "password123"
}
```

### User Service Endpoints

#### Register User
```bash
POST /api/users/register
Content-Type: application/json

{
  "username": "johndoe",
  "email": "john@example.com",
  "password": "securepassword"
}
```

#### Login User
```bash
POST /api/users/login
Content-Type: application/json

{
  "email": "john@example.com",
  "password": "securepassword"
}
```

#### Get User Profile
```bash
GET /api/users/profile
Authorization: Bearer <jwt-token>
```

### Notification Service Endpoints

#### Send Email Notification
```bash
POST /api/notifications/email
Content-Type: application/json
Authorization: Bearer <jwt-token>

{
  "userId": 1,
  "subject": "Welcome!",
  "message": "Welcome to our platform!"
}
```

#### Send Push Notification
```bash
POST /api/notifications/push
Content-Type: application/json
Authorization: Bearer <jwt-token>

{
  "userId": 1,
  "title": "New Message",
  "message": "You have a new message!"
}
```

### Event Service Endpoints

#### Publish Event
```bash
POST /api/events/publish
Content-Type: application/json
Authorization: Bearer <jwt-token>

{
  "eventType": "user.registered",
  "eventData": {
    "username": "johndoe",
    "email": "john@example.com"
  },
  "userId": 1
}
```

#### Get Event History
```bash
GET /api/events/history?userId=1
Authorization: Bearer <jwt-token>
```

## 🔒 Security Features

- JWT-based authentication
- Password hashing with bcrypt
- CORS protection
- Rate limiting
- Input validation and sanitization
- Security headers (helmet.js)

## 📦 Docker Configuration

### Building Images
```bash
# Build all services
docker-compose build

# Build specific service
docker-compose build user-service
```

### Scaling Services
```bash
# Scale user service to 3 instances
docker-compose up -d --scale user-service=3
```

## 🔍 Troubleshooting

### Common Issues

1. **Services not starting**: Check Docker logs
   ```bash
   docker-compose logs <service-name>
   ```

2. **Database connection issues**: Ensure PostgreSQL is running
   ```bash
   docker-compose ps postgres
   ```

3. **Kafka connection issues**: Verify Zookeeper is healthy
   ```bash
   docker-compose ps zookeeper
   ```

### Health Check Endpoints

All services provide health check endpoints:
- `/health` - Basic health status
- `/actuator/prometheus` - Prometheus metrics

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Support

For support and questions:
- Create an issue in the repository
- Check the troubleshooting section
- Review service logs for error details