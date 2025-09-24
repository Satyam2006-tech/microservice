const request = require('supertest');

// Import app after mocks are set up
const app = require('../server');

describe('Health Check', () => {
  test('GET /health should return healthy status', async () => {
    const response = await request(app)
      .get('/health')
      .expect(200);
    
    expect(response.body).toMatchObject({
      status: 'healthy',
      service: 'user-service'
    });
    expect(response.body.timestamp).toBeDefined();
  });
});

describe('User Service Basic Tests', () => {
  test('should be defined', () => {
    expect(app).toBeDefined();
  });
});