require('dotenv').config();
const express = require('express');
const cors = require('cors');
const redisClient = require('./config/redis');
const database = require('./config/database');
const emailConfig = require('./config/email');
const logger = require('./config/logger');
const UserProducer = require('./services/userProducer');
const getUserModel = require('./models/User');

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// No request logging middleware

// Global instances
let userProducer = null;
let isProcessing = false;

// Health check endpoint
app.get('/health', async (req, res) => {
  try {
    const redisHealthy = redisClient.isHealthy();
    const dbHealthy = database.isHealthy();
    const emailHealthy = emailConfig.isHealthy();
    
    const status = {
      status: 'healthy',
      timestamp: new Date().toISOString(),
      services: {
        redis: redisHealthy ? 'connected' : 'disconnected',
        database: dbHealthy ? 'connected' : 'disconnected',
        email: emailHealthy ? 'configured' : 'not_configured'
      }
    };
    
    res.json(status);
  } catch (error) {
    logger.error('Health check failed:', error);
    res.status(500).json({
      status: 'unhealthy',
      error: error.message,
      timestamp: new Date().toISOString()
    });
  }
});

// User registration endpoint
app.post('/api/users/register', async (req, res) => {
  try {
    if (!userProducer) {
      userProducer = new UserProducer();
      await userProducer.initialize();
    }

    const { email, password, firstName, lastName, phone } = req.body;
    
    // Basic validation
    if (!email || !password || !firstName || !lastName) {
      return res.status(400).json({
        error: 'Missing required fields',
        message: 'Email, password, firstName, and lastName are required'
      });
    }

    // Email validation
    const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
    if (!emailRegex.test(email)) {
      return res.status(400).json({
        error: 'Invalid email format'
      });
    }

    // Password validation
    if (password.length < 6) {
      return res.status(400).json({
        error: 'Password must be at least 6 characters long'
      });
    }

    // Create user event
    const result = await userProducer.createUserAccount({
      email,
      password,
      firstName,
      lastName,
      phone,
      ipAddress: req.ip,
      userAgent: req.get('User-Agent')
    });

    // Process the event immediately
    await processUserEvent(result.userEvent);

    res.status(201).json({
      message: 'User registered successfully',
      userId: result.userId,
      messageId: result.messageId,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    logger.error('User registration failed:', error);
    res.status(500).json({
      error: 'Registration failed',
      message: error.message
    });
  }
});

// Process user event to all services
async function processUserEvent(userEvent) {
  if (isProcessing) {
    logger.warn('Already processing an event, skipping...');
    return;
  }

  isProcessing = true;
  
  try {
    logger.info(`Processing user event: ${userEvent.id}`, {
      eventId: userEvent.id,
      userId: userEvent.data.userId,
      email: userEvent.data.email
    });

    // Process to all services in parallel
    const results = await Promise.allSettled([
      saveUserToDatabase(userEvent.data),
      cacheUserData(userEvent.data),
      sendWelcomeEmail(userEvent.data)
    ]);

    // Log results
    results.forEach((result, index) => {
      const serviceNames = ['Database', 'Cache', 'Email'];
      if (result.status === 'fulfilled') {
        logger.info(`${serviceNames[index]} processing successful:`, result.value);
      } else {
        logger.error(`${serviceNames[index]} processing failed:`, result.reason);
      }
    });

    logger.info(`User event processed: ${userEvent.id}`);
  } catch (error) {
    logger.error('Failed to process user event:', error);
  } finally {
    isProcessing = false;
  }
}

// Save user to database
async function saveUserToDatabase(userData) {
  try {
    const User = getUserModel();
    
    // Check if user already exists
    const existingUser = await User.findOne({
      where: { email: userData.email }
    });

    if (existingUser) {
      logger.warn(`User already exists: ${userData.email}`);
      return { success: true, skipped: true, reason: 'user_exists' };
    }

    // Create new user
    const user = await User.create({
      id: userData.userId,
      email: userData.email,
      password: userData.password,
      firstName: userData.firstName,
      lastName: userData.lastName,
      phone: userData.phone,
      status: userData.status,
      metadata: userData.metadata
    });

    logger.info(`User saved to database: ${user.id}`, {
      userId: user.id,
      email: user.email,
      status: user.status
    });

    return { success: true, userId: user.id };
  } catch (error) {
    logger.error('Failed to save user to database:', error);
    throw error;
  }
}

// Cache user data in Redis
async function cacheUserData(userData) {
  try {
    const client = redisClient.getClient();
    
    // Create cache keys
    const userKey = `user:${userData.userId}`;
    const emailKey = `user:email:${userData.email}`;
    
    // Prepare user data for caching (exclude sensitive data)
    const cacheData = {
      id: userData.userId,
      email: userData.email,
      firstName: userData.firstName,
      lastName: userData.lastName,
      phone: userData.phone,
      status: userData.status,
      createdAt: new Date().toISOString(),
      metadata: userData.metadata
    };

    // Cache user data
    await client.setEx(userKey, 24 * 60 * 60, JSON.stringify(cacheData)); // 24 hours
    
    // Cache email to user ID mapping
    await client.setEx(emailKey, 24 * 60 * 60, userData.userId);
    
    // Add to user index for quick lookups
    await client.sAdd('users:index', userData.userId);
    await client.expire('users:index', 24 * 60 * 60);

    logger.info(`User data cached: ${userData.userId}`, {
      userId: userData.userId,
      email: userData.email
    });

    return { success: true, userId: userData.userId };
  } catch (error) {
    logger.error('Failed to cache user data:', error);
    throw error;
  }
}

// Send welcome email
async function sendWelcomeEmail(userData) {
  try {
    const mailOptions = {
      from: process.env.FROM_EMAIL || 'noreply@example.com',
      to: userData.email,
      subject: 'Welcome to Our Platform!',
      html: emailConfig.generateWelcomeEmailHTML(userData),
      text: emailConfig.generateWelcomeEmailText(userData)
    };

    const info = await emailConfig.sendEmail(mailOptions);
    
    logger.info(`Welcome email sent: ${userData.email}`, {
      userId: userData.userId,
      email: userData.email,
      messageId: info.messageId
    });

    return { success: true, messageId: info.messageId };
  } catch (error) {
    logger.error('Failed to send welcome email:', error);
    throw error;
  }
}

// Get user by ID
app.get('/api/users/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const client = redisClient.getClient();
    
    // Try cache first
    const cachedUser = await client.get(`user:${id}`);
    if (cachedUser) {
      return res.json({
        success: true,
        source: 'cache',
        user: JSON.parse(cachedUser)
      });
    }
    
    // Fallback to database
    const User = getUserModel();
    const user = await User.findByPk(id);
    
    if (!user) {
      return res.status(404).json({
        error: 'User not found'
      });
    }
    
    res.json({
      success: true,
      source: 'database',
      user: {
        id: user.id,
        email: user.email,
        firstName: user.firstName,
        lastName: user.lastName,
        phone: user.phone,
        status: user.status,
        createdAt: user.createdAt
      }
    });
  } catch (error) {
    logger.error('Failed to get user:', error);
    res.status(500).json({
      error: 'Failed to get user',
      message: error.message
    });
  }
});

// Get all users
app.get('/api/users', async (req, res) => {
  try {
    const User = getUserModel();
    const users = await User.findAll({
      attributes: ['id', 'email', 'firstName', 'lastName', 'phone', 'status', 'createdAt'],
      order: [['createdAt', 'DESC']]
    });
    
    res.json({
      success: true,
      count: users.length,
      users
    });
  } catch (error) {
    logger.error('Failed to get users:', error);
    res.status(500).json({
      error: 'Failed to get users',
      message: error.message
    });
  }
});

// Error handling middleware
app.use((error, req, res, next) => {
  logger.error('Unhandled error:', error);
  res.status(500).json({
    error: 'Internal server error',
    message: error.message,
    timestamp: new Date().toISOString()
  });
});

// 404 handler
app.use((req, res) => {
  res.status(404).json({
    error: 'Not found',
    message: `Route ${req.method} ${req.path} not found`,
    timestamp: new Date().toISOString()
  });
});

// Graceful shutdown
async function gracefulShutdown(signal) {
  logger.info(`Received ${signal}, shutting down gracefully...`);
  
  try {
    await emailConfig.cleanup();
    await database.disconnect();
    await redisClient.disconnect();
    
    logger.info('Server shutdown completed');
    process.exit(0);
  } catch (error) {
    logger.error('Error during shutdown:', error);
    process.exit(1);
  }
}

process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));

// Start server
async function startServer() {
  try {
    console.log('🚀 Starting User Registration App...');
    console.log('📡 Connecting to Redis...');
    
    await redisClient.connect();
    console.log('✅ Connected to Redis');
    
    console.log('🗄️  Connecting to PostgreSQL...');
    await database.connect();
    console.log('✅ Connected to PostgreSQL');
    
    console.log('🔄 Creating database tables...');
    // Initialize User model to ensure it's registered with Sequelize
    getUserModel();
    await database.sync(false);
    console.log('✅ Database tables ready');
    
    console.log('📧 Configuring email service...');
    await emailConfig.initialize();
    console.log('✅ Email service configured');
    
    app.listen(PORT, () => {
      console.log('🎯 User Registration App started successfully!');
      console.log(`   - API Server: http://localhost:${PORT}`);
      console.log(`   - Health Check: http://localhost:${PORT}/health`);
      console.log('');
      console.log('📊 Available endpoints:');
      console.log('   - POST /api/users/register - Register a new user');
      console.log('   - GET /api/users - Get all users');
      console.log('   - GET /api/users/:id - Get user by ID');
      console.log('');
      console.log('🛑 Press Ctrl+C to stop the server');
    });
  } catch (error) {
    console.error('❌ Failed to start server:', error.message);
    console.error('');
    console.error('🔧 Troubleshooting:');
    console.error('   1. Make sure Redis server is running');
    console.error('   2. Make sure PostgreSQL server is running');
    console.error('   3. Check connection settings in .env file');
    console.error('');
    process.exit(1);
  }
}

startServer();

module.exports = app;
