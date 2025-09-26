require('dotenv').config();
const { v4: uuidv4 } = require('uuid');
const bcrypt = require('bcryptjs');
const redisClient = require('../config/redis');
const logger = require('../config/logger');

class UserProducer {
  constructor() {
    this.streamName = process.env.USER_STREAM_NAME || 'user:events';
    this.isProducing = false;
  }

  async initialize() {
    try {
      await redisClient.connect();
      logger.info('User Producer initialized');
    } catch (error) {
      logger.error('Failed to initialize User Producer:', error);
      throw error;
    }
  }

  async createUserAccount(userData) {
    try {
      // Validate required fields
      const { email, password, firstName, lastName, phone } = userData;
      
      if (!email || !password || !firstName || !lastName) {
        throw new Error('Missing required fields: email, password, firstName, lastName');
      }

      // Hash password
      const hashedPassword = await bcrypt.hash(password, 12);
      
      // Create user event
      const userEvent = {
        id: uuidv4(),
        type: 'user_account_created',
        timestamp: new Date().toISOString(),
        data: {
          userId: uuidv4(),
          email: email.toLowerCase().trim(),
          password: hashedPassword,
          firstName: firstName.trim(),
          lastName: lastName.trim(),
          phone: phone?.trim() || null,
          status: 'pending_verification',
          metadata: {
            source: 'user-registration-api',
            version: '1.0.0',
            environment: process.env.NODE_ENV || 'development',
            ipAddress: userData.ipAddress || null,
            userAgent: userData.userAgent || null
          }
        }
      };

      const client = redisClient.getClient();
      
      // Add user event to Redis stream
      const messageId = await client.xAdd(
        this.streamName,
        '*', // Auto-generate ID
        {
          event: JSON.stringify(userEvent),
          type: userEvent.type,
          userId: userEvent.data.userId,
          email: userEvent.data.email,
          timestamp: userEvent.timestamp
        }
      );

      logger.info(`User account creation event produced: ${userEvent.data.userId} -> ${messageId}`, {
        userId: userEvent.data.userId,
        email: userEvent.data.email,
        messageId,
        type: userEvent.type
      });

      return { 
        messageId, 
        userEvent,
        success: true,
        userId: userEvent.data.userId
      };
    } catch (error) {
      logger.error('Failed to create user account event:', error);
      throw error;
    }
  }

  async createBulkUserAccounts(usersData) {
    const results = [];
    logger.info(`Creating ${usersData.length} user accounts in bulk`);
    
    for (let i = 0; i < usersData.length; i++) {
      try {
        const result = await this.createUserAccount(usersData[i]);
        results.push(result);
      } catch (error) {
        logger.error(`Failed to create user account ${i + 1}:`, error);
        results.push({ 
          error: error.message, 
          success: false,
          index: i 
        });
      }
    }

    logger.info(`Bulk user creation completed: ${results.length} events`);
    return results;
  }

  async getStreamInfo() {
    try {
      const client = redisClient.getClient();
      const info = await client.xInfoStream(this.streamName);
      return info;
    } catch (error) {
      logger.error('Failed to get user stream info:', error);
      throw error;
    }
  }

  async getStreamLength() {
    try {
      const client = redisClient.getClient();
      const length = await client.xLen(this.streamName);
      return length;
    } catch (error) {
      logger.error('Failed to get user stream length:', error);
      throw error;
    }
  }

  async cleanup() {
    await redisClient.disconnect();
    logger.info('User Producer cleaned up');
  }
}

module.exports = UserProducer;
