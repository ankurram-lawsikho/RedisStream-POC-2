require('dotenv').config();
const redisClient = require('../config/redis');
const database = require('../config/database');
const getUserModel = require('../models/User');
const logger = require('../config/logger');

class DatabaseConsumer {
  constructor(consumerName = null) {
    this.streamName = process.env.USER_STREAM_NAME || 'user:events';
    this.consumerGroupName = process.env.USER_CONSUMER_GROUP_NAME || 'user-processors';
    this.consumerName = consumerName || `database-consumer-${Date.now()}`;
    this.isConsuming = false;
    this.consumptionInterval = null;
    this.processedCount = 0;
    this.errorCount = 0;
    this.lastProcessedId = null;
    this.maxRetries = 3;
    this.retryDelay = 1000;
  }

  async initialize() {
    try {
      await redisClient.connect();
      await database.connect();
      
      // Sync database with better error handling
      try {
        await database.sync(false);
        logger.info('Database tables synced successfully');
      } catch (syncError) {
        logger.warn('Database sync failed, but continuing:', syncError.message);
        // Continue even if sync fails - table might already exist
      }
      
      await this.createConsumerGroup();
      logger.info(`Database Consumer initialized: ${this.consumerName}`);
    } catch (error) {
      logger.error('Failed to initialize Database Consumer:', error);
      throw error;
    }
  }

  async createConsumerGroup() {
    try {
      const client = redisClient.getClient();
      
      try {
        await client.xGroupCreate(
          this.streamName,
          this.consumerGroupName,
          '0',
          { MKSTREAM: true }
        );
        logger.info(`Consumer group created: ${this.consumerGroupName}`);
      } catch (error) {
        if (error.message.includes('BUSYGROUP')) {
          logger.info(`Consumer group already exists: ${this.consumerGroupName}`);
        } else {
          throw error;
        }
      }
    } catch (error) {
      logger.error('Failed to create consumer group:', error);
      throw error;
    }
  }

  async processUserEvent(eventData, messageId) {
    try {
      // Debug: Log the raw event data
      logger.debug('Raw event data received:', {
        messageId,
        eventData,
        consumer: this.consumerName
      });

      // Check if event data exists
      if (!eventData || !eventData.event) {
        throw new Error(`Invalid event data: ${JSON.stringify(eventData)}`);
      }

      const event = JSON.parse(eventData.event);
      
      logger.info(`Processing user event: ${event.id}`, {
        eventId: event.id,
        messageId,
        type: event.type,
        userId: event.data.userId,
        consumer: this.consumerName
      });

      if (event.type === 'user_account_created') {
        await this.saveUserToDatabase(event.data);
      } else {
        logger.warn(`Unknown event type: ${event.type}`);
        return { success: true, skipped: true };
      }

      logger.info(`User event processed successfully: ${event.id}`, {
        eventId: event.id,
        messageId,
        userId: event.data.userId,
        consumer: this.consumerName
      });

      this.processedCount++;
      this.lastProcessedId = messageId;
      
      return { success: true, eventId: event.id };
    } catch (error) {
      logger.error(`Failed to process user event: ${error.message}`, {
        messageId,
        consumer: this.consumerName,
        error: error.message
      });
      
      this.errorCount++;
      throw error;
    }
  }

  async saveUserToDatabase(userData) {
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

  async readAndProcessEvents(count = 10) {
    try {
      const client = redisClient.getClient();
      
      const messages = await client.xReadGroup(
        this.consumerGroupName,
        this.consumerName,
        {
          key: this.streamName,
          id: '>'
        },
        {
          COUNT: count,
          BLOCK: 1000
        }
      );

      if (!messages || messages.length === 0) {
        return [];
      }

      const results = [];
      const streamMessages = messages[0].messages;

      for (const message of streamMessages) {
        const { id, message: messageData } = message;
        
        // Debug: Log the raw message structure
        logger.debug('Raw message from stream:', {
          id,
          messageData,
          consumer: this.consumerName
        });
        
        try {
          const result = await this.processUserEvent(messageData, id);
          results.push({ id, result, success: true });
          
          // Acknowledge successful processing
          await client.xAck(this.streamName, this.consumerGroupName, id);
          
        } catch (error) {
          results.push({ id, error: error.message, success: false });
          
          // Handle retry logic
          await this.handleFailedMessage(id, messageData, error);
        }
      }

      return results;
    } catch (error) {
      logger.error('Failed to read and process events:', error);
      throw error;
    }
  }

  async handleFailedMessage(messageId, messageData, error) {
    try {
      const client = redisClient.getClient();
      
      const retryCount = parseInt(messageData.retryCount || '0');
      
      if (retryCount < this.maxRetries) {
        const newRetryCount = retryCount + 1;
        const delay = this.retryDelay * Math.pow(2, retryCount);
        
        logger.warn(`Retrying message ${messageId} (attempt ${newRetryCount}/${this.maxRetries})`, {
          messageId,
          retryCount: newRetryCount,
          delay,
          consumer: this.consumerName
        });

        setTimeout(async () => {
          try {
            await client.xAdd(
              `${this.streamName}:retry`,
              '*',
              {
                ...messageData,
                retryCount: newRetryCount.toString(),
                originalId: messageId,
                retryTimestamp: new Date().toISOString()
              }
            );
          } catch (retryError) {
            logger.error(`Failed to retry message ${messageId}:`, retryError);
          }
        }, delay);

        await client.xAck(this.streamName, this.consumerGroupName, messageId);
      } else {
        logger.error(`Message ${messageId} exceeded max retries, moving to DLQ`, {
          messageId,
          retryCount,
          consumer: this.consumerName
        });

        await client.xAdd(
          `${this.streamName}:dlq`,
          '*',
          {
            ...messageData,
            originalId: messageId,
            failedAt: new Date().toISOString(),
            finalError: error.message,
            consumer: this.consumerName
          }
        );

        await client.xAck(this.streamName, this.consumerGroupName, messageId);
      }
    } catch (error) {
      logger.error(`Failed to handle failed message ${messageId}:`, error);
    }
  }

  startContinuousConsumption(intervalMs = 1000) {
    if (this.isConsuming) {
      logger.warn('Continuous consumption is already running');
      return;
    }

    this.isConsuming = true;
    logger.info(`Starting continuous database consumption (interval: ${intervalMs}ms)`);

    this.consumptionInterval = setInterval(async () => {
      try {
        await this.readAndProcessEvents(5);
      } catch (error) {
        logger.error('Error in continuous consumption:', error);
      }
    }, intervalMs);
  }

  stopContinuousConsumption() {
    if (!this.isConsuming) {
      logger.warn('Continuous consumption is not running');
      return;
    }

    this.isConsuming = false;
    if (this.consumptionInterval) {
      clearInterval(this.consumptionInterval);
      this.consumptionInterval = null;
    }
    logger.info('Continuous database consumption stopped');
  }

  getStats() {
    return {
      consumerName: this.consumerName,
      processedCount: this.processedCount,
      errorCount: this.errorCount,
      lastProcessedId: this.lastProcessedId,
      isConsuming: this.isConsuming
    };
  }

  async cleanup() {
    this.stopContinuousConsumption();
    await database.disconnect();
    await redisClient.disconnect();
    logger.info('Database Consumer cleaned up');
  }
}

// CLI usage
if (require.main === module) {
  const consumer = new DatabaseConsumer();
  
  async function main() {
    try {
      await consumer.initialize();
      
      process.on('SIGINT', async () => {
        logger.info('Received SIGINT, shutting down gracefully...');
        await consumer.cleanup();
        process.exit(0);
      });

      process.on('SIGTERM', async () => {
        logger.info('Received SIGTERM, shutting down gracefully...');
        await consumer.cleanup();
        process.exit(0);
      });

      consumer.startContinuousConsumption(500);
      
      logger.info('Database Consumer is running. Press Ctrl+C to stop.');
    } catch (error) {
      logger.error('Failed to start Database Consumer:', error);
      process.exit(1);
    }
  }

  main();
}

module.exports = DatabaseConsumer;
