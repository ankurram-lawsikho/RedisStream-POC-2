require('dotenv').config();
const redisClient = require('../config/redis');
const logger = require('../config/logger');

class CacheConsumer {
  constructor(consumerName = null) {
    this.streamName = process.env.USER_STREAM_NAME || 'user:events';
    this.consumerGroupName = process.env.USER_CONSUMER_GROUP_NAME || 'user-processors';
    this.consumerName = consumerName || `cache-consumer-${Date.now()}`;
    this.isConsuming = false;
    this.consumptionInterval = null;
    this.processedCount = 0;
    this.errorCount = 0;
    this.lastProcessedId = null;
    this.maxRetries = 3;
    this.retryDelay = 1000;
    this.cacheExpiry = 24 * 60 * 60; // 24 hours in seconds
  }

  async initialize() {
    try {
      await redisClient.connect();
      await this.createConsumerGroup();
      logger.info(`Cache Consumer initialized: ${this.consumerName}`);
    } catch (error) {
      logger.error('Failed to initialize Cache Consumer:', error);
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
      
      logger.info(`Processing user cache event: ${event.id}`, {
        eventId: event.id,
        messageId,
        type: event.type,
        userId: event.data.userId,
        consumer: this.consumerName
      });

      if (event.type === 'user_account_created') {
        await this.cacheUserData(event.data);
      } else {
        logger.warn(`Unknown event type: ${event.type}`);
        return { success: true, skipped: true };
      }

      logger.info(`User cache event processed successfully: ${event.id}`, {
        eventId: event.id,
        messageId,
        userId: event.data.userId,
        consumer: this.consumerName
      });

      this.processedCount++;
      this.lastProcessedId = messageId;
      
      return { success: true, eventId: event.id };
    } catch (error) {
      logger.error(`Failed to process user cache event: ${error.message}`, {
        messageId,
        consumer: this.consumerName,
        error: error.message
      });
      
      this.errorCount++;
      throw error;
    }
  }

  async cacheUserData(userData) {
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
      await client.setEx(userKey, this.cacheExpiry, JSON.stringify(cacheData));
      
      // Cache email to user ID mapping
      await client.setEx(emailKey, this.cacheExpiry, userData.userId);
      
      // Add to user index for quick lookups
      await client.sAdd('users:index', userData.userId);
      await client.expire('users:index', this.cacheExpiry);

      logger.info(`User data cached: ${userData.userId}`, {
        userId: userData.userId,
        email: userData.email,
        cacheExpiry: this.cacheExpiry
      });

      return { success: true, userId: userData.userId };
    } catch (error) {
      logger.error('Failed to cache user data:', error);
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
    logger.info(`Starting continuous cache consumption (interval: ${intervalMs}ms)`);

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
    logger.info('Continuous cache consumption stopped');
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
    await redisClient.disconnect();
    logger.info('Cache Consumer cleaned up');
  }
}

// CLI usage
if (require.main === module) {
  const consumer = new CacheConsumer();
  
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
      
      logger.info('Cache Consumer is running. Press Ctrl+C to stop.');
    } catch (error) {
      logger.error('Failed to start Cache Consumer:', error);
      process.exit(1);
    }
  }

  main();
}

module.exports = CacheConsumer;
