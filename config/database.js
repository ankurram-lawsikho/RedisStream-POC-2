const { Sequelize } = require('sequelize');
const logger = require('./logger');

class Database {
  constructor() {
    this.sequelize = null;
    this.isConnected = false;
  }

  async connect() {
    try {
      this.sequelize = new Sequelize(
        process.env.DB_NAME || 'user_registration',
        process.env.DB_USER || 'postgres',
        process.env.DB_PASSWORD || 'postgres',
        {
          host: process.env.DB_HOST || 'localhost',
          port: process.env.DB_PORT || 5432,
          dialect: 'postgres',
          logging: (msg) => logger.debug(msg),
          pool: {
            max: 5,
            min: 0,
            acquire: 10000,
            idle: 5000
          },
          dialectOptions: {
            connectTimeout: 10000,
            requestTimeout: 10000
          },
          retry: {
            match: [
              /ETIMEDOUT/,
              /EHOSTUNREACH/,
              /ECONNRESET/,
              /ECONNREFUSED/,
              /ETIMEDOUT/,
              /ESOCKETTIMEDOUT/,
              /EHOSTUNREACH/,
              /EPIPE/,
              /EAI_AGAIN/,
              /SequelizeConnectionError/,
              /SequelizeConnectionRefusedError/,
              /SequelizeHostNotFoundError/,
              /SequelizeHostNotReachableError/,
              /SequelizeInvalidConnectionError/,
              /SequelizeConnectionTimedOutError/
            ],
            max: 3
          }
        }
      );

      // Test the connection
      await this.sequelize.authenticate();
      this.isConnected = true;
      logger.info('Database connection established successfully');
      
      return this.sequelize;
    } catch (error) {
      logger.error('Unable to connect to the database:', error);
      this.isConnected = false;
      throw error;
    }
  }

  async sync(force = false) {
    try {
      if (!this.sequelize) {
        throw new Error('Database not connected');
      }
      
      await this.sequelize.sync({ force });
      logger.info('Database synchronized successfully');
    } catch (error) {
      logger.error('Database sync failed:', error);
      throw error;
    }
  }

  async disconnect() {
    try {
      if (this.sequelize) {
        await this.sequelize.close();
        this.isConnected = false;
        logger.info('Database connection closed');
      }
    } catch (error) {
      logger.error('Error closing database connection:', error);
      throw error;
    }
  }

  getSequelize() {
    if (!this.sequelize || !this.isConnected) {
      throw new Error('Database not connected');
    }
    return this.sequelize;
  }

  isHealthy() {
    return this.isConnected;
  }
}

module.exports = new Database();
