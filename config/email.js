const nodemailer = require('nodemailer');
const logger = require('./logger');

class EmailConfig {
  constructor() {
    this.transporter = null;
    this.isConfigured = false;
  }

  async initialize() {
    try {
      // Email configuration
      this.transporter = nodemailer.createTransport({
        service: process.env.EMAIL_SERVICE,
        secure: true,
        auth: {
          user: process.env.EMAIL_USER,
          pass: process.env.EMAIL_PASS
        }
      });

      // Verify connection
      await this.transporter.verify();
      this.isConfigured = true;
      logger.info('Email transporter configured and verified');
      
      return this.transporter;
    } catch (error) {
      logger.error('Failed to setup email transporter:', error);
      this.isConfigured = false;
      throw error;
    }
  }

  getTransporter() {
    if (!this.transporter || !this.isConfigured) {
      throw new Error('Email transporter not configured');
    }
    return this.transporter;
  }

  isHealthy() {
    return this.isConfigured;
  }

  async sendEmail(mailOptions) {
    try {
      const transporter = this.getTransporter();
      const info = await transporter.sendMail(mailOptions);
      
      logger.info('Email sent successfully', {
        to: mailOptions.to,
        subject: mailOptions.subject,
        messageId: info.messageId,
        previewUrl: nodemailer.getTestMessageUrl(info)
      });

      return info;
    } catch (error) {
      logger.error('Failed to send email:', error);
      throw error;
    }
  }

  generateWelcomeEmailHTML(userData) {
    return `
      <!DOCTYPE html>
      <html>
      <head>
        <meta charset="utf-8">
        <title>Welcome to Our Platform</title>
        <style>
          body { font-family: Arial, sans-serif; line-height: 1.6; color: #333; }
          .container { max-width: 600px; margin: 0 auto; padding: 20px; }
          .header { background: #007bff; color: white; padding: 20px; text-align: center; }
          .content { padding: 20px; background: #f9f9f9; }
          .footer { padding: 20px; text-align: center; font-size: 12px; color: #666; }
          .button { display: inline-block; padding: 12px 24px; background: #007bff; color: white; text-decoration: none; border-radius: 5px; }
        </style>
      </head>
      <body>
        <div class="container">
          <div class="header">
            <h1>Welcome to Our Platform!</h1>
          </div>
          <div class="content">
            <h2>Hello ${userData.firstName} ${userData.lastName}!</h2>
            <p>Thank you for creating an account with us. We're excited to have you on board!</p>
            <p>Your account details:</p>
            <ul>
              <li><strong>Email:</strong> ${userData.email}</li>
              <li><strong>Account Status:</strong> ${userData.status}</li>
              <li><strong>Created:</strong> ${new Date().toLocaleDateString()}</li>
            </ul>
            <p>To get started, please verify your email address by clicking the button below:</p>
            <p style="text-align: center;">
              <a href="#" class="button">Verify Email Address</a>
            </p>
            <p>If you have any questions, feel free to contact our support team.</p>
            <p>Best regards,<br>The Team</p>
          </div>
          <div class="footer">
            <p>This email was sent to ${userData.email}. If you didn't create an account, please ignore this email.</p>
          </div>
        </div>
      </body>
      </html>
    `;
  }

  generateWelcomeEmailText(userData) {
    return `
      Welcome to Our Platform!
      
      Hello ${userData.firstName} ${userData.lastName}!
      
      Thank you for creating an account with us. We're excited to have you on board!
      
      Your account details:
      - Email: ${userData.email}
      - Account Status: ${userData.status}
      - Created: ${new Date().toLocaleDateString()}
      
      To get started, please verify your email address.
      
      If you have any questions, feel free to contact our support team.
      
      Best regards,
      The Team
      
      ---
      This email was sent to ${userData.email}. If you didn't create an account, please ignore this email.
    `;
  }

  async cleanup() {
    try {
      if (this.transporter) {
        this.transporter.close();
        this.isConfigured = false;
        logger.info('Email transporter closed');
      }
    } catch (error) {
      logger.error('Error closing email transporter:', error);
      throw error;
    }
  }
}

module.exports = new EmailConfig();
