const DatabaseGeneralizer = require('../utils/databaseGeneralizer');
const logger = require('../utils/logger');

class DatabaseController {
  constructor() {
    this.generalizer = new DatabaseGeneralizer();
  }

  /**
   * Connect to a database
   * @param {object} req - Express request object
   * @param {object} res - Express response object
   */
  async connect(req, res) {
    try {
      const { dbType, config } = req.body;
      
      if (!dbType || !config) {
        return res.status(400).json({
          success: false,
          message: 'Database type and configuration are required'
        });
      }
      
      await this.generalizer.connect(dbType, config);
      
      res.json({
        success: true,
        message: `Successfully connected to ${dbType} database`
      });
    } catch (error) {
      logger.error('Error connecting to database:', error);
      res.status(500).json({
        success: false,
        message: 'Error connecting to database',
        error: error.message
      });
    }
  }

  /**
   * Get schema information for a database
   * @param {object} req - Express request object
   * @param {object} res - Express response object
   */
  async getSchema(req, res) {
    try {
      const { dbType } = req.params;
      
      if (!dbType) {
        return res.status(400).json({
          success: false,
          message: 'Database type is required'
        });
      }
      
      const schema = await this.generalizer.discoverSchema(dbType);
      
      res.json({
        success: true,
        schema
      });
    } catch (error) {
      logger.error('Error getting schema:', error);
      res.status(500).json({
        success: false,
        message: 'Error getting schema',
        error: error.message
      });
    }
  }

  /**
   * Migrate data between databases
   * @param {object} req - Express request object
   * @param {object} res - Express response object
   */
  async migrateData(req, res) {
    try {
      const { sourceType, targetType, options } = req.body;
      
      if (!sourceType || !targetType) {
        return res.status(400).json({
          success: false,
          message: 'Source and target database types are required'
        });
      }
      
      // Set up progress tracking
      const progress = {
        currentTable: null,
        processed: 0,
        total: 0,
        inserted: 0,
        errors: 0
      };
      
      // Start migration
      const result = await this.generalizer.migrateData(sourceType, targetType, {
        ...options,
        onTableStart: (tableName) => {
          progress.currentTable = tableName;
          logger.info(`Starting migration of table: ${tableName}`);
        },
        onProgress: (tableProgress) => {
          progress.processed = tableProgress.processed;
          progress.total = tableProgress.total;
          progress.inserted = tableProgress.inserted;
          progress.errors = tableProgress.errors;
          
          logger.info(`Migration progress for ${tableProgress.table}: ${tableProgress.processed}/${tableProgress.total} records processed`);
        },
        onTableComplete: (tableName, tableResult) => {
          progress.currentTable = null;
          logger.info(`Completed migration of table: ${tableName}`);
          logger.info(`Result: ${tableResult.inserted} records inserted, ${tableResult.errors.length} errors`);
        }
      });
      
      res.json({
        success: true,
        message: 'Data migration completed',
        result
      });
    } catch (error) {
      logger.error('Error migrating data:', error);
      res.status(500).json({
        success: false,
        message: 'Error migrating data',
        error: error.message
      });
    }
  }

  /**
   * Close all database connections
   * @param {object} req - Express request object
   * @param {object} res - Express response object
   */
  async closeConnections(req, res) {
    try {
      await this.generalizer.closeAll();
      
      res.json({
        success: true,
        message: 'All database connections closed'
      });
    } catch (error) {
      logger.error('Error closing connections:', error);
      res.status(500).json({
        success: false,
        message: 'Error closing connections',
        error: error.message
      });
    }
  }
}

module.exports = new DatabaseController(); 