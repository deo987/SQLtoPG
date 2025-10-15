const path = require('path');
const fs = require('fs');
const { executeSqlFile, previewSqlFile } = require('../utils/sqlExecutor');

// Create uploads directory if it doesn't exist
const uploadsDir = path.join(__dirname, '../uploads');
if (!fs.existsSync(uploadsDir)) {
  fs.mkdirSync(uploadsDir, { recursive: true });
}

/**
 * Handle SQL file upload and execution
 */
const uploadAndExecuteSql = async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({ 
        success: false, 
        message: 'No SQL file uploaded' 
      });
    }

    const filePath = req.file.path;
    const result = await executeSqlFile(filePath);

    if (result.success) {
      res.status(200).json(result);
    } else {
      res.status(400).json(result);
    }
  } catch (error) {
    res.status(500).json({ 
      success: false, 
      message: `Server error: ${error.message}` 
    });
  }
};

/**
 * Preview SQL file content before execution
 */
const previewSql = async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({ 
        success: false, 
        message: 'No SQL file uploaded' 
      });
    }

    const filePath = req.file.path;
    const result = previewSqlFile(filePath);

    if (result.success) {
      res.status(200).json(result);
    } else {
      res.status(400).json(result);
    }
  } catch (error) {
    res.status(500).json({ 
      success: false, 
      message: `Server error: ${error.message}` 
    });
  }
};

module.exports = {
  uploadAndExecuteSql,
  previewSql
};