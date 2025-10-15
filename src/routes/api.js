const express = require('express');
const router = express.Router();
const upload = require('../middleware/upload');
const sqlController = require('../controllers/sqlController');
const migrationController = require('../controllers/migrationController');
const databaseController = require('../controllers/databaseController');

// Route for SQL file preview
router.post('/preview', upload.single('sqlFile'), sqlController.previewSql);

// Route for SQL file execution
router.post('/execute', upload.single('sqlFile'), sqlController.uploadAndExecuteSql);

// Route for database migration
router.post('/migrate', migrationController.runMigration);

// Database routes
router.post('/connect', databaseController.connect);
router.get('/schema/:dbType', databaseController.getSchema);
router.post('/migrate-data', databaseController.migrateData);
router.post('/close-connections', databaseController.closeConnections);

// Health check route
router.get('/health', (req, res) => {
  res.status(200).json({ status: 'OK', message: 'Server is running' });
});

module.exports = router;