const { Pool } = require('pg');
const mysql = require('mysql2/promise');
const { MongoClient } = require('mongodb');
const { Client } = require('neo4j-driver');
const sqlite3 = require('sqlite3').verbose();
const { open } = require('sqlite');
const { promisify } = require('util');
const fs = require('fs').promises;
const path = require('path');

/**
 * Database Generalizer - A utility for handling dynamic schemas and multi-database systems
 * 
 * This module provides a unified interface for working with different database systems,
 * supporting dynamic schema discovery, data type mapping, and cross-database operations.
 */

class DatabaseGeneralizer {
  constructor() {
    this.connections = {};
    this.schemas = {};
    this.typeMappings = {
      // PostgreSQL to other databases
      postgres: {
        integer: {
          mysql: 'INT',
          sqlite: 'INTEGER',
          mongodb: 'Int32',
          neo4j: 'Integer'
        },
        bigint: {
          mysql: 'BIGINT',
          sqlite: 'INTEGER',
          mongodb: 'Int64',
          neo4j: 'Integer'
        },
        numeric: {
          mysql: 'DECIMAL',
          sqlite: 'REAL',
          mongodb: 'Decimal128',
          neo4j: 'Float'
        },
        varchar: {
          mysql: 'VARCHAR',
          sqlite: 'TEXT',
          mongodb: 'String',
          neo4j: 'String'
        },
        text: {
          mysql: 'TEXT',
          sqlite: 'TEXT',
          mongodb: 'String',
          neo4j: 'String'
        },
        timestamp: {
          mysql: 'DATETIME',
          sqlite: 'TEXT',
          mongodb: 'Date',
          neo4j: 'DateTime'
        },
        boolean: {
          mysql: 'BOOLEAN',
          sqlite: 'INTEGER',
          mongodb: 'Boolean',
          neo4j: 'Boolean'
        },
        json: {
          mysql: 'JSON',
          sqlite: 'TEXT',
          mongodb: 'Object',
          neo4j: 'Map'
        }
      },
      // MySQL to other databases
      mysql: {
        int: {
          postgres: 'INTEGER',
          sqlite: 'INTEGER',
          mongodb: 'Int32',
          neo4j: 'Integer'
        },
        bigint: {
          postgres: 'BIGINT',
          sqlite: 'INTEGER',
          mongodb: 'Int64',
          neo4j: 'Integer'
        },
        decimal: {
          postgres: 'NUMERIC',
          sqlite: 'REAL',
          mongodb: 'Decimal128',
          neo4j: 'Float'
        },
        varchar: {
          postgres: 'VARCHAR',
          sqlite: 'TEXT',
          mongodb: 'String',
          neo4j: 'String'
        },
        text: {
          postgres: 'TEXT',
          sqlite: 'TEXT',
          mongodb: 'String',
          neo4j: 'String'
        },
        datetime: {
          postgres: 'TIMESTAMP',
          sqlite: 'TEXT',
          mongodb: 'Date',
          neo4j: 'DateTime'
        },
        boolean: {
          postgres: 'BOOLEAN',
          sqlite: 'INTEGER',
          mongodb: 'Boolean',
          neo4j: 'Boolean'
        },
        json: {
          postgres: 'JSON',
          sqlite: 'TEXT',
          mongodb: 'Object',
          neo4j: 'Map'
        }
      },
      // SQLite to other databases
      sqlite: {
        integer: {
          postgres: 'INTEGER',
          mysql: 'INT',
          mongodb: 'Int32',
          neo4j: 'Integer'
        },
        real: {
          postgres: 'NUMERIC',
          mysql: 'DECIMAL',
          mongodb: 'Decimal128',
          neo4j: 'Float'
        },
        text: {
          postgres: 'TEXT',
          mysql: 'TEXT',
          mongodb: 'String',
          neo4j: 'String'
        },
        blob: {
          postgres: 'BYTEA',
          mysql: 'BLOB',
          mongodb: 'Binary',
          neo4j: 'ByteArray'
        }
      },
      // MongoDB to other databases
      mongodb: {
        Int32: {
          postgres: 'INTEGER',
          mysql: 'INT',
          sqlite: 'INTEGER',
          neo4j: 'Integer'
        },
        Int64: {
          postgres: 'BIGINT',
          mysql: 'BIGINT',
          sqlite: 'INTEGER',
          neo4j: 'Integer'
        },
        Decimal128: {
          postgres: 'NUMERIC',
          mysql: 'DECIMAL',
          sqlite: 'REAL',
          neo4j: 'Float'
        },
        String: {
          postgres: 'TEXT',
          mysql: 'TEXT',
          sqlite: 'TEXT',
          neo4j: 'String'
        },
        Date: {
          postgres: 'TIMESTAMP',
          mysql: 'DATETIME',
          sqlite: 'TEXT',
          neo4j: 'DateTime'
        },
        Boolean: {
          postgres: 'BOOLEAN',
          mysql: 'BOOLEAN',
          sqlite: 'INTEGER',
          neo4j: 'Boolean'
        },
        Object: {
          postgres: 'JSON',
          mysql: 'JSON',
          sqlite: 'TEXT',
          neo4j: 'Map'
        }
      },
      // Neo4j to other databases
      neo4j: {
        Integer: {
          postgres: 'INTEGER',
          mysql: 'INT',
          sqlite: 'INTEGER',
          mongodb: 'Int32'
        },
        Float: {
          postgres: 'NUMERIC',
          mysql: 'DECIMAL',
          sqlite: 'REAL',
          mongodb: 'Decimal128'
        },
        String: {
          postgres: 'TEXT',
          mysql: 'TEXT',
          sqlite: 'TEXT',
          mongodb: 'String'
        },
        DateTime: {
          postgres: 'TIMESTAMP',
          mysql: 'DATETIME',
          sqlite: 'TEXT',
          mongodb: 'Date'
        },
        Boolean: {
          postgres: 'BOOLEAN',
          mysql: 'BOOLEAN',
          sqlite: 'INTEGER',
          mongodb: 'Boolean'
        },
        Map: {
          postgres: 'JSON',
          mysql: 'JSON',
          sqlite: 'TEXT',
          mongodb: 'Object'
        }
      }
    };
  }

  /**
   * Connect to a database
   * @param {string} dbType - Type of database (postgres, mysql, sqlite, mongodb, neo4j)
   * @param {object} config - Connection configuration
   * @returns {Promise<object>} - Database connection
   */
  async connect(dbType, config) {
    try {
      switch (dbType.toLowerCase()) {
        case 'postgres':
          this.connections[dbType] = new Pool(config);
          break;
        case 'mysql':
          this.connections[dbType] = await mysql.createPool(config);
          break;
        case 'sqlite':
          this.connections[dbType] = await open({
            filename: config.filename,
            driver: sqlite3.Database
          });
          break;
        case 'mongodb':
          const client = new MongoClient(config.url);
          await client.connect();
          this.connections[dbType] = client.db(config.dbName);
          break;
        case 'neo4j':
          this.connections[dbType] = new Client(config);
          await this.connections[dbType].verifyConnectivity();
          break;
        default:
          throw new Error(`Unsupported database type: ${dbType}`);
      }
      
      // Discover schema after connection
      await this.discoverSchema(dbType);
      
      return this.connections[dbType];
    } catch (error) {
      console.error(`Error connecting to ${dbType}:`, error);
      throw error;
    }
  }

  /**
   * Discover schema for a database
   * @param {string} dbType - Type of database
   * @returns {Promise<object>} - Schema information
   */
  async discoverSchema(dbType) {
    try {
      const schema = {};
      
      switch (dbType.toLowerCase()) {
        case 'postgres':
          const pgResult = await this.connections[dbType].query(`
            SELECT 
              table_name, 
              column_name, 
              data_type, 
              is_nullable,
              column_default,
              character_maximum_length
            FROM 
              information_schema.columns 
            WHERE 
              table_schema = 'public'
            ORDER BY 
              table_name, 
              ordinal_position
          `);
          
          for (const row of pgResult.rows) {
            if (!schema[row.table_name]) {
              schema[row.table_name] = [];
            }
            
            schema[row.table_name].push({
              name: row.column_name,
              type: row.data_type,
              nullable: row.is_nullable === 'YES',
              default: row.column_default,
              maxLength: row.character_maximum_length
            });
          }
          break;
          
        case 'mysql':
          const mysqlResult = await this.connections[dbType].query(`
            SELECT 
              table_name, 
              column_name, 
              data_type, 
              is_nullable,
              column_default,
              character_maximum_length
            FROM 
              information_schema.columns 
            WHERE 
              table_schema = DATABASE()
            ORDER BY 
              table_name, 
              ordinal_position
          `);
          
          for (const row of mysqlResult[0]) {
            if (!schema[row.table_name]) {
              schema[row.table_name] = [];
            }
            
            schema[row.table_name].push({
              name: row.column_name,
              type: row.data_type,
              nullable: row.is_nullable === 'YES',
              default: row.column_default,
              maxLength: row.character_maximum_length
            });
          }
          break;
          
        case 'sqlite':
          const tables = await this.connections[dbType].all(`
            SELECT name FROM sqlite_master 
            WHERE type='table' AND name NOT LIKE 'sqlite_%'
          `);
          
          for (const table of tables) {
            const columns = await this.connections[dbType].all(`PRAGMA table_info(${table.name})`);
            schema[table.name] = columns.map(col => ({
              name: col.name,
              type: col.type,
              nullable: col.notnull === 0,
              default: col.dflt_value,
              pk: col.pk === 1
            }));
          }
          break;
          
        case 'mongodb':
          const collections = await this.connections[dbType].listCollections().toArray();
          
          for (const collection of collections) {
            const sampleDocs = await this.connections[dbType]
              .collection(collection.name)
              .find()
              .limit(10)
              .toArray();
              
            if (sampleDocs.length > 0) {
              schema[collection.name] = this.inferMongoSchema(sampleDocs);
            }
          }
          break;
          
        case 'neo4j':
          const session = this.connections[dbType].session();
          try {
            const result = await session.run(`
              CALL apoc.meta.schema()
            `);
            
            if (result.records.length > 0) {
              const schemaData = result.records[0].get('value');
              schema = this.processNeo4jSchema(schemaData);
            }
          } finally {
            await session.close();
          }
          break;
      }
      
      this.schemas[dbType] = schema;
      return schema;
    } catch (error) {
      console.error(`Error discovering schema for ${dbType}:`, error);
      throw error;
    }
  }

  /**
   * Infer schema from MongoDB documents
   * @param {Array} documents - Sample documents
   * @returns {Array} - Schema information
   */
  inferMongoSchema(documents) {
    const schema = [];
    const fieldTypes = {};
    
    // Analyze all documents to determine field types
    for (const doc of documents) {
      for (const [key, value] of Object.entries(doc)) {
        if (key === '_id') continue;
        
        const type = this.getMongoType(value);
        
        if (!fieldTypes[key]) {
          fieldTypes[key] = new Set();
        }
        
        fieldTypes[key].add(type);
      }
    }
    
    // Convert to schema format
    for (const [field, types] of Object.entries(fieldTypes)) {
      schema.push({
        name: field,
        type: types.size === 1 ? Array.from(types)[0] : 'Mixed',
        nullable: true // MongoDB fields are always nullable
      });
    }
    
    return schema;
  }

  /**
   * Get MongoDB type from value
   * @param {*} value - Value to check
   * @returns {string} - Type name
   */
  getMongoType(value) {
    if (value === null) return 'Null';
    if (value === undefined) return 'Undefined';
    
    const type = typeof value;
    
    if (type === 'string') return 'String';
    if (type === 'number') {
      if (Number.isInteger(value)) {
        return value > 2147483647 ? 'Int64' : 'Int32';
      }
      return 'Decimal128';
    }
    if (type === 'boolean') return 'Boolean';
    if (value instanceof Date) return 'Date';
    if (Array.isArray(value)) return 'Array';
    if (type === 'object') return 'Object';
    
    return 'Mixed';
  }

  /**
   * Process Neo4j schema data
   * @param {object} schemaData - Raw schema data from Neo4j
   * @returns {object} - Processed schema
   */
  processNeo4jSchema(schemaData) {
    const schema = {};
    
    for (const [label, nodeData] of Object.entries(schemaData)) {
      if (label.startsWith('_')) continue; // Skip internal labels
      
      schema[label] = [];
      
      if (nodeData.properties) {
        for (const [prop, propData] of Object.entries(nodeData.properties)) {
          schema[label].push({
            name: prop,
            type: propData.type,
            nullable: true, // Neo4j properties are always nullable
            indexed: propData.indexed || false,
            unique: propData.unique || false
          });
        }
      }
    }
    
    return schema;
  }

  /**
   * Map data types between databases
   * @param {string} sourceType - Source database type
   * @param {string} targetType - Target database type
   * @param {string} dataType - Data type to map
   * @returns {string} - Mapped data type
   */
  mapDataType(sourceType, targetType, dataType) {
    const sourceDb = sourceType.toLowerCase();
    const targetDb = targetType.toLowerCase();
    
    if (!this.typeMappings[sourceDb] || !this.typeMappings[sourceDb][dataType]) {
      throw new Error(`Unsupported data type mapping: ${sourceDb}.${dataType} to ${targetDb}`);
    }
    
    if (!this.typeMappings[sourceDb][dataType][targetDb]) {
      throw new Error(`No mapping from ${sourceDb}.${dataType} to ${targetDb}`);
    }
    
    return this.typeMappings[sourceDb][dataType][targetDb];
  }

  /**
   * Create a table in the target database based on source schema
   * @param {string} sourceType - Source database type
   * @param {string} targetType - Target database type
   * @param {string} tableName - Table name
   * @returns {Promise<void>}
   */
  async createTableFromSchema(sourceType, targetType, tableName) {
    try {
      const sourceSchema = this.schemas[sourceType];
      
      if (!sourceSchema || !sourceSchema[tableName]) {
        throw new Error(`Table ${tableName} not found in source schema`);
      }
      
      const columns = sourceSchema[tableName];
      let createTableSQL = '';
      
      switch (targetType.toLowerCase()) {
        case 'postgres':
          createTableSQL = `CREATE TABLE IF NOT EXISTS "${tableName}" (`;
          createTableSQL += columns.map(col => {
            const targetType = this.mapDataType(sourceType, 'postgres', col.type);
            let colDef = `"${col.name}" ${targetType}`;
            
            if (!col.nullable) {
              colDef += ' NOT NULL';
            }
            
            if (col.default) {
              colDef += ` DEFAULT ${col.default}`;
            }
            
            return colDef;
          }).join(', ');
          createTableSQL += ')';
          break;
          
        case 'mysql':
          createTableSQL = `CREATE TABLE IF NOT EXISTS \`${tableName}\` (`;
          createTableSQL += columns.map(col => {
            const targetType = this.mapDataType(sourceType, 'mysql', col.type);
            let colDef = `\`${col.name}\` ${targetType}`;
            
            if (!col.nullable) {
              colDef += ' NOT NULL';
            }
            
            if (col.default) {
              colDef += ` DEFAULT ${col.default}`;
            }
            
            return colDef;
          }).join(', ');
          createTableSQL += ')';
          break;
          
        case 'sqlite':
          createTableSQL = `CREATE TABLE IF NOT EXISTS "${tableName}" (`;
          createTableSQL += columns.map(col => {
            const targetType = this.mapDataType(sourceType, 'sqlite', col.type);
            let colDef = `"${col.name}" ${targetType}`;
            
            if (!col.nullable) {
              colDef += ' NOT NULL';
            }
            
            if (col.default) {
              colDef += ` DEFAULT ${col.default}`;
            }
            
            return colDef;
          }).join(', ');
          createTableSQL += ')';
          break;
          
        case 'mongodb':
          // MongoDB doesn't require explicit schema creation
          // We'll create an empty collection
          await this.connections[targetType].createCollection(tableName);
          break;
          
        case 'neo4j':
          // Neo4j doesn't require explicit schema creation
          // We'll create a constraint if needed
          const session = this.connections[targetType].session();
          try {
            // Create a constraint on a property if it's marked as unique
            const uniqueProps = columns.filter(col => col.unique);
            for (const prop of uniqueProps) {
              await session.run(`
                CREATE CONSTRAINT IF NOT EXISTS FOR (n:${tableName}) REQUIRE n.${prop.name} IS UNIQUE
              `);
            }
          } finally {
            await session.close();
          }
          break;
          
        default:
          throw new Error(`Unsupported target database type: ${targetType}`);
      }
      
      if (createTableSQL) {
        await this.connections[targetType].query(createTableSQL);
      }
      
      // Refresh schema for target database
      await this.discoverSchema(targetType);
      
    } catch (error) {
      console.error(`Error creating table ${tableName} in ${targetType}:`, error);
      throw error;
    }
  }

  /**
   * Insert data from source to target database
   * @param {string} sourceType - Source database type
   * @param {string} targetType - Target database type
   * @param {string} tableName - Table name
   * @param {object} options - Additional options
   * @returns {Promise<object>} - Insertion result
   */
  async insertData(sourceType, targetType, tableName, options = {}) {
    try {
      const { batchSize = 1000, onProgress } = options;
      let data = [];
      
      // Fetch data from source
      switch (sourceType.toLowerCase()) {
        case 'postgres':
          const pgResult = await this.connections[sourceType].query(`SELECT * FROM "${tableName}"`);
          data = pgResult.rows;
          break;
          
        case 'mysql':
          const mysqlResult = await this.connections[sourceType].query(`SELECT * FROM \`${tableName}\``);
          data = mysqlResult[0];
          break;
          
        case 'sqlite':
          data = await this.connections[sourceType].all(`SELECT * FROM "${tableName}"`);
          break;
          
        case 'mongodb':
          data = await this.connections[sourceType]
            .collection(tableName)
            .find({})
            .toArray();
          break;
          
        case 'neo4j':
          const session = this.connections[sourceType].session();
          try {
            const result = await session.run(`MATCH (n:${tableName}) RETURN n`);
            data = result.records.map(record => {
              const node = record.get('n');
              return node.properties;
            });
          } finally {
            await session.close();
          }
          break;
          
        default:
          throw new Error(`Unsupported source database type: ${sourceType}`);
      }
      
      // Process data in batches
      const totalRecords = data.length;
      let processedRecords = 0;
      let insertedRecords = 0;
      let errors = [];
      
      for (let i = 0; i < totalRecords; i += batchSize) {
        const batch = data.slice(i, i + batchSize);
        
        try {
          // Insert batch into target
          switch (targetType.toLowerCase()) {
            case 'postgres':
              if (batch.length > 0) {
                const columns = Object.keys(batch[0]);
                const values = batch.map(row => columns.map(col => row[col]));
                const placeholders = batch.map((_, idx) => 
                  `(${columns.map((_, colIdx) => `$${idx * columns.length + colIdx + 1}`).join(', ')})`
                ).join(', ');
                
                const query = `
                  INSERT INTO "${tableName}" (${columns.map(col => `"${col}"`).join(', ')})
                  VALUES ${placeholders}
                  ON CONFLICT DO NOTHING
                `;
                
                await this.connections[targetType].query(query, values.flat());
                insertedRecords += batch.length;
              }
              break;
              
            case 'mysql':
              if (batch.length > 0) {
                const columns = Object.keys(batch[0]);
                const values = batch.map(row => columns.map(col => row[col]));
                const placeholders = batch.map(() => 
                  `(${columns.map(() => '?').join(', ')})`
                ).join(', ');
                
                const query = `
                  INSERT INTO \`${tableName}\` (${columns.map(col => `\`${col}\``).join(', ')})
                  VALUES ${placeholders}
                  ON DUPLICATE KEY UPDATE ${columns.map(col => `\`${col}\` = VALUES(\`${col}\`)`).join(', ')}
                `;
                
                await this.connections[targetType].query(query, values.flat());
                insertedRecords += batch.length;
              }
              break;
              
            case 'sqlite':
              if (batch.length > 0) {
                const columns = Object.keys(batch[0]);
                const values = batch.map(row => columns.map(col => row[col]));
                const placeholders = batch.map(() => 
                  `(${columns.map(() => '?').join(', ')})`
                ).join(', ');
                
                const query = `
                  INSERT OR REPLACE INTO "${tableName}" (${columns.map(col => `"${col}"`).join(', ')})
                  VALUES ${placeholders}
                `;
                
                await this.connections[targetType].run(query, values.flat());
                insertedRecords += batch.length;
              }
              break;
              
            case 'mongodb':
              if (batch.length > 0) {
                await this.connections[targetType]
                  .collection(tableName)
                  .insertMany(batch, { ordered: false });
                insertedRecords += batch.length;
              }
              break;
              
            case 'neo4j':
              const neo4jSession = this.connections[targetType].session();
              try {
                for (const record of batch) {
                  const props = Object.entries(record)
                    .map(([key, value]) => `${key}: $${key}`)
                    .join(', ');
                  
                  await neo4jSession.run(`
                    MERGE (n:${tableName} {${props}})
                    SET n += $props
                  `, { ...record, props: record });
                }
                insertedRecords += batch.length;
              } finally {
                await neo4jSession.close();
              }
              break;
              
            default:
              throw new Error(`Unsupported target database type: ${targetType}`);
          }
        } catch (error) {
          console.error(`Error inserting batch ${i / batchSize + 1}:`, error);
          errors.push({
            batch: i / batchSize + 1,
            error: error.message
          });
        }
        
        processedRecords += batch.length;
        
        // Report progress
        if (onProgress) {
          onProgress({
            processed: processedRecords,
            total: totalRecords,
            inserted: insertedRecords,
            errors: errors.length
          });
        }
      }
      
      return {
        total: totalRecords,
        inserted: insertedRecords,
        errors: errors
      };
    } catch (error) {
      console.error(`Error inserting data from ${sourceType} to ${targetType}:`, error);
      throw error;
    }
  }

  /**
   * Migrate data from source to target database
   * @param {string} sourceType - Source database type
   * @param {string} targetType - Target database type
   * @param {object} options - Migration options
   * @returns {Promise<object>} - Migration result
   */
  async migrateData(sourceType, targetType, options = {}) {
    try {
      const { 
        tables = [], 
        batchSize = 1000, 
        onProgress,
        onTableStart,
        onTableComplete
      } = options;
      
      // Ensure schemas are discovered
      if (!this.schemas[sourceType]) {
        await this.discoverSchema(sourceType);
      }
      
      if (!this.schemas[targetType]) {
        await this.discoverSchema(targetType);
      }
      
      // Determine tables to migrate
      const tablesToMigrate = tables.length > 0 
        ? tables 
        : Object.keys(this.schemas[sourceType]);
      
      const results = {
        total: tablesToMigrate.length,
        completed: 0,
        tables: {}
      };
      
      // Migrate each table
      for (const tableName of tablesToMigrate) {
        if (onTableStart) {
          onTableStart(tableName);
        }
        
        try {
          // Create table in target if it doesn't exist
          await this.createTableFromSchema(sourceType, targetType, tableName);
          
          // Insert data
          const insertResult = await this.insertData(sourceType, targetType, tableName, {
            batchSize,
            onProgress: (progress) => {
              if (onProgress) {
                onProgress({
                  table: tableName,
                  ...progress
                });
              }
            }
          });
          
          results.tables[tableName] = insertResult;
        } catch (error) {
          console.error(`Error migrating table ${tableName}:`, error);
          results.tables[tableName] = {
            error: error.message
          };
        }
        
        results.completed++;
        
        if (onTableComplete) {
          onTableComplete(tableName, results.tables[tableName]);
        }
      }
      
      return results;
    } catch (error) {
      console.error(`Error migrating data from ${sourceType} to ${targetType}:`, error);
      throw error;
    }
  }

  /**
   * Close all database connections
   * @returns {Promise<void>}
   */
  async closeAll() {
    for (const [dbType, connection] of Object.entries(this.connections)) {
      try {
        switch (dbType.toLowerCase()) {
          case 'postgres':
            await connection.end();
            break;
          case 'mysql':
            await connection.end();
            break;
          case 'sqlite':
            await connection.close();
            break;
          case 'mongodb':
            await connection.client.close();
            break;
          case 'neo4j':
            await connection.close();
            break;
        }
      } catch (error) {
        console.error(`Error closing ${dbType} connection:`, error);
      }
    }
    
    this.connections = {};
    this.schemas = {};
  }
}

module.exports = DatabaseGeneralizer; 