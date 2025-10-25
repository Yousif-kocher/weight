const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const { SerialPort } = require('serialport');
const mysql = require('mysql2');

const app = express();
const server = http.createServer(app);
const io = socketIo(server);

app.use(express.static('public'));
app.use(express.json());

let serialPort = null;
let dataBuffer = '';
let vehicleDetectionCounter = 0;
let vehicleCompletionCounter = 0;
let lastStableWeight = 0;
let currentVehicleDetected = false;
let lastWeightWithAt = 0;
let currentPlateNumber = '';
let currentAxles = 0;
let currentStandardWeight = 0;

// MySQL Database Configuration for 'ws' database
const dbConfig = {
    host: 'localhost',
    user: 'root',
    password: '',
    database: 'ws'
};

let db;

function initializeDatabase() {
    db = mysql.createConnection(dbConfig);

    db.connect((err) => {
        if (err) {
            console.error('❌ MySQL connection error:', err.message);
            console.log('⚠️  Creating database and tables...');
            createDatabaseAndTables();
            return;
        }
        console.log('✅ Connected to MySQL database "ws"');
        createTables();
    });

    db.on('error', (err) => {
        console.error('❌ Database error:', err);
        if (err.code === 'PROTOCOL_CONNECTION_LOST') {
            console.log('⚠️  Database connection lost. Attempting to reconnect...');
            initializeDatabase();
        }
    });
}

function createDatabaseAndTables() {
    const tempConnection = mysql.createConnection({
        host: 'localhost',
        user: 'root',
        password: ''
    });

    tempConnection.connect((err) => {
        if (err) {
            console.error('❌ Cannot connect to MySQL server:', err.message);
            return;
        }

        // Create database 'ws'
        tempConnection.query('CREATE DATABASE IF NOT EXISTS ws', (err) => {
            if (err) {
                console.error('❌ Error creating database:', err);
                tempConnection.end();
                return;
            }
            console.log('✅ Database "ws" created or already exists');
            
            tempConnection.query('USE ws', (err) => {
                if (err) {
                    console.error('❌ Error using database:', err);
                    tempConnection.end();
                    return;
                }

                createTables(tempConnection);
            });
        });
    });
}

function createTables(connection = db) {
    // Create vehicles table
    const createVehiclesTable = `
        CREATE TABLE IF NOT EXISTS vehicles (
            id INT AUTO_INCREMENT PRIMARY KEY,
            plate_number VARCHAR(20) UNIQUE NOT NULL,
            axles INT NOT NULL,
            standard_weight DECIMAL(10,2) NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    `;

    // Create movements table - SIMPLIFIED without status column
    const createMovementsTable = `
        CREATE TABLE IF NOT EXISTS movements (
            id INT AUTO_INCREMENT PRIMARY KEY,
            plate_number VARCHAR(20) NOT NULL,
            axles INT,
            standard_weight DECIMAL(10,2),
            measured_weight DECIMAL(10,2) NOT NULL,
            overload_amount DECIMAL(10,2) DEFAULT 0,
            is_overload BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    `;

    connection.query(createVehiclesTable, (err) => {
        if (err) {
            console.error('❌ Error creating vehicles table:', err);
            return;
        }
        console.log('✅ Vehicles table ready');

        connection.query(createMovementsTable, (err) => {
            if (err) {
                console.error('❌ Error creating movements table:', err);
                return;
            }
            console.log('✅ Movements table ready');
            console.log('✅ Database setup completed successfully!');
            
            if (connection !== db) {
                connection.end();
                setTimeout(initializeDatabase, 1000);
            }
        });
    });
}

function initializeSerialPort() {
    try {
        console.log('🔌 Initializing serial port COM3...');
        
        serialPort = new SerialPort({
            path: 'COM3',
            baudRate: 9600,
            dataBits: 8,
            parity: 'even',
            stopBits: 1,
            autoOpen: true
        });

        serialPort.on('data', (data) => {
            const dataString = data.toString();
            console.log('📨 Raw data received:', JSON.stringify(dataString));
            
            dataBuffer += dataString;
            
            if (dataBuffer.includes('\r') || dataBuffer.includes('\n')) {
                processCompleteMessage(dataBuffer);
                dataBuffer = '';
            }
        });

        serialPort.on('open', () => {
            console.log('✅ Serial port COM3 opened successfully');
            io.emit('statusUpdate', { 
                status: 'connected', 
                message: 'Connected to weight indicator on COM3' 
            });
        });

        serialPort.on('error', (err) => {
            console.error('❌ Serial port error:', err.message);
            io.emit('statusUpdate', { 
                status: 'error', 
                message: `Serial port error: ${err.message}` 
            });
        });

        serialPort.on('close', () => {
            console.log('🔒 Serial port COM3 closed');
            io.emit('statusUpdate', { 
                status: 'disconnected', 
                message: 'Disconnected from weight indicator' 
            });
        });

    } catch (error) {
        console.error('💥 Failed to initialize serial port:', error);
    }
}

function processCompleteMessage(rawData) {
    console.log('🔄 Processing complete message:', JSON.stringify(rawData));
    
    const cleanData = rawData.replace(/[\r\n]/g, '').trim();
    
    if (!cleanData) {
        console.log('❌ Empty message after cleaning');
        return;
    }
    
    let weight = null;
    
    const numberMatch = cleanData.match(/-?\d+\.?\d*/);
    if (numberMatch) {
        weight = parseFloat(numberMatch[0]);
    }
    
    if (weight === null || isNaN(weight)) {
        const cleanNumber = cleanData.replace(/[^\d.-]/g, '');
        weight = parseFloat(cleanNumber);
    }
    
    const finalWeight = (weight !== null && !isNaN(weight)) ? weight : 0;
    const hasAtSymbol = cleanData.includes('@');
    let vehicleDetectionEvent = false;
    let vehicleCompletionEvent = false;
    
    // Vehicle detection logic
    if (hasAtSymbol && !currentVehicleDetected) {
        vehicleDetectionCounter++;
        currentVehicleDetected = true;
        lastWeightWithAt = finalWeight;
        vehicleDetectionEvent = true;
        console.log(`🚗 Vehicle DETECTED! Detection Counter: ${vehicleDetectionCounter}, Weight: ${finalWeight}kg`);
        
        // Save movement to database
        saveMovementToDatabase(finalWeight);
    }
    
    // Vehicle completion logic
    if (currentVehicleDetected && (!hasAtSymbol || finalWeight < lastWeightWithAt * 0.1)) {
        if (!hasAtSymbol || finalWeight < 100) {
            vehicleCompletionCounter++;
            currentVehicleDetected = false;
            vehicleCompletionEvent = true;
            console.log(`✅ Vehicle COMPLETED! Completion Counter: ${vehicleCompletionCounter}`);
        }
    }
    
    if (hasAtSymbol) {
        lastStableWeight = finalWeight;
    }
    
    const weightData = {
        raw: rawData,
        clean: cleanData,
        weight: finalWeight,
        filteredWeight: finalWeight,
        unit: 'kg',
        timestamp: new Date().toISOString(),
        stable: hasAtSymbol,
        hasAtSymbol: hasAtSymbol,
        vehicleDetectionEvent: vehicleDetectionEvent,
        vehicleCompletionEvent: vehicleCompletionEvent,
        vehicleDetectionCounter: vehicleDetectionCounter,
        vehicleCompletionCounter: vehicleCompletionCounter,
        currentVehicleDetected: currentVehicleDetected,
        currentPlateNumber: currentPlateNumber,
        currentAxles: currentAxles,
        currentStandardWeight: currentStandardWeight
    };
    
    io.emit('weightUpdate', weightData);
}

function saveMovementToDatabase(measuredWeight) {
    const plateNumber = currentPlateNumber || 'UNKNOWN';
    const axles = currentAxles || 0;
    const standardWeight = currentStandardWeight || 0;
    
    const overloadAmount = Math.max(0, measuredWeight - standardWeight);
    const isOverload = overloadAmount > 0;

    // SIMPLIFIED query without status column
    const query = `
        INSERT INTO movements 
        (plate_number, axles, standard_weight, measured_weight, overload_amount, is_overload) 
        VALUES (?, ?, ?, ?, ?, ?)
    `;

    if (!db) {
        console.error('❌ Database not connected');
        return;
    }

    db.query(query, [
        plateNumber,
        axles,
        standardWeight,
        measuredWeight,
        overloadAmount,
        isOverload
    ], (err, results) => {
        if (err) {
            console.error('❌ Error saving movement to database:', err);
        } else {
            console.log(`✅ Movement saved to database for ${plateNumber}`);
            io.emit('movementSaved');
        }
    });
}

// Initialize database and serial port
initializeDatabase();
initializeSerialPort();

// Socket.io
io.on('connection', (socket) => {
    console.log('👤 Client connected:', socket.id);
    
    socket.emit('countersUpdate', { 
        detectionCounter: vehicleDetectionCounter,
        completionCounter: vehicleCompletionCounter
    });
    
    socket.emit('currentVehicleUpdate', {
        plateNumber: currentPlateNumber,
        axles: currentAxles,
        standardWeight: currentStandardWeight
    });
    
    if (serialPort && serialPort.isOpen) {
        socket.emit('statusUpdate', { 
            status: 'connected', 
            message: 'Connected to weight indicator on COM3' 
        });
    }
    
    socket.on('disconnect', () => {
        console.log('👤 Client disconnected:', socket.id);
    });
});

// API Routes

app.post('/api/check-vehicle', (req, res) => {
    if (!db) {
        return res.status(500).json({ error: 'Database not connected' });
    }

    const { plateNumber } = req.body;
    
    const query = 'SELECT * FROM vehicles WHERE plate_number = ?';
    
    db.query(query, [plateNumber], (err, results) => {
        if (err) {
            console.error('Database error:', err);
            return res.status(500).json({ error: 'Database error' });
        }
        
        if (results.length > 0) {
            const vehicle = results[0];
            currentPlateNumber = vehicle.plate_number;
            currentAxles = vehicle.axles;
            currentStandardWeight = vehicle.standard_weight;
            
            io.emit('currentVehicleUpdate', {
                plateNumber: currentPlateNumber,
                axles: currentAxles,
                standardWeight: currentStandardWeight
            });
            
            res.json({
                registered: true,
                vehicle: vehicle
            });
        } else {
            currentPlateNumber = plateNumber;
            currentAxles = 0;
            currentStandardWeight = 0;
            
            io.emit('currentVehicleUpdate', {
                plateNumber: currentPlateNumber,
                axles: currentAxles,
                standardWeight: currentStandardWeight
            });
            
            res.json({
                registered: false,
                message: 'Vehicle not registered. Using UNKNOWN data.'
            });
        }
    });
});

app.post('/api/register-vehicle', (req, res) => {
    if (!db) {
        return res.status(500).json({ error: 'Database not connected' });
    }

    const { plateNumber, axles, standardWeight } = req.body;
    
    const query = 'INSERT INTO vehicles (plate_number, axles, standard_weight) VALUES (?, ?, ?)';
    
    db.query(query, [plateNumber, axles, standardWeight], (err, results) => {
        if (err) {
            console.error('Database error:', err);
            return res.status(500).json({ error: 'Database error: ' + err.message });
        }
        
        currentPlateNumber = plateNumber;
        currentAxles = axles;
        currentStandardWeight = standardWeight;
        
        io.emit('currentVehicleUpdate', {
            plateNumber: currentPlateNumber,
            axles: currentAxles,
            standardWeight: currentStandardWeight
        });
        
        res.json({
            success: true,
            message: 'Vehicle registered successfully'
        });
    });
});

app.get('/api/recent-movements', (req, res) => {
    if (!db) {
        return res.status(500).json({ error: 'Database not connected' });
    }

    const query = `
        SELECT * FROM movements 
        ORDER BY created_at DESC 
        LIMIT 10
    `;
    
    db.query(query, (err, results) => {
        if (err) {
            console.error('Database error:', err);
            return res.status(500).json({ error: 'Database error: ' + err.message });
        }
        
        res.json(results);
    });
});

app.post('/api/clear-vehicle', (req, res) => {
    currentPlateNumber = '';
    currentAxles = 0;
    currentStandardWeight = 0;
    
    io.emit('currentVehicleUpdate', {
        plateNumber: currentPlateNumber,
        axles: currentAxles,
        standardWeight: currentStandardWeight
    });
    
    res.json({ success: true, message: 'Current vehicle cleared' });
});

app.get('/api/reset-counters', (req, res) => {
    vehicleDetectionCounter = 0;
    vehicleCompletionCounter = 0;
    currentVehicleDetected = false;
    io.emit('countersUpdate', { 
        detectionCounter: vehicleDetectionCounter,
        completionCounter: vehicleCompletionCounter
    });
    res.json({ 
        message: 'All counters reset', 
        detectionCounter: vehicleDetectionCounter,
        completionCounter: vehicleCompletionCounter
    });
});

app.get('/api/status', (req, res) => {
    res.json({
        port: 'COM3',
        baudRate: 9600,
        parity: 'even',
        status: serialPort && serialPort.isOpen ? 'connected' : 'disconnected',
        isOpen: serialPort ? serialPort.isOpen : false,
        vehicleDetectionCounter: vehicleDetectionCounter,
        vehicleCompletionCounter: vehicleCompletionCounter,
        currentVehicleDetected: currentVehicleDetected,
        currentPlateNumber: currentPlateNumber,
        databaseConnected: !!db
    });
});

const PORT = 3000;
server.listen(PORT, () => {
    console.log(`🚀 Server running on http://localhost:${PORT}`);
    console.log(`📊 Open http://localhost:${PORT} to view the weight display`);
});

process.on('SIGINT', () => {
    console.log('Closing connections...');
    if (serialPort && serialPort.isOpen) {
        serialPort.close();
    }
    if (db) {
        db.end();
    }
    process.exit(0);
});