require('dotenv').config();

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const methodOverride = require('method-override')
const path = require('path');
const cookieParser = require('cookie-parser');
const session = require('express-session');
const flash = require('express-flash');
const moment = require('moment')
const {
    listSuspectedAttacks,
    reviewSuspectedAttack,
} = require('./services/suspected-attacks.service');

// Route
const clientRoutes = require('./routers/client/index.route');
const adminRoutes = require('./routers/admin/index.route');
const system = require('./config/system');


// Main
const app = express();
const server = http.createServer(app);
const io = new Server(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    }
});

app.use(methodOverride('_method'))
const port = process.env.PORT || 3000;

// app.use(bodyParser.urlencoded({ extended: false }));
app.use(express.json({ limit: '50mb' }));
app.use(express.urlencoded({ limit: '50mb', extended: true }));
app.use(express.static(path.join(__dirname, 'public')));
// set view engine PUG
app.set('views', path.join(__dirname, 'views'));
app.set('view engine', 'pug');
app.disable('view cache');

//Flash message
app.use(cookieParser('afasdhgwerw'));
app.use(session({ cookie: { maxAge: 60000 }}));
app.use(flash());

// App local variables
app.locals.moment = moment;
app.locals.prefixAdmin = system.prefixAdmin;
app.locals.assetVersion = process.env.NIDS_ASSET_VERSION || Date.now();

// TinyMCE
app.use('/tinymce', express.static(path.join(__dirname, 'node_modules', 'tinymce')));
// End TinyMCE

// ===============================================================
// Socket.IO - Real-time Dashboard
// ===============================================================
const dashboardState = {
    connected: 0,
    stats: {
        total: 0,
        benign: 0,
        malicious: 0,
        outlier: 0,
        alerts: 0
    },
    systemStatus: {
        kafka: false,
        model: false,
        mongodb: false,
        consumer: false
    },
    recentPredictions: []
};

function normalizePredictionLabel(rawLabel) {
    const label = String(rawLabel || '').toLowerCase();

    if (label === 'normal') return 'benign';
    if (label === 'attack') return 'malicious';
    return label;
}

function getPredictionLabel(prediction) {
    return normalizePredictionLabel(
        prediction.class_name || prediction.prediction || prediction.predicted_label
    );
}

// Update stats based on normalized label
function updateStatsFromPrediction(label) {
    dashboardState.stats.total++;
    if (label === 'benign') {
        dashboardState.stats.benign++;
    } else if (label === 'malicious') {
        dashboardState.stats.malicious++;
        dashboardState.stats.alerts++;
    } else if (label === 'outlier') {
        dashboardState.stats.outlier++;
    }

    return label;
}

// Store recent predictions with deduplication based on idempotency key or composite of features
function storeRecentPrediction(prediction, normalizedLabel) {
    const features = prediction.features && typeof prediction.features === 'object'
        ? prediction.features
        : {};

    const enrichedPrediction = {
        ...prediction,
        event_time: prediction.event_time || prediction.timestamp || null,
        src_ip: prediction.src_ip || prediction.source_ip || features.src_ip || null,
        source_ip: prediction.source_ip || prediction.src_ip || features.src_ip || null,
        src_port: prediction.src_port || prediction.source_port || features.src_port || null,
        dest_ip: prediction.dest_ip || prediction.destination_ip || features.dest_ip || null,
        destination_ip: prediction.destination_ip || prediction.dest_ip || features.dest_ip || null,
        dest_port: prediction.dest_port || prediction.destination_port || features.dest_port || null,
        protocol: prediction.protocol || features.proto || 'TCP'
    };
    const dedupeKey = String(
        enrichedPrediction.idempotency_key ||
        [
            enrichedPrediction.flow_id || '',
            enrichedPrediction.event_time || '',
            enrichedPrediction.predicted_label || enrichedPrediction.class_name || '',
            enrichedPrediction.attack_score ?? enrichedPrediction.confidence ?? '',
            enrichedPrediction.src_ip || '',
            enrichedPrediction.dest_ip || ''
        ].join('|')
    );

    const entry = {
        ...enrichedPrediction,
        normalized_label: normalizedLabel,
        _received_at: Date.now(),
        _dedupe_key: dedupeKey
    };

    const existingIndex = dashboardState.recentPredictions.findIndex(
        (item) => item._dedupe_key === dedupeKey
    );
    if (existingIndex !== -1) {
        dashboardState.recentPredictions.splice(existingIndex, 1);
        dashboardState.recentPredictions.unshift(entry);
        return { entry, isDuplicate: true };
    }

    dashboardState.recentPredictions.unshift(entry);
    if (dashboardState.recentPredictions.length > 200) {
        dashboardState.recentPredictions.pop();
    }

    return { entry, isDuplicate: false };
}

io.on('connection', (socket) => {
    dashboardState.connected++;
    console.log(`📊 Dashboard client connected (${dashboardState.connected} total)`);
    
    // Send current state to new client
    socket.emit('system-status', dashboardState.systemStatus);
    socket.emit('stats-update', { stats: dashboardState.stats });
    socket.emit('prediction-history', {
        predictions: dashboardState.recentPredictions.slice(0, 50)
    });
    
    socket.on('disconnect', () => {
        dashboardState.connected--;
        console.log(`📊 Dashboard client disconnected (${dashboardState.connected} total)`);
    });
});

// Export io for external use (e.g., from API routes)
app.set('io', io);
app.set('dashboardState', dashboardState);

// ==============================================================
// API Endpoints
// ==============================================================

// Receive predictions from AI Consumer
app.post('/api/prediction', (req, res) => {
    const prediction = req.body;
    const normalizedLabel = getPredictionLabel(prediction);
    const { entry: enriched, isDuplicate } = storeRecentPrediction(prediction, normalizedLabel);

    if (isDuplicate) {
        return res.json({ success: true, duplicate: true });
    }

    updateStatsFromPrediction(normalizedLabel);

    // Live predictions imply Kafka -> model -> consumer path is operational.
    dashboardState.systemStatus.kafka = true;
    dashboardState.systemStatus.model = true;
    dashboardState.systemStatus.consumer = true;
    dashboardState.systemStatus.mongodb = true;
    
    // Broadcast to all dashboard clients
    io.emit('prediction', {
        ...enriched,
        normalized_label: normalizedLabel
    });
    io.emit('system-status', dashboardState.systemStatus);
    
    res.json({ success: true });
});

// Batch predictions endpoint
app.post('/api/predictions/batch', (req, res) => {
    const { predictions } = req.body;
    
    if (Array.isArray(predictions)) {
        predictions.forEach(prediction => {
            const normalizedLabel = getPredictionLabel(prediction);
            const { entry: enriched, isDuplicate } = storeRecentPrediction(prediction, normalizedLabel);

            if (isDuplicate) {
                return;
            }

            updateStatsFromPrediction(normalizedLabel);

            dashboardState.systemStatus.kafka = true;
            dashboardState.systemStatus.model = true;
            dashboardState.systemStatus.consumer = true;
            dashboardState.systemStatus.mongodb = true;
            
            io.emit('prediction', {
                ...enriched,
                normalized_label: normalizedLabel
            });
        });

        io.emit('system-status', dashboardState.systemStatus);
    }
    
    res.json({ success: true, count: predictions?.length || 0 });
});

// Get current stats
app.get('/api/stats', (req, res) => {
    res.json(dashboardState.stats);
});

// Get/Update system status
app.get('/api/system-status', (req, res) => {
    res.json(dashboardState.systemStatus);
});

app.post('/api/system-status', (req, res) => {
    const { kafka, model, mongodb, consumer } = req.body;
    
    if (kafka !== undefined) dashboardState.systemStatus.kafka = kafka;
    if (model !== undefined) dashboardState.systemStatus.model = model;
    if (mongodb !== undefined) dashboardState.systemStatus.mongodb = mongodb;
    if (consumer !== undefined) dashboardState.systemStatus.consumer = consumer;
    
    io.emit('system-status', dashboardState.systemStatus);
    res.json({ success: true });
});

// Reset stats
app.post('/api/stats/reset', (req, res) => {
    dashboardState.stats = {
        total: 0,
        benign: 0,
        malicious: 0,
        outlier: 0,
        alerts: 0
    };
    dashboardState.recentPredictions = [];
    io.emit('stats-update', { stats: dashboardState.stats });
    io.emit('prediction-history', { predictions: [] });
    res.json({ success: true });
});

app.get('/api/suspected-attacks', async (req, res) => {
    try {
        const payload = await listSuspectedAttacks({
            status: req.query.status || 'pending',
            limit: req.query.limit || 40,
        });

        dashboardState.systemStatus.mongodb = true;
        return res.json(payload);
    } catch (error) {
        dashboardState.systemStatus.mongodb = false;
        console.error('Failed to load suspected attacks:', error);
        return res.status(503).json({
            success: false,
            message: 'Không tải được dữ liệu nghi ngờ từ MongoDB',
        });
    }
});

app.post('/api/suspected-attacks/:recordKey/review', async (req, res) => {
    try {
        const result = await reviewSuspectedAttack({
            recordKey: req.params.recordKey,
            decision: req.body?.decision,
            reviewer: req.body?.reviewer,
            notes: req.body?.notes,
        });

        dashboardState.systemStatus.mongodb = true;
        return res.json({
            success: true,
            ...result,
        });
    } catch (error) {
        dashboardState.systemStatus.mongodb = false;
        console.error('Failed to review suspected attack:', error);
        return res.status(400).json({
            success: false,
            message: error.message || 'Không cập nhật được trạng thái xác nhận',
        });
    }
});

// Attack Simulation - inject fake attack traffic
app.post('/api/attack-simulation', (req, res) => {
    const { source_ip, source_port, dest_ip, dest_port, protocol, entropy, attack_type } = req.body;
    
    const numPackets = Math.floor(Math.random() * 5) + 3;
    
    for (let i = 0; i < numPackets; i++) {
        const confidence = (0.75 + Math.random() * 0.25).toFixed(2);
        const prediction = {
            prediction: 'malicious',
            class_name: 'malicious',
            confidence: confidence,
            attack_score: Number(confidence),
            event_time: new Date().toISOString(),
            src_ip: source_ip || '10.0.0.1',
            src_port: source_port || '51515',
            dest_ip: dest_ip || '192.168.1.1',
            dest_port: dest_port || '445',
            protocol: protocol || 'TCP',
            attack_type: attack_type,
            entropy: entropy,
            simulated: true
        };
        
        const normalizedLabel = getPredictionLabel(prediction);
        const { isDuplicate } = storeRecentPrediction(prediction, normalizedLabel);
        if (isDuplicate) {
            continue;
        }

        updateStatsFromPrediction(normalizedLabel);
        
        io.emit('prediction', {
            ...prediction,
            normalized_label: normalizedLabel
        });
    }
    
    res.json({ success: true, packets_injected: numPackets });
});

// ==============================================================
// Routes
// ==============================================================
clientRoutes(app);
adminRoutes(app);

app.use((req, res) => {
    res.status(404).render('client/pages/errors/404', {
        title: 'Trang không tồn tại'
    });
});

server.listen(port, () => {
    console.log(`🚀 NIDS Dashboard: http://localhost:${port}`);
    console.log(`📊 Admin Panel: http://localhost:${port}${system.prefixAdmin}/dashboard`);
    console.log(`🔌 Socket.IO ready for real-time updates`);
});
