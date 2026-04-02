const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const methodOverride = require('method-override')
const path = require('path');
const cookieParser = require('cookie-parser');
const session = require('express-session');
const flash = require('express-flash');
const moment = require('moment')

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

//Flash message
app.use(cookieParser('afasdhgwerw'));
app.use(session({ cookie: { maxAge: 60000 }}));
app.use(flash());

// App local variables
app.locals.moment = moment;
app.locals.prefixAdmin = system.prefixAdmin;

// TinyMCE
app.use('/tinymce', express.static(path.join(__dirname, 'node_modules', 'tinymce')));
// End TinyMCE

// ============================================================
// Socket.IO - Real-time Dashboard
// ============================================================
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
    recentPredictions: [],
    recentIncidents: []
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

function storeRecentPrediction(prediction, normalizedLabel) {
    const features = prediction.features && typeof prediction.features === 'object'
        ? prediction.features
        : {};

    const enrichedPrediction = {
        ...prediction,
        event_time: prediction.event_time || prediction.timestamp || null,
        src_ip: prediction.src_ip_origin || prediction.src_ip || prediction.source_ip || features.src_ip_origin || features.src_ip || null,
        source_ip: prediction.src_ip_origin || prediction.source_ip || prediction.src_ip || features.src_ip_origin || features.src_ip || null,
        dest_ip: prediction.dest_ip_origin || prediction.dest_ip || prediction.destination_ip || features.dest_ip_origin || features.dest_ip || null,
        destination_ip: prediction.dest_ip_origin || prediction.destination_ip || prediction.dest_ip || features.dest_ip_origin || features.dest_ip || null,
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

function storeRecentIncident(incident) {
    const incidentId = String(
        incident.incident_id ||
        incident.idempotency_key ||
        [
            incident.flow_id || '',
            incident.asset_id || '',
            incident.event_time || '',
            incident.status || ''
        ].join('|')
    );

    const entry = {
        ...incident,
        incident_id: incidentId,
        _received_at: Date.now()
    };

    const existingIndex = dashboardState.recentIncidents.findIndex(
        (item) => item.incident_id === incidentId
    );
    if (existingIndex !== -1) {
        dashboardState.recentIncidents.splice(existingIndex, 1);
        dashboardState.recentIncidents.unshift(entry);
        return { entry, isDuplicate: true };
    }

    dashboardState.recentIncidents.unshift(entry);
    if (dashboardState.recentIncidents.length > 100) {
        dashboardState.recentIncidents.pop();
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
    socket.emit('incident-history', {
        incidents: dashboardState.recentIncidents.slice(0, 50)
    });
    
    socket.on('disconnect', () => {
        dashboardState.connected--;
        console.log(`📊 Dashboard client disconnected (${dashboardState.connected} total)`);
    });
});

// Export io for external use (e.g., from API routes)
app.set('io', io);
app.set('dashboardState', dashboardState);

// ============================================================
// API Endpoints
// ============================================================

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

app.post('/api/incidents', (req, res) => {
    const incident = req.body;
    const { entry, isDuplicate } = storeRecentIncident(incident);

    if (!isDuplicate) {
        io.emit('incident', entry);
    }

    res.json({ success: true, duplicate: isDuplicate });
});

app.get('/api/incidents', (req, res) => {
    res.json({
        incidents: dashboardState.recentIncidents.slice(0, 50)
    });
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
    dashboardState.recentIncidents = [];
    io.emit('stats-update', { stats: dashboardState.stats });
    io.emit('prediction-history', { predictions: [] });
    io.emit('incident-history', { incidents: [] });
    res.json({ success: true });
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
            src_ip: source_ip || '10.0.0.1',
            dest_ip: dest_ip || '192.168.1.1',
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

// ============================================================
// Routes
// ============================================================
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
