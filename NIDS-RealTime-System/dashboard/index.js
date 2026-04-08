const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const methodOverride = require('method-override')
const path = require('path');
const cookieParser = require('cookie-parser');
const session = require('express-session');
const flash = require('express-flash');
const moment = require('moment')
const mongoose = require('mongoose');

// Route
const clientRoutes = require('./routers/client/index.route');
const adminRoutes = require('./routers/admin/index.route');
const system = require('./config/system');

const MONGO_URI = process.env.NIDS_MONGODB_URI || 'mongodb://admin:password@mongodb:27017/nids?authSource=admin';
const INCIDENTS_COLLECTION = 'security_incidents';
const PREDICTIONS_COLLECTION = 'predictions';
const ATTACKS_COLLECTION = 'detected_attacks';
const MANUAL_ACTIONS_COLLECTION = 'manual_actions';
const PROTECTED_ASSETS_COLLECTION = 'protected_assets';

let mongoReady = false;

async function initMongo() {
    try {
        await mongoose.connect(MONGO_URI, {
            dbName: process.env.NIDS_MONGODB_DATABASE || 'nids'
        });
        mongoReady = true;
        console.log(`MongoDB connected for dashboard actions: ${MONGO_URI}`);
    } catch (error) {
        mongoReady = false;
        console.error('MongoDB connection failed for dashboard actions:', error.message);
    }
}

function getCollection(name) {
    if (!mongoReady || !mongoose.connection?.db) {
        return null;
    }
    return mongoose.connection.db.collection(name);
}

async function loadIncidentsFromDb(limit = 50, status = null) {
    const collection = getCollection(INCIDENTS_COLLECTION);
    if (!collection) {
        return dashboardState.recentIncidents.slice(0, limit);
    }

    const query = {};
    if (status) {
        query.status = status;
    }

    return collection
        .find(query, { projection: { _id: 0 } })
        .sort({ created_at: -1, event_time: -1 })
        .limit(limit)
        .toArray();
}

async function loadPredictionsFromDb(limit = 50) {
    const collection = getCollection(PREDICTIONS_COLLECTION);
    if (!collection) {
        return dashboardState.recentPredictions.slice(0, limit);
    }

    return collection
        .find({}, { projection: { _id: 0 } })
        .sort({ processed_at: -1, event_time: -1 })
        .limit(limit)
        .toArray();
}

async function loadProtectedAssetsFromDb(limit = 100) {
    const collection = getCollection(PROTECTED_ASSETS_COLLECTION);
    if (!collection) {
        return [];
    }

    return collection
        .find({}, { projection: { _id: 0 } })
        .sort({ priority: -1, updated_at: -1, asset_id: 1 })
        .limit(limit)
        .toArray();
}

function normalizeProtectedAssetPayload(payload, existingAsset = null) {
    const assetId = String(payload.asset_id || existingAsset?.asset_id || '').trim();
    const name = String(payload.name || existingAsset?.name || '').trim();
    const scopeType = String(payload.scope_type || existingAsset?.scope_type || 'host').trim().toLowerCase();
    const cidr = String(payload.cidr || existingAsset?.cidr || '').trim();
    const serviceType = String(payload.service_type || existingAsset?.service_type || 'web').trim();
    const displayUrl = String(payload.display_url || existingAsset?.display_url || '').trim();
    const enabled = payload.enabled !== undefined
        ? Boolean(payload.enabled)
        : Boolean(existingAsset?.enabled ?? true);
    const priority = Number.isFinite(Number(payload.priority))
        ? Number(payload.priority)
        : Number(existingAsset?.priority ?? 100);

    if (!assetId) {
        throw new Error('asset_id is required');
    }
    if (!name) {
        throw new Error('name is required');
    }
    if (!cidr) {
        throw new Error('cidr is required');
    }
    if (!['host', 'subnet'].includes(scopeType)) {
        throw new Error('scope_type must be host or subnet');
    }

    return {
        asset_id: assetId,
        name,
        scope_type: scopeType,
        cidr,
        service_type: serviceType,
        display_url: displayUrl || null,
        enabled,
        priority
    };
}

async function upsertProtectedAsset(payload, options = {}) {
    const allowCreate = options.allowCreate !== undefined ? Boolean(options.allowCreate) : true;
    const collection = getCollection(PROTECTED_ASSETS_COLLECTION);
    if (!collection) {
        throw new Error('MongoDB is not connected');
    }

    const existing = await collection.findOne({ asset_id: String(payload.asset_id || '').trim() });
    if (!existing && !allowCreate) {
        throw new Error('Protected asset not found');
    }

    const normalized = normalizeProtectedAssetPayload(payload, existing);
    const nowIso = new Date().toISOString();
    const document = {
        ...normalized,
        created_at: existing?.created_at || nowIso,
        updated_at: nowIso
    };

    await collection.updateOne(
        { asset_id: normalized.asset_id },
        { $set: document },
        { upsert: allowCreate }
    );

    return collection.findOne({ asset_id: normalized.asset_id }, { projection: { _id: 0 } });
}

function rebuildStatsFromPredictions(predictions) {
    const stats = {
        total: 0,
        benign: 0,
        malicious: 0,
        outlier: 0,
        alerts: 0
    };

    predictions.forEach((prediction) => {
        const label = getPredictionLabel(prediction);
        stats.total += 1;
        if (label === 'benign') {
            stats.benign += 1;
        } else if (label === 'malicious') {
            stats.malicious += 1;
            stats.alerts += 1;
        } else if (label === 'outlier') {
            stats.outlier += 1;
        }
    });

    return stats;
}

async function hydrateDashboardStateFromDb() {
    if (!mongoReady) {
        return;
    }

    const predictions = await loadPredictionsFromDb(50);
    dashboardState.recentPredictions = [];
    predictions
        .slice()
        .reverse()
        .forEach((prediction) => {
            const normalizedLabel = getPredictionLabel(prediction);
            storeRecentPrediction(prediction, normalizedLabel);
        });
    dashboardState.stats = rebuildStatsFromPredictions(dashboardState.recentPredictions);

    dashboardState.recentIncidents = await loadIncidentsFromDb(50);
    dashboardState.systemStatus.mongodb = true;
    if (dashboardState.recentPredictions.length > 0 || dashboardState.recentIncidents.length > 0) {
        dashboardState.systemStatus.kafka = true;
        dashboardState.systemStatus.model = true;
        dashboardState.systemStatus.consumer = true;
    }
}

function broadcastDashboardState() {
    io.emit('system-status', dashboardState.systemStatus);
    io.emit('stats-update', { stats: dashboardState.stats });
    io.emit('prediction-history', {
        predictions: dashboardState.recentPredictions.slice(0, 50)
    });
    io.emit('incident-history', {
        incidents: dashboardState.recentIncidents.slice(0, 50)
    });
}

function mapIncidentAction(actionType) {
    switch (String(actionType || '').toLowerCase()) {
        case 'ignore':
            return { status: 'ignored', responseAction: 'ignore' };
        case 'mark_benign':
            return { status: 'reviewed', responseAction: 'mark_benign' };
        case 'block_source':
            return { status: 'blocked', responseAction: 'block_source' };
        case 'rate_limit':
            return { status: 'reviewed', responseAction: 'rate_limit' };
        default:
            return { status: 'reviewed', responseAction: 'reviewed' };
    }
}

async function applyIncidentAction({ incidentId, actionType, reviewer, notes }) {
    const incidents = getCollection(INCIDENTS_COLLECTION);
    if (!incidents) {
        throw new Error('MongoDB is not connected');
    }

    const incident = await incidents.findOne({ incident_id: incidentId }, { projection: { _id: 0 } });
    if (!incident) {
        throw new Error('Incident not found');
    }

    const nowIso = new Date().toISOString();
    const mapping = mapIncidentAction(actionType);
    const manualAction = {
        action_id: `${incidentId}:${mapping.responseAction}:${Date.now()}`,
        incident_id: incidentId,
        flow_id: incident.flow_id || null,
        action_type: mapping.responseAction,
        reviewer: reviewer || 'admin',
        notes: notes || null,
        created_at: nowIso,
        source_ip: incident.source_ip || incident.src_ip_origin || null,
        target_ip: incident.target_ip || incident.dest_ip_origin || null,
        asset_id: incident.asset_id || null
    };

    const incidentUpdate = {
        status: mapping.status,
        reviewed_at: nowIso,
        reviewed_by: manualAction.reviewer,
        last_action_type: mapping.responseAction,
        last_action_notes: manualAction.notes
    };

    await incidents.updateOne(
        { incident_id: incidentId },
        {
            $set: incidentUpdate,
            $push: { action_history: manualAction }
        }
    );

    const manualActions = getCollection(MANUAL_ACTIONS_COLLECTION);
    if (manualActions) {
        await manualActions.insertOne(manualAction);
    }

    if (mapping.responseAction === 'mark_benign') {
        const labelPayload = {
            label: 0,
            label_source: 'human_in_the_loop',
            label_status: 'confirmed_human',
            label_confidence: 1.0,
            reviewed_by: manualAction.reviewer,
            reviewed_at: nowIso,
            review_notes: manualAction.notes || 'Marked benign from incidents page',
            predicted_label: 'benign',
            is_attack: false,
            severity: 'normal'
        };

        const selector = incident.flow_id
            ? { flow_id: incident.flow_id }
            : { idempotency_key: incident.idempotency_key };

        const predictions = getCollection(PREDICTIONS_COLLECTION);
        const attacks = getCollection(ATTACKS_COLLECTION);
        if (predictions) {
            await predictions.updateMany(selector, { $set: labelPayload });
        }
        if (attacks) {
            await attacks.updateMany(selector, { $set: labelPayload });
        }
    }

    return {
        ...(await incidents.findOne({ incident_id: incidentId }, { projection: { _id: 0 } })),
        manual_action: manualAction
    };
}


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

app.get('/api/incidents', async (req, res) => {
    try {
        const limit = Math.max(1, Math.min(parseInt(req.query.limit || '50', 10), 200));
        const status = req.query.status ? String(req.query.status) : null;
        const incidents = await loadIncidentsFromDb(limit, status);
        res.json({ incidents });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/incidents/:incidentId/actions', async (req, res) => {
    try {
        const incidentId = String(req.params.incidentId || '');
        const actionType = String(req.body.action_type || '');
        if (!incidentId || !actionType) {
            return res.status(400).json({ success: false, error: 'incidentId and action_type are required' });
        }

        const updatedIncident = await applyIncidentAction({
            incidentId,
            actionType,
            reviewer: req.body.reviewer,
            notes: req.body.notes
        });

        const { entry } = storeRecentIncident(updatedIncident);
        io.emit('incident', entry);
        res.json({ success: true, incident: updatedIncident });
    } catch (error) {
        const statusCode = error.message === 'Incident not found' ? 404 : 500;
        res.status(statusCode).json({ success: false, error: error.message });
    }
});

app.get('/api/protected-assets', async (req, res) => {
    try {
        const limit = Math.max(1, Math.min(parseInt(req.query.limit || '100', 10), 500));
        const assets = await loadProtectedAssetsFromDb(limit);
        res.json({ assets });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/protected-assets', async (req, res) => {
    try {
        const asset = await upsertProtectedAsset(req.body, { allowCreate: true });
        res.status(201).json({ success: true, asset });
    } catch (error) {
        const statusCode = error.message === 'MongoDB is not connected' ? 503 : 400;
        res.status(statusCode).json({ success: false, error: error.message });
    }
});

app.patch('/api/protected-assets/:assetId', async (req, res) => {
    try {
        const payload = {
            ...req.body,
            asset_id: req.params.assetId
        };
        const asset = await upsertProtectedAsset(payload, { allowCreate: false });
        res.json({ success: true, asset });
    } catch (error) {
        const statusCode = error.message === 'Protected asset not found' ? 404 : 400;
        res.status(statusCode).json({ success: false, error: error.message });
    }
});

app.post('/api/protected-assets/:assetId/toggle', async (req, res) => {
    try {
        const collection = getCollection(PROTECTED_ASSETS_COLLECTION);
        if (!collection) {
            throw new Error('MongoDB is not connected');
        }

        const assetId = String(req.params.assetId || '').trim();
        const existing = await collection.findOne({ asset_id: assetId });
        if (!existing) {
            return res.status(404).json({ success: false, error: 'Protected asset not found' });
        }

        const nextEnabled = req.body.enabled !== undefined ? Boolean(req.body.enabled) : !Boolean(existing.enabled);
        await collection.updateOne(
            { asset_id: assetId },
            {
                $set: {
                    enabled: nextEnabled,
                    updated_at: new Date().toISOString()
                }
            }
        );

        const asset = await collection.findOne({ asset_id: assetId }, { projection: { _id: 0 } });
        res.json({ success: true, asset });
    } catch (error) {
        const statusCode = error.message === 'MongoDB is not connected' ? 503 : 400;
        res.status(statusCode).json({ success: false, error: error.message });
    }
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

initMongo()
    .then(async () => {
        dashboardState.systemStatus.mongodb = mongoReady;
        if (mongoReady) {
            await hydrateDashboardStateFromDb();
            broadcastDashboardState();
        }
    })
    .catch(() => {
        dashboardState.systemStatus.mongodb = false;
    });

server.listen(port, () => {
    console.log(`🚀 NIDS Dashboard: http://localhost:${port}`);
    console.log(`📊 Admin Panel: http://localhost:${port}${system.prefixAdmin}/dashboard`);
    console.log(`🔌 Socket.IO ready for real-time updates`);
});
