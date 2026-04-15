/**
 * NIDS Dashboard Real-time JavaScript
 * Dark Mode - Figma Design Implementation
 * Handles Socket.IO connections, Chart.js charts, and real-time updates
 */

// ============================================================
// Configuration
// ============================================================
const CONFIG = {
    socketUrl: window.location.origin,
    maxDataPoints: 60,
    maxLogs: 50,
    maxVisibleLogs: 20,
    maxIncidents: 50,
    maxVisibleIncidents: 10,
    updateInterval: 1000,
    thresholds: {
        medium: 0.75,
        high: 0.9,
        critical: 0.95,
        bytesIn: 100000,
        packets: 1000,
        entropyLow: 2.0
    },
    suspiciousPorts: [22, 23, 445, 3389],
    protocolMap: {
        1: 'ICMP',
        6: 'TCP',
        17: 'UDP'
    },
    serviceMap: {
        20: 'FTP-Data',
        21: 'FTP',
        22: 'SSH',
        23: 'Telnet',
        25: 'SMTP',
        53: 'DNS',
        80: 'HTTP',
        110: 'POP3',
        123: 'NTP',
        143: 'IMAP',
        161: 'SNMP',
        389: 'LDAP',
        443: 'HTTPS',
        445: 'SMB',
        465: 'SMTPS',
        587: 'Submission',
        993: 'IMAPS',
        995: 'POP3S',
        1433: 'MSSQL',
        1521: 'Oracle',
        3306: 'MySQL',
        3389: 'RDP',
        5432: 'PostgreSQL',
        6379: 'Redis',
        8080: 'HTTP-Alt',
        8443: 'HTTPS-Alt'
    },
    chartColors: {
        benign: 'rgba(63, 185, 80, 1)',
        benignBg: 'rgba(63, 185, 80, 0.15)',
        malicious: 'rgba(248, 81, 73, 1)',
        maliciousBg: 'rgba(248, 81, 73, 0.15)',
        outlier: 'rgba(210, 153, 34, 1)',
        outlierBg: 'rgba(210, 153, 34, 0.15)',
        total: 'rgba(88, 166, 255, 1)',
        totalBg: 'rgba(88, 166, 255, 0.15)',
        grid: 'rgba(48, 54, 61, 0.8)',
        text: '#8b949e'
    }
};

const SUSPICIOUS_PORTS = new Set(CONFIG.suspiciousPorts);

// ============================================================
// State Management
// ============================================================
const state = {
    connected: false,
    startTime: Date.now(),
    stats: {
        total: 0,
        benign: 0,
        malicious: 0,
        outlier: 0,
        alerts: 0,
        correct: 0,
        wrong: 0,
        totalConfidence: 0
    },
    logs: [],
    incidents: [],
    messageRate: 0,
    lastMessageTime: Date.now(),
    latency: 0
};

// ============================================================
// DOM Elements
// ============================================================
const elements = {
    connectionStatus: document.getElementById('connection-status'),
    lastUpdate: document.getElementById('last-update'),
    totalTraffic: document.getElementById('total-traffic'),
    trafficRate: document.getElementById('traffic-rate'),
    benignCount: document.getElementById('benign-count'),
    benignPercent: document.getElementById('benign-percent'),
    maliciousCount: document.getElementById('malicious-count'),
    alertCount: document.getElementById('alert-count'),
    outlierCount: document.getElementById('outlier-count'),
    outlierPercent: document.getElementById('outlier-percent'),
    systemLatency: document.getElementById('system-latency'),
    alertsTable: document.getElementById('alerts-table'),
    incidentsTable: document.getElementById('incidents-table'),
    openIncidentsBadge: document.getElementById('open-incidents-badge'),
    newAlertsBadge: document.getElementById('new-alerts-badge'),
    kafkaStatus: document.getElementById('kafka-status'),
    modelStatus: document.getElementById('model-status'),
    mongodbStatus: document.getElementById('mongodb-status'),
    consumerStatus: document.getElementById('consumer-status'),
    accuracyRate: document.getElementById('accuracy-rate'),
    throughputRate: document.getElementById('throughput-rate'),
    sessionDuration: document.getElementById('session-duration'),
    avgConfidence: document.getElementById('avg-confidence'),
    totalPredictions: document.getElementById('total-predictions')
};

// ============================================================
// Charts (Dark Theme)
// ============================================================
let trafficChart = null;
let classificationChart = null;

function initCharts() {
    if (typeof Chart === 'undefined') {
        console.warn('Chart.js is not loaded; dashboard will run without charts.');
        return;
    }

    // Set Chart.js defaults for dark theme
    Chart.defaults.color = CONFIG.chartColors.text;
    Chart.defaults.borderColor = CONFIG.chartColors.grid;

    // Traffic Line Chart
    const trafficCtx = document.getElementById('traffic-chart').getContext('2d');
    trafficChart = new Chart(trafficCtx, {
        type: 'line',
        data: {
            labels: [],
            datasets: [
                {
                    label: 'Total',
                    data: [],
                    borderColor: CONFIG.chartColors.total,
                    backgroundColor: CONFIG.chartColors.totalBg,
                    fill: false,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0,
                    pointHoverRadius: 4
                },
                {
                    label: 'Benign',
                    data: [],
                    borderColor: CONFIG.chartColors.benign,
                    backgroundColor: CONFIG.chartColors.benignBg,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0,
                    pointHoverRadius: 4
                },
                {
                    label: 'Malicious',
                    data: [],
                    borderColor: CONFIG.chartColors.malicious,
                    backgroundColor: CONFIG.chartColors.maliciousBg,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0,
                    pointHoverRadius: 4
                },
                {
                    label: 'Outlier',
                    data: [],
                    borderColor: CONFIG.chartColors.outlier,
                    backgroundColor: CONFIG.chartColors.outlierBg,
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0,
                    pointHoverRadius: 4
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            interaction: {
                intersect: false,
                mode: 'index'
            },
            plugins: {
                legend: {
                    position: 'top',
                    labels: {
                        color: CONFIG.chartColors.text,
                        usePointStyle: true,
                        padding: 20
                    }
                },
                tooltip: {
                    backgroundColor: '#161b22',
                    borderColor: '#30363d',
                    borderWidth: 1,
                    titleColor: '#e6edf3',
                    bodyColor: '#8b949e',
                    cornerRadius: 8,
                    padding: 12
                }
            },
            scales: {
                x: {
                    grid: {
                        color: CONFIG.chartColors.grid,
                        drawBorder: false
                    },
                    ticks: { color: CONFIG.chartColors.text }
                },
                y: {
                    beginAtZero: true,
                    grid: {
                        color: CONFIG.chartColors.grid,
                        drawBorder: false
                    },
                    ticks: { color: CONFIG.chartColors.text },
                    title: {
                        display: true,
                        text: 'Messages',
                        color: CONFIG.chartColors.text
                    }
                }
            }
        }
    });

    // Classification Pie Chart
    const classCtx = document.getElementById('classification-chart').getContext('2d');
    classificationChart = new Chart(classCtx, {
        type: 'doughnut',
        data: {
            labels: ['Benign', 'Malicious', 'Outlier'],
            datasets: [{
                data: [0, 0, 0],
                backgroundColor: [
                    CONFIG.chartColors.benign,
                    CONFIG.chartColors.malicious,
                    CONFIG.chartColors.outlier
                ],
                borderWidth: 0,
                hoverOffset: 8
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            cutout: '65%',
            plugins: {
                legend: {
                    position: 'bottom',
                    labels: {
                        color: CONFIG.chartColors.text,
                        usePointStyle: true,
                        padding: 16
                    }
                },
                tooltip: {
                    backgroundColor: '#161b22',
                    borderColor: '#30363d',
                    borderWidth: 1,
                    titleColor: '#e6edf3',
                    bodyColor: '#8b949e',
                    cornerRadius: 8,
                    padding: 12
                }
            }
        }
    });
}

// ============================================================
// Socket.IO Connection
// ============================================================
let socket = null;

function initSocket() {
    if (typeof io !== 'function') {
        console.error('Socket.IO client is not loaded; real-time updates are disabled.');
        updateConnectionStatus(false);
        return;
    }

    socket = io(CONFIG.socketUrl, {
        transports: ['websocket', 'polling'],
        reconnectionAttempts: 5,
        reconnectionDelay: 1000
    });

    socket.on('connect', () => {
        console.log('Connected to server');
        state.connected = true;
        updateConnectionStatus(true);
        updateSystemStatus('consumer', true);
    });

    socket.on('disconnect', () => {
        console.log('Disconnected from server');
        state.connected = false;
        updateConnectionStatus(false);
        updateSystemStatus('consumer', false);
    });

    socket.on('connect_error', (err) => {
        console.error('Connection error:', err);
        updateConnectionStatus(false);
    });

    socket.on('prediction', (data) => {
        handlePrediction(data);
    });

    socket.on('prediction-history', (data) => {
        renderPredictionHistory(data?.predictions || []);
    });

    socket.on('incident', (data) => {
        handleIncident(data);
    });

    socket.on('incident-history', (data) => {
        renderIncidentHistory(data?.incidents || []);
    });

    socket.on('system-status', (data) => {
        if (data.kafka !== undefined) updateSystemStatus('kafka', data.kafka);
        if (data.model !== undefined) updateSystemStatus('model', data.model);
        if (data.mongodb !== undefined) updateSystemStatus('mongodb', data.mongodb);
        if (data.consumer !== undefined) updateSystemStatus('consumer', data.consumer);
    });

    socket.on('stats-update', (data) => {
        if (data.stats) {
            Object.assign(state.stats, data.stats);
            updateStatsDisplay();

            if (Number(state.stats.total || 0) === 0) {
                state.logs = [];
                updateLogsTable();
            }
        }
    });
}

function ensureLogsFeedLayout() {
    const currentContainer = elements.alertsTable;
    if (!currentContainer) return;

    if (currentContainer.tagName.toLowerCase() === 'tbody') {
        const table = currentContainer.closest('table');
        const cardBody = table?.closest('.card-body');
        if (cardBody) {
            const feed = document.createElement('div');
            feed.id = 'alerts-table';
            feed.className = 'logs-feed';
            cardBody.innerHTML = '';
            cardBody.appendChild(feed);
            elements.alertsTable = feed;
        }
    }

    if (elements.alertsTable) {
        elements.alertsTable.classList.add('logs-feed');
    }
}

// ============================================================
// Event Handlers
// ============================================================
function normalizePredictionLabel(data) {
    const nestedPredictionLabel = typeof data?.prediction === 'object'
        ? (data?.prediction?.predicted_label || data?.prediction?.class_name)
        : undefined;

    const raw = String(
        data?.normalized_label || nestedPredictionLabel || data?.prediction || data?.class_name || data?.predicted_label || 'unknown'
    ).toLowerCase();

    if (raw === 'normal') return 'benign';
    if (raw === 'attack') return 'malicious';
    return raw;
}

function toProbability(rawValue) {
    const num = Number(rawValue);
    if (!Number.isFinite(num)) return null;
    if (num <= 1) return Math.max(0, num);
    return Math.max(0, Math.min(num / 100, 1));
}

function extractConfidenceScore(data) {
    const candidates = [
        data?.confidence,
        data?.attack_score,
        data?.score,
        data?.prediction?.confidence,
        data?.prediction?.attack_score,
        data?.prediction?.score
    ];

    for (const candidate of candidates) {
        const score = toProbability(candidate);
        if (score !== null) return score;
    }

    return null;
}

function safeNumber(rawValue, fallback = 0) {
    const num = Number(rawValue);
    return Number.isFinite(num) ? num : fallback;
}

function safeInt(rawValue, fallback = null) {
    const num = Number(rawValue);
    if (!Number.isFinite(num)) return fallback;
    return Math.trunc(num);
}

function getFeatures(data) {
    return data?.features && typeof data.features === 'object' ? data.features : {};
}

function getOperatorView(data) {
    return data?.operator_view && typeof data.operator_view === 'object'
        ? data.operator_view
        : {};
}

function escapeHtml(rawValue) {
    return String(rawValue ?? '')
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&#39;');
}

function buildStableAlias(rawValue, prefix) {
    if (rawValue === undefined || rawValue === null || String(rawValue).trim() === '') {
        return `${prefix}-UNK`;
    }

    const text = String(rawValue).trim();
    let hash = 0;
    for (let i = 0; i < text.length; i++) {
        hash = ((hash << 5) - hash + text.charCodeAt(i)) | 0;
    }

    const numeric = Math.abs(hash) % 1000;
    return `${prefix}-${String(numeric).padStart(3, '0')}`;
}

function formatLogTime(data, operatorView) {
    const rawTime = data?.event_time || data?.timestamp || data?._received_at;
    if (rawTime !== undefined && rawTime !== null) {
        const parsed = new Date(rawTime);
        if (!Number.isNaN(parsed.getTime())) {
            return parsed.toLocaleTimeString('vi-VN', {
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit'
            });
        }
    }

    return operatorView.time || new Date().toLocaleTimeString('vi-VN');
}

function buildClassification(data, operatorView) {
    if (typeof operatorView.class === 'string' && operatorView.class.trim()) {
        return operatorView.class.trim();
    }

    const normalized = normalizePredictionLabel(data);
    if (normalized === 'malicious') return 'Attack';
    if (normalized === 'outlier') return 'Outlier';
    return 'Normal';
}

function mapProtocolName(rawValue) {
    if (typeof rawValue === 'string' && rawValue.trim()) {
        const normalized = rawValue.trim().toUpperCase();
        if (normalized === 'TCP' || normalized === 'UDP' || normalized === 'ICMP') {
            return normalized;
        }
    }

    const numeric = safeInt(rawValue);
    return CONFIG.protocolMap[numeric] || 'Unknown';
}

function mapServiceName(destPort, protocolValue) {
    const port = safeInt(destPort);
    if (port === null) return 'Unknown Service';

    const mapped = CONFIG.serviceMap[port];
    if (mapped) return mapped;

    const protocolName = mapProtocolName(protocolValue);
    return protocolName !== 'Unknown' ? `${protocolName}/${port}` : `Port ${port}`;
}

function inferFallbackLevel(classification, score) {
    const confidence = score ?? 0;

    if (confidence >= CONFIG.thresholds.critical) return 'Critical';
    if (confidence >= CONFIG.thresholds.high) return 'High';
    if (confidence >= CONFIG.thresholds.medium) return 'Medium';
    if (classification === 'Attack') return 'Medium';
    return 'Low';
}

function inferFallbackReasons(features, score) {
    const reasons = [];
    const destPort = safeInt(features.dest_port);
    const bytesIn = safeNumber(features.bytes_in);
    const numPktsIn = safeNumber(features.num_pkts_in);
    const numPktsOut = safeNumber(features.num_pkts_out);
    const entropy = safeNumber(features.entropy);
    const duration = safeNumber(features.duration);
    const totalPackets = numPktsIn + numPktsOut;

    if (SUSPICIOUS_PORTS.has(destPort)) reasons.push('suspicious_port');
    if (totalPackets >= CONFIG.thresholds.packets) reasons.push('high_packet_rate');
    if (bytesIn >= CONFIG.thresholds.bytesIn) reasons.push('large_inbound_transfer');
    if (entropy > 0 && entropy <= CONFIG.thresholds.entropyLow) reasons.push('low_entropy_payload');
    if (duration > 0 && duration <= 0.1 && totalPackets >= 100) reasons.push('short_burst_duration');
    if ((score ?? 0) >= CONFIG.thresholds.high) reasons.push('elevated_attack_score');
    else if ((score ?? 0) >= CONFIG.thresholds.medium) reasons.push('moderate_attack_score');

    return reasons;
}

function inferFallbackBehavior(classification, serviceName, reasonCodes) {
    const reasonSet = new Set(reasonCodes);
    const namedService = serviceName !== 'Unknown Service' ? serviceName : 'destination service';

    if (reasonSet.has('high_packet_rate') && reasonSet.has('suspicious_port')) {
        return `Burst toward ${namedService}`;
    }
    if (reasonSet.has('short_burst_duration') || reasonSet.has('high_packet_rate')) {
        return 'Packet burst';
    }
    if (reasonSet.has('large_inbound_transfer') && reasonSet.has('low_entropy_payload')) {
        return 'Low-entropy bulk transfer';
    }
    if (reasonSet.has('large_inbound_transfer')) {
        return 'Large inbound transfer';
    }
    if (reasonSet.has('suspicious_port')) {
        return `Sensitive ${namedService} access`;
    }
    if (classification === 'Outlier') {
        return 'Abnormal traffic pattern';
    }
    if (classification === 'Attack') {
        return 'Suspicious traffic';
    }
    return 'Baseline traffic';
}

function inferFallbackAction(level, classification, serviceName, reasonCodes) {
    const namedService = serviceName !== 'Unknown Service' ? serviceName : 'destination service';

    if (level === 'Critical') {
        return `Inspect ${namedService} immediately; isolate host and block source if repeated`;
    }
    if (level === 'High') {
        return `Check ${namedService} logs and consider temporary rate-limit or block`;
    }
    if (level === 'Medium') {
        if (classification === 'Outlier') {
            return `Review ${namedService} and monitor the source for recurrence`;
        }
        return `Inspect ${namedService} access and monitor the source closely`;
    }
    if (classification === 'Normal' && reasonCodes.includes('within_normal_profile')) {
        return 'Continue monitoring';
    }
    return 'Monitor this flow and collect more context';
}

function parseScorePercent(scoreText, fallbackPercent) {
    const numeric = Number.parseFloat(String(scoreText || '').replace('%', ''));
    if (Number.isFinite(numeric)) {
        return Math.max(0, Math.min(100, numeric));
    }
    return Math.max(0, Math.min(100, fallbackPercent));
}

function formatReasonCodeLabel(reasonCode) {
    const normalized = String(reasonCode || '').trim();
    if (!normalized) return 'Unknown';

    return normalized
        .split('_')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function renderReasonChips(reasonCodes) {
    if (!Array.isArray(reasonCodes) || reasonCodes.length === 0) {
        return '<span class="reason-chip">No context</span>';
    }

    return reasonCodes
        .map((reasonCode) => `<span class="reason-chip">${escapeHtml(formatReasonCodeLabel(reasonCode))}</span>`)
        .join('');
}

function buildOperatorLog(data) {
    const operatorView = getOperatorView(data);
    const features = getFeatures(data);
    const scoreValue = extractConfidenceScore(data);
    const classification = buildClassification(data, operatorView);
    const level = operatorView.level || inferFallbackLevel(classification, scoreValue);
    const destPort = data?.dest_port ?? features.dest_port;
    const protocolValue = data?.protocol ?? features.proto;
    const service = operatorView.service || mapServiceName(destPort, protocolValue);
    const reasonCodes = Array.isArray(operatorView.reason_codes) && operatorView.reason_codes.length > 0
        ? operatorView.reason_codes
        : inferFallbackReasons(features, scoreValue);
    const reason = operatorView.reason || (
        reasonCodes.length > 0
            ? reasonCodes.join(' + ')
            : (classification === 'Normal' ? 'within_normal_profile' : 'model_flagged_traffic')
    );
    const scoreText = operatorView.score || `${Math.round((scoreValue ?? 0) * 100)}%`;
    const scorePercent = parseScorePercent(scoreText, Math.round((scoreValue ?? 0) * 100));

    return {
        id: data?.id || data?.flow_id || data?._received_at || `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
        timestamp: formatLogTime(data, operatorView),
        level,
        classification,
        source: operatorView.source || buildStableAlias(data?.src_ip ?? data?.source_ip ?? features.src_ip, 'SRC'),
        destination: operatorView.destination || buildStableAlias(data?.dest_ip ?? data?.destination_ip ?? features.dest_ip, 'DST'),
        service,
        behavior: operatorView.behavior || inferFallbackBehavior(classification, service, reasonCodes),
        reason,
        reasonCodes,
        scoreText,
        scorePercent,
        action: operatorView.action || inferFallbackAction(level, classification, service, reasonCodes)
    };
}

function getLevelBadgeClass(level) {
    switch (String(level || '').toLowerCase()) {
        case 'critical':
            return 'level-critical';
        case 'high':
            return 'level-high';
        case 'medium':
            return 'level-medium';
        default:
            return 'level-low';
    }
}

function getClassificationBadgeClass(classification) {
    switch (String(classification || '').toLowerCase()) {
        case 'attack':
            return 'class-attack';
        case 'outlier':
            return 'class-outlier';
        default:
            return 'class-normal';
    }
}

function getScoreColor(log) {
    if (log.level === 'Critical' || log.level === 'High' || log.classification === 'Attack') {
        return '#f85149';
    }
    if (log.level === 'Medium' || log.classification === 'Outlier') {
        return '#d29922';
    }
    return '#3fb950';
}

function handlePrediction(data) {
    const now = Date.now();
    state.latency = now - state.lastMessageTime;
    state.lastMessageTime = now;
    
    state.stats.total++;
    
    const prediction = normalizePredictionLabel(data);
    if (prediction === 'benign') {
        state.stats.benign++;
    } else if (prediction === 'malicious') {
        state.stats.malicious++;
        state.stats.alerts++;
    } else if (prediction === 'outlier') {
        state.stats.outlier++;
    }
    
    if (data.truth !== undefined) {
        if (data.prediction === data.truth || data.class_name === data.truth) {
            state.stats.correct++;
        } else {
            state.stats.wrong++;
        }
    }
    
    const confidenceScore = extractConfidenceScore(data);
    if (confidenceScore !== null) {
        state.stats.totalConfidence += confidenceScore;
    }
    
    // Incremental prepend: new record on top, old records move down
    addLog(data, true);
    
    updateStatsDisplay();
    updateLastUpdate();
}

function addLog(data, animate = true) {
    const log = buildOperatorLog(data);

    state.logs.unshift(log);
    if (state.logs.length > CONFIG.maxLogs) {
        state.logs.pop();
    }

    prependLogRow(log, animate);

    const tbody = elements.alertsTable;
    if (tbody) {
        while (tbody.children.length > CONFIG.maxVisibleLogs) {
            tbody.removeChild(tbody.lastElementChild);
        }
    }
}

function handleIncident(data) {
    addIncident(data, true);
}

function addIncident(data, animate = true) {
    const ts = data.event_time || data.created_at || Date.now();
    const incident = {
        id: data.incident_id || data.flow_id || `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
        timestamp: new Date(ts).toLocaleTimeString('vi-VN'),
        assetName: data.asset_name || data.asset_id || 'Unknown asset',
        sourceIp: data.source_ip || data.src_ip_origin || data.src_ip || 'N/A',
        targetIp: data.target_ip || data.dest_ip_origin || data.dest_ip || 'N/A',
        severity: String(data.severity || 'unknown').toLowerCase(),
        score: Number(data.attack_score || 0),
        status: String(data.status || 'open').toLowerCase(),
        scope: data.asset_cidr || 'N/A'
    };

    state.incidents.unshift(incident);
    if (state.incidents.length > CONFIG.maxIncidents) {
        state.incidents.pop();
    }

    prependIncidentRow(incident, animate);

    const tbody = elements.incidentsTable;
    if (tbody) {
        while (tbody.children.length > CONFIG.maxVisibleIncidents) {
            tbody.removeChild(tbody.lastElementChild);
        }
    }
    updateIncidentBadge();
}

// ============================================================
// UI Updates
// ============================================================
function updateConnectionStatus(connected) {
    const el = elements.connectionStatus;
    if (!el) return;

    if (connected) {
        el.className = 'badge bg-success px-3 py-2';
        el.innerHTML = '<i class="bi bi-circle-fill me-1"></i><span>Đã kết nối</span>';
    } else {
        el.className = 'badge bg-danger px-3 py-2';
        el.innerHTML = '<i class="bi bi-circle-fill me-1"></i><span>Mất kết nối</span>';
    }
}

function updateSystemStatus(system, online) {
    const statusElements = {
        kafka: elements.kafkaStatus,
        model: elements.modelStatus,
        mongodb: elements.mongodbStatus,
        consumer: elements.consumerStatus
    };
    
    const el = statusElements[system];
    if (el) {
        el.className = online ? 'badge bg-success' : 'badge bg-danger';
        el.textContent = online ? 'Online' : 'Offline';
    }
}

function updateLastUpdate() {
    if (elements.lastUpdate) {
        elements.lastUpdate.textContent = new Date().toLocaleTimeString('vi-VN');
    }
}

function updateStatsDisplay() {
    const { total, benign, malicious, outlier, alerts, correct, wrong, totalConfidence } = state.stats;
    
    animateValue(elements.totalTraffic, total);
    animateValue(elements.benignCount, benign);
    animateValue(elements.maliciousCount, malicious);
    animateValue(elements.outlierCount, outlier);
    animateValue(elements.alertCount, alerts);
    
    if (elements.systemLatency) {
        elements.systemLatency.textContent = state.latency > 0 ? Math.min(state.latency, 999) : 0;
    }
    
    if (total > 0) {
        if (elements.benignPercent) elements.benignPercent.textContent = ((benign / total) * 100).toFixed(1) + '%';
        if (elements.outlierPercent) elements.outlierPercent.textContent = ((outlier / total) * 100).toFixed(1) + '%';
    }
    
    const totalPredictions = correct + wrong;
    if (totalPredictions > 0 && elements.accuracyRate) {
        elements.accuracyRate.textContent = ((correct / totalPredictions) * 100).toFixed(1) + '%';
    }
    
    if (total > 0 && elements.avgConfidence) {
        elements.avgConfidence.textContent = ((totalConfidence / total) * 100).toFixed(1) + '%';
    }
    
    if (elements.totalPredictions) {
        elements.totalPredictions.textContent = total.toLocaleString();
    }
    
    if (classificationChart) {
        classificationChart.data.datasets[0].data = [benign, malicious, outlier];
        classificationChart.update('none');
    }
}

function animateValue(element, value) {
    if (!element) return;
    const current = parseInt(element.textContent) || 0;
    if (current !== value) {
        element.textContent = value.toLocaleString();

        const now = Date.now();
        const lastFlash = Number(element.dataset.lastFlashTs || 0);
        if (now - lastFlash > 300) {
            element.dataset.lastFlashTs = String(now);
            element.classList.remove('flash-soft');
            void element.offsetWidth;
            element.classList.add('flash-soft');
        }
    }
}

// Live Logs Table (Figma: all traffic, Malicious rows in red)
function updateLogsTable() {
    const tbody = elements.alertsTable;
    if (!tbody) return;

    ensureLogsFeedLayout();
    
    if (state.logs.length === 0) {
        showEmptyLogsPlaceholder(tbody);
        return;
    }

    tbody.textContent = '';
    const fragment = document.createDocumentFragment();
    state.logs.slice(0, CONFIG.maxVisibleLogs).forEach((log) => {
        fragment.appendChild(createLogRowElement(log, false));
    });
    tbody.appendChild(fragment);
    
    if (elements.newAlertsBadge) {
        elements.newAlertsBadge.textContent = `${state.stats.alerts} mới`;
    }
}

function updateIncidentBadge() {
    if (!elements.openIncidentsBadge) return;
    const openCount = state.incidents.filter((incident) => incident.status === 'open').length;
    elements.openIncidentsBadge.textContent = `${openCount} open`;
}

function updateIncidentTable() {
    const tbody = elements.incidentsTable;
    if (!tbody) return;

    if (state.incidents.length === 0) {
        showEmptyIncidentsPlaceholder(tbody);
        updateIncidentBadge();
        return;
    }

    tbody.textContent = '';
    const fragment = document.createDocumentFragment();
    state.incidents.slice(0, CONFIG.maxVisibleIncidents).forEach((incident) => {
        fragment.appendChild(createIncidentRowElement(incident, false));
    });
    tbody.appendChild(fragment);
    updateIncidentBadge();
}

function showEmptyLogsPlaceholder(tbody) {
    tbody.innerHTML = `
        <div class="logs-empty logs-placeholder-row">
            <i class="bi bi-inbox fs-4"></i>
            <div>
                <div class="fw-semibold">Chưa có sự kiện mới</div>
                <small class="text-secondary">Dòng sự kiện sẽ xuất hiện ở đây theo dạng feed, không cần kéo ngang</small>
            </div>
        </div>
    `;
}

function showEmptyIncidentsPlaceholder(tbody) {
    tbody.innerHTML = `
        <tr class="text-center text-secondary incidents-placeholder-row">
            <td colspan="7">
                <i class="bi bi-shield-exclamation fs-4 d-block mb-2"></i>
                ChÆ°a cÃ³ incident nÃ o.
            </td>
        </tr>
    `;
}

function createLogRowElement(log, animate = false) {
    const cardClass = log.classification === 'Attack'
        ? 'log-card--attack'
        : (log.classification === 'Outlier' ? 'log-card--outlier' : 'log-card--normal');
    const levelClass = getLevelBadgeClass(log.level);
    const classificationClass = getClassificationBadgeClass(log.classification);
    const confColor = getScoreColor(log);

    const article = document.createElement('article');
    article.className = `alert-row log-card ${cardClass} ${animate ? 'alert-row-enter' : ''}`.trim();
    article.innerHTML = `
        <div class="log-card-main">
            <div class="log-card-top">
                <div class="log-badge-row">
                    <span class="log-time-chip">${escapeHtml(log.timestamp)}</span>
                    <span class="badge ${levelClass}">${escapeHtml(log.level)}</span>
                    <span class="badge ${classificationClass}">${escapeHtml(log.classification)}</span>
                    <span class="service-chip">${escapeHtml(log.service)}</span>
                </div>
                <div class="log-score-panel">
                    <span class="log-section-label">Risk Score</span>
                    <div class="log-score-row">
                        <div class="confidence-bar score-meter">
                            <div class="confidence-bar-fill" style="width: ${log.scorePercent}%; background: ${confColor}"></div>
                        </div>
                        <small class="font-monospace score-value" style="color: ${confColor}">${escapeHtml(log.scoreText)}</small>
                    </div>
                </div>
            </div>
            <div class="log-route">
                <span class="alias-chip font-monospace">${escapeHtml(log.source)}</span>
                <span class="route-arrow">
                    <i class="bi bi-arrow-right"></i>
                </span>
                <span class="alias-chip font-monospace">${escapeHtml(log.destination)}</span>
            </div>
            <div class="log-detail-grid">
                <div class="log-detail-block">
                    <span class="log-section-label">Observed Behavior</span>
                    <div class="log-behavior-text">${escapeHtml(log.behavior)}</div>
                </div>
                <div class="log-detail-block">
                    <span class="log-section-label">Detection Signals</span>
                    <div class="reason-list" title="${escapeHtml(log.reason)}">
                        ${renderReasonChips(log.reasonCodes)}
                    </div>
                </div>
            </div>
        </div>
        <aside class="log-action-panel">
            <span class="log-section-label">Recommended Action</span>
            <div class="action-text" title="${escapeHtml(log.action)}">${escapeHtml(log.action)}</div>
            <div class="log-secondary-text">Review this event in context before applying permanent blocking.</div>
        </aside>
    `;
    return article;
}

function prependLogRow(log, animate = true) {
    const tbody = elements.alertsTable;
    if (!tbody) return;

    ensureLogsFeedLayout();

    const placeholder = tbody.querySelector('.logs-placeholder-row');
    if (placeholder) {
        placeholder.remove();
    }

    const row = createLogRowElement(log, animate);
    tbody.insertBefore(row, tbody.firstChild);
}

function createIncidentRowElement(incident, animate = false) {
    const severityClass = incident.severity === 'high'
        ? 'bg-danger'
        : incident.severity === 'medium'
            ? 'bg-warning text-dark'
            : 'bg-secondary';
    const statusClass = incident.status === 'open'
        ? 'bg-danger-subtle text-danger-emphasis border border-danger-subtle'
        : 'bg-secondary';

    const tr = document.createElement('tr');
    tr.className = animate ? 'alert-row-enter' : '';
    tr.innerHTML = `
        <td><small class="font-monospace text-secondary">${incident.timestamp}</small></td>
        <td>
            <div class="fw-semibold">${incident.assetName}</div>
            <small class="text-secondary font-monospace">${incident.scope}</small>
        </td>
        <td><span class="font-monospace small">${incident.sourceIp}</span></td>
        <td><span class="font-monospace small">${incident.targetIp}</span></td>
        <td><span class="badge ${severityClass} text-uppercase">${incident.severity}</span></td>
        <td><span class="font-monospace">${(incident.score * 100).toFixed(1)}%</span></td>
        <td><span class="badge ${statusClass} text-uppercase">${incident.status}</span></td>
    `;
    return tr;
}

function prependIncidentRow(incident, animate = true) {
    const tbody = elements.incidentsTable;
    if (!tbody) return;

    const placeholder = tbody.querySelector('.incidents-placeholder-row');
    if (placeholder) {
        placeholder.remove();
    }

    const row = createIncidentRowElement(incident, animate);
    tbody.insertBefore(row, tbody.firstChild);
}

function renderPredictionHistory(predictions) {
    if (!Array.isArray(predictions)) return;

    if (predictions.length === 0) {
        if (state.logs.length === 0) {
            updateLogsTable();
        }
        return;
    }

    const mapped = predictions.slice(0, CONFIG.maxLogs).map((item) => buildOperatorLog(item));

    state.logs = mapped;
    updateLogsTable();
}

function renderIncidentHistory(incidents) {
    if (!Array.isArray(incidents)) return;

    if (incidents.length === 0) {
        state.incidents = [];
        updateIncidentTable();
        return;
    }

    state.incidents = incidents.slice(0, CONFIG.maxIncidents).map((item) => ({
        id: item.incident_id || item.flow_id || `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
        timestamp: new Date(item.event_time || item.created_at || Date.now()).toLocaleTimeString('vi-VN'),
        assetName: item.asset_name || item.asset_id || 'Unknown asset',
        sourceIp: item.source_ip || item.src_ip_origin || item.src_ip || 'N/A',
        targetIp: item.target_ip || item.dest_ip_origin || item.dest_ip || 'N/A',
        severity: String(item.severity || 'unknown').toLowerCase(),
        score: Number(item.attack_score || 0),
        status: String(item.status || 'open').toLowerCase(),
        scope: item.asset_cidr || 'N/A'
    }));
    updateIncidentTable();
}

// ============================================================
// Traffic Chart Update
// ============================================================
let chartUpdateInterval = null;
let lastChartUpdate = { total: 0, benign: 0, malicious: 0, outlier: 0 };

function startChartUpdates() {
    chartUpdateInterval = setInterval(() => {
        const now = new Date().toLocaleTimeString('vi-VN', { 
            hour: '2-digit', 
            minute: '2-digit', 
            second: '2-digit' 
        });
        
        const deltaTotal = state.stats.total - lastChartUpdate.total;
        const deltaBenign = state.stats.benign - lastChartUpdate.benign;
        const deltaMalicious = state.stats.malicious - lastChartUpdate.malicious;
        const deltaOutlier = state.stats.outlier - lastChartUpdate.outlier;
        
        state.messageRate = deltaTotal;
        if (elements.trafficRate) elements.trafficRate.textContent = `${deltaTotal} msg/s`;
        if (elements.throughputRate) elements.throughputRate.textContent = deltaTotal;
        
        // Session duration
        const elapsed = Math.floor((Date.now() - state.startTime) / 1000);
        const minutes = Math.floor(elapsed / 60);
        const seconds = elapsed % 60;
        if (elements.sessionDuration) {
            elements.sessionDuration.textContent = `${minutes}:${seconds.toString().padStart(2, '0')}`;
        }
        
        if (trafficChart) {
            trafficChart.data.labels.push(now);
            trafficChart.data.datasets[0].data.push(deltaTotal);
            trafficChart.data.datasets[1].data.push(deltaBenign);
            trafficChart.data.datasets[2].data.push(deltaMalicious);
            trafficChart.data.datasets[3].data.push(deltaOutlier);
            
            if (trafficChart.data.labels.length > CONFIG.maxDataPoints) {
                trafficChart.data.labels.shift();
                trafficChart.data.datasets.forEach(ds => ds.data.shift());
            }
            
            trafficChart.update('none');
        }
        
        lastChartUpdate = { ...state.stats };
        
    }, 1000);
}

// ============================================================
// System Status Check
// ============================================================
async function checkSystemStatus() {
    try {
        const response = await fetch('/api/system-status');
        if (response.ok) {
            const data = await response.json();
            if (data.kafka !== undefined) updateSystemStatus('kafka', data.kafka);
            if (data.model !== undefined) updateSystemStatus('model', data.model);
            if (data.mongodb !== undefined) updateSystemStatus('mongodb', data.mongodb);
        }
    } catch (err) {
        console.error('Failed to check system status:', err);
    }
}

// ============================================================
// Range Buttons (1m, 5m, 15m)
// ============================================================
function initRangeButtons() {
    document.querySelectorAll('[data-range]').forEach(btn => {
        btn.addEventListener('click', (e) => {
            document.querySelectorAll('[data-range]').forEach(b => b.classList.remove('active'));
            e.target.classList.add('active');
            
            const range = e.target.dataset.range;
            switch (range) {
                case '1m':
                    CONFIG.maxDataPoints = 60;
                    break;
                case '5m':
                    CONFIG.maxDataPoints = 300;
                    break;
                case '15m':
                    CONFIG.maxDataPoints = 900;
                    break;
            }
        });
    });
}

// ============================================================
// Demo Mode
// ============================================================
function startDemoMode() {
    console.log('Starting demo mode...');
    
    updateSystemStatus('kafka', true);
    updateSystemStatus('model', true);
    updateSystemStatus('mongodb', true);
    updateSystemStatus('consumer', true);
    updateConnectionStatus(true);
    
    setInterval(() => {
        const types = ['benign', 'benign', 'benign', 'malicious', 'outlier'];
        const type = types[Math.floor(Math.random() * types.length)];
        const protocols = ['TCP', 'UDP', 'ICMP'];
        
        handlePrediction({
            prediction: type,
            class_name: type,
            confidence: (0.7 + Math.random() * 0.3).toFixed(2),
            src_ip: `192.168.1.${Math.floor(Math.random() * 255)}`,
            dest_ip: `10.0.0.${Math.floor(Math.random() * 255)}`,
            protocol: protocols[Math.floor(Math.random() * protocols.length)],
            truth: type
        });
    }, 200);
}

// ============================================================
// Initialize
// ============================================================
document.addEventListener('DOMContentLoaded', () => {
    console.log('NIDS Dashboard initializing...');
    
    ensureLogsFeedLayout();
    initCharts();
    initSocket();
    startChartUpdates();
    initRangeButtons();
    checkSystemStatus();
    setInterval(checkSystemStatus, 30000);
    
    // Demo mode disabled - using real data from Kafka consumer
    // startDemoMode();
    
    console.log('Dashboard ready');
});

window.nidsDashboard = {
    state,
    startDemoMode,
    socket
};
