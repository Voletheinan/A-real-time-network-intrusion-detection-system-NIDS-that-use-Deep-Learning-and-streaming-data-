/**
 * NIDS Dashboard - Professional Real-time JavaScript
 * Red/Maroon Theme Design
 */

// ============================================================
// Configuration
// ============================================================
const CONFIG = {
    socketUrl: window.location.origin,
    maxDataPoints: 30,
    maxAlerts: 50,
    colors: {
        primary: '#8B1538',
        primaryLight: '#A91E47',
        danger: '#DC3545',
        success: '#28A745',
        warning: '#FFC107',
        info: '#17A2B8',
        gray: '#6C757D'
    }
};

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
    trafficHistory: [],
    alerts: [],
    lastUpdate: { total: 0, benign: 0, malicious: 0, outlier: 0 }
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
    maliciousCount2: document.getElementById('malicious-count-2'),
    maliciousPercent: document.getElementById('malicious-percent'),
    outlierCount: document.getElementById('outlier-count'),
    outlierPercent: document.getElementById('outlier-percent'),
    threatPercent: document.getElementById('threat-percent'),
    alertCount: document.getElementById('alert-count'),
    alertsList: document.getElementById('alerts-list'),
    newAlertsBadge: document.getElementById('new-alerts-badge'),
    kafkaStatus: document.getElementById('kafka-status'),
    modelStatus: document.getElementById('model-status'),
    mongodbStatus: document.getElementById('mongodb-status'),
    consumerStatus: document.getElementById('consumer-status'),
    accuracyRate: document.getElementById('accuracy-rate'),
    avgConfidence: document.getElementById('avg-confidence'),
    throughputRate: document.getElementById('throughput-rate'),
    sessionDuration: document.getElementById('session-duration'),
    accuracyBar: document.getElementById('accuracy-bar'),
    confidenceBar: document.getElementById('confidence-bar'),
    throughputBar: document.getElementById('throughput-bar')
};

// ============================================================
// Charts
// ============================================================
let trafficMiniChart = null;
let detectionBarChart = null;
let classificationChart = null;
let threatGauge = null;
let accuracyChart = null;

function initCharts() {
    // Traffic Mini Line Chart
    const trafficCtx = document.getElementById('traffic-mini-chart');
    if (trafficCtx) {
        trafficMiniChart = new Chart(trafficCtx, {
            type: 'line',
            data: {
                labels: [],
                datasets: [{
                    data: [],
                    borderColor: CONFIG.colors.primary,
                    backgroundColor: 'rgba(139, 21, 56, 0.1)',
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 0
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: { legend: { display: false } },
                scales: {
                    x: { display: false },
                    y: { display: false, beginAtZero: true }
                }
            }
        });
    }

    // Detection Bar Chart
    const detectionCtx = document.getElementById('detection-bar-chart');
    if (detectionCtx) {
        detectionBarChart = new Chart(detectionCtx, {
            type: 'bar',
            data: {
                labels: ['Benign', 'Malicious', 'Outlier'],
                datasets: [{
                    data: [0, 0, 0],
                    backgroundColor: [CONFIG.colors.success, CONFIG.colors.danger, CONFIG.colors.warning],
                    borderRadius: 4,
                    maxBarThickness: 40
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: { legend: { display: false } },
                scales: {
                    x: {
                        grid: { display: false },
                        ticks: { font: { size: 11 } }
                    },
                    y: {
                        beginAtZero: true,
                        grid: { color: 'rgba(0,0,0,0.05)' },
                        ticks: { font: { size: 10 } }
                    }
                }
            }
        });
    }

    // Classification Doughnut Chart
    const classCtx = document.getElementById('classification-chart');
    if (classCtx) {
        classificationChart = new Chart(classCtx, {
            type: 'doughnut',
            data: {
                labels: ['Benign', 'Malicious', 'Outlier'],
                datasets: [{
                    data: [1, 0, 0],
                    backgroundColor: [CONFIG.colors.success, CONFIG.colors.danger, CONFIG.colors.warning],
                    borderWidth: 0,
                    cutout: '65%'
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: {
                        position: 'bottom',
                        labels: { boxWidth: 12, padding: 15, font: { size: 11 } }
                    }
                }
            }
        });
    }

    // Threat Gauge (using doughnut)
    const gaugeCtx = document.getElementById('threat-gauge');
    if (gaugeCtx) {
        threatGauge = new Chart(gaugeCtx, {
            type: 'doughnut',
            data: {
                datasets: [{
                    data: [0, 100],
                    backgroundColor: [CONFIG.colors.danger, '#E9ECEF'],
                    borderWidth: 0,
                    circumference: 180,
                    rotation: 270
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                cutout: '70%',
                plugins: { legend: { display: false }, tooltip: { enabled: false } }
            }
        });
    }

    // Accuracy Line Chart
    const accCtx = document.getElementById('accuracy-chart');
    if (accCtx) {
        accuracyChart = new Chart(accCtx, {
            type: 'line',
            data: {
                labels: [],
                datasets: [{
                    label: 'Accuracy',
                    data: [],
                    borderColor: CONFIG.colors.primary,
                    backgroundColor: 'rgba(139, 21, 56, 0.1)',
                    fill: true,
                    tension: 0.4,
                    borderWidth: 2,
                    pointRadius: 2,
                    pointBackgroundColor: CONFIG.colors.primary
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { display: false }
                },
                scales: {
                    x: {
                        grid: { display: false },
                        ticks: { font: { size: 10 }, maxTicksLimit: 10 }
                    },
                    y: {
                        min: 0,
                        max: 100,
                        grid: { color: 'rgba(0,0,0,0.05)' },
                        ticks: {
                            font: { size: 10 },
                            callback: v => v + '%'
                        }
                    }
                }
            }
        });
    }
}

// ============================================================
// Socket.IO Connection
// ============================================================
let socket = null;

function initSocket() {
    socket = io(CONFIG.socketUrl, {
        transports: ['websocket', 'polling'],
        reconnectionAttempts: 5,
        reconnectionDelay: 1000
    });

    socket.on('connect', () => {
        console.log('✅ Connected to server');
        state.connected = true;
        updateConnectionStatus(true);
        updateSystemStatus('consumer', true);
    });

    socket.on('disconnect', () => {
        console.log('❌ Disconnected from server');
        state.connected = false;
        updateConnectionStatus(false);
        updateSystemStatus('consumer', false);
    });

    socket.on('connect_error', (err) => {
        console.error('Connection error:', err);
        updateConnectionStatus(false);
    });

    // Receive prediction results
    socket.on('prediction', (data) => {
        handlePrediction(data);
    });

    // Receive system status updates
    socket.on('system-status', (data) => {
        if (data.kafka !== undefined) updateSystemStatus('kafka', data.kafka);
        if (data.model !== undefined) updateSystemStatus('model', data.model);
        if (data.mongodb !== undefined) updateSystemStatus('mongodb', data.mongodb);
        if (data.consumer !== undefined) updateSystemStatus('consumer', data.consumer);
    });

    // Receive batch stats update
    socket.on('stats-update', (data) => {
        if (data.stats) {
            Object.assign(state.stats, data.stats);
            updateAllDisplays();
        }
    });
}

// ============================================================
// Event Handlers
// ============================================================
function handlePrediction(data) {
    // Update stats
    state.stats.total++;
    
    const prediction = data.prediction || data.class_name || 'unknown';
    if (prediction === 'benign') {
        state.stats.benign++;
    } else if (prediction === 'malicious') {
        state.stats.malicious++;
        state.stats.alerts++;
        addAlert(data);
    } else if (prediction === 'outlier') {
        state.stats.outlier++;
    }
    
    // Track accuracy
    if (data.truth !== undefined) {
        const pred = data.prediction || data.class_name;
        if (pred === data.truth) {
            state.stats.correct++;
        } else {
            state.stats.wrong++;
        }
    }
    
    // Track confidence
    if (data.confidence) {
        state.stats.totalConfidence += parseFloat(data.confidence);
    }
    
    // Update displays
    updateAllDisplays();
}

function addAlert(data) {
    const alert = {
        timestamp: new Date().toLocaleTimeString('vi-VN'),
        type: data.prediction || data.class_name || 'malicious',
        srcIp: data.src_ip || data.source_ip || 'N/A',
        destIp: data.dest_ip || data.destination_ip || 'N/A',
        confidence: data.confidence ? (parseFloat(data.confidence) * 100).toFixed(0) : '0'
    };
    
    state.alerts.unshift(alert);
    if (state.alerts.length > CONFIG.maxAlerts) {
        state.alerts.pop();
    }
    
    updateAlertsDisplay();
}

// ============================================================
// UI Updates
// ============================================================
function updateConnectionStatus(connected) {
    const el = elements.connectionStatus;
    if (!el) return;
    
    if (connected) {
        el.className = 'status-badge status-online';
        el.innerHTML = '<i class="bi bi-circle-fill me-1"></i><span>Connected</span>';
    } else {
        el.className = 'status-badge status-offline';
        el.innerHTML = '<i class="bi bi-circle-fill me-1"></i><span>Disconnected</span>';
    }
}

function updateSystemStatus(system, online) {
    const statusMap = {
        kafka: elements.kafkaStatus,
        model: elements.modelStatus,
        mongodb: elements.mongodbStatus,
        consumer: elements.consumerStatus
    };
    
    const el = statusMap[system];
    if (!el) return;
    
    if (online) {
        el.className = 'system-status online';
        el.innerHTML = '<span class="status-dot"></span>Online';
    } else {
        el.className = 'system-status';
        el.innerHTML = '<span class="status-dot"></span>Offline';
    }
}

function updateAllDisplays() {
    const { total, benign, malicious, outlier, alerts, correct, wrong, totalConfidence } = state.stats;
    
    // Update counters
    if (elements.totalTraffic) elements.totalTraffic.textContent = total.toLocaleString();
    if (elements.benignCount) elements.benignCount.textContent = benign.toLocaleString();
    if (elements.maliciousCount) elements.maliciousCount.textContent = malicious.toLocaleString();
    if (elements.maliciousCount2) elements.maliciousCount2.textContent = malicious.toLocaleString();
    if (elements.outlierCount) elements.outlierCount.textContent = outlier.toLocaleString();
    if (elements.alertCount) elements.alertCount.textContent = alerts.toLocaleString();
    
    // Update percentages
    if (total > 0) {
        const benignPct = ((benign / total) * 100).toFixed(1);
        const maliciousPct = ((malicious / total) * 100).toFixed(1);
        const outlierPct = ((outlier / total) * 100).toFixed(1);
        const threatPct = (((malicious + outlier) / total) * 100).toFixed(0);
        
        if (elements.benignPercent) elements.benignPercent.textContent = benignPct + '%';
        if (elements.maliciousPercent) elements.maliciousPercent.textContent = maliciousPct + '%';
        if (elements.outlierPercent) elements.outlierPercent.textContent = outlierPct + '%';
        if (elements.threatPercent) elements.threatPercent.textContent = threatPct;
        
        // Update threat gauge
        if (threatGauge) {
            const pct = parseFloat(threatPct);
            threatGauge.data.datasets[0].data = [pct, 100 - pct];
            threatGauge.update('none');
        }
    }
    
    // Update accuracy
    const totalPred = correct + wrong;
    if (totalPred > 0) {
        const accuracy = ((correct / totalPred) * 100).toFixed(1);
        if (elements.accuracyRate) elements.accuracyRate.textContent = accuracy + '%';
        if (elements.accuracyBar) elements.accuracyBar.style.width = accuracy + '%';
    }
    
    // Update avg confidence
    if (total > 0) {
        const avgConf = ((totalConfidence / total) * 100).toFixed(1);
        if (elements.avgConfidence) elements.avgConfidence.textContent = avgConf + '%';
        if (elements.confidenceBar) elements.confidenceBar.style.width = avgConf + '%';
    }
    
    // Update classification chart
    if (classificationChart) {
        const data = [benign || 1, malicious, outlier];
        classificationChart.data.datasets[0].data = data;
        classificationChart.update('none');
    }
    
    // Update detection bar chart
    if (detectionBarChart) {
        detectionBarChart.data.datasets[0].data = [benign, malicious, outlier];
        detectionBarChart.update('none');
    }
    
    // Update last update time
    if (elements.lastUpdate) {
        elements.lastUpdate.textContent = new Date().toLocaleTimeString('vi-VN');
    }
    
    // Update alerts badge
    if (elements.newAlertsBadge) {
        elements.newAlertsBadge.textContent = alerts;
    }
}

function updateAlertsDisplay() {
    const container = elements.alertsList;
    if (!container) return;
    
    if (state.alerts.length === 0) {
        container.innerHTML = `
            <div class="alert-empty">
                <i class="bi bi-inbox"></i>
                <p>No alerts yet</p>
            </div>
        `;
        return;
    }
    
    container.innerHTML = state.alerts.slice(0, 20).map(alert => `
        <div class="alert-item" style="animation: slideIn 0.3s ease">
            <div class="alert-type type-${alert.type}"></div>
            <div class="alert-content">
                <div class="alert-text">${alert.srcIp} → ${alert.destIp}</div>
                <div class="alert-time">${alert.timestamp}</div>
            </div>
            <div class="alert-conf">${alert.confidence}%</div>
        </div>
    `).join('');
}

// ============================================================
// Periodic Updates
// ============================================================
let updateInterval = null;

function startPeriodicUpdates() {
    updateInterval = setInterval(() => {
        const now = new Date().toLocaleTimeString('vi-VN', { 
            hour: '2-digit', 
            minute: '2-digit', 
            second: '2-digit' 
        });
        
        // Calculate delta
        const deltaTotal = state.stats.total - state.lastUpdate.total;
        
        // Update traffic rate
        if (elements.trafficRate) elements.trafficRate.textContent = deltaTotal;
        if (elements.throughputRate) elements.throughputRate.textContent = deltaTotal;
        if (elements.throughputBar) {
            const pct = Math.min(deltaTotal * 5, 100);
            elements.throughputBar.style.width = pct + '%';
        }
        
        // Update session duration
        const elapsed = Math.floor((Date.now() - state.startTime) / 1000);
        const minutes = Math.floor(elapsed / 60);
        const seconds = elapsed % 60;
        if (elements.sessionDuration) {
            elements.sessionDuration.textContent = `${minutes}:${seconds.toString().padStart(2, '0')}`;
        }
        
        // Update traffic chart
        if (trafficMiniChart) {
            trafficMiniChart.data.labels.push(now);
            trafficMiniChart.data.datasets[0].data.push(deltaTotal);
            
            if (trafficMiniChart.data.labels.length > CONFIG.maxDataPoints) {
                trafficMiniChart.data.labels.shift();
                trafficMiniChart.data.datasets[0].data.shift();
            }
            trafficMiniChart.update('none');
        }
        
        // Update accuracy chart
        if (accuracyChart) {
            const totalPred = state.stats.correct + state.stats.wrong;
            const acc = totalPred > 0 ? ((state.stats.correct / totalPred) * 100).toFixed(1) : 0;
            
            accuracyChart.data.labels.push(now);
            accuracyChart.data.datasets[0].data.push(parseFloat(acc));
            
            if (accuracyChart.data.labels.length > CONFIG.maxDataPoints) {
                accuracyChart.data.labels.shift();
                accuracyChart.data.datasets[0].data.shift();
            }
            accuracyChart.update('none');
        }
        
        // Save for next delta
        state.lastUpdate = { ...state.stats };
        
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
// Demo Mode (for testing)
// ============================================================
function startDemoMode() {
    console.log('🎮 Demo mode started');
    
    const types = ['benign', 'malicious', 'outlier'];
    const weights = [0.7, 0.2, 0.1];
    
    setInterval(() => {
        const rand = Math.random();
        let type = 'benign';
        let cumWeight = 0;
        
        for (let i = 0; i < types.length; i++) {
            cumWeight += weights[i];
            if (rand < cumWeight) {
                type = types[i];
                break;
            }
        }
        
        handlePrediction({
            class_name: type,
            prediction: type,
            confidence: (0.6 + Math.random() * 0.35).toFixed(2),
            src_ip: `192.168.${Math.floor(Math.random() * 255)}.${Math.floor(Math.random() * 255)}`,
            dest_ip: `10.0.${Math.floor(Math.random() * 255)}.${Math.floor(Math.random() * 255)}`,
            truth: type
        });
    }, 500);
}

// ============================================================
// Initialize
// ============================================================
document.addEventListener('DOMContentLoaded', () => {
    console.log('🚀 Initializing NIDS Dashboard...');
    
    // Initialize charts
    initCharts();
    
    // Initialize Socket.IO
    initSocket();
    
    // Start periodic updates
    startPeriodicUpdates();
    
    // Check system status
    checkSystemStatus();
    setInterval(checkSystemStatus, 30000);
    
    // Uncomment for demo mode
    // startDemoMode();
    
    console.log('✅ Dashboard ready');
});

// Export for console access
window.nidsDashboard = {
    state,
    startDemoMode,
    socket
};
