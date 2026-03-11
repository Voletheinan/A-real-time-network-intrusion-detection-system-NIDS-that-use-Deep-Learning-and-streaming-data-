/**
 * NIDS Dashboard Real-time JavaScript
 * Handles Socket.IO connections, Chart.js charts, and real-time updates
 */

// ============================================================
// Configuration
// ============================================================
const CONFIG = {
    socketUrl: window.location.origin,
    maxDataPoints: 60,         // Max points in line chart
    maxAlerts: 50,              // Max alerts in table
    updateInterval: 1000,       // Stats update interval (ms)
    chartColors: {
        benign: 'rgba(40, 167, 69, 1)',
        benignBg: 'rgba(40, 167, 69, 0.2)',
        malicious: 'rgba(220, 53, 69, 1)',
        maliciousBg: 'rgba(220, 53, 69, 0.2)',
        outlier: 'rgba(255, 193, 7, 1)',
        outlierBg: 'rgba(255, 193, 7, 0.2)',
        total: 'rgba(0, 123, 255, 1)',
        totalBg: 'rgba(0, 123, 255, 0.2)'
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
    messageRate: 0,
    lastMessageTime: Date.now()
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
    alertsTable: document.getElementById('alerts-table'),
    newAlertsBadge: document.getElementById('new-alerts-badge'),
    kafkaStatus: document.getElementById('kafka-status'),
    modelStatus: document.getElementById('model-status'),
    mongodbStatus: document.getElementById('mongodb-status'),
    consumerStatus: document.getElementById('consumer-status'),
    accuracyRate: document.getElementById('accuracy-rate'),
    throughputRate: document.getElementById('throughput-rate'),
    sessionDuration: document.getElementById('session-duration'),
    avgConfidence: document.getElementById('avg-confidence')
};

// ============================================================
// Charts
// ============================================================
let trafficChart = null;
let classificationChart = null;

function initCharts() {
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
                    tension: 0.4
                },
                {
                    label: 'Benign',
                    data: [],
                    borderColor: CONFIG.chartColors.benign,
                    backgroundColor: CONFIG.chartColors.benignBg,
                    fill: true,
                    tension: 0.4
                },
                {
                    label: 'Malicious',
                    data: [],
                    borderColor: CONFIG.chartColors.malicious,
                    backgroundColor: CONFIG.chartColors.maliciousBg,
                    fill: true,
                    tension: 0.4
                },
                {
                    label: 'Outlier',
                    data: [],
                    borderColor: CONFIG.chartColors.outlier,
                    backgroundColor: CONFIG.chartColors.outlierBg,
                    fill: true,
                    tension: 0.4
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
                    position: 'top'
                }
            },
            scales: {
                x: {
                    display: true,
                    title: {
                        display: false
                    }
                },
                y: {
                    display: true,
                    beginAtZero: true,
                    title: {
                        display: true,
                        text: 'Messages'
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
                borderWidth: 0
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    position: 'bottom'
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
            updateStatsDisplay();
        }
    });
}

// ============================================================
// Event Handlers
// ============================================================
function handlePrediction(data) {
    const now = Date.now();
    state.lastMessageTime = now;
    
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
    
    // Track accuracy if ground truth provided
    if (data.truth !== undefined) {
        if (data.prediction === data.truth || data.class_name === data.truth) {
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
    updateStatsDisplay();
    updateLastUpdate();
}

function addAlert(data) {
    const alert = {
        timestamp: new Date().toLocaleTimeString('vi-VN'),
        type: data.prediction || data.class_name || 'malicious',
        srcIp: data.src_ip || data.source_ip || 'N/A',
        destIp: data.dest_ip || data.destination_ip || 'N/A',
        confidence: data.confidence ? (parseFloat(data.confidence) * 100).toFixed(1) : '0',
        raw: data
    };
    
    state.alerts.unshift(alert);
    if (state.alerts.length > CONFIG.maxAlerts) {
        state.alerts.pop();
    }
    
    updateAlertsTable();
}

// ============================================================
// UI Updates
// ============================================================
function updateConnectionStatus(connected) {
    const el = elements.connectionStatus;
    if (connected) {
        el.className = 'badge bg-success';
        el.innerHTML = '<i class="bi bi-circle-fill me-1"></i><span>Đã kết nối</span>';
    } else {
        el.className = 'badge bg-danger';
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
    elements.lastUpdate.textContent = new Date().toLocaleTimeString('vi-VN');
}

function updateStatsDisplay() {
    const { total, benign, malicious, outlier, alerts, correct, wrong, totalConfidence } = state.stats;
    
    // Update counters with animation
    animateValue(elements.totalTraffic, total);
    animateValue(elements.benignCount, benign);
    animateValue(elements.maliciousCount, malicious);
    animateValue(elements.outlierCount, outlier);
    animateValue(elements.alertCount, alerts);
    
    // Update percentages
    if (total > 0) {
        elements.benignPercent.textContent = ((benign / total) * 100).toFixed(1) + '%';
        elements.outlierPercent.textContent = ((outlier / total) * 100).toFixed(1) + '%';
    }
    
    // Update accuracy
    const totalPredictions = correct + wrong;
    if (totalPredictions > 0) {
        elements.accuracyRate.textContent = ((correct / totalPredictions) * 100).toFixed(1) + '%';
    }
    
    // Update average confidence
    if (total > 0) {
        elements.avgConfidence.textContent = ((totalConfidence / total) * 100).toFixed(1) + '%';
    }
    
    // Update classification chart
    if (classificationChart) {
        classificationChart.data.datasets[0].data = [benign, malicious, outlier];
        classificationChart.update('none');
    }
}

function animateValue(element, value) {
    const current = parseInt(element.textContent) || 0;
    if (current !== value) {
        element.textContent = value.toLocaleString();
        element.classList.add('flash');
        setTimeout(() => element.classList.remove('flash'), 200);
    }
}

function updateAlertsTable() {
    const tbody = elements.alertsTable;
    
    if (state.alerts.length === 0) {
        tbody.innerHTML = `
            <tr class="text-center text-muted">
                <td colspan="6">
                    <i class="bi bi-inbox fs-4 d-block mb-2"></i>
                    Chưa có cảnh báo
                </td>
            </tr>
        `;
        return;
    }
    
    tbody.innerHTML = state.alerts.slice(0, 20).map(alert => `
        <tr class="alert-row">
            <td><small>${alert.timestamp}</small></td>
            <td>
                <span class="badge bg-${alert.type === 'malicious' ? 'danger' : 'warning'}">
                    ${alert.type === 'malicious' ? '🔴 Malicious' : '🟡 Outlier'}
                </span>
            </td>
            <td><code>${alert.srcIp}</code></td>
            <td><code>${alert.destIp}</code></td>
            <td>
                <div class="progress" style="height: 20px;">
                    <div class="progress-bar bg-${alert.confidence > 70 ? 'danger' : 'warning'}" 
                         style="width: ${alert.confidence}%">
                        ${alert.confidence}%
                    </div>
                </div>
            </td>
            <td>
                <button class="btn btn-sm btn-outline-primary" onclick='showAlertDetails(${JSON.stringify(alert.raw).replace(/'/g, "&#39;")})'>
                    <i class="bi bi-eye"></i>
                </button>
            </td>
        </tr>
    `).join('');
    
    // Update badge
    elements.newAlertsBadge.textContent = `${state.alerts.length} mới`;
}

function showAlertDetails(data) {
    console.log('Alert details:', data);
    alert(JSON.stringify(data, null, 2));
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
        
        // Calculate delta since last update
        const deltaTotal = state.stats.total - lastChartUpdate.total;
        const deltaBenign = state.stats.benign - lastChartUpdate.benign;
        const deltaMalicious = state.stats.malicious - lastChartUpdate.malicious;
        const deltaOutlier = state.stats.outlier - lastChartUpdate.outlier;
        
        // Update traffic rate
        state.messageRate = deltaTotal;
        elements.trafficRate.textContent = `${deltaTotal} msg/s`;
        elements.throughputRate.textContent = deltaTotal;
        
        // Update session duration
        const elapsed = Math.floor((Date.now() - state.startTime) / 1000);
        const minutes = Math.floor(elapsed / 60);
        const seconds = elapsed % 60;
        elements.sessionDuration.textContent = `${minutes}:${seconds.toString().padStart(2, '0')}`;
        
        // Add data point to chart
        if (trafficChart) {
            trafficChart.data.labels.push(now);
            trafficChart.data.datasets[0].data.push(deltaTotal);
            trafficChart.data.datasets[1].data.push(deltaBenign);
            trafficChart.data.datasets[2].data.push(deltaMalicious);
            trafficChart.data.datasets[3].data.push(deltaOutlier);
            
            // Keep max data points
            if (trafficChart.data.labels.length > CONFIG.maxDataPoints) {
                trafficChart.data.labels.shift();
                trafficChart.data.datasets.forEach(ds => ds.data.shift());
            }
            
            trafficChart.update('none');
        }
        
        // Save last values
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
// Demo Mode (for testing without backend)
// ============================================================
function startDemoMode() {
    console.log('🎮 Starting demo mode...');
    
    // Simulate system status
    updateSystemStatus('kafka', true);
    updateSystemStatus('model', true);
    updateSystemStatus('mongodb', true);
    updateSystemStatus('consumer', true);
    updateConnectionStatus(true);
    
    // Simulate traffic
    setInterval(() => {
        const types = ['benign', 'benign', 'benign', 'malicious', 'outlier'];
        const type = types[Math.floor(Math.random() * types.length)];
        
        handlePrediction({
            prediction: type,
            class_name: type,
            confidence: (0.7 + Math.random() * 0.3).toFixed(2),
            src_ip: `192.168.1.${Math.floor(Math.random() * 255)}`,
            dest_ip: `10.0.0.${Math.floor(Math.random() * 255)}`,
            truth: type
        });
    }, 200); // 5 msg/s
}

// ============================================================
// Initialize
// ============================================================
document.addEventListener('DOMContentLoaded', () => {
    console.log('🚀 NIDS Dashboard initializing...');
    
    // Initialize charts
    initCharts();
    
    // Initialize Socket.IO
    initSocket();
    
    // Start chart updates
    startChartUpdates();
    
    // Initialize range buttons
    initRangeButtons();
    
    // Check system status
    checkSystemStatus();
    setInterval(checkSystemStatus, 30000);
    
    // Uncomment for demo mode (testing without backend)
    // startDemoMode();
    
    console.log('✅ Dashboard ready');
});

// Export for console access
window.nidsDashboard = {
    state,
    startDemoMode,
    socket
};
