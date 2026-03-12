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
    updateInterval: 1000,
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
        }
    });
}

// ============================================================
// Event Handlers
// ============================================================
function handlePrediction(data) {
    const now = Date.now();
    state.latency = now - state.lastMessageTime;
    state.lastMessageTime = now;
    
    state.stats.total++;
    
    const prediction = data.prediction || data.class_name || 'unknown';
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
    
    if (data.confidence) {
        state.stats.totalConfidence += parseFloat(data.confidence);
    }
    
    // Add to Live Logs (all traffic, not just alerts)
    addLog(data, prediction);
    
    updateStatsDisplay();
    updateLastUpdate();
}

function addLog(data, prediction) {
    const log = {
        timestamp: new Date().toLocaleTimeString('vi-VN'),
        srcIp: data.src_ip || data.source_ip || 'N/A',
        destIp: data.dest_ip || data.destination_ip || 'N/A',
        protocol: data.protocol || 'TCP',
        label: prediction,
        confidence: data.confidence ? (parseFloat(data.confidence) * 100).toFixed(1) : '0'
    };
    
    state.logs.unshift(log);
    if (state.logs.length > CONFIG.maxLogs) {
        state.logs.pop();
    }
    
    updateLogsTable();
}

// ============================================================
// UI Updates
// ============================================================
function updateConnectionStatus(connected) {
    const el = elements.connectionStatus;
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
        element.classList.add('flash');
        setTimeout(() => element.classList.remove('flash'), 200);
    }
}

// Live Logs Table (Figma: all traffic, Malicious rows in red)
function updateLogsTable() {
    const tbody = elements.alertsTable;
    if (!tbody) return;
    
    if (state.logs.length === 0) {
        tbody.innerHTML = `
            <tr class="text-center text-secondary">
                <td colspan="6">
                    <i class="bi bi-inbox fs-4 d-block mb-2"></i>
                    Đang chờ dữ liệu...
                </td>
            </tr>
        `;
        return;
    }
    
    tbody.innerHTML = state.logs.slice(0, 20).map(log => {
        const rowClass = log.label === 'malicious' ? 'row-malicious' : 
                         log.label === 'outlier' ? 'row-outlier' : '';
        const labelClass = log.label === 'malicious' ? 'label-malicious' : 
                           log.label === 'outlier' ? 'label-outlier' : 'label-benign';
        const labelText = log.label === 'malicious' ? 'Malicious' : 
                          log.label === 'outlier' ? 'Outlier' : 'Benign';
        const confColor = parseFloat(log.confidence) > 70 ? 
                          (log.label === 'malicious' ? '#f85149' : '#3fb950') : '#d29922';
        
        return `
            <tr class="alert-row ${rowClass}">
                <td><small class="font-monospace text-secondary">${log.timestamp}</small></td>
                <td><span class="font-monospace small">${log.srcIp}</span></td>
                <td><span class="font-monospace small">${log.destIp}</span></td>
                <td><span class="badge badge-protocol">${log.protocol}</span></td>
                <td><span class="badge ${labelClass}">${labelText}</span></td>
                <td>
                    <div class="d-flex align-items-center gap-2">
                        <div class="confidence-bar flex-grow-1">
                            <div class="confidence-bar-fill" style="width: ${log.confidence}%; background: ${confColor}"></div>
                        </div>
                        <small class="font-monospace" style="color: ${confColor}">${log.confidence}%</small>
                    </div>
                </td>
            </tr>
        `;
    }).join('');
    
    if (elements.newAlertsBadge) {
        elements.newAlertsBadge.textContent = `${state.stats.alerts} mới`;
    }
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
