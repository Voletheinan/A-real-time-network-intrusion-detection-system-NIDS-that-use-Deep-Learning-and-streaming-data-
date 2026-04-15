<<<<<<< HEAD
=======
const INCIDENTS_CONFIG = {
    refreshIntervalMs: 10000,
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
    }
};

>>>>>>> main
const INCIDENTS_STATE = {
    incidents: [],
    socket: null,
    refreshTimer: null
};

const INCIDENTS_ELEMENTS = {
    table: document.getElementById('incidents-admin-table'),
    statusFilter: document.getElementById('filter-status'),
    severityFilter: document.getElementById('filter-severity'),
    queryFilter: document.getElementById('filter-query'),
    refreshButton: document.getElementById('refresh-incidents'),
    total: document.getElementById('incident-total'),
    open: document.getElementById('incident-open'),
<<<<<<< HEAD
=======
    notify: document.getElementById('incident-notify'),
    auto: document.getElementById('incident-auto'),
>>>>>>> main
    blocked: document.getElementById('incident-blocked'),
    reviewed: document.getElementById('incident-reviewed'),
    openBadge: document.getElementById('incident-open-count'),
    feedback: document.getElementById('action-feedback')
};

async function fetchIncidents() {
    const response = await fetch('/api/incidents?limit=100', { cache: 'no-store' });
    if (!response.ok) {
        throw new Error(`Failed to load incidents: ${response.status}`);
    }

    const payload = await response.json();
    INCIDENTS_STATE.incidents = Array.isArray(payload.incidents) ? payload.incidents : [];
    renderIncidents();
}

<<<<<<< HEAD
=======
function hasValue(value) {
    return value !== undefined && value !== null && value !== '';
}

function pickFirstValue(...values) {
    for (const value of values) {
        if (hasValue(value)) {
            return value;
        }
    }
    return null;
}

function safeNumber(rawValue, fallback = null) {
    const num = Number(rawValue);
    return Number.isFinite(num) ? num : fallback;
}

function safeInt(rawValue, fallback = null) {
    const num = Number(rawValue);
    if (!Number.isFinite(num)) return fallback;
    return Math.trunc(num);
}

function escapeHtml(rawValue) {
    return String(rawValue ?? '')
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&#39;');
}

function getIncidentFeatures(incident) {
    return incident?.features && typeof incident.features === 'object'
        ? incident.features
        : {};
}

function formatDateTime(rawValue) {
    if (!hasValue(rawValue)) return 'N/A';

    const parsed = new Date(rawValue);
    if (Number.isNaN(parsed.getTime())) {
        return String(rawValue);
    }

    return parsed.toLocaleString('vi-VN');
}

function formatEpochSeconds(rawValue) {
    const numeric = safeNumber(rawValue);
    if (numeric === null || numeric <= 0) {
        return 'N/A';
    }

    return new Date(numeric * 1000).toLocaleString('vi-VN');
}

function formatInteger(rawValue) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';
    return new Intl.NumberFormat('vi-VN').format(Math.round(numeric));
}

function formatDecimal(rawValue, digits = 2) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';
    return new Intl.NumberFormat('vi-VN', {
        minimumFractionDigits: 0,
        maximumFractionDigits: digits
    }).format(numeric);
}

function formatPercent(rawValue, digits = 1) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';

    const normalized = numeric <= 1 ? numeric * 100 : numeric;
    return `${normalized.toFixed(digits)}%`;
}

function formatBytes(rawValue) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';
    if (numeric === 0) return '0 B';

    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    const exponent = Math.min(Math.floor(Math.log(numeric) / Math.log(1024)), units.length - 1);
    const value = numeric / (1024 ** exponent);
    const digits = value >= 100 || exponent === 0 ? 0 : 1;
    return `${value.toFixed(digits)} ${units[exponent]}`;
}

function formatDurationFromSeconds(rawValue) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';
    if (numeric < 1) return `${Math.round(numeric * 1000)} ms`;
    if (numeric < 60) return `${numeric.toFixed(2)} s`;
    if (numeric < 3600) return `${(numeric / 60).toFixed(2)} min`;
    return `${(numeric / 3600).toFixed(2)} h`;
}

function formatLatencyMs(rawValue) {
    const numeric = safeNumber(rawValue);
    if (numeric === null) return 'N/A';
    if (numeric < 1000) return `${numeric.toFixed(1)} ms`;
    return `${(numeric / 1000).toFixed(2)} s`;
}

function formatPort(rawValue) {
    const numeric = safeInt(rawValue);
    if (numeric === null || numeric <= 0) return 'N/A';
    return String(numeric);
}

function formatAsn(rawValue) {
    const numeric = safeInt(rawValue);
    if (numeric === null || numeric <= 0) return 'N/A';
    return String(numeric);
}

function formatLabelSource(rawValue) {
    const value = String(rawValue || '').trim().toLowerCase();
    if (!value) return 'N/A';
    if (value === 'model_inference') return 'Model inference';
    if (value === 'ground_truth_stream') return 'Ground truth stream';
    if (value === 'human_in_the_loop') return 'Human review';
    if (value === 'auto_signature') return 'Auto signature';

    return value
        .split('_')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function formatLabelStatus(rawValue) {
    const value = String(rawValue || '').trim().toLowerCase();
    if (!value) return 'N/A';
    if (value === 'pending_review') return 'Pending review';
    if (value === 'confirmed_human') return 'Confirmed by human';
    if (value === 'ground_truth') return 'Ground truth';

    return value
        .split('_')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function formatResponseMode(rawValue) {
    const value = String(rawValue || '').trim().toLowerCase();
    if (!value) return 'N/A';
    if (value === 'record_only') return 'Record only';
    if (value === 'dashboard_review') return 'Dashboard review';
    if (value === 'admin_notification') return 'Notify admin';
    if (value === 'automatic_mitigation') return 'Automatic mitigation';
    if (value === 'baseline_monitoring') return 'Baseline monitoring';

    return value
        .split('_')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function formatNotificationStatus(rawValue, required = false) {
    const value = String(rawValue || '').trim().toLowerCase();
    if (!required && !value) return 'Not required';
    if (value === 'pending') return 'Pending notification';
    if (value === 'acknowledged') return 'Acknowledged';
    if (value === 'not_required') return 'Not required';
    if (!value && required) return 'Pending notification';

    return value
        .split('_')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function mapProtocolName(rawValue) {
    if (typeof rawValue === 'string' && rawValue.trim()) {
        const normalized = rawValue.trim().toUpperCase();
        if (normalized === 'TCP' || normalized === 'UDP' || normalized === 'ICMP') {
            return normalized;
        }
    }

    const numeric = safeInt(rawValue);
    return INCIDENTS_CONFIG.protocolMap[numeric] || 'Unknown';
}

function mapServiceName(destPort, protocolValue) {
    const port = safeInt(destPort);
    if (port === null || port <= 0) return 'Unknown Service';

    const mapped = INCIDENTS_CONFIG.serviceMap[port];
    if (mapped) return mapped;

    const protocolName = mapProtocolName(protocolValue);
    return protocolName !== 'Unknown' ? `${protocolName}/${port}` : `Port ${port}`;
}

>>>>>>> main
function getFilteredIncidents() {
    const status = (INCIDENTS_ELEMENTS.statusFilter?.value || '').toLowerCase();
    const severity = (INCIDENTS_ELEMENTS.severityFilter?.value || '').toLowerCase();
    const query = (INCIDENTS_ELEMENTS.queryFilter?.value || '').trim().toLowerCase();

    return INCIDENTS_STATE.incidents.filter((incident) => {
        if (status && String(incident.status || '').toLowerCase() !== status) {
            return false;
        }

        if (severity && String(incident.severity || '').toLowerCase() !== severity) {
            return false;
        }

        if (!query) {
            return true;
        }

<<<<<<< HEAD
        const haystack = [
=======
        const features = getIncidentFeatures(incident);
        const protocolValue = pickFirstValue(incident.protocol, features.proto);
        const destPort = pickFirstValue(incident.dest_port, features.dest_port);
        const srcPort = pickFirstValue(incident.src_port, features.src_port);

        const haystack = [
            incident.incident_id,
            incident.flow_id,
>>>>>>> main
            incident.asset_id,
            incident.asset_name,
            incident.source_ip,
            incident.target_ip,
            incident.src_ip_origin,
            incident.dest_ip_origin,
<<<<<<< HEAD
            incident.flow_id
=======
            incident.status,
            incident.severity,
            incident.predicted_label,
            incident.reviewed_by,
            incident.last_action_by,
            incident.last_action_type,
            incident.response_mode,
            incident.notification_status,
            incident.recommended_action,
            incident.policy_summary,
            mapProtocolName(protocolValue),
            mapServiceName(destPort, protocolValue),
            formatPort(srcPort),
            formatPort(destPort)
>>>>>>> main
        ].join(' ').toLowerCase();

        return haystack.includes(query);
    });
}

function updateSummary() {
    const incidents = INCIDENTS_STATE.incidents;
    const total = incidents.length;
    const openCount = incidents.filter((item) => item.status === 'open').length;
<<<<<<< HEAD
=======
    const notifyCount = incidents.filter((item) => Boolean(item.notification_required)).length;
    const autoCount = incidents.filter((item) => Boolean(item.auto_executed)).length;
>>>>>>> main
    const blockedCount = incidents.filter((item) => item.status === 'blocked').length;
    const reviewedCount = incidents.filter((item) => ['reviewed', 'ignored'].includes(item.status)).length;

    if (INCIDENTS_ELEMENTS.total) INCIDENTS_ELEMENTS.total.textContent = String(total);
    if (INCIDENTS_ELEMENTS.open) INCIDENTS_ELEMENTS.open.textContent = String(openCount);
<<<<<<< HEAD
=======
    if (INCIDENTS_ELEMENTS.notify) INCIDENTS_ELEMENTS.notify.textContent = String(notifyCount);
    if (INCIDENTS_ELEMENTS.auto) INCIDENTS_ELEMENTS.auto.textContent = String(autoCount);
>>>>>>> main
    if (INCIDENTS_ELEMENTS.blocked) INCIDENTS_ELEMENTS.blocked.textContent = String(blockedCount);
    if (INCIDENTS_ELEMENTS.reviewed) INCIDENTS_ELEMENTS.reviewed.textContent = String(reviewedCount);
    if (INCIDENTS_ELEMENTS.openBadge) INCIDENTS_ELEMENTS.openBadge.textContent = `${openCount} open`;
}

function severityBadge(severity) {
    const value = String(severity || 'normal').toLowerCase();
<<<<<<< HEAD
    if (value === 'high') return 'bg-danger';
    if (value === 'medium') return 'bg-warning text-dark';
=======
    if (value === 'critical') return 'bg-danger text-white border border-danger';
    if (value === 'high') return 'bg-danger';
    if (value === 'medium') return 'bg-warning text-dark';
    if (value === 'low') return 'bg-info text-dark';
    return 'bg-secondary';
}

function labelBadge(label) {
    const value = String(label || 'unknown').toLowerCase();
    if (value === 'malicious' || value === 'attack') return 'bg-danger-subtle text-danger-emphasis border border-danger-subtle';
    if (value === 'benign' || value === 'normal') return 'bg-success-subtle text-success-emphasis border border-success-subtle';
    if (value === 'outlier') return 'bg-warning text-dark';
>>>>>>> main
    return 'bg-secondary';
}

function statusBadge(status) {
    const value = String(status || 'open').toLowerCase();
    if (value === 'open') return 'bg-danger-subtle text-danger-emphasis border border-danger-subtle';
    if (value === 'blocked') return 'bg-warning text-dark';
    if (value === 'ignored') return 'bg-secondary';
    return 'bg-info text-dark';
}

<<<<<<< HEAD
=======
function scoreBarClass(score) {
    if (score >= 0.95) return 'bg-danger';
    if (score >= 0.9) return 'bg-danger';
    if (score >= 0.75) return 'bg-warning';
    return 'bg-info';
}

function responseModeBadge(responseMode) {
    const value = String(responseMode || '').toLowerCase();
    if (value === 'automatic_mitigation') return 'bg-danger-subtle text-danger-emphasis border border-danger-subtle';
    if (value === 'admin_notification') return 'bg-warning text-dark';
    if (value === 'dashboard_review') return 'bg-info text-dark';
    if (value === 'record_only') return 'bg-secondary';
    return 'bg-secondary';
}

function notificationBadge(status, required = false) {
    const value = String(status || '').toLowerCase();
    if (!required || value === 'not_required') return 'bg-secondary';
    if (value === 'acknowledged') return 'bg-success';
    return 'bg-warning text-dark';
}

function renderMetricItem(label, displayValue, options = {}) {
    const value = hasValue(displayValue) ? String(displayValue) : 'N/A';
    if (!options.always && value === 'N/A') {
        return '';
    }

    return `
        <div class="incident-metric-item">
            <span class="incident-metric-label">${escapeHtml(label)}</span>
            <span class="incident-metric-value">${escapeHtml(value)}</span>
        </div>
    `;
}

function renderMetricCard(title, items) {
    const content = items.join('');
    if (!content.trim()) {
        return '';
    }

    return `
        <section class="incident-detail-card">
            <div class="incident-detail-card-title">${escapeHtml(title)}</div>
            <div class="incident-metric-grid">
                ${content}
            </div>
        </section>
    `;
}

function buildEndpointMarkup(label, ipValue, portValue, asnValue) {
    const port = formatPort(portValue);
    const asn = formatAsn(asnValue);

    return `
        <div class="incident-endpoint">
            <span class="incident-endpoint-label">${escapeHtml(label)}</span>
            <span class="incident-endpoint-value font-monospace">${escapeHtml(ipValue || 'N/A')}${port !== 'N/A' ? `:${escapeHtml(port)}` : ''}</span>
            ${asn !== 'N/A' ? `<span class="incident-mini-chip">ASN ${escapeHtml(asn)}</span>` : ''}
        </div>
    `;
}

function renderDetailPanel(incident) {
    const features = getIncidentFeatures(incident);
    const protocolValue = pickFirstValue(incident.protocol, features.proto);
    const protocolName = mapProtocolName(protocolValue);
    const srcPort = pickFirstValue(incident.src_port, features.src_port);
    const destPort = pickFirstValue(incident.dest_port, features.dest_port);
    const sourceIp = pickFirstValue(incident.source_ip, incident.src_ip_origin);
    const targetIp = pickFirstValue(incident.target_ip, incident.dest_ip_origin);
    const bytesIn = pickFirstValue(incident.bytes_in, features.bytes_in);
    const bytesOut = pickFirstValue(incident.bytes_out, features.bytes_out);
    const packetsIn = pickFirstValue(incident.num_pkts_in, features.num_pkts_in);
    const packetsOut = pickFirstValue(incident.num_pkts_out, features.num_pkts_out);
    const serviceName = mapServiceName(destPort, protocolValue);
    const reviewCount = Array.isArray(incident.action_history) ? incident.action_history.length : 0;
    const responseMode = formatResponseMode(incident.response_mode);
    const notificationStatus = formatNotificationStatus(incident.notification_status, incident.notification_required);
    const autoActionLabel = incident.auto_action_type || 'None';

    const cards = [
        renderMetricCard('Network Context', [
            renderMetricItem('Source IP', sourceIp, { always: true }),
            renderMetricItem('Source port', formatPort(srcPort)),
            renderMetricItem('Source ASN', formatAsn(incident.src_asn)),
            renderMetricItem('Target IP', targetIp, { always: true }),
            renderMetricItem('Target port', formatPort(destPort)),
            renderMetricItem('Target ASN', formatAsn(incident.dest_asn)),
            renderMetricItem('Protocol', protocolName, { always: true }),
            renderMetricItem('Service', serviceName, { always: true }),
            renderMetricItem('Asset ID', incident.asset_id, { always: true }),
            renderMetricItem('Asset scope', incident.asset_scope_type),
            renderMetricItem('Asset CIDR', incident.asset_cidr, { always: true }),
            renderMetricItem('Asset priority', formatInteger(incident.asset_priority))
        ]),
        renderMetricCard('Traffic Metrics', [
            renderMetricItem('Bytes in', formatBytes(bytesIn)),
            renderMetricItem('Bytes out', formatBytes(bytesOut)),
            renderMetricItem('Packets in', formatInteger(packetsIn)),
            renderMetricItem('Packets out', formatInteger(packetsOut)),
            renderMetricItem('Duration', formatDurationFromSeconds(pickFirstValue(incident.duration, features.duration))),
            renderMetricItem('Avg IPT', hasValue(pickFirstValue(incident.avg_ipt, features.avg_ipt)) ? `${formatDecimal(pickFirstValue(incident.avg_ipt, features.avg_ipt), 4)} s` : 'N/A'),
            renderMetricItem('Entropy', formatDecimal(pickFirstValue(incident.entropy, features.entropy), 3)),
            renderMetricItem('Total entropy', formatDecimal(pickFirstValue(incident.total_entropy, features.total_entropy), 3)),
            renderMetricItem('Packet size', hasValue(incident.packet_size) ? `${formatDecimal(incident.packet_size, 2)} bytes` : 'N/A'),
            renderMetricItem('Frequency', hasValue(incident.frequency) ? `${formatDecimal(incident.frequency, 2)} events/s` : 'N/A'),
            renderMetricItem('Event count', formatInteger(incident.event_count)),
            renderMetricItem('Window', hasValue(pickFirstValue(incident.time_window_seconds, incident.time_window)) ? `${formatDecimal(pickFirstValue(incident.time_window_seconds, incident.time_window), 2)} s` : 'N/A')
        ]),
        renderMetricCard('Detection Snapshot', [
            renderMetricItem('Incident ID', incident.incident_id, { always: true }),
            renderMetricItem('Flow ID', incident.flow_id, { always: true }),
            renderMetricItem('Idempotency key', incident.idempotency_key, { always: true }),
            renderMetricItem('Predicted label', incident.predicted_label, { always: true }),
            renderMetricItem('Severity', incident.severity, { always: true }),
            renderMetricItem('Attack score', formatPercent(incident.attack_score), { always: true }),
            renderMetricItem('Label source', formatLabelSource(incident.label_source)),
            renderMetricItem('Label status', formatLabelStatus(incident.label_status)),
            renderMetricItem('Label confidence', formatPercent(incident.label_confidence)),
            renderMetricItem('Inference latency', formatLatencyMs(incident.inference_latency_ms)),
            renderMetricItem('Decision latency', formatLatencyMs(incident.decision_processing_time_ms)),
            renderMetricItem('End-to-end latency', formatLatencyMs(incident.e2e_latency_ms)),
            renderMetricItem('Event time', formatDateTime(incident.event_time), { always: true }),
            renderMetricItem('Processed at', formatDateTime(incident.processed_at)),
            renderMetricItem('Created at', formatDateTime(incident.created_at), { always: true }),
            renderMetricItem('Updated at', formatDateTime(incident.updated_at), { always: true }),
            renderMetricItem('Window start', formatDateTime(incident.window_start_ms)),
            renderMetricItem('Window end', formatDateTime(incident.window_end_ms)),
            renderMetricItem('Flow start', formatEpochSeconds(pickFirstValue(incident.time_start, features.time_start))),
            renderMetricItem('Flow end', formatEpochSeconds(pickFirstValue(incident.time_end, features.time_end)))
        ]),
        renderMetricCard('Hybrid Response', [
            renderMetricItem('Response mode', responseMode, { always: true }),
            renderMetricItem('Dashboard visibility', incident.dashboard_visibility || 'N/A'),
            renderMetricItem('Recommended action', incident.recommended_action || 'N/A'),
            renderMetricItem('Policy summary', incident.policy_summary || 'N/A', { always: true }),
            renderMetricItem('Notify admin', incident.notification_required ? 'Yes' : 'No', { always: true }),
            renderMetricItem('Notification status', notificationStatus, { always: true }),
            renderMetricItem('Auto mitigation', incident.auto_executed ? 'Applied' : 'Not applied', { always: true }),
            renderMetricItem('Auto action', autoActionLabel, { always: true }),
            renderMetricItem('Auto action at', formatDateTime(incident.auto_action_applied_at)),
            renderMetricItem('Auto action by', incident.auto_action_applied_by)
        ]),
        renderMetricCard('Review Trail', [
            renderMetricItem('Status', incident.status, { always: true }),
            renderMetricItem('Reviewed by', incident.reviewed_by),
            renderMetricItem('Reviewed at', formatDateTime(incident.reviewed_at)),
            renderMetricItem('Last action', incident.last_action_type),
            renderMetricItem('Last action by', incident.last_action_by),
            renderMetricItem('Notes', incident.last_action_notes),
            renderMetricItem('History entries', formatInteger(reviewCount))
        ])
    ].filter(Boolean).join('');

    return `
        <div class="incident-detail-panel incident-detail-panel--${escapeHtml(String(incident.severity || 'normal').toLowerCase())}">
            <div class="incident-detail-toolbar">
                <div class="incident-detail-toolbar-title">Attack snapshot</div>
                <div class="incident-detail-toolbar-meta">
                    <span class="incident-mini-chip">${escapeHtml(protocolName)}</span>
                    <span class="incident-mini-chip">${escapeHtml(serviceName)}</span>
                    <span class="incident-mini-chip">${escapeHtml(formatPercent(incident.attack_score))}</span>
                    <span class="incident-mini-chip">${escapeHtml(incident.flow_id || 'No flow ID')}</span>
                </div>
            </div>
            <div class="incident-detail-grid">
                ${cards}
            </div>
        </div>
    `;
}

>>>>>>> main
function renderIncidents() {
    updateSummary();

    const tbody = INCIDENTS_ELEMENTS.table;
    if (!tbody) return;

    const incidents = getFilteredIncidents();
    if (incidents.length === 0) {
        tbody.innerHTML = '<tr class="text-center text-secondary"><td colspan="7">No incidents match the current filter.</td></tr>';
        return;
    }

    tbody.innerHTML = incidents.map((incident) => {
<<<<<<< HEAD
        const timestamp = new Date(incident.event_time || incident.created_at || Date.now()).toLocaleString('vi-VN');
        const score = Number(incident.attack_score || 0);
        const disabled = incident.status !== 'open' ? 'disabled' : '';
        return `
            <tr>
                <td><small class="font-monospace text-secondary">${timestamp}</small></td>
                <td>
                    <div class="fw-semibold">${incident.asset_name || incident.asset_id || 'Unknown asset'}</div>
                    <small class="text-secondary font-monospace">${incident.asset_cidr || 'N/A'}</small>
                </td>
                <td>
                    <div><span class="text-secondary">SRC:</span> <span class="font-monospace">${incident.source_ip || incident.src_ip_origin || 'N/A'}</span></div>
                    <div><span class="text-secondary">DST:</span> <span class="font-monospace">${incident.target_ip || incident.dest_ip_origin || 'N/A'}</span></div>
                </td>
                <td><span class="badge ${severityBadge(incident.severity)} text-uppercase">${incident.severity || 'normal'}</span></td>
                <td><span class="font-monospace">${(score * 100).toFixed(1)}%</span></td>
                <td><span class="badge ${statusBadge(incident.status)} text-uppercase">${incident.status || 'open'}</span></td>
                <td>
                    <div class="d-flex flex-wrap gap-2">
                        <button class="btn btn-sm btn-outline-secondary incident-action" data-action="ignore" data-id="${incident.incident_id}" ${disabled}>Ignore</button>
                        <button class="btn btn-sm btn-outline-info incident-action" data-action="mark_benign" data-id="${incident.incident_id}" ${disabled}>Mark Benign</button>
                        <button class="btn btn-sm btn-outline-warning incident-action" data-action="rate_limit" data-id="${incident.incident_id}" ${disabled}>Rate Limit</button>
                        <button class="btn btn-sm btn-outline-danger incident-action" data-action="block_source" data-id="${incident.incident_id}" ${disabled}>Block Source</button>
                    </div>
=======
        const features = getIncidentFeatures(incident);
        const eventTimestamp = formatDateTime(incident.event_time || incident.created_at || Date.now());
        const createdTimestamp = formatDateTime(incident.created_at);
        const reviewTimestamp = formatDateTime(incident.reviewed_at);
        const score = Number(incident.attack_score || 0);
        const scorePercent = formatPercent(score);
        const disabled = ['reviewed', 'ignored'].includes(String(incident.status || '').toLowerCase()) ? 'disabled' : '';
        const protocolValue = pickFirstValue(incident.protocol, features.proto);
        const protocolName = mapProtocolName(protocolValue);
        const srcPort = pickFirstValue(incident.src_port, features.src_port);
        const destPort = pickFirstValue(incident.dest_port, features.dest_port);
        const serviceName = mapServiceName(destPort, protocolValue);
        const sourceIp = pickFirstValue(incident.source_ip, incident.src_ip_origin);
        const targetIp = pickFirstValue(incident.target_ip, incident.dest_ip_origin);
        const bytesIn = formatBytes(pickFirstValue(incident.bytes_in, features.bytes_in));
        const bytesOut = formatBytes(pickFirstValue(incident.bytes_out, features.bytes_out));
        const packetsIn = safeNumber(pickFirstValue(incident.num_pkts_in, features.num_pkts_in), 0);
        const packetsOut = safeNumber(pickFirstValue(incident.num_pkts_out, features.num_pkts_out), 0);
        const totalPackets = packetsIn + packetsOut;
        const lastAction = incident.last_action_type || 'No action';
        const responseMode = formatResponseMode(incident.response_mode);
        const notificationStatus = formatNotificationStatus(incident.notification_status, incident.notification_required);
        const reviewMeta = incident.reviewed_by
            ? `${incident.reviewed_by} | ${reviewTimestamp}`
            : 'Chua review';
        const actionMeta = incident.last_action_by
            ? `${incident.last_action_by}${incident.auto_executed ? ' (policy)' : ''}`
            : 'No executor';
        const assetLink = incident.asset_display_url
            ? `<a class="incident-asset-link" href="${escapeHtml(incident.asset_display_url)}" target="_blank" rel="noreferrer">${escapeHtml(incident.asset_display_url)}</a>`
            : '';

        return `
            <tr class="incident-summary-row">
                <td>
                    <div class="fw-semibold text-light">${escapeHtml(eventTimestamp)}</div>
                    <small class="text-secondary d-block mt-1">Received: ${escapeHtml(createdTimestamp)}</small>
                </td>
                <td>
                    <div class="fw-semibold">${escapeHtml(incident.asset_name || incident.asset_id || 'Unknown asset')}</div>
                    <div class="d-flex flex-wrap gap-2 mt-2">
                        <span class="incident-mini-chip">${escapeHtml(incident.asset_id || 'N/A')}</span>
                        <span class="incident-mini-chip">${escapeHtml(incident.asset_cidr || 'N/A')}</span>
                        <span class="incident-mini-chip">${escapeHtml(incident.asset_service_type || 'unknown-service')}</span>
                    </div>
                    <small class="text-secondary font-monospace d-block mt-2">${escapeHtml(incident.flow_id || 'No flow ID')}</small>
                    ${assetLink}
                </td>
                <td>
                    ${buildEndpointMarkup('SRC', sourceIp, srcPort, incident.src_asn)}
                    <div class="incident-route-arrow">
                        <i class="bi bi-arrow-right"></i>
                    </div>
                    ${buildEndpointMarkup('DST', targetIp, destPort, incident.dest_asn)}
                    <div class="d-flex flex-wrap gap-2 mt-2">
                        <span class="incident-mini-chip">${escapeHtml(protocolName)}</span>
                        <span class="incident-mini-chip">${escapeHtml(serviceName)}</span>
                    </div>
                </td>
                <td>
                    <div class="d-flex flex-wrap gap-2">
                        <span class="badge ${severityBadge(incident.severity)} text-uppercase">${escapeHtml(incident.severity || 'normal')}</span>
                        <span class="badge ${responseModeBadge(incident.response_mode)}">${escapeHtml(responseMode)}</span>
                        <span class="badge ${labelBadge(incident.predicted_label)} text-uppercase">${escapeHtml(incident.predicted_label || 'unknown')}</span>
                    </div>
                    <small class="text-secondary d-block mt-2">${escapeHtml(formatLabelStatus(incident.label_status))}</small>
                    ${incident.policy_summary ? `<small class="text-secondary d-block mt-1">${escapeHtml(incident.policy_summary)}</small>` : ''}
                </td>
                <td>
                    <div class="incident-score-value font-monospace">${escapeHtml(scorePercent)}</div>
                    <div class="progress bg-secondary-subtle mt-2 incident-score-bar">
                        <div class="progress-bar ${scoreBarClass(score)}" role="progressbar" style="width: ${Math.max(0, Math.min(score * 100, 100)).toFixed(1)}%"></div>
                    </div>
                    <div class="incident-score-stack mt-2">
                        <small class="text-secondary d-block">In: ${escapeHtml(bytesIn)}</small>
                        <small class="text-secondary d-block">Out: ${escapeHtml(bytesOut)}</small>
                        <small class="text-secondary d-block">Packets: ${escapeHtml(totalPackets > 0 ? formatInteger(totalPackets) : 'N/A')}</small>
                    </div>
                </td>
                <td>
                    <span class="badge ${statusBadge(incident.status)} text-uppercase">${escapeHtml(incident.status || 'open')}</span>
                    <div class="d-flex flex-wrap gap-2 mt-2">
                        <span class="badge ${notificationBadge(incident.notification_status, incident.notification_required)}">${escapeHtml(notificationStatus)}</span>
                        ${incident.auto_executed ? `<span class="badge bg-danger-subtle text-danger-emphasis border border-danger-subtle">Auto ${escapeHtml(incident.auto_action_type || 'action')}</span>` : ''}
                    </div>
                    <small class="text-secondary d-block mt-2">${escapeHtml(reviewMeta)}</small>
                    <small class="text-secondary d-block mt-1">Last action: ${escapeHtml(lastAction)}</small>
                    <small class="text-secondary d-block mt-1">Executor: ${escapeHtml(actionMeta)}</small>
                </td>
                <td>
                    ${incident.auto_executed ? `<small class="text-danger d-block mb-2">Policy auto-mitigation da duoc ap dung.</small>` : ''}
                    <div class="d-flex flex-wrap gap-2">
                        <button class="btn btn-sm btn-outline-secondary incident-action" data-action="ignore" data-id="${escapeHtml(incident.incident_id)}" ${disabled}>Ignore</button>
                        <button class="btn btn-sm btn-outline-info incident-action" data-action="mark_benign" data-id="${escapeHtml(incident.incident_id)}" ${disabled}>Mark Benign</button>
                        <button class="btn btn-sm btn-outline-warning incident-action" data-action="rate_limit" data-id="${escapeHtml(incident.incident_id)}" ${disabled}>Rate Limit</button>
                        <button class="btn btn-sm btn-outline-danger incident-action" data-action="block_source" data-id="${escapeHtml(incident.incident_id)}" ${disabled}>Block Source</button>
                    </div>
                </td>
            </tr>
            <tr class="incident-detail-row">
                <td colspan="7">
                    ${renderDetailPanel(incident)}
>>>>>>> main
                </td>
            </tr>
        `;
    }).join('');
}

function setFeedback(message, tone = 'secondary') {
    if (!INCIDENTS_ELEMENTS.feedback) return;
    INCIDENTS_ELEMENTS.feedback.className = `alert alert-${tone} mb-0`;
    INCIDENTS_ELEMENTS.feedback.textContent = message;
}

async function applyAction(incidentId, actionType) {
    const notes = window.prompt(`Optional note for ${actionType}:`, '') || '';
    const response = await fetch(`/api/incidents/${incidentId}/actions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            action_type: actionType,
            reviewer: 'admin',
            notes
        })
    });

    const payload = await response.json();
    if (!response.ok || !payload.success) {
        throw new Error(payload.error || `Failed to apply action ${actionType}`);
    }

    setFeedback(`Action "${actionType}" applied to incident ${incidentId}.`, 'success');
    await fetchIncidents();
}

function bindEvents() {
    INCIDENTS_ELEMENTS.refreshButton?.addEventListener('click', () => {
        fetchIncidents().catch((error) => setFeedback(error.message, 'danger'));
    });

    INCIDENTS_ELEMENTS.statusFilter?.addEventListener('change', renderIncidents);
    INCIDENTS_ELEMENTS.severityFilter?.addEventListener('change', renderIncidents);
    INCIDENTS_ELEMENTS.queryFilter?.addEventListener('input', renderIncidents);

    INCIDENTS_ELEMENTS.table?.addEventListener('click', async (event) => {
        const button = event.target.closest('.incident-action');
        if (!button) return;

        const incidentId = button.dataset.id;
        const actionType = button.dataset.action;
        button.disabled = true;

        try {
            await applyAction(incidentId, actionType);
        } catch (error) {
            setFeedback(error.message, 'danger');
        } finally {
            button.disabled = false;
        }
    });
}

function initSocket() {
    if (typeof io !== 'function') return;
    INCIDENTS_STATE.socket = io(window.location.origin, {
        transports: ['websocket', 'polling']
    });

    INCIDENTS_STATE.socket.on('incident', () => {
        fetchIncidents().catch(() => {});
    });

    INCIDENTS_STATE.socket.on('incident-history', (payload) => {
        if (Array.isArray(payload?.incidents) && payload.incidents.length > 0) {
            INCIDENTS_STATE.incidents = payload.incidents;
            renderIncidents();
        }
    });
}

document.addEventListener('DOMContentLoaded', () => {
    bindEvents();
    initSocket();
    fetchIncidents().catch((error) => setFeedback(error.message, 'danger'));
    INCIDENTS_STATE.refreshTimer = window.setInterval(() => {
        fetchIncidents().catch(() => {});
<<<<<<< HEAD
    }, 10000);
=======
    }, INCIDENTS_CONFIG.refreshIntervalMs);
>>>>>>> main
});
