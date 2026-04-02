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

        const haystack = [
            incident.asset_id,
            incident.asset_name,
            incident.source_ip,
            incident.target_ip,
            incident.src_ip_origin,
            incident.dest_ip_origin,
            incident.flow_id
        ].join(' ').toLowerCase();

        return haystack.includes(query);
    });
}

function updateSummary() {
    const incidents = INCIDENTS_STATE.incidents;
    const total = incidents.length;
    const openCount = incidents.filter((item) => item.status === 'open').length;
    const blockedCount = incidents.filter((item) => item.status === 'blocked').length;
    const reviewedCount = incidents.filter((item) => ['reviewed', 'ignored'].includes(item.status)).length;

    if (INCIDENTS_ELEMENTS.total) INCIDENTS_ELEMENTS.total.textContent = String(total);
    if (INCIDENTS_ELEMENTS.open) INCIDENTS_ELEMENTS.open.textContent = String(openCount);
    if (INCIDENTS_ELEMENTS.blocked) INCIDENTS_ELEMENTS.blocked.textContent = String(blockedCount);
    if (INCIDENTS_ELEMENTS.reviewed) INCIDENTS_ELEMENTS.reviewed.textContent = String(reviewedCount);
    if (INCIDENTS_ELEMENTS.openBadge) INCIDENTS_ELEMENTS.openBadge.textContent = `${openCount} open`;
}

function severityBadge(severity) {
    const value = String(severity || 'normal').toLowerCase();
    if (value === 'high') return 'bg-danger';
    if (value === 'medium') return 'bg-warning text-dark';
    return 'bg-secondary';
}

function statusBadge(status) {
    const value = String(status || 'open').toLowerCase();
    if (value === 'open') return 'bg-danger-subtle text-danger-emphasis border border-danger-subtle';
    if (value === 'blocked') return 'bg-warning text-dark';
    if (value === 'ignored') return 'bg-secondary';
    return 'bg-info text-dark';
}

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
    }, 10000);
});
