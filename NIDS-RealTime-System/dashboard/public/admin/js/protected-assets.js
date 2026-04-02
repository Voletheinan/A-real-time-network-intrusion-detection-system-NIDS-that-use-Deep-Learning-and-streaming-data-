const ASSETS_STATE = {
    assets: [],
    editingAssetId: null
};

const ASSETS_ELEMENTS = {
    table: document.getElementById('protected-assets-table'),
    count: document.getElementById('asset-count'),
    feedback: document.getElementById('asset-feedback'),
    refresh: document.getElementById('refresh-assets'),
    form: document.getElementById('asset-form'),
    reset: document.getElementById('asset-reset'),
    assetId: document.getElementById('asset-id'),
    name: document.getElementById('asset-name'),
    scope: document.getElementById('asset-scope'),
    cidr: document.getElementById('asset-cidr'),
    service: document.getElementById('asset-service'),
    priority: document.getElementById('asset-priority'),
    displayUrl: document.getElementById('asset-display-url'),
    enabled: document.getElementById('asset-enabled')
};

function setAssetFeedback(message, tone = 'secondary') {
    if (!ASSETS_ELEMENTS.feedback) return;
    ASSETS_ELEMENTS.feedback.className = `alert alert-${tone} mb-0`;
    ASSETS_ELEMENTS.feedback.textContent = message;
}

async function fetchAssets() {
    const response = await fetch('/api/protected-assets?limit=200', { cache: 'no-store' });
    const payload = await response.json();
    if (!response.ok || !payload.assets) {
        throw new Error(payload.error || `Failed to load protected assets (${response.status})`);
    }

    ASSETS_STATE.assets = payload.assets;
    renderAssets();
}

function renderAssets() {
    if (ASSETS_ELEMENTS.count) {
        ASSETS_ELEMENTS.count.textContent = `${ASSETS_STATE.assets.length} assets`;
    }

    const tbody = ASSETS_ELEMENTS.table;
    if (!tbody) return;

    if (ASSETS_STATE.assets.length === 0) {
        tbody.innerHTML = '<tr class="text-center text-secondary"><td colspan="7">Chua co protected asset nao.</td></tr>';
        return;
    }

    tbody.innerHTML = ASSETS_STATE.assets.map((asset) => {
        const updated = new Date(asset.updated_at || asset.created_at || Date.now()).toLocaleString('vi-VN');
        const enabledBadge = asset.enabled ? 'bg-success' : 'bg-secondary';
        return `
            <tr>
                <td>
                    <div class="fw-semibold">${asset.name}</div>
                    <small class="text-secondary font-monospace">${asset.asset_id}</small>
                </td>
                <td>
                    <div class="text-uppercase">${asset.scope_type}</div>
                    <small class="text-secondary font-monospace">${asset.cidr}</small>
                </td>
                <td>${asset.service_type || 'n/a'}</td>
                <td>${asset.priority ?? 0}</td>
                <td><span class="badge ${enabledBadge}">${asset.enabled ? 'Enabled' : 'Disabled'}</span></td>
                <td><small class="text-secondary">${updated}</small></td>
                <td>
                    <div class="d-flex flex-wrap gap-2">
                        <button class="btn btn-sm btn-outline-info asset-edit" data-id="${asset.asset_id}">Edit</button>
                        <button class="btn btn-sm btn-outline-${asset.enabled ? 'secondary' : 'success'} asset-toggle" data-id="${asset.asset_id}" data-enabled="${asset.enabled}">
                            ${asset.enabled ? 'Disable' : 'Enable'}
                        </button>
                    </div>
                </td>
            </tr>
        `;
    }).join('');
}

function resetForm() {
    ASSETS_STATE.editingAssetId = null;
    ASSETS_ELEMENTS.form?.reset();
    if (ASSETS_ELEMENTS.enabled) {
        ASSETS_ELEMENTS.enabled.checked = true;
    }
    if (ASSETS_ELEMENTS.priority) {
        ASSETS_ELEMENTS.priority.value = '100';
    }
    if (ASSETS_ELEMENTS.scope) {
        ASSETS_ELEMENTS.scope.value = 'host';
    }
    if (ASSETS_ELEMENTS.assetId) {
        ASSETS_ELEMENTS.assetId.readOnly = false;
    }
}

function populateForm(asset) {
    ASSETS_STATE.editingAssetId = asset.asset_id;
    ASSETS_ELEMENTS.assetId.value = asset.asset_id || '';
    ASSETS_ELEMENTS.assetId.readOnly = true;
    ASSETS_ELEMENTS.name.value = asset.name || '';
    ASSETS_ELEMENTS.scope.value = asset.scope_type || 'host';
    ASSETS_ELEMENTS.cidr.value = asset.cidr || '';
    ASSETS_ELEMENTS.service.value = asset.service_type || '';
    ASSETS_ELEMENTS.priority.value = String(asset.priority ?? 100);
    ASSETS_ELEMENTS.displayUrl.value = asset.display_url || '';
    ASSETS_ELEMENTS.enabled.checked = Boolean(asset.enabled);
    window.scrollTo({ top: 0, behavior: 'smooth' });
}

function getFormPayload() {
    return {
        asset_id: ASSETS_ELEMENTS.assetId.value.trim(),
        name: ASSETS_ELEMENTS.name.value.trim(),
        scope_type: ASSETS_ELEMENTS.scope.value,
        cidr: ASSETS_ELEMENTS.cidr.value.trim(),
        service_type: ASSETS_ELEMENTS.service.value.trim(),
        priority: Number(ASSETS_ELEMENTS.priority.value || 0),
        display_url: ASSETS_ELEMENTS.displayUrl.value.trim(),
        enabled: Boolean(ASSETS_ELEMENTS.enabled.checked)
    };
}

async function saveAsset() {
    const payload = getFormPayload();
    const isEditing = Boolean(ASSETS_STATE.editingAssetId);
    const url = isEditing
        ? `/api/protected-assets/${encodeURIComponent(ASSETS_STATE.editingAssetId)}`
        : '/api/protected-assets';
    const method = isEditing ? 'PATCH' : 'POST';

    const response = await fetch(url, {
        method,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
    });
    const result = await response.json();
    if (!response.ok || !result.success) {
        throw new Error(result.error || `Failed to save asset (${response.status})`);
    }

    setAssetFeedback(`Asset "${result.asset.asset_id}" saved successfully.`, 'success');
    resetForm();
    await fetchAssets();
}

async function toggleAsset(assetId, currentEnabled) {
    const response = await fetch(`/api/protected-assets/${encodeURIComponent(assetId)}/toggle`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled: !currentEnabled })
    });
    const result = await response.json();
    if (!response.ok || !result.success) {
        throw new Error(result.error || `Failed to toggle asset (${response.status})`);
    }

    setAssetFeedback(`Asset "${assetId}" is now ${result.asset.enabled ? 'enabled' : 'disabled'}.`, 'success');
    await fetchAssets();
}

function bindEvents() {
    ASSETS_ELEMENTS.refresh?.addEventListener('click', () => {
        fetchAssets().catch((error) => setAssetFeedback(error.message, 'danger'));
    });

    ASSETS_ELEMENTS.reset?.addEventListener('click', () => {
        resetForm();
        setAssetFeedback('Form reset.', 'secondary');
    });

    ASSETS_ELEMENTS.form?.addEventListener('submit', async (event) => {
        event.preventDefault();
        try {
            await saveAsset();
        } catch (error) {
            setAssetFeedback(error.message, 'danger');
        }
    });

    ASSETS_ELEMENTS.table?.addEventListener('click', async (event) => {
        const editButton = event.target.closest('.asset-edit');
        if (editButton) {
            const asset = ASSETS_STATE.assets.find((item) => item.asset_id === editButton.dataset.id);
            if (asset) {
                populateForm(asset);
                setAssetFeedback(`Editing asset "${asset.asset_id}".`, 'info');
            }
            return;
        }

        const toggleButton = event.target.closest('.asset-toggle');
        if (toggleButton) {
            try {
                await toggleAsset(toggleButton.dataset.id, toggleButton.dataset.enabled === 'true');
            } catch (error) {
                setAssetFeedback(error.message, 'danger');
            }
        }
    });
}

document.addEventListener('DOMContentLoaded', () => {
    resetForm();
    bindEvents();
    fetchAssets().catch((error) => setAssetFeedback(error.message, 'danger'));
});
