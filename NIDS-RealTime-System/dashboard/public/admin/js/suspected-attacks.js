document.addEventListener('DOMContentLoaded', () => {
    const elements = {
        list: document.getElementById('suspected-attacks-list'),
        filters: document.getElementById('suspected-attack-filters'),
        refreshButton: document.getElementById('refresh-suspected-attacks'),
        caption: document.getElementById('suspected-attacks-caption'),
        lastSync: document.getElementById('suspected-attacks-last-sync'),
        pendingCount: document.getElementById('suspect-pending-count'),
        confirmedCount: document.getElementById('suspect-confirmed-count'),
        falsePositiveCount: document.getElementById('suspect-false-positive-count'),
        totalCount: document.getElementById('suspect-total-count'),
    };

    const state = {
        status: 'pending',
        items: [],
        loading: false,
        lastSync: null,
    };

    function escapeHtml(rawValue) {
        return String(rawValue ?? '')
            .replaceAll('&', '&amp;')
            .replaceAll('<', '&lt;')
            .replaceAll('>', '&gt;')
            .replaceAll('"', '&quot;')
            .replaceAll("'", '&#39;');
    }

    function reviewBadgeClass(status) {
        switch (status) {
            case 'confirmed':
                return 'review-status-confirmed';
            case 'false_positive':
                return 'review-status-false-positive';
            default:
                return 'review-status-pending';
        }
    }

    function levelClass(level) {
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

    function updateFilterButtons() {
        elements.filters?.querySelectorAll('[data-status]').forEach((button) => {
            button.classList.toggle('active', button.dataset.status === state.status);
        });
    }

    function updateSummary(summary) {
        if (!summary) return;
        elements.pendingCount.textContent = Number(summary.pending || 0).toLocaleString('vi-VN');
        elements.confirmedCount.textContent = Number(summary.confirmed || 0).toLocaleString('vi-VN');
        elements.falsePositiveCount.textContent = Number(summary.falsePositive || 0).toLocaleString('vi-VN');
        elements.totalCount.textContent = Number(summary.total || 0).toLocaleString('vi-VN');
    }

    function setCaption(summary) {
        const displayed = Number(summary?.displayed || 0);
        const map = {
            pending: 'Các bản ghi AI đã tự đưa vào retrain, admin có thể xem lại',
            confirmed: 'Các bản ghi đã được xác nhận là tấn công thật',
            false_positive: 'Các bản ghi đã được đánh dấu không phải tấn công',
            all: 'Toàn bộ bản ghi nghi ngờ trong collection detected_attacks',
        };
        if (elements.caption) {
            elements.caption.textContent = `${map[state.status] || ''} • Hiển thị ${displayed} bản ghi`;
        }
    }

    function setLastSync() {
        state.lastSync = new Date();
        if (elements.lastSync) {
            elements.lastSync.textContent = `Cập nhật: ${state.lastSync.toLocaleTimeString('vi-VN')}`;
        }
    }

    function renderEmptyState(message) {
        if (!elements.list) return;
        elements.list.innerHTML = `
            <div class="suspect-empty-state">
                <i class="bi bi-inbox fs-3 d-block mb-2"></i>
                <div class="fw-semibold">${escapeHtml(message)}</div>
                <small class="text-secondary">Tab này chỉ hiển thị các bản ghi nghi ngờ từ MongoDB.</small>
            </div>
        `;
    }

    function renderFeatures(features) {
        if (!Array.isArray(features) || features.length === 0) {
            return '<span class="feature-pill">Không có feature nổi bật</span>';
        }

        return features
            .map((feature) => `
                <div class="feature-pill">
                    <span class="feature-pill-label">${escapeHtml(feature.label)}</span>
                    <strong>${escapeHtml(feature.value)}</strong>
                </div>
            `)
            .join('');
    }

    function renderReasons(reasons) {
        if (!Array.isArray(reasons) || reasons.length === 0) {
            return '<span class="reason-chip">AI Flagged</span>';
        }

        return reasons
            .map((reason) => `<span class="reason-chip">${escapeHtml(reason)}</span>`)
            .join('');
    }

    function renderActions(item) {
        const confirmedActive = item.reviewStatus === 'confirmed' ? 'active' : '';
        const falsePositiveActive = item.reviewStatus === 'false_positive' ? 'active' : '';
        const disabledAttr = item.canReview ? '' : 'disabled';

        return `
            <div class="suspect-actions">
                <button class="btn btn-sm btn-danger suspect-action-button ${confirmedActive}" type="button" data-record-key="${escapeHtml(item.recordKey)}" data-decision="confirmed" ${disabledAttr}>
                    Tấn công thật
                </button>
                <button class="btn btn-sm btn-outline-info suspect-action-button ${falsePositiveActive}" type="button" data-record-key="${escapeHtml(item.recordKey)}" data-decision="false_positive" ${disabledAttr}>
                    Không phải tấn công
                </button>
            </div>
        `;
    }

    function renderCard(item) {
        return `
            <article class="suspect-card suspect-card--${escapeHtml(item.reviewStatus)}">
                <div class="suspect-card-top">
                    <div class="suspect-meta">
                        <span class="log-time-chip">${escapeHtml(item.timeLabel)}</span>
                        <span class="badge ${levelClass(item.riskLevel)}">${escapeHtml(item.riskLevel)}</span>
                        <span class="badge ${reviewBadgeClass(item.reviewStatus)}">${escapeHtml(item.reviewStatusLabel)}</span>
                    </div>
                    <div class="suspect-risk">
                        <small class="text-secondary d-block">Risk / Confidence</small>
                        <div class="d-flex align-items-center gap-2">
                            <div class="confidence-bar flex-grow-1">
                                <div class="confidence-bar-fill" style="width: ${escapeHtml(item.riskPercent)}; background: #f85149"></div>
                            </div>
                            <strong class="text-danger">${escapeHtml(item.riskPercent)}</strong>
                        </div>
                    </div>
                </div>

                <div class="suspect-grid">
                    <div class="suspect-main">
                        <div class="mb-3">
                            <small class="suspect-label">Loại nghi ngờ</small>
                            <div class="suspect-title">${escapeHtml(item.attackType)}</div>
                            <div class="log-secondary-text mt-1">${escapeHtml(item.behavior)}</div>
                        </div>

                        <div class="suspect-route mb-3">
                            <span class="alias-chip font-monospace">${escapeHtml(item.sourceAlias)}</span>
                            <i class="bi bi-arrow-right text-secondary"></i>
                            <span class="alias-chip font-monospace">${escapeHtml(item.destinationAlias)}</span>
                            <span class="service-chip">${escapeHtml(item.service)}</span>
                        </div>

                        <div class="mb-3">
                            <small class="suspect-label">Dấu hiệu hành vi</small>
                            <div class="reason-list mt-2">
                                ${renderReasons(item.reasons)}
                            </div>
                        </div>

                        <div>
                            <small class="suspect-label">Feature nổi bật</small>
                            <div class="feature-pills mt-2">
                                ${renderFeatures(item.featureHighlights)}
                            </div>
                        </div>
                    </div>

                    <aside class="suspect-side">
                        <div class="suspect-side-block">
                            <small class="suspect-label">Xử lý của admin</small>
                            ${renderActions(item)}
                        </div>
                        <div class="suspect-side-block">
                            <small class="suspect-label">Lần cập nhật gần nhất</small>
                            <div class="log-secondary-text">
                                ${escapeHtml(item.reviewedAtLabel || 'Chưa có xác nhận')}
                                ${item.reviewedBy ? `<br>Người xử lý: ${escapeHtml(item.reviewedBy)}` : ''}
                            </div>
                        </div>
                    </aside>
                </div>
            </article>
        `;
    }

    function renderList(items) {
        if (!elements.list) return;

        if (!Array.isArray(items) || items.length === 0) {
            renderEmptyState('Không có bản ghi phù hợp với bộ lọc hiện tại');
            return;
        }

        elements.list.innerHTML = items.map(renderCard).join('');
    }

    async function loadSuspectedAttacks() {
        if (state.loading) return;
        state.loading = true;
        if (elements.refreshButton) {
            elements.refreshButton.disabled = true;
        }

        try {
            const response = await fetch(`/api/suspected-attacks?status=${encodeURIComponent(state.status)}&limit=40`);
            const payload = await response.json();

            if (!response.ok) {
                throw new Error(payload?.message || 'Không tải được danh sách nghi ngờ');
            }

            state.items = Array.isArray(payload.items) ? payload.items : [];
            updateSummary(payload.summary);
            setCaption(payload.summary);
            renderList(state.items);
            setLastSync();
        } catch (error) {
            console.error(error);
            renderEmptyState(error.message || 'Không thể kết nối MongoDB');
            if (elements.caption) {
                elements.caption.textContent = 'Không tải được dữ liệu nghi ngờ từ MongoDB.';
            }
        } finally {
            state.loading = false;
            if (elements.refreshButton) {
                elements.refreshButton.disabled = false;
            }
        }
    }

    async function submitReview(recordKey, decision, button) {
        if (!recordKey || !decision) return;

        const originalHtml = button?.innerHTML;
        if (button) {
            button.disabled = true;
            button.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Đang lưu';
        }

        try {
            const response = await fetch(`/api/suspected-attacks/${encodeURIComponent(recordKey)}/review`, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                },
                body: JSON.stringify({ decision }),
            });
            const payload = await response.json();

            if (!response.ok) {
                throw new Error(payload?.message || 'Không cập nhật được trạng thái');
            }

            await loadSuspectedAttacks();
        } catch (error) {
            console.error(error);
            window.alert(error.message || 'Không cập nhật được trạng thái');
        } finally {
            if (button) {
                button.disabled = false;
                button.innerHTML = originalHtml;
            }
        }
    }

    elements.filters?.addEventListener('click', (event) => {
        const button = event.target.closest('[data-status]');
        if (!button) return;

        state.status = button.dataset.status || 'pending';
        updateFilterButtons();
        loadSuspectedAttacks();
    });

    elements.list?.addEventListener('click', (event) => {
        const button = event.target.closest('.suspect-action-button');
        if (!button) return;

        const recordKey = button.dataset.recordKey;
        const decision = button.dataset.decision;
        submitReview(recordKey, decision, button);
    });

    elements.refreshButton?.addEventListener('click', () => {
        loadSuspectedAttacks();
    });

    setInterval(() => {
        if (document.visibilityState === 'visible' && !state.loading) {
            loadSuspectedAttacks();
        }
    }, 20000);

    updateFilterButtons();
    loadSuspectedAttacks();
});
