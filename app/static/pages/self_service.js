(() => {
    const pageRoot = document.querySelector('[data-self-service-root]');
    if (!pageRoot) return;

    const resultUrl = pageRoot.dataset.resultUrl || '/self_service_result';
    const transferUrl = pageRoot.dataset.transferUrl || '/self_service_transfer';
    let requestId = (pageRoot.dataset.requestId || '').trim();

    let initialResult = null;
    const initEl = document.getElementById('selfServiceInitialResult');
    if (initEl) {
        try {
            initialResult = JSON.parse(initEl.textContent || 'null');
        } catch {
            initialResult = null;
        }
    }

    const resultBox = document.getElementById('selfServiceResultBox');
    const resultTitle = document.getElementById('selfServiceResultTitle');
    const resultTime = document.getElementById('selfServiceResultTime');
    const resultDetail = document.getElementById('selfServiceResultDetail');
    const transferAlert = document.getElementById('selfServiceTransferAlert');
    const pollTimeoutBar = document.getElementById('selfServicePollTimeoutBar');
    const pollRetryBtn = document.getElementById('selfServicePollRetryBtn');
    const resultResourceBox = document.getElementById('selfServiceResourceBox');
    const resultResourceHint = document.getElementById('selfServiceResourceHint');
    const resultResourceFilterBar = document.getElementById('selfServiceResourceFilterBar');
    const resourceSearchInput = document.getElementById('selfServiceResourceSearch');
    const resourceCountEl = document.getElementById('selfServiceResourceCount');
    const resultResourceList = document.getElementById('selfServiceResourceList');
    const clearResultBtns = document.querySelectorAll('[data-self-service-clear]');
    const openResultBtn = document.getElementById('selfServiceOpenResultBtn');
    const resultModalEl = document.getElementById('selfServiceResultModal');
    const recordSearchInput = document.getElementById('selfServiceRecordSearch');
    const copyPublicBtn = document.getElementById('selfServiceCopyPublicBtn');
    const prefBadge = document.getElementById('selfServicePrefBadge');

    let pollTimer = null;
    let pollCount = 0;
    let activePollToken = 0;
    let activePollController = null;
    let resultModalInstance = null;
    let hasAutoOpenedResultModal = false;
    let currentResultData = null;
    let activeResourceFilter = 'all';

    function formatTime(ts) {
        if (!ts) return '';
        const date = new Date(Number(ts) * 1000);
        if (Number.isNaN(date.getTime())) return '';
        return date.toLocaleString();
    }

    function escapeHtml(value) {
        return String(value ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function setBoxClass(status) {
        if (!resultBox) return;
        resultBox.classList.remove('alert-info', 'alert-success', 'alert-warning', 'alert-danger', 'alert-secondary', 'alert-primary');
        if (status === 'success') resultBox.classList.add('alert-success');
        else if (status === 'partial') resultBox.classList.add('alert-warning');
        else if (status === 'error') resultBox.classList.add('alert-danger');
        else if (status === 'processing') resultBox.classList.add('alert-info');
        else if (status === 'interactive') resultBox.classList.add('alert-primary');
        else resultBox.classList.add('alert-secondary');
    }

    function setTransferAlert(message, level = 'danger') {
        if (!transferAlert) return;
        if (!message) {
            transferAlert.textContent = '';
            transferAlert.className = 'alert d-none py-2 small mb-2 ss-modal-alert';
            return;
        }
        const cls = level === 'success' ? 'alert-success' : (level === 'warning' ? 'alert-warning' : 'alert-danger');
        transferAlert.className = `alert ${cls} py-2 small mb-2 ss-modal-alert`;
        transferAlert.textContent = message;
    }

    function setPollTimeoutVisible(visible) {
        if (!pollTimeoutBar) return;
        pollTimeoutBar.classList.toggle('d-none', !visible);
    }

    function getResultModalInstance() {
        if (!resultModalEl || !window.bootstrap || !window.bootstrap.Modal) return null;
        if (!resultModalInstance) {
            resultModalInstance = new window.bootstrap.Modal(resultModalEl);
        }
        return resultModalInstance;
    }

    function showResultModal(forceOpen = false) {
        if (!resultModalEl) return;
        if (!forceOpen && hasAutoOpenedResultModal) return;
        const modal = getResultModalInstance();
        if (!modal) return;
        modal.show();
        hasAutoOpenedResultModal = true;
    }

    function hideResultModal() {
        const modal = getResultModalInstance();
        if (!modal) return;
        modal.hide();
    }

    function matchLabel(value, trueLabel, falseLabel, unknownLabel = '待判断') {
        if (value === true) return trueLabel;
        if (value === false) return falseLabel;
        return unknownLabel;
    }

    function buildBadge(text, className = 'bg-light text-dark border') {
        return `<span class="badge ${className}">${escapeHtml(text)}</span>`;
    }

    function tokenizeNoteText(text) {
        const raw = String(text || '').trim();
        if (!raw) return [];
        return raw
            .split(/[\n\r,，;；|·•‧・]+|\s+/)
            .map(item => item.trim())
            .filter(item => item && !/^[·•‧・.\-_|/]+$/.test(item))
            .slice(0, 14);
    }

    function badgeClassForToken(token) {
        const lower = String(token || '').toLowerCase();
        if (!lower) return 'bg-light text-dark border';
        if (/(4k|2160|uhd)/.test(lower)) return 'text-bg-primary';
        if (/(1080|720|480)/.test(lower)) return 'text-bg-info';
        if (/(免费|free|^0积分$|^0分$)/.test(lower)) return 'text-bg-success';
        if (/积分|分$/.test(lower)) return 'bg-warning text-dark';
        if (/(杜比|atmos|dolby|dovi|\bdv\b)/.test(lower)) return 'text-bg-dark';
        if (/(web|webrip|web-dl|maxplus|hive)/.test(lower)) return 'bg-secondary-subtle text-secondary-emphasis';
        if (/(s\d{1,2}|第.+季|全\d+季|完结|更新)/i.test(token)) return 'bg-success-subtle text-success-emphasis';
        return 'bg-light text-dark border';
    }

    function renderNoteContent(noteText) {
        const raw = String(noteText || '').trim();
        if (!raw) return '';
        const tokens = tokenizeNoteText(raw);
        if (tokens.length >= 2) {
            return `<div class="d-flex flex-wrap gap-2 mt-2">${tokens.map(token => buildBadge(token, badgeClassForToken(token))).join('')}</div>`;
        }
        return `<div class="ss-note-text">${escapeHtml(raw).replace(/\n/g, '<br>')}</div>`;
    }

    function metaBadge(text, kind = 'neutral') {
        const classes = {
            storage: 'text-bg-primary',
            official_yes: 'text-bg-success',
            official_no: 'bg-secondary-subtle text-secondary-emphasis',
            dolby_yes: 'text-bg-dark',
            dolby_no: 'bg-light text-dark border',
            points_free: 'bg-success-subtle text-success-emphasis border border-success-subtle fw-semibold',
            points_paid: 'bg-warning text-dark border border-warning fw-semibold',
            resolution: 'text-bg-info',
            size: 'bg-primary-subtle text-primary-emphasis border border-primary-subtle',
            match_yes: 'text-bg-success',
            match_no: 'text-bg-danger',
            match_unknown: 'bg-light text-dark border',
            source: 'bg-info-subtle text-info-emphasis border border-info-subtle',
            neutral: 'bg-light text-dark border',
        };
        return buildBadge(text, classes[kind] || classes.neutral);
    }

    function filterResourcesList(resources) {
        const keyword = (resourceSearchInput?.value || '').trim().toLocaleLowerCase();
        return resources.filter(item => {
            if (activeResourceFilter === 'free') {
                if (item.unlock_points === null || item.unlock_points === undefined || Number(item.unlock_points) !== 0) {
                    return false;
                }
            } else if (activeResourceFilter === 'season_match') {
                if (item.season_match !== true) return false;
            }
            if (!keyword) return true;
            const haystack = [
                item.title,
                item.summary,
                item.note_text,
                item.source_label,
                item.resolution_text,
                item.size_text,
                item.storage_guess_label,
            ].join(' ').toLocaleLowerCase();
            return haystack.includes(keyword);
        });
    }

    function renderResources(data) {
        if (!resultResourceBox || !resultResourceList || !resultResourceHint) return;
        const resources = Array.isArray(data && data.resources) ? data.resources : [];
        const meta = (data && data.interactive_meta) || {};
        if (!data || !data.advanced_mode || !resources.length) {
            resultResourceBox.classList.add('d-none');
            if (resultResourceFilterBar) resultResourceFilterBar.classList.add('d-none');
            resultResourceHint.textContent = '';
            resultResourceList.innerHTML = '';
            return;
        }

        const manualSupported = meta.manual_transfer_supported !== false;
        resultResourceBox.classList.remove('d-none');
        resultResourceHint.textContent = meta.storage_label
            ? `当前网盘筛选：${meta.storage_label}。高级模式不会自动转存。`
            : '高级模式不会自动转存。';

        if (resultResourceFilterBar) {
            resultResourceFilterBar.classList.toggle('d-none', resources.length < 4);
        }

        const filtered = filterResourcesList(resources);
        if (resourceCountEl) {
            resourceCountEl.textContent = `显示 ${filtered.length}/${resources.length} 条`;
        }

        if (!filtered.length) {
            resultResourceList.innerHTML = '<div class="text-muted small text-center py-3">没有匹配当前筛选条件的候选资源</div>';
            return;
        }

        resultResourceList.innerHTML = filtered.map((item, index) => {
            const actionStatus = item.last_action_status || '';
            let actionBadge = '';
            if (actionStatus === 'success') actionBadge = '<span class="badge bg-success">已转存</span>';
            else if (actionStatus === 'partial') actionBadge = '<span class="badge bg-warning text-dark">已解析未入库</span>';
            else if (actionStatus === 'error') actionBadge = '<span class="badge bg-danger">最近失败</span>';
            const transferKey = item.slug || item.full_url || '';
            const buttonDisabled = (!transferKey || !manualSupported) ? 'disabled' : '';
            const buttonLabel = manualSupported ? '一键入库' : '当前配置不支持手动转存';
            const buttonClass = manualSupported ? 'btn-success' : 'btn-outline-secondary';
            const noteHtml = renderNoteContent(item.note_text);
            const actionNote = item.last_action_note
                ? `<div class="ss-resource-action-note mt-1 text-md-end">${escapeHtml(item.last_action_note)}</div>`
                : '';
            const pointsBadge = item.unlock_points !== null && item.unlock_points !== undefined
                ? metaBadge(`积分: ${item.unlock_points}`, Number(item.unlock_points) === 0 ? 'points_free' : 'points_paid')
                : '';
            const sourceBadge = item.source_label ? metaBadge(`来源: ${item.source_label}`, 'source') : '';
            const resolutionBadge = item.resolution_text ? metaBadge(`分辨率: ${item.resolution_text}`, 'resolution') : '';
            const sizeBadge = item.size_text ? metaBadge(`体积: ${item.size_text}`, 'size') : '';
            const seasonBadge = item.season_match !== null && item.season_match !== undefined
                ? metaBadge(`季匹配: ${matchLabel(item.season_match, '匹配', '不匹配')}`, item.season_match === true ? 'match_yes' : 'match_no')
                : '';
            const resolutionMatchBadge = item.resolution_match !== null && item.resolution_match !== undefined
                ? metaBadge(`分辨率匹配: ${matchLabel(item.resolution_match, '匹配', '不匹配')}`, item.resolution_match === true ? 'match_yes' : 'match_no')
                : '';
            return `
                <div class="card shadow-sm border-0 ss-resource-card">
                    <div class="card-body p-3">
                        <div class="d-flex flex-column flex-md-row justify-content-between align-items-start gap-3">
                            <div class="flex-grow-1 min-w-0">
                                <div class="fw-semibold ss-resource-title">${index + 1}. ${escapeHtml(item.title || '未命名资源')}</div>
                                ${item.summary ? `<div class="text-muted small mt-1">${escapeHtml(item.summary)}</div>` : ''}
                                ${noteHtml}
                                <div class="d-flex flex-wrap gap-2 mt-2">
                                    ${sourceBadge}
                                    ${metaBadge(`网盘: ${item.storage_guess_label || '待解析'}`, 'storage')}
                                    ${metaBadge(`官方: ${item.official ? '是' : '否'}`, item.official ? 'official_yes' : 'official_no')}
                                    ${metaBadge(`杜比: ${item.is_dolby ? '是' : '否'}`, item.is_dolby ? 'dolby_yes' : 'dolby_no')}
                                    ${pointsBadge}
                                    ${resolutionBadge}
                                    ${sizeBadge}
                                    ${seasonBadge}
                                    ${resolutionMatchBadge}
                                </div>
                            </div>
                            <div class="d-flex flex-column align-items-stretch align-items-md-end gap-2 ss-resource-actions">
                                ${actionBadge ? `<div class="text-md-end">${actionBadge}</div>` : ''}
                                <button type="button" class="btn ${buttonClass} btn-sm w-100" data-self-service-transfer data-slug="${escapeHtml(item.slug || '')}" data-full-url="${escapeHtml(item.full_url || '')}" ${buttonDisabled}>${buttonLabel}</button>
                                ${actionNote}
                            </div>
                        </div>
                    </div>
                </div>
            `;
        }).join('');
    }

    function manualTransfer(slug, fullUrl, button) {
        if (!requestId || (!slug && !fullUrl)) return;
        setTransferAlert('');
        const originalText = button.textContent;
        button.disabled = true;
        button.textContent = '转存中...';
        fetch(transferUrl, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ rid: requestId, slug, full_url: fullUrl }),
        })
            .then(async response => {
                const data = await response.json().catch(() => ({}));
                if (!response.ok) {
                    throw new Error(data.message || '手动转存失败');
                }
                return data;
            })
            .then(data => {
                if (data.result) {
                    renderResult(data.result);
                }
                if (data.success) {
                    setTransferAlert(data.message || '转存成功。', 'success');
                } else {
                    setTransferAlert(data.message || '手动转存未完成。', data.resolved ? 'warning' : 'danger');
                }
            })
            .catch(error => {
                setTransferAlert(error?.message || '手动转存失败，请稍后重试。', 'danger');
            })
            .finally(() => {
                if (button.isConnected) {
                    button.disabled = false;
                    button.textContent = originalText;
                }
            });
    }

    if (resultResourceList) {
        resultResourceList.addEventListener('click', event => {
            const btn = event.target.closest('[data-self-service-transfer]');
            if (!btn) return;
            manualTransfer(btn.getAttribute('data-slug') || '', btn.getAttribute('data-full-url') || '', btn);
        });
    }

    function renderResult(data) {
        if (!data || !resultBox) return;
        currentResultData = data;
        resultBox.classList.remove('d-none');
        setBoxClass(data.status);
        if (resultTitle) resultTitle.textContent = data.message || '处理中...';
        if (resultTime) resultTime.textContent = data.updated_at ? `更新时间: ${formatTime(data.updated_at)}` : '';
        if (resultDetail) {
            if (data.detail) {
                resultDetail.classList.remove('d-none');
                resultDetail.textContent = data.detail;
            } else {
                resultDetail.classList.add('d-none');
                resultDetail.textContent = '';
            }
        }
        if (data.status && data.status !== 'processing') {
            setPollTimeoutVisible(false);
        }
        renderResources(data);
        if (openResultBtn) openResultBtn.classList.remove('d-none');
        showResultModal();
    }

    function stripResultQueryFromUrl() {
        try {
            const url = new URL(window.location.href);
            if (!url.searchParams.has('rid')) return;
            url.searchParams.delete('rid');
            const next = url.pathname + (url.searchParams.toString() ? `?${url.searchParams.toString()}` : '') + url.hash;
            window.history.replaceState({}, '', next);
        } catch {
            // ignore
        }
    }

    function cancelPendingPoll() {
        activePollToken += 1;
        if (pollTimer) {
            window.clearTimeout(pollTimer);
            pollTimer = null;
        }
        if (activePollController) {
            try {
                activePollController.abort();
            } catch {
                // ignore
            }
            activePollController = null;
        }
    }

    function clearCurrentResult() {
        cancelPendingPoll();
        requestId = '';
        currentResultData = null;
        pollCount = 0;
        activeResourceFilter = 'all';
        if (resourceSearchInput) resourceSearchInput.value = '';
        document.querySelectorAll('[data-ss-resource-filter]').forEach(btn => {
            btn.classList.toggle('active', btn.dataset.ssResourceFilter === 'all');
        });
        setTransferAlert('');
        setPollTimeoutVisible(false);
        if (resultBox) resultBox.classList.add('d-none');
        if (resultTitle) resultTitle.textContent = '处理中';
        if (resultTime) resultTime.textContent = '';
        if (resultDetail) resultDetail.textContent = '';
        if (resultResourceHint) resultResourceHint.textContent = '';
        if (resultResourceList) resultResourceList.innerHTML = '';
        if (resultResourceBox) resultResourceBox.classList.add('d-none');
        if (resultResourceFilterBar) resultResourceFilterBar.classList.add('d-none');
        hideResultModal();
        hasAutoOpenedResultModal = false;
        if (openResultBtn) openResultBtn.classList.add('d-none');
        stripResultQueryFromUrl();
    }

    function scheduleNextPoll(token) {
        if (token !== activePollToken || !requestId || document.hidden) return;
        if (pollCount >= 60) {
            setPollTimeoutVisible(true);
            return;
        }
        pollTimer = window.setTimeout(() => pollResult(token), 3000);
    }

    function pollResult(token) {
        if (token !== activePollToken || !requestId || document.hidden) return;
        if (activePollController) {
            try {
                activePollController.abort();
            } catch {
                // ignore
            }
        }
        const controller = new AbortController();
        activePollController = controller;
        pollCount += 1;
        const sep = resultUrl.includes('?') ? '&' : '?';
        fetch(`${resultUrl}${sep}rid=${encodeURIComponent(requestId)}`, {
            headers: { Accept: 'application/json' },
            signal: controller.signal,
        })
            .then(response => (response.ok ? response.json() : null))
            .then(data => {
                if (token !== activePollToken) return;
                if (!data || !data.found) {
                    scheduleNextPoll(token);
                    return;
                }
                renderResult(data);
                if (data.status && data.status !== 'processing') {
                    setPollTimeoutVisible(false);
                    return;
                }
                scheduleNextPoll(token);
            })
            .catch(err => {
                if (token !== activePollToken || err?.name === 'AbortError') return;
                scheduleNextPoll(token);
            })
            .finally(() => {
                if (activePollController === controller) activePollController = null;
            });
    }

    function startPollingCurrentResult() {
        if (!requestId) return;
        cancelPendingPoll();
        pollCount = 0;
        setPollTimeoutVisible(false);
        const token = activePollToken;
        if (!document.hidden) {
            pollResult(token);
        }
    }

    function openResultFromRecord(rid) {
        const targetRid = String(rid || '').trim();
        if (!targetRid) return;
        requestId = targetRid;
        currentResultData = null;
        hasAutoOpenedResultModal = false;
        activeResourceFilter = 'all';
        if (resourceSearchInput) resourceSearchInput.value = '';
        document.querySelectorAll('[data-ss-resource-filter]').forEach(btn => {
            btn.classList.toggle('active', btn.dataset.ssResourceFilter === 'all');
        });
        setTransferAlert('');
        setPollTimeoutVisible(false);
        if (openResultBtn) openResultBtn.classList.remove('d-none');
        if (resultBox) {
            resultBox.classList.remove('d-none');
            setBoxClass('processing');
        }
        if (resultTitle) resultTitle.textContent = '正在加载申请结果...';
        if (resultTime) resultTime.textContent = '';
        if (resultDetail) {
            resultDetail.classList.add('d-none');
            resultDetail.textContent = '';
        }
        if (resultResourceHint) resultResourceHint.textContent = '';
        if (resultResourceList) resultResourceList.innerHTML = '';
        if (resultResourceBox) resultResourceBox.classList.add('d-none');
        if (resultResourceFilterBar) resultResourceFilterBar.classList.add('d-none');
        showResultModal(true);
        startPollingCurrentResult();
    }

    function updatePrefBadge() {
        if (!prefBadge) return;
        const resSelect = document.querySelector('select[name="resolution"]');
        const dolbySelect = document.querySelector('select[name="dolby_preference"]');
        const parts = [];
        if (resSelect && resSelect.value && resSelect.value !== 'any') {
            parts.push(resSelect.options[resSelect.selectedIndex]?.text || resSelect.value);
        }
        if (dolbySelect && dolbySelect.value && dolbySelect.value !== 'any') {
            parts.push(dolbySelect.options[dolbySelect.selectedIndex]?.text || dolbySelect.value);
        }
        if (parts.length) {
            prefBadge.textContent = parts.join(' · ');
            prefBadge.className = 'badge bg-primary-subtle text-primary-emphasis';
        } else {
            prefBadge.textContent = '默认';
            prefBadge.className = 'badge bg-secondary-subtle text-secondary-emphasis';
        }
    }

    function filterRecentRecords() {
        if (!recordSearchInput) return;
        const query = recordSearchInput.value.trim().toLocaleLowerCase();
        const items = document.querySelectorAll('.ss-record-item');
        let visibleCount = 0;
        items.forEach(item => {
            const text = (item.textContent || '').toLocaleLowerCase();
            const show = !query || text.includes(query);
            item.classList.toggle('d-none', !show);
            if (show) visibleCount += 1;
        });
        const emptyHint = document.getElementById('selfServiceRecordEmpty');
        if (emptyHint) {
            emptyHint.classList.toggle('d-none', !query || visibleCount > 0);
        }
    }

    function copyTextToClipboard(text) {
        if (navigator.clipboard && window.isSecureContext) {
            return navigator.clipboard.writeText(text);
        }
        return new Promise((resolve, reject) => {
            try {
                const input = document.createElement('textarea');
                input.value = text;
                input.style.position = 'fixed';
                input.style.left = '-9999px';
                document.body.appendChild(input);
                input.focus();
                input.select();
                const ok = document.execCommand('copy');
                document.body.removeChild(input);
                if (ok) resolve();
                else reject(new Error('copy failed'));
            } catch (err) {
                reject(err);
            }
        });
    }

    if (initialResult) {
        document.getElementById('selfServiceFallbackCard')?.classList.add('d-none');
        renderResult(initialResult);
        stripResultQueryFromUrl();
    } else if (requestId && openResultBtn) {
        openResultBtn.classList.remove('d-none');
    }
    if (requestId && (!initialResult || initialResult.status === 'processing')) {
        startPollingCurrentResult();
    }

    openResultBtn?.addEventListener('click', () => showResultModal(true));
    pollRetryBtn?.addEventListener('click', () => startPollingCurrentResult());
    clearResultBtns.forEach(btn => btn.addEventListener('click', clearCurrentResult));

    resourceSearchInput?.addEventListener('input', () => {
        if (currentResultData) renderResources(currentResultData);
    });
    document.querySelectorAll('[data-ss-resource-filter]').forEach(btn => {
        btn.addEventListener('click', () => {
            activeResourceFilter = btn.dataset.ssResourceFilter || 'all';
            document.querySelectorAll('[data-ss-resource-filter]').forEach(item => {
                item.classList.toggle('active', item === btn);
            });
            if (currentResultData) renderResources(currentResultData);
        });
    });

    document.querySelector('select[name="resolution"]')?.addEventListener('change', updatePrefBadge);
    document.querySelector('select[name="dolby_preference"]')?.addEventListener('change', updatePrefBadge);
    updatePrefBadge();

    recordSearchInput?.addEventListener('input', filterRecentRecords);

    copyPublicBtn?.addEventListener('click', () => {
        const url = copyPublicBtn.dataset.copyUrl || '';
        if (!url) return;
        const originalHtml = copyPublicBtn.innerHTML;
        copyTextToClipboard(url)
            .then(() => {
                copyPublicBtn.innerHTML = '<i class="bi bi-check2 me-1"></i>已复制';
                window.setTimeout(() => { copyPublicBtn.innerHTML = originalHtml; }, 1800);
            })
            .catch(() => {
                copyPublicBtn.innerHTML = '<i class="bi bi-exclamation-circle me-1"></i>复制失败';
                window.setTimeout(() => { copyPublicBtn.innerHTML = originalHtml; }, 1800);
            });
    });

    document.addEventListener('click', event => {
        const btn = event.target.closest('[data-self-service-open-rid]');
        if (!btn) return;
        openResultFromRecord(btn.getAttribute('data-self-service-open-rid') || '');
    });

    document.addEventListener('submit', event => {
        const form = event.target.closest('form[data-confirm-text]');
        if (form) {
            const text = form.dataset.confirmText || '';
            if (text && !window.confirm(text)) {
                event.preventDefault();
                return;
            }
        }
        const submitForm = event.target.closest('form[data-ss-submit-lock]');
        if (submitForm && !event.defaultPrevented) {
            const submitBtn = submitForm.querySelector('button[type="submit"]');
            if (submitBtn && !submitBtn.disabled) {
                submitBtn.disabled = true;
                submitBtn.textContent = '提交中...';
            }
        }
    });

    document.addEventListener('visibilitychange', () => {
        if (document.hidden) {
            if (pollTimer) {
                window.clearTimeout(pollTimer);
                pollTimer = null;
            }
            return;
        }
        if (requestId && (!currentResultData || currentResultData.status === 'processing')) {
            pollResult(activePollToken);
        }
    });

    window.addEventListener('beforeunload', cancelPendingPoll);
})();
