const _embyBootNode = document.getElementById('embyManageBootData');
const EMBY_BOOT = _embyBootNode ? JSON.parse(_embyBootNode.textContent || '{}') : {};

document.addEventListener('DOMContentLoaded', () => {
    const libraryLabel = document.getElementById('embyGapFillLibraryLabel');
    const libraryInputs = Array.from(document.querySelectorAll(
        '#embyGapFillSettingsForm input[name="drama_emby_gap_fill_library_id"]'
    ));
    if (!libraryLabel || !libraryInputs.length) {
        return;
    }

    const updateLibraryLabel = () => {
        const selected = libraryInputs.filter((input) => input.checked);
        if (!selected.length) {
            libraryLabel.textContent = '全部媒体库';
        } else if (selected.length === 1) {
            libraryLabel.textContent = selected[0].dataset.libraryName || '已选 1 个媒体库';
        } else {
            libraryLabel.textContent = `已选 ${selected.length} 个媒体库`;
        }
    };

    libraryInputs.forEach((input) => input.addEventListener('change', updateLibraryLabel));
    updateLibraryLabel();
});

document.addEventListener('DOMContentLoaded', () => {
    const initialRunning = Boolean(EMBY_BOOT.initialRunning);
    if (!initialRunning) {
        return;
    }
    const statusElement = document.getElementById('embyGapFillLiveStatus');
    const messageElement = document.getElementById('embyGapFillLiveMessage');
    const summaryElement = document.getElementById('embyGapFillLiveSummary');
    const settingsForm = document.getElementById('embyGapFillSettingsForm');
    let settingsDirty = false;
    if (settingsForm) {
        const markDirty = () => { settingsDirty = true; };
        settingsForm.addEventListener('change', markDirty);
        settingsForm.addEventListener('input', markDirty);
    }
    let polling = false;
    let pollTimer = null;

    const pollGapFillStatus = async () => {
        if (polling) {
            return;
        }
        polling = true;
        try {
            const response = await fetch(EMBY_BOOT.gapFillStatusUrl || '/api/emby/gap_fill/status', {
                headers: {'Accept': 'application/json', 'X-Requested-With': 'XMLHttpRequest'},
                cache: 'no-store',
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok || typeof payload !== 'object' || !('running' in payload)) {
                throw new Error(payload.message || `HTTP ${response.status}`);
            }
            if (statusElement) {
                statusElement.textContent = payload.paused
                    ? '已暂停'
                    : (payload.pause_requested ? '正在暂停' : (payload.running ? '运行中' : (payload.status || '空闲')));
            }
            if (messageElement) {
                messageElement.textContent = payload.message || '暂无执行记录';
            }
            if (summaryElement) {
                const summary = payload.summary || {};
                summaryElement.textContent = `扫描 ${summary.scanned || 0}，缺集剧 ${summary.series_with_missing || 0}，缺季 ${summary.missing || 0}，共缺 ${summary.missing_episodes || 0} 集，待提交 ${summary.pending || 0}`;
            }
            if (!payload.running) {
                if (pollTimer) {
                    window.clearInterval(pollTimer);
                }
                if (settingsDirty && messageElement) {
                    const hint = document.createElement('button');
                    hint.type = 'button';
                    hint.className = 'btn btn-link btn-sm p-0 ms-2 align-baseline';
                    hint.textContent = '任务已完成，点击刷新（当前表单有未保存修改）';
                    hint.addEventListener('click', () => window.location.reload());
                    messageElement.appendChild(hint);
                } else {
                    window.location.reload();
                }
            }
        } catch (error) {
            if (messageElement) {
                messageElement.textContent = `状态刷新失败：${error.message || error}`;
            }
        } finally {
            polling = false;
        }
    };

    pollTimer = window.setInterval(pollGapFillStatus, 2500);
    void pollGapFillStatus();
    window.addEventListener('pagehide', () => {
        if (pollTimer) {
            window.clearInterval(pollTimer);
        }
    }, {once: true});
});

document.addEventListener('DOMContentLoaded', () => {
    const roleLocalizationRunForm = document.getElementById('roleLocalizationRunForm');
    const roleLocalizationSettingsForm = document.getElementById('roleLocalizationSettingsForm');
    const aiTestBtn = document.getElementById('roleLocalizationAiTestBtn');
    const aiTestResult = document.getElementById('roleLocalizationAiTestResult');

    if (roleLocalizationRunForm && roleLocalizationSettingsForm) {
        roleLocalizationRunForm.addEventListener('submit', () => {
            roleLocalizationRunForm.querySelectorAll('[data-role-settings-copy]').forEach((el) => el.remove());
            const formData = new FormData(roleLocalizationSettingsForm);
            for (const [name, value] of formData.entries()) {
                if (name === 'action') {
                    continue;
                }
                const input = document.createElement('input');
                input.type = 'hidden';
                input.name = name;
                input.value = value;
                input.dataset.roleSettingsCopy = '1';
                roleLocalizationRunForm.appendChild(input);
            }
        });
    }

    if (!roleLocalizationSettingsForm || !aiTestBtn || !aiTestResult) {
        return;
    }

    function setAiTestResult(text, tone = '') {
        aiTestResult.classList.remove('is-success', 'is-danger', 'is-loading');
        if (tone) {
            aiTestResult.classList.add(`is-${tone}`);
        }
        aiTestResult.textContent = text || '';
    }

    function roleAiPayload() {
        const formData = new FormData(roleLocalizationSettingsForm);
        return {
            ai_base_url: formData.get('drama_emby_role_ai_base_url') || '',
            ai_api_key: formData.get('drama_emby_role_ai_api_key') || '',
            ai_model: formData.get('drama_emby_role_ai_model') || '',
            ai_timeout_seconds: formData.get('drama_emby_role_ai_timeout_seconds') || '',
            ai_retry_times: formData.get('drama_emby_role_ai_retry_times') || '',
            ai_skip_tls_verify: formData.get('drama_emby_role_ai_skip_tls_verify') === 'on',
            english_role_strategy: formData.get('drama_emby_role_english_strategy') || 'keep',
        };
    }

    aiTestBtn.addEventListener('click', async () => {
        const originalHtml = aiTestBtn.innerHTML;
        aiTestBtn.disabled = true;
        aiTestBtn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>测试中...';
        setAiTestResult('正在测试 AI 翻译...', 'loading');
        try {
            const response = await fetch(EMBY_BOOT.roleLocalizationTestAiUrl || '/api/emby/role_localization/test_ai', {
                method: 'POST',
                headers: {
                    'Accept': 'application/json',
                    'Content-Type': 'application/json',
                    'X-Requested-With': 'XMLHttpRequest',
                },
                body: JSON.stringify(roleAiPayload()),
            });
            const data = await response.json().catch(() => ({}));
            if (!response.ok || data.success === false) {
                throw new Error(data.message || data.error || `HTTP ${response.status}`);
            }
            const seconds = Number.isFinite(Number(data.elapsed_ms)) ? ` · ${(Number(data.elapsed_ms) / 1000).toFixed(1)}s` : '';
            const streamText = data.stream_used ? ' · 流式兼容' : '';
            setAiTestResult(`${data.message || 'AI 翻译可用'}${streamText}${seconds}`, 'success');
        } catch (error) {
            setAiTestResult(`AI 翻译不可用：${error.message || error}`, 'danger');
        } finally {
            aiTestBtn.disabled = false;
            aiTestBtn.innerHTML = originalHtml;
        }
    });
});

document.addEventListener('DOMContentLoaded', () => {
    const scanForm = document.querySelector('[data-emby-scan-form]');
    if (!scanForm) {
        return;
    }
    const scanButton = scanForm.querySelector('[data-emby-scan-button]');
    const scanLabel = scanForm.querySelector('[data-emby-scan-label]');
    const scanIcon = scanForm.querySelector('[data-emby-scan-icon]');
    const scanStatus = document.getElementById('embyScanStatus');
    const scanStatusText = document.getElementById('embyScanStatusText');
    const yearMode = scanForm.querySelector('[data-emby-year-mode]');
    const yearControls = Array.from(scanForm.querySelectorAll('[data-emby-year-control]'));
    const isOrganizeTab = EMBY_BOOT.activeTab === 'organize';
    const isLowRatingTab = EMBY_BOOT.activeTab === 'low_rating';
    const deleteAuthConfigured = Boolean(EMBY_BOOT.deleteAuthConfigured);
    const scanStopForm = document.getElementById('embyScanStopForm');
    const duplicateScanState = EMBY_BOOT.duplicateScanState || {};
    let duplicateScanPollTimer = null;
    let dupStatusPolling = false;

    function currentManagePath() {
        const path = window.location.pathname || '';
        return path || EMBY_BOOT.embyManageUrl || '/emby_manage';
    }

    function defaultScanStatusUrl() {
        const query = window.location.search || '';
        const currentPath = (window.location.pathname || '').replace(/\/+$/, '');
        if (currentPath) {
            const replacedPath = currentPath.replace(/\/(?:emby|emby_manage)$/i, '/emby_scan_status');
            if (replacedPath !== currentPath) {
                return `${replacedPath}${query}`;
            }
        }
        return `${EMBY_BOOT.embyScanStatusUrl || "/emby_manage_scan_status"}${query}`;
    }

    function statusUrlWithCurrentPrefix(rawUrl) {
        const text = String(rawUrl || '').trim();
        if (!text) {
            return defaultScanStatusUrl();
        }
        try {
            const parsed = new URL(text, window.location.origin);
            let path = parsed.pathname || '';
            const currentPath = (window.location.pathname || '').replace(/\/+$/, '');
            const currentMatch = currentPath.match(/^(.*)\/(?:emby|emby_manage)$/i);
            const prefix = currentMatch ? currentMatch[1] : '';
            if (prefix && /^\/(?:emby_scan_status|emby_manage_scan_status)$/i.test(path)) {
                path = `${prefix}${path}`;
            }
            if (!path) {
                return defaultScanStatusUrl();
            }
            return `${path}${parsed.search || ''}`;
        } catch (_) {
            return defaultScanStatusUrl();
        }
    }

    let duplicateScanStatusUrl = statusUrlWithCurrentPrefix(EMBY_BOOT.duplicateScanStatusUrl || '');

    function updateYearControls() {
        const mode = yearMode?.value || '';
        for (const item of yearControls) {
            const visible = item.dataset.embyYearControl === mode;
            item.classList.toggle('d-none', !visible);
            item.disabled = !visible;
        }
    }

    updateYearControls();
    if (yearMode) {
        yearMode.addEventListener('change', updateYearControls);
    }

    function selectedYearLabel() {
        const mode = yearMode?.value || '';
        if (mode === 'exact') {
            const year = scanForm.querySelector('[name="duplicate_year"]')?.value || '';
            return year ? ` · ${year} 年` : '';
        }
        if (mode === 'range') {
            const start = scanForm.querySelector('[name="duplicate_year_from"]')?.value || '';
            const end = scanForm.querySelector('[name="duplicate_year_to"]')?.value || '';
            return (start || end) ? ` · ${start || '1900'}-${end || '至今'} 年` : '';
        }
        if (mode === 'exclude') {
            const excluded = scanForm.querySelector('[name="duplicate_exclude_years"]')?.value || '';
            return excluded.trim() ? ` · 排除 ${excluded.trim()}` : '';
        }
        return '';
    }

    function selectedLibraryLabel() {
        const checked = Array.from(scanForm.querySelectorAll('input[name="library_id"]:checked'));
        const yearLabel = selectedYearLabel();
        if (!checked.length) {
            return `全部媒体库${yearLabel}`;
        }
        return `${checked.length} 个媒体库${yearLabel}`;
    }

    function redirectUrlWithCurrentPrefix(rawUrl) {
        const text = String(rawUrl || '').trim();
        if (!text) return '';
        try {
            const parsed = new URL(text, window.location.origin);
            let path = parsed.pathname || '';
            const currentPath = (window.location.pathname || '').replace(/\/+$/, '');
            const currentMatch = currentPath.match(/^(.*)\/(?:emby|emby_manage)$/i);
            const prefix = currentMatch ? currentMatch[1] : '';
            if (prefix && /^\/(?:emby|emby_manage)$/i.test(path)) {
                path = `${prefix}${path}`;
            }
            return `${path}${parsed.search || ''}`;
        } catch (_) {
            return text;
        }
    }

    function setScanStopVisible(visible) {
        if (scanStopForm) {
            scanStopForm.classList.toggle('d-none', !visible);
        }
    }

    scanForm.addEventListener('submit', async (event) => {
        event.preventDefault();
        if (scanButton) {
            scanButton.disabled = true;
        }
        if (scanLabel) {
            scanLabel.textContent = isOrganizeTab ? '搜索中...' : (isLowRatingTab ? '筛选中...' : '扫描中...');
        }
        if (scanIcon) {
            scanIcon.className = 'bi bi-hourglass-split me-1';
        }
        const actionDesc = isOrganizeTab ? '正在搜索' : (isLowRatingTab ? '正在筛选低评分媒体' : '正在扫描');
        const detailHint = isLowRatingTab ? '，正在读取评分数据，请稍候...' : '，会逐个读取媒体详情，请稍候...';
        showInlineStatus(`${actionDesc} ${selectedLibraryLabel()}${detailHint}`, 'loading');
        try {
            const response = await fetch(currentManagePath(), {
                method: 'POST',
                body: new URLSearchParams(new FormData(scanForm)),
                keepalive: true,
                headers: {
                    'X-Requested-With': 'XMLHttpRequest',
                    'Accept': 'application/json',
                    'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8',
                },
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok || payload.success === false) {
                throw new Error(payload.message || payload.error || `HTTP ${response.status}`);
            }
            if (payload.status_url) {
                duplicateScanStatusUrl = statusUrlWithCurrentPrefix(payload.status_url);
            }
            if (payload.redirect_url) {
                window.history.replaceState({}, '', redirectUrlWithCurrentPrefix(payload.redirect_url));
            }
            setScanStopVisible(true);
            showInlineStatus(payload.message || '扫描正在后台运行，切换页面不会中断。', 'loading');
            startDuplicateScanPolling();
        } catch (error) {
            setScanStopVisible(false);
            showInlineStatus(`启动扫描失败：${error.message || error}`, 'danger');
            if (scanButton) {
                scanButton.disabled = false;
            }
            if (scanLabel) {
                scanLabel.textContent = isOrganizeTab ? '搜索媒体' : (isLowRatingTab ? '开始筛选' : '重新扫描');
            }
            if (scanIcon) {
                scanIcon.className = isLowRatingTab ? 'bi bi-search me-1' : 'bi bi-arrow-clockwise me-1';
            }
        }
    });

    if (scanStopForm) {
        scanStopForm.addEventListener('submit', async (event) => {
            event.preventDefault();
            const confirmText = scanStopForm.getAttribute('data-confirm-text') || '确认停止当前扫描吗？';
            if (!window.confirm(confirmText)) {
                return;
            }
            const stopBtn = scanStopForm.querySelector('button[type="submit"]');
            if (stopBtn) stopBtn.disabled = true;
            try {
                const bodyParams = new URLSearchParams(new FormData(scanForm));
                bodyParams.set('action', 'stop_emby_scan');
                const response = await fetch(currentManagePath(), {
                    method: 'POST',
                    body: bodyParams,
                    headers: {
                        'X-Requested-With': 'XMLHttpRequest',
                        'Accept': 'application/json',
                        'Content-Type': 'application/x-www-form-urlencoded;charset=UTF-8',
                    },
                });
                const payload = await response.json().catch(() => ({}));
                showInlineStatus(payload.message || '已请求停止扫描。', 'loading');
            } catch (error) {
                showInlineStatus(`停止扫描失败：${error.message || error}`, 'danger');
            } finally {
                if (stopBtn) stopBtn.disabled = false;
            }
        });
    }

    function setScanButtonRunning() {
        if (scanButton) {
            scanButton.disabled = true;
        }
        if (scanLabel) {
            scanLabel.textContent = isOrganizeTab ? '搜索中...' : (isLowRatingTab ? '筛选中...' : '扫描中...');
        }
        if (scanIcon) {
            scanIcon.className = 'bi bi-hourglass-split me-1';
        }
        setScanStopVisible(true);
    }

    function scanStatusUrl() {
        return duplicateScanStatusUrl || defaultScanStatusUrl();
    }

    function startDuplicateScanPolling() {
        setScanButtonRunning();
        if (duplicateScanPollTimer) {
            clearInterval(duplicateScanPollTimer);
        }
        duplicateScanPollTimer = setInterval(() => {
            if (dupStatusPolling) {
                return;
            }
            dupStatusPolling = true;
            fetch(scanStatusUrl(), { headers: { 'Accept': 'application/json' }, cache: 'no-store' })
                .then((response) => response.json())
                .then((payload) => {
                    if (!payload || !payload.found) {
                        return;
                    }
                    const message = payload.message || (payload.status === 'running' ? '扫描正在后台运行，切换页面不会中断。' : '');
                    if (payload.status === 'running') {
                        showInlineStatus(message, 'loading');
                        return;
                    }
                    clearInterval(duplicateScanPollTimer);
                    duplicateScanPollTimer = null;
                    setScanStopVisible(false);
                    showInlineStatus(
                        message || (payload.status === 'success' ? '扫描完成。' : (payload.status === 'stopped' ? '扫描已停止。' : '扫描失败。')),
                        payload.status === 'success' ? 'success' : 'danger'
                    );
                    const nextUrl = redirectUrlWithCurrentPrefix(payload.redirect_url) || window.location.href;
                    window.location.href = nextUrl;
                })
                .catch(() => {})
                .finally(() => {
                    dupStatusPolling = false;
                });
        }, 3000);
    }

    window.addEventListener('pagehide', () => {
        if (duplicateScanPollTimer) {
            clearInterval(duplicateScanPollTimer);
            duplicateScanPollTimer = null;
        }
    }, { once: true });

    if (duplicateScanState && duplicateScanState.status === 'running') {
        startDuplicateScanPolling();
    }

    const bulkForm = document.getElementById('embyBulkDeleteForm');
    const bulkButton = document.getElementById('embyBulkDeleteButton');
    const selectedCountEl = document.getElementById('embySelectedVersionCount');
    const ruleApplyButton = document.getElementById('embyRuleApplyButton');
    const ruleClearButton = document.getElementById('embyRuleClearButton');
    const filterApplyButton = document.getElementById('embyFilterApplyButton');
    const filterClearButton = document.getElementById('embyFilterClearButton');
    const dupAccordion = document.getElementById('embyDuplicateAccordion');
    const isLazyDupMode = Boolean(dupAccordion && dupAccordion.dataset.embyDupLazy === '1');
    const dupPagination = document.getElementById('embyDupPagination');
    const dupPagePrevBtn = document.getElementById('embyDupPagePrevious');
    const dupPageNextBtn = document.getElementById('embyDupPageNext');
    const dupPageInfoEl = document.getElementById('embyDupPageInfo');
    const dupPageRangeEl = document.getElementById('embyDupPageRange');
    const dupSearchInput = document.getElementById('embyDuplicateSearch');
    const dupExpandAllBtn = document.getElementById('embyDupExpandAll');
    const dupCollapseAllBtn = document.getElementById('embyDupCollapseAll');
    const dupSourceRules = Array.isArray(EMBY_BOOT.duplicateSourceRules) ? EMBY_BOOT.duplicateSourceRules : [];
    const DUP_PAGE_SIZE = 30;
    const DUP_GROUP_ROW_BATCH = 100;
    const selectedVersions = new Map();
    const loadedGroups = new Map();
    const groupRenderedLimits = new Map();
    let dupGroupSummaries = [];
    let dupCurrentPage = 1;
    let dupTotalPages = 1;
    let dupActiveFilter = null;
    let dupSearchTimer = null;
    let dupPageRequestSeq = 0;
    let dupDataVersion = 0;
    let dupDeleteBusy = false;

    function buildDupApiUrl(rawUrl, fallbackPath) {
        const baseRaw = String(rawUrl || fallbackPath || '').trim() || fallbackPath;
        const statusHref = scanStatusUrl();
        let search = '';
        try {
            search = new URL(statusHref, window.location.origin).search || '';
        } catch (_) {
            search = window.location.search || '';
        }
        let path = baseRaw;
        try {
            const parsed = new URL(baseRaw, window.location.origin);
            path = parsed.pathname || fallbackPath;
            const currentPath = (window.location.pathname || '').replace(/\/+$/, '');
            const currentMatch = currentPath.match(/^(.*)\/(?:emby|emby_manage)$/i);
            const prefix = currentMatch ? currentMatch[1] : '';
            if (prefix && path.startsWith('/api/') && !path.startsWith(`${prefix}/`)) {
                path = `${prefix}${path}`;
            }
        } catch (_) {
            path = fallbackPath;
        }
        return `${path}${search}`;
    }

    function getVersionCheckboxes() {
        return Array.from(document.querySelectorAll('[data-emby-version-checkbox]'));
    }

    function syncGroupSelectedBadges() {
        if (!dupAccordion) {
            return;
        }
        const counts = new Map();
        selectedVersions.forEach((entry) => {
            const gkey = entry && entry.groupKey ? entry.groupKey : '';
            if (gkey) {
                counts.set(gkey, (counts.get(gkey) || 0) + 1);
            }
        });
        dupAccordion.querySelectorAll('.accordion-item[data-emby-group-key]').forEach((itemEl) => {
            const badge = itemEl.querySelector('[data-emby-group-selected-badge]');
            if (!badge) {
                return;
            }
            const count = counts.get(itemEl.dataset.embyGroupKey || '') || 0;
            badge.textContent = count > 0 ? `已选 ${count}` : '';
            badge.classList.toggle('d-none', count <= 0);
        });
    }

    function updateBulkState() {
        const count = isLazyDupMode
            ? selectedVersions.size
            : getVersionCheckboxes().filter((item) => item.checked).length;
        if (selectedCountEl) {
            selectedCountEl.textContent = String(count);
        }
        if (bulkButton) {
            bulkButton.disabled = count <= 0 || !deleteAuthConfigured;
            if (!deleteAuthConfigured) {
                bulkButton.title = '请先配置 Emby 删除认证';
            } else {
                bulkButton.removeAttribute('title');
            }
        }
        if (isLazyDupMode) {
            syncGroupSelectedBadges();
        }
        return count;
    }

    function showInlineStatus(text, tone = 'info') {
        if (!scanStatus || !scanStatusText) {
            return;
        }
        scanStatus.classList.remove('is-loading', 'is-success', 'is-danger');
        scanStatus.classList.add('is-visible');
        if (tone === 'success') {
            scanStatus.classList.add('is-success');
        } else if (tone === 'danger') {
            scanStatus.classList.add('is-danger');
        } else {
            scanStatus.classList.add('is-loading');
        }
        scanStatusText.textContent = text;
    }

    function cleanupEmptyGroups() {
        document.querySelectorAll('#embyDuplicateAccordion .accordion-item').forEach((groupEl) => {
            if (!groupEl.querySelector('[data-emby-version-row]')) {
                groupEl.remove();
            }
        });
    }

    function removeVersionRow(row) {
        if (!row || !row.isConnected) {
            return false;
        }
        row.remove();
        if (!isLazyDupMode) {
            cleanupEmptyGroups();
        }
        updateBulkState();
        return true;
    }

    function findVersionRowForForm(form) {
        const directRow = form.closest('[data-emby-version-row]');
        if (directRow) {
            return directRow;
        }
        const itemId = String(form.querySelector('input[name="item_id"]')?.value || '').trim();
        if (!itemId) {
            return null;
        }
        const rows = Array.from(document.querySelectorAll('[data-emby-version-row]'));
        return rows.find((row) => {
            const deleteForm = row.querySelector('[data-emby-delete-form]');
            if (deleteForm && String(deleteForm.querySelector('input[name="item_id"]')?.value || '').trim() === itemId) {
                return true;
            }
            const checkbox = row.querySelector('[data-emby-version-checkbox]');
            if (!checkbox) {
                return false;
            }
            try {
                const payload = JSON.parse(checkbox.value || '{}');
                return String(payload.item_id || '').trim() === itemId;
            } catch (error) {
                return false;
            }
        }) || null;
    }

    async function readJsonPayload(resp, postUrl) {
        let text = '';
        try {
            text = await resp.text();
        } catch (error) {
            text = '';
        }
        if (!text) {
            return {};
        }
        try {
            return JSON.parse(text);
        } catch (error) {
            const snippet = text.replace(/\s+/g, ' ').trim().slice(0, 160);
            return {
                message: snippet ? `HTTP ${resp.status} @ ${postUrl}: ${snippet}` : `HTTP ${resp.status} @ ${postUrl}`,
            };
        }
    }

    async function postFormJson(form) {
        const postUrl = currentManagePath();
        const resp = await fetch(postUrl, {
            method: 'POST',
            body: new FormData(form),
            headers: {
                'X-Requested-With': 'XMLHttpRequest',
                'Accept': 'application/json',
            },
        });
        const payload = await readJsonPayload(resp, postUrl);
        if (!resp.ok || payload.success === false) {
            const err = new Error(payload.message || (payload.errors || []).join('；') || `HTTP ${resp.status}`);
            err.payload = payload;
            throw err;
        }
        return payload;
    }

    async function postBulkDeletePayloads(payloadStrings) {
        const postUrl = currentManagePath();
        const formData = new FormData(bulkForm);
        formData.delete('selected_version');
        payloadStrings.forEach((value) => {
            formData.append('selected_version', value);
        });
        const resp = await fetch(postUrl, {
            method: 'POST',
            body: formData,
            headers: {
                'X-Requested-With': 'XMLHttpRequest',
                'Accept': 'application/json',
            },
        });
        const payload = await readJsonPayload(resp, postUrl);
        if (!resp.ok || payload.success === false) {
            const err = new Error(payload.message || (payload.errors || []).join('；') || `HTTP ${resp.status}`);
            err.payload = payload;
            throw err;
        }
        return payload;
    }

    function isRuleEmpty(rule) {
        if (!rule || typeof rule !== 'object') {
            return true;
        }
        return !(
            (Array.isArray(rule.sources) && rule.sources.length > 0)
            || (Array.isArray(rule.features) && rule.features.length > 0)
            || Number(rule.minHeight || 0) > 0
            || Number(rule.maxHeight || 0) > 0
            || Number(rule.minSize || 0) > 0
            || Number(rule.maxSize || 0) > 0
            || Number(rule.maxBitrate || 0) > 0
            || String(rule.videoCodec || '').trim()
            || String(rule.audioCodec || '').trim()
            || String(rule.container || '').trim()
        );
    }

    function clearRuleFormControls() {
        document.querySelectorAll('[data-emby-rule-source], [data-emby-rule-feature]').forEach((el) => {
            el.checked = false;
        });
        [
            'embyRuleMinHeight',
            'embyRuleMaxHeight',
            'embyRuleMinSize',
            'embyRuleMaxSize',
            'embyRuleMaxBitrate',
            'embyRuleVideoCodec',
            'embyRuleAudioCodec',
            'embyRuleContainer',
        ].forEach((id) => {
            const el = document.getElementById(id);
            if (el) el.value = '';
        });
    }

    function parseHumanSizeGb(text) {
        const raw = String(text || '').trim().toLowerCase();
        const match = raw.match(/([0-9.]+)\s*(tb|gb|mb|kb|b)?/);
        if (!match) {
            return 0;
        }
        const value = Number.parseFloat(match[1]) || 0;
        const unit = match[2] || 'gb';
        if (unit === 'tb') return value * 1024;
        if (unit === 'gb') return value;
        if (unit === 'mb') return value / 1024;
        if (unit === 'kb') return value / 1024 / 1024;
        return value / 1024 / 1024 / 1024;
    }

    function parseHumanBitrateMbps(text) {
        const raw = String(text || '').trim().toLowerCase();
        const match = raw.match(/([0-9.]+)\s*(mbps|kbps|bps)?/);
        if (!match) {
            return 0;
        }
        const value = Number.parseFloat(match[1]) || 0;
        const unit = match[2] || 'mbps';
        if (unit === 'mbps') return value;
        if (unit === 'kbps') return value / 1000;
        return value / 1000 / 1000;
    }

    function parseHeight(resolution) {
        const text = String(resolution || '').toLowerCase();
        const pair = text.match(/(\d{3,4})\s*x\s*(\d{3,4})/);
        if (pair) {
            return Number.parseInt(pair[2], 10) || 0;
        }
        const p = text.match(/(\d{3,4})p/);
        return p ? (Number.parseInt(p[1], 10) || 0) : 0;
    }

	    function ruleMatches(item, rule, sizeCounts = null) {
	        const path = String(item.dataset.path || '');
	        const pathLower = path.toLowerCase();
	        const flags = String(item.dataset.flags || '').toLowerCase();
	        const videoCodec = String(item.dataset.videoCodec || '').toLowerCase();
	        const audioCodec = String(item.dataset.audioCodec || '').toLowerCase();
	        const audioChannels = String(item.dataset.audioChannels || '').toLowerCase();
	        const container = String(item.dataset.container || '').toLowerCase();
	        if (rule.sources.length && !rule.sources.some((source) => pathLower.startsWith(String(source || '').toLowerCase()))) {
	            return false;
	        }
	        const height = parseHeight(item.dataset.resolution);
	        if (rule.minHeight && (!height || height < rule.minHeight)) {
	            return false;
	        }
	        if (rule.maxHeight && (!height || height > rule.maxHeight)) {
	            return false;
	        }
	        const sizeGb = parseHumanSizeGb(item.dataset.size);
	        const sizeBytes = Number.parseInt(item.dataset.sizeBytes || '0', 10) || 0;
        if (rule.minSize && (!sizeGb || sizeGb < rule.minSize)) {
            return false;
        }
        if (rule.maxSize && (!sizeGb || sizeGb > rule.maxSize)) {
            return false;
        }
        const bitrateMbps = parseHumanBitrateMbps(item.dataset.bitrate);
	        if (rule.maxBitrate && (!bitrateMbps || bitrateMbps > rule.maxBitrate)) {
	            return false;
	        }
	        if (rule.videoCodec && !videoCodec.includes(rule.videoCodec)) {
	            return false;
	        }
	        if (rule.audioCodec && !audioCodec.includes(rule.audioCodec)) {
	            return false;
	        }
	        if (rule.container && !container.includes(rule.container) && !pathLower.endsWith(`.${rule.container}`)) {
	            return false;
	        }
	        for (const feature of rule.features) {
	            if (feature === 'duplicate-size' && (!sizeBytes || !sizeCounts || (sizeCounts.get(sizeBytes) || 0) < 2)) return false;
	            if (feature === 'dolby' && !flags.includes('dolby')) return false;
	            if (feature === 'not-dolby' && flags.includes('dolby')) return false;
            if (feature === 'hdr' && !flags.includes('hdr')) return false;
            if (feature === 'not-hdr' && flags.includes('hdr')) return false;
            if (feature === 'strm' && !pathLower.includes('.strm')) return false;
            if (feature === 'not-strm' && pathLower.includes('.strm')) return false;
            if (feature === 'missing-media-data') {
                const hasMediaInfo = Boolean(
                    String(item.dataset.resolution || '').trim()
                    || videoCodec
                    || audioCodec
                    || audioChannels
                    || String(item.dataset.bitrate || '').trim()
                    || flags
                );
                if (hasMediaInfo || sizeGb > 0) return false;
            }
        }
        return true;
    }

		    function readRule() {
		        return {
		            sources: Array.from(document.querySelectorAll('[data-emby-rule-source]:checked')).map((item) => item.value).filter(Boolean),
	            minHeight: Number.parseInt(document.getElementById('embyRuleMinHeight')?.value || '0', 10) || 0,
	            maxHeight: Number.parseInt(document.getElementById('embyRuleMaxHeight')?.value || '0', 10) || 0,
	            minSize: Number.parseFloat(document.getElementById('embyRuleMinSize')?.value || '0') || 0,
	            maxSize: Number.parseFloat(document.getElementById('embyRuleMaxSize')?.value || '0') || 0,
	            maxBitrate: Number.parseFloat(document.getElementById('embyRuleMaxBitrate')?.value || '0') || 0,
	            videoCodec: String(document.getElementById('embyRuleVideoCodec')?.value || '').trim().toLowerCase(),
	            audioCodec: String(document.getElementById('embyRuleAudioCodec')?.value || '').trim().toLowerCase(),
	            container: String(document.getElementById('embyRuleContainer')?.value || '').trim().toLowerCase().replace(/^\./, ''),
	            features: Array.from(document.querySelectorAll('[data-emby-rule-feature]:checked')).map((item) => item.value),
		        };
		    }

	    function setGroupVisibilityAfterFilter(groupEl) {
	        if (!groupEl) {
	            return;
	        }
	        const rows = Array.from(groupEl.querySelectorAll('[data-emby-version-row]'));
	        const hasVisibleRows = rows.some((row) => !row.classList.contains('d-none'));
	        groupEl.classList.toggle('d-none', !hasVisibleRows);
	    }

	    async function fetchDupJson(rawUrl, fallbackPath, bodyObj) {
        const url = buildDupApiUrl(rawUrl, fallbackPath);
        const resp = await fetch(url, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify(bodyObj || {}),
        });
        const payload = await readJsonPayload(resp, url);
        if (!resp.ok || payload.success === false) {
            throw new Error(payload.message || payload.error || `HTTP ${resp.status}`);
        }
        return payload;
    }

    function createSpecBadge(text, isSoft = false) {
        const span = document.createElement('span');
        span.className = isSoft ? 'emby-version-spec is-soft' : 'emby-version-spec';
        span.textContent = text;
        return span;
    }

    function formatGroupMetaText(summary) {
        const yearText = summary.year || '年份未知';
        const typeText = summary.type || 'Media';
        if (!isOrganizeTab && typeText === 'Season') {
            const missing = Array.isArray(summary.single_version_episode_numbers) ? summary.single_version_episode_numbers : [];
            const missingPart = missing.length ? ` · 未列出 E${missing.join('、E')}` : '';
            return `${yearText} · ${typeText} · ${summary.item_count || 0} 集 · ${summary.count || 0} 个版本${missingPart}`;
        }
        return `${yearText} · ${typeText} · ${summary.count || 0} ${isOrganizeTab ? '个媒体源' : '个版本'}`;
    }

    function createGroupAccordionItem(summary, idx) {
        const itemEl = document.createElement('div');
        itemEl.className = 'accordion-item';
        itemEl.dataset.embyGroupKey = summary.key || '';
        itemEl.dataset.embyGroupType = summary.type || '';
        itemEl.dataset.embyGroupTitle = String(summary.title || '').toLowerCase();

        const header = document.createElement('h2');
        header.className = 'accordion-header';
        header.id = `dupHeading_${idx}`;

        const btn = document.createElement('button');
        btn.className = 'accordion-button collapsed';
        btn.type = 'button';
        btn.setAttribute('aria-expanded', 'false');
        btn.setAttribute('aria-controls', `dupCollapse_${idx}`);
        btn.dataset.embyGroupToggle = summary.key || '';

        const titleSpan = document.createElement('span');
        titleSpan.className = 'fw-bold me-2';
        titleSpan.textContent = summary.title || '未命名媒体';

        const metaSpan = document.createElement('span');
        metaSpan.className = 'text-muted small';
        metaSpan.textContent = formatGroupMetaText(summary);

        const selBadge = document.createElement('span');
        selBadge.className = 'emby-dup-selected-badge d-none';
        selBadge.dataset.embyGroupSelectedBadge = '1';

        btn.appendChild(titleSpan);
        btn.appendChild(metaSpan);
        btn.appendChild(selBadge);
        header.appendChild(btn);

        const collapseEl = document.createElement('div');
        collapseEl.id = `dupCollapse_${idx}`;
        collapseEl.className = 'accordion-collapse collapse';
        collapseEl.setAttribute('aria-labelledby', header.id);

        const bodyEl = document.createElement('div');
        bodyEl.className = 'accordion-body';
        bodyEl.dataset.embyGroupBody = '1';

        collapseEl.appendChild(bodyEl);
        itemEl.appendChild(header);
        itemEl.appendChild(collapseEl);
        return itemEl;
    }

    function createVersionRowElement(row) {
        const tr = document.createElement('tr');
        tr.dataset.embyVersionRow = '1';
        tr.dataset.rowKey = row.row_key || '';

        const selectTd = document.createElement('th');
        selectTd.className = 'emby-select-cell';
        if (row.selectable && row.payload) {
            const cb = document.createElement('input');
            cb.className = 'form-check-input';
            cb.type = 'checkbox';
            cb.value = JSON.stringify(row.payload);
            cb.dataset.embyVersionCheckbox = '1';
            cb.dataset.rowKey = row.row_key || '';
            cb.dataset.groupKey = row.group_key || '';
            cb.dataset.itemId = row.target_item_id || '';
            cb.dataset.path = row.path || '';
            cb.checked = deleteAuthConfigured && selectedVersions.has(row.row_key);
            if (!deleteAuthConfigured) {
                cb.disabled = true;
                cb.title = '请先配置 Emby 删除认证';
            }
            selectTd.appendChild(cb);
        }
        tr.appendChild(selectTd);

        const mediaTd = document.createElement('td');
        const nameDiv = document.createElement('div');
        nameDiv.className = 'fw-semibold';
        nameDiv.textContent = row.item_name || '';
        const subDiv = document.createElement('div');
        subDiv.className = 'text-muted small';
        subDiv.textContent = `${row.source_name || '默认版本'}${row.is_primary ? ' · 主版本' : ''} · ${row.item_id || ''}`;
        mediaTd.appendChild(nameDiv);
        mediaTd.appendChild(subDiv);
        tr.appendChild(mediaTd);

        const specTd = document.createElement('td');
        const specsBox = document.createElement('div');
        specsBox.className = 'emby-version-specs';
        if (row.resolution) specsBox.appendChild(createSpecBadge(row.resolution));
        if (row.video_codec) specsBox.appendChild(createSpecBadge(row.video_codec));
        (Array.isArray(row.flags) ? row.flags : []).forEach((flag) => {
            if (flag) specsBox.appendChild(createSpecBadge(flag));
        });
        if (row.audio_codec) {
            const audioText = row.audio_channels ? `${row.audio_codec} ${row.audio_channels}` : row.audio_codec;
            specsBox.appendChild(createSpecBadge(audioText, true));
        }
        if (row.container) specsBox.appendChild(createSpecBadge(row.container, true));
        if (row.size) specsBox.appendChild(createSpecBadge(row.size, true));
        if (row.bitrate) specsBox.appendChild(createSpecBadge(row.bitrate, true));
        if (!row.resolution && !row.video_codec && !row.audio_codec && !row.size) {
            const emptySpec = document.createElement('span');
            emptySpec.className = 'text-muted small';
            emptySpec.textContent = '暂无媒体流详情';
            specsBox.appendChild(emptySpec);
        }
        specTd.appendChild(specsBox);
        tr.appendChild(specTd);

        const pathTd = document.createElement('td');
        const pathDiv = document.createElement('div');
        pathDiv.className = 'emby-path';
        pathDiv.title = row.path || '';
        pathDiv.textContent = row.path || '-';
        pathTd.appendChild(pathDiv);
        tr.appendChild(pathTd);

        const actionTd = document.createElement('td');
        actionTd.className = 'text-end';
        const isMultiVersion = Number(row.version_count || 1) > 1;
        if (row.action === 'merged_source') {
            const disabledBtn = document.createElement('button');
            disabledBtn.type = 'button';
            disabledBtn.className = 'btn btn-outline-secondary btn-sm';
            disabledBtn.disabled = true;
            disabledBtn.title = '该版本与主条目共享同一 Emby ID，无法通过 API 单独删除；请先在 Emby 中点击「拆分版本」。';
            disabledBtn.innerHTML = '<i class="bi bi-shield-lock me-1"></i>需先在Emby拆分';
            actionTd.appendChild(disabledBtn);
        } else if (isMultiVersion && !(row.action === 'item' && row.target_item_id)) {
            const disabledBtn = document.createElement('button');
            disabledBtn.type = 'button';
            disabledBtn.className = 'btn btn-outline-secondary btn-sm';
            disabledBtn.disabled = true;
            disabledBtn.title = '这个版本缺少 MediaSource ID，无法安全定位删除。';
            disabledBtn.innerHTML = '<i class="bi bi-shield-lock me-1"></i>无法定位';
            actionTd.appendChild(disabledBtn);
        } else {
            const deleteBtn = document.createElement('button');
            deleteBtn.type = 'button';
            deleteBtn.className = 'btn btn-outline-danger btn-sm';
            deleteBtn.dataset.embyDeleteVersion = '1';
            deleteBtn.dataset.rowKey = row.row_key || '';
            deleteBtn.dataset.groupKey = row.group_key || '';
            deleteBtn.dataset.itemId = (isMultiVersion ? row.target_item_id : row.item_id) || row.target_item_id || '';
            deleteBtn.dataset.itemName = row.item_name || '';
            deleteBtn.dataset.confirmText = isMultiVersion
                ? '确认删除这个拆分版本对应的 Emby 条目吗？请先核对该版本路径。'
                : '确认从 Emby 删除这个媒体条目吗？请先确认路径无误。';
            if (!deleteAuthConfigured) {
                deleteBtn.disabled = true;
                deleteBtn.title = '请先配置 Emby 删除认证';
            }
            deleteBtn.innerHTML = `<i class="bi bi-trash me-1"></i>${isMultiVersion ? '删除此版本' : '删除'}`;
            actionTd.appendChild(deleteBtn);
        }
        tr.appendChild(actionTd);
        return tr;
    }

    function renderGroupMoreControls(bodyEl, groupKey, totalRows, shownRows) {
        const oldWrap = bodyEl.querySelector('[data-emby-dup-more-wrap]');
        if (oldWrap) {
            oldWrap.remove();
        }
        if (shownRows >= totalRows) {
            return;
        }
        const wrap = document.createElement('div');
        wrap.className = 'emby-dup-more-wrap';
        wrap.dataset.embyDupMoreWrap = '1';

        const info = document.createElement('span');
        info.className = 'small text-muted';
        info.textContent = `当前显示 ${shownRows} / ${totalRows} 个版本`;

        const moreBtn = document.createElement('button');
        moreBtn.type = 'button';
        moreBtn.className = 'btn btn-outline-secondary btn-sm';
        moreBtn.dataset.embyDupShowMore = groupKey;
        moreBtn.textContent = `再显示 ${Math.min(DUP_GROUP_ROW_BATCH, totalRows - shownRows)} 个版本`;

        const allBtn = document.createElement('button');
        allBtn.type = 'button';
        allBtn.className = 'btn btn-outline-primary btn-sm';
        allBtn.dataset.embyDupShowAll = groupKey;
        allBtn.textContent = '显示本组全部';

        wrap.appendChild(info);
        wrap.appendChild(moreBtn);
        wrap.appendChild(allBtn);
        bodyEl.appendChild(wrap);
    }

    function renderGroupBody(groupKey, itemEl) {
        if (!itemEl) {
            return;
        }
        const bodyEl = itemEl.querySelector('[data-emby-group-body]');
        if (!bodyEl) {
            return;
        }
        const rows = loadedGroups.get(groupKey) || [];
        const limit = groupRenderedLimits.get(groupKey) || DUP_GROUP_ROW_BATCH;
        const shownCount = Math.min(rows.length, limit);
        const groupType = itemEl.dataset.embyGroupType || '';

        const toolbar = document.createElement('div');
        toolbar.className = 'd-flex justify-content-between align-items-center gap-2 mb-2 flex-wrap';

        const leftTools = document.createElement('div');
        leftTools.className = 'd-flex gap-2 align-items-center flex-wrap';
        const scopeLabel = document.createElement('span');
        scopeLabel.className = 'small text-muted';
        scopeLabel.textContent = `当前${groupType === 'Season' ? '电视剧/季' : '媒体'}：`;
        leftTools.appendChild(scopeLabel);
        dupSourceRules.forEach((rule) => {
            if (!rule || !rule.path) {
                return;
            }
            const srcBtn = document.createElement('button');
            srcBtn.type = 'button';
            srcBtn.className = 'btn btn-outline-primary btn-sm';
            srcBtn.dataset.embyGroupSourceApply = rule.path;
            srcBtn.dataset.groupKey = groupKey;
            srcBtn.textContent = `勾选 ${rule.label || rule.path}`;
            leftTools.appendChild(srcBtn);
        });

        const rightTools = document.createElement('div');
        rightTools.className = 'd-flex gap-2 flex-wrap';
        const clearBtn = document.createElement('button');
        clearBtn.type = 'button';
        clearBtn.className = 'btn btn-outline-secondary btn-sm';
        clearBtn.dataset.embyGroupClear = groupKey;
        clearBtn.textContent = '清空本组';

        const ruleBtn = document.createElement('button');
        ruleBtn.type = 'button';
        ruleBtn.className = 'btn btn-outline-primary btn-sm';
        ruleBtn.dataset.embyGroupRuleApply = groupKey;
        ruleBtn.textContent = '按上方规则勾选本组';

        const delBtn = document.createElement('button');
        delBtn.type = 'button';
        delBtn.className = 'btn btn-outline-danger btn-sm';
        delBtn.dataset.embyGroupDelete = groupKey;
        if (!deleteAuthConfigured) {
            delBtn.disabled = true;
            delBtn.title = '请先配置 Emby 删除认证';
        }
        delBtn.innerHTML = '<i class="bi bi-trash me-1"></i>删除本组勾选';

        rightTools.appendChild(clearBtn);
        rightTools.appendChild(ruleBtn);
        rightTools.appendChild(delBtn);
        toolbar.appendChild(leftTools);
        toolbar.appendChild(rightTools);

        const tableWrap = document.createElement('div');
        tableWrap.className = 'table-responsive';
        const table = document.createElement('table');
        table.className = 'table table-sm align-middle mb-0';
        const thead = document.createElement('thead');
        thead.innerHTML = '<tr><th class="emby-select-cell"></th><th>媒体</th><th>版本信息</th><th>路径</th><th class="text-end">操作</th></tr>';
        const tbody = document.createElement('tbody');
        tbody.dataset.embyGroupTbody = groupKey;
        const frag = document.createDocumentFragment();
        for (let i = 0; i < shownCount; i += 1) {
            frag.appendChild(createVersionRowElement(rows[i]));
        }
        tbody.appendChild(frag);
        table.appendChild(thead);
        table.appendChild(tbody);
        tableWrap.appendChild(table);

        bodyEl.replaceChildren(toolbar, tableWrap);
        renderGroupMoreControls(bodyEl, groupKey, rows.length, shownCount);
        itemEl.dataset.embyGroupRendered = '1';
        syncGroupSelectedBadges();
    }

    function appendMoreRowsForGroup(groupKey, itemEl, showAll = false) {
        const rows = loadedGroups.get(groupKey) || [];
        const tbody = itemEl?.querySelector(`[data-emby-group-tbody]`);
        const bodyEl = itemEl?.querySelector('[data-emby-group-body]');
        if (!tbody || !bodyEl) {
            return;
        }
        const prevCount = tbody.children.length;
        const nextLimit = showAll ? rows.length : Math.min(rows.length, prevCount + DUP_GROUP_ROW_BATCH);
        groupRenderedLimits.set(groupKey, nextLimit);
        const frag = document.createDocumentFragment();
        for (let i = prevCount; i < nextLimit; i += 1) {
            frag.appendChild(createVersionRowElement(rows[i]));
        }
        tbody.appendChild(frag);
        renderGroupMoreControls(bodyEl, groupKey, rows.length, nextLimit);
    }

    function setGroupExpanded(itemEl, expand) {
        if (!itemEl) {
            return;
        }
        const btn = itemEl.querySelector('[data-emby-group-toggle]');
        const collapseEl = itemEl.querySelector('.accordion-collapse');
        if (btn) {
            btn.classList.toggle('collapsed', !expand);
            btn.setAttribute('aria-expanded', expand ? 'true' : 'false');
        }
        if (collapseEl) {
            collapseEl.classList.toggle('show', expand);
        }
    }

    async function ensureGroupsLoaded(groupKeys) {
        const missing = [];
        const seen = new Set();
        groupKeys.forEach((rawKey) => {
            const key = String(rawKey || '').trim();
            if (!key || seen.has(key) || loadedGroups.has(key)) {
                return;
            }
            seen.add(key);
            missing.push(key);
        });
        if (!missing.length) {
            return;
        }
        const requestVersion = dupDataVersion;
        const payload = await fetchDupJson(
            EMBY_BOOT.duplicateGroupDetailUrl,
            '/api/emby/duplicate_scan/group_detail',
            {
                group_keys: missing,
                filter: dupActiveFilter || null,
            }
        );
        if (requestVersion !== dupDataVersion) {
            return;
        }
        const groupsData = payload.groups && typeof payload.groups === 'object' ? payload.groups : {};
        missing.forEach((key) => {
            const rows = Array.isArray(groupsData[key]) ? groupsData[key] : [];
            loadedGroups.set(key, rows);
        });
    }

    function findGroupItemEl(groupKey) {
        if (!dupAccordion) {
            return null;
        }
        return Array.from(dupAccordion.querySelectorAll('.accordion-item[data-emby-group-key]'))
            .find((el) => el.dataset.embyGroupKey === groupKey) || null;
    }

    function syncRenderedCheckboxStates() {
        if (!dupAccordion) {
            return;
        }
        dupAccordion.querySelectorAll('[data-emby-version-checkbox]').forEach((cb) => {
            cb.checked = selectedVersions.has(cb.dataset.rowKey || '');
        });
    }

    function updateDupPagination(data) {
        if (!dupPagination) {
            return;
        }
        const totalPages = Math.max(1, Number(data.total_pages || 1));
        const page = Math.max(1, Math.min(totalPages, Number(data.page || 1)));
        const totalGroups = Number(data.total_groups || 0);
        const pageSize = Number(data.page_size || DUP_PAGE_SIZE);
        dupCurrentPage = page;
        dupTotalPages = totalPages;
        dupPagination.classList.toggle('d-none', totalPages <= 1);
        if (dupPagePrevBtn) dupPagePrevBtn.disabled = page <= 1;
        if (dupPageNextBtn) dupPageNextBtn.disabled = page >= totalPages;
        if (dupPageInfoEl) dupPageInfoEl.textContent = `第 ${page} / ${totalPages} 页`;
        if (dupPageRangeEl) {
            const start = totalGroups ? ((page - 1) * pageSize + 1) : 0;
            const end = totalGroups ? Math.min(totalGroups, page * pageSize) : 0;
            dupPageRangeEl.textContent = totalGroups
                ? `显示第 ${start}-${end} 组（共 ${totalGroups} 组 / ${Number(data.filtered_versions || 0)} 个版本）`
                : '当前无匹配分组';
        }
    }

    async function loadGroupPage(page = 1, announce = false) {
        if (!isLazyDupMode || !dupAccordion) {
            return null;
        }
        const seq = ++dupPageRequestSeq;
        const q = String(dupSearchInput?.value || '').trim();
        dupAccordion.innerHTML = '<div class="text-center text-muted py-4"><span class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>正在加载分组列表…</div>';
        try {
            const data = await fetchDupJson(
                EMBY_BOOT.duplicateGroupsUrl,
                '/api/emby/duplicate_scan/groups',
                {
                    q,
                    page,
                    page_size: DUP_PAGE_SIZE,
                    filter: dupActiveFilter || null,
                }
            );
            if (seq !== dupPageRequestSeq) {
                return null;
            }
            dupGroupSummaries = Array.isArray(data.groups) ? data.groups : [];
            updateDupPagination(data);
            if (!dupGroupSummaries.length) {
                const empty = document.createElement('div');
                empty.className = 'text-center text-muted py-4';
                empty.textContent = q || dupActiveFilter ? '没有匹配当前筛选或搜索条件的分组。' : '当前没有可显示的分组。';
                dupAccordion.replaceChildren(empty);
            } else {
                const frag = document.createDocumentFragment();
                dupGroupSummaries.forEach((summary, idx) => {
                    frag.appendChild(createGroupAccordionItem(summary, idx));
                });
                dupAccordion.replaceChildren(frag);
            }
            updateBulkState();
            if (announce) {
                showInlineStatus(`筛选完成：共 ${Number(data.total_groups || 0)} 组，${Number(data.filtered_versions || 0)} 个版本。`, 'success');
            }
            return data;
        } catch (error) {
            if (seq !== dupPageRequestSeq) {
                return null;
            }
            const errBox = document.createElement('div');
            errBox.className = 'alert alert-danger mb-0';
            errBox.textContent = `加载分组失败：${error.message || error}`;
            dupAccordion.replaceChildren(errBox);
            return null;
        }
    }

    function applySelectionsFromList(selections, replaceAll = false, targetGroupKey = '') {
        if (replaceAll) {
            selectedVersions.clear();
        } else if (targetGroupKey) {
            Array.from(selectedVersions.entries()).forEach(([rk, entry]) => {
                if (entry && entry.groupKey === targetGroupKey) {
                    selectedVersions.delete(rk);
                }
            });
        }
        (Array.isArray(selections) ? selections : []).forEach((sel) => {
            if (!sel || !sel.row_key || !sel.payload) {
                return;
            }
            selectedVersions.set(sel.row_key, {
                payloadStr: JSON.stringify(sel.payload),
                groupKey: sel.group_key || '',
                itemId: sel.item_id || '',
            });
        });
        syncRenderedCheckboxStates();
        updateBulkState();
    }

    function getVersionCheckboxesInScope(scope) {
        const root = scope || document;
        return Array.from(root.querySelectorAll('[data-emby-version-checkbox]'));
    }

    function applyResultFilter(scope) {
        if (isLazyDupMode) {
            dupDataVersion += 1;
            const nextRule = readRule();
            dupActiveFilter = isRuleEmpty(nextRule) ? null : nextRule;
            loadedGroups.clear();
            groupRenderedLimits.clear();
            selectedVersions.clear();
            void loadGroupPage(1, true);
            return;
        }
        const root = scope || document;
        const rule = readRule();
        let visibleCount = 0;
        const items = getVersionCheckboxesInScope(root);
        const sizeCounts = new Map();
        getVersionCheckboxes().forEach((item) => {
            const sizeBytes = Number.parseInt(item.dataset.sizeBytes || '0', 10) || 0;
            if (sizeBytes > 0) sizeCounts.set(sizeBytes, (sizeCounts.get(sizeBytes) || 0) + 1);
        });
        items.forEach((item) => {
            const row = item.closest('[data-emby-version-row]');
            const matched = ruleMatches(item, rule, sizeCounts);
            if (row) {
                row.classList.toggle('d-none', !matched);
            }
            if (matched) {
                visibleCount += 1;
            } else {
                item.checked = false;
            }
        });
        document.querySelectorAll('#embyDuplicateAccordion .accordion-item').forEach(setGroupVisibilityAfterFilter);
        updateBulkState();
        showInlineStatus(`筛选完成：当前显示 ${visibleCount} 个媒体源。`, 'success');
    }

    function clearResultFilter(scope) {
        if (isLazyDupMode) {
            dupDataVersion += 1;
            dupActiveFilter = null;
            clearRuleFormControls();
            loadedGroups.clear();
            groupRenderedLimits.clear();
            void loadGroupPage(1).then(() => {
                showInlineStatus('已清空当前结果二次筛选（如需放宽范围请重新搜索媒体）。', 'success');
            });
            return;
        }
        const root = scope || document;
        root.querySelectorAll('[data-emby-version-row]').forEach((row) => {
            row.classList.remove('d-none');
        });
        document.querySelectorAll('#embyDuplicateAccordion .accordion-item').forEach((groupEl) => {
            groupEl.classList.remove('d-none');
        });
        updateBulkState();
        showInlineStatus('已清空媒体整理筛选。', 'success');
    }

    async function applyRuleToAllLazy() {
        const rule = readRule();
        if (isRuleEmpty(rule)) {
            showInlineStatus('请先至少勾选或填写一个规则条件后再按规则勾选。', 'danger');
            return;
        }
        showInlineStatus('正在按规则匹配全部结果...', 'loading');
        try {
            const payload = await fetchDupJson(
                EMBY_BOOT.duplicateRuleMatchUrl,
                '/api/emby/duplicate_scan/match',
                {
                    rule,
                    q: String(dupSearchInput?.value || '').trim(),
                    active_filter: dupActiveFilter || null,
                }
            );
            applySelectionsFromList(payload.selections || [], true, '');
            showInlineStatus(`已按规则勾选 ${Number(payload.count || 0)} 个版本。`, 'success');
        } catch (error) {
            showInlineStatus(`规则勾选失败：${error.message || error}`, 'danger');
        }
    }

    async function applyRuleToGroupLazy(groupKey) {
        const rule = readRule();
        if (isRuleEmpty(rule)) {
            showInlineStatus('请先至少勾选或填写一个规则条件后再按规则勾选。', 'danger');
            return;
        }
        try {
            const payload = await fetchDupJson(
                EMBY_BOOT.duplicateRuleMatchUrl,
                '/api/emby/duplicate_scan/match',
                {
                    rule,
                    group_key: groupKey,
                    active_filter: dupActiveFilter || null,
                }
            );
            applySelectionsFromList(payload.selections || [], false, groupKey);
            showInlineStatus(`当前组已按规则勾选 ${Number(payload.count || 0)} 个版本。`, 'success');
        } catch (error) {
            showInlineStatus(`当前组规则勾选失败：${error.message || error}`, 'danger');
        }
    }

    function applyRuleToScope(scope) {
        if (isLazyDupMode && (!scope || scope === document)) {
            void applyRuleToAllLazy();
            return;
        }
        const rule = readRule();
        const sizeCounts = new Map();
        getVersionCheckboxes().forEach((item) => {
            const sizeBytes = Number.parseInt(item.dataset.sizeBytes || '0', 10) || 0;
            if (sizeBytes > 0) sizeCounts.set(sizeBytes, (sizeCounts.get(sizeBytes) || 0) + 1);
        });
        getVersionCheckboxesInScope(scope).forEach((item) => {
            item.checked = ruleMatches(item, rule, sizeCounts);
        });
        updateBulkState();
    }

    function clearScopeSelection(scope) {
        if (isLazyDupMode && (!scope || scope === document)) {
            selectedVersions.clear();
            syncRenderedCheckboxStates();
            updateBulkState();
            return;
        }
        getVersionCheckboxesInScope(scope).forEach((item) => {
            item.checked = false;
        });
        updateBulkState();
    }

    if (!isLazyDupMode) {
        getVersionCheckboxes().forEach((item) => {
            item.addEventListener('change', updateBulkState);
        });
    }
    updateBulkState();

    if (ruleApplyButton) {
        ruleApplyButton.addEventListener('click', () => {
            applyRuleToScope(document);
        });
    }

    if (ruleClearButton) {
        ruleClearButton.addEventListener('click', () => {
            clearScopeSelection(document);
        });
    }

    if (filterApplyButton) {
        filterApplyButton.addEventListener('click', () => {
            applyResultFilter(document);
        });
    }

    if (filterClearButton) {
        filterClearButton.addEventListener('click', () => {
            clearResultFilter(document);
        });
    }

    if (isLazyDupMode && dupAccordion) {
        dupAccordion.addEventListener('change', (event) => {
            const cb = event.target.closest('[data-emby-version-checkbox]');
            if (!cb) {
                return;
            }
            const rowKey = cb.dataset.rowKey || '';
            if (!rowKey) {
                return;
            }
            if (cb.checked) {
                selectedVersions.set(rowKey, {
                    payloadStr: cb.value,
                    groupKey: cb.dataset.groupKey || '',
                    itemId: cb.dataset.itemId || '',
                });
            } else {
                selectedVersions.delete(rowKey);
            }
            updateBulkState();
        });

        dupAccordion.addEventListener('click', async (event) => {
            const toggleBtn = event.target.closest('[data-emby-group-toggle]');
            if (toggleBtn) {
                const groupKey = toggleBtn.dataset.embyGroupToggle || '';
                const itemEl = toggleBtn.closest('.accordion-item');
                const expanded = toggleBtn.getAttribute('aria-expanded') === 'true';
                if (expanded) {
                    setGroupExpanded(itemEl, false);
                    return;
                }
                setGroupExpanded(itemEl, true);
                if (itemEl && itemEl.dataset.embyGroupRendered !== '1') {
                    const bodyEl = itemEl.querySelector('[data-emby-group-body]');
                    if (bodyEl) {
                        bodyEl.innerHTML = '<div class="text-center text-muted py-3"><span class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>正在加载版本明细…</div>';
                    }
                    try {
                        await ensureGroupsLoaded([groupKey]);
                        renderGroupBody(groupKey, itemEl);
                    } catch (error) {
                        if (bodyEl) {
                            const alertEl = document.createElement('div');
                            alertEl.className = 'alert alert-danger mb-0';
                            alertEl.textContent = `加载明细失败：${error.message || error}`;
                            bodyEl.replaceChildren(alertEl);
                        }
                    }
                }
                return;
            }

            const showMoreBtn = event.target.closest('[data-emby-dup-show-more]');
            if (showMoreBtn) {
                const groupKey = showMoreBtn.dataset.embyDupShowMore || '';
                appendMoreRowsForGroup(groupKey, showMoreBtn.closest('.accordion-item'), false);
                return;
            }

            const showAllBtn = event.target.closest('[data-emby-dup-show-all]');
            if (showAllBtn) {
                const groupKey = showAllBtn.dataset.embyDupShowAll || '';
                appendMoreRowsForGroup(groupKey, showAllBtn.closest('.accordion-item'), true);
                return;
            }

            const srcApplyBtn = event.target.closest('[data-emby-group-source-apply]');
            if (srcApplyBtn) {
                const groupKey = srcApplyBtn.dataset.groupKey || '';
                const prefix = String(srcApplyBtn.dataset.embyGroupSourceApply || '').trim().toLowerCase();
                const rows = loadedGroups.get(groupKey) || [];
                Array.from(selectedVersions.entries()).forEach(([rk, entry]) => {
                    if (entry && entry.groupKey === groupKey) {
                        selectedVersions.delete(rk);
                    }
                });
                rows.forEach((row) => {
                    if (!row.selectable || !row.payload) {
                        return;
                    }
                    if (prefix && String(row.path || '').toLowerCase().startsWith(prefix)) {
                        selectedVersions.set(row.row_key, {
                            payloadStr: JSON.stringify(row.payload),
                            groupKey: row.group_key || groupKey,
                            itemId: row.target_item_id || '',
                        });
                    }
                });
                syncRenderedCheckboxStates();
                updateBulkState();
                return;
            }

            const groupClearBtn = event.target.closest('[data-emby-group-clear]');
            if (groupClearBtn) {
                const groupKey = groupClearBtn.dataset.embyGroupClear || '';
                Array.from(selectedVersions.entries()).forEach(([rk, entry]) => {
                    if (entry && entry.groupKey === groupKey) {
                        selectedVersions.delete(rk);
                    }
                });
                syncRenderedCheckboxStates();
                updateBulkState();
                return;
            }

            const groupRuleBtn = event.target.closest('[data-emby-group-rule-apply]');
            if (groupRuleBtn) {
                const groupKey = groupRuleBtn.dataset.embyGroupRuleApply || '';
                await applyRuleToGroupLazy(groupKey);
                return;
            }

            const groupDeleteBtn = event.target.closest('[data-emby-group-delete]');
            if (groupDeleteBtn && bulkForm) {
                if (!deleteAuthConfigured) {
                    showInlineStatus('请先配置 Emby 删除认证。', 'danger');
                    return;
                }
                if (dupDeleteBusy) {
                    showInlineStatus('已有删除操作正在进行，请稍候。', 'loading');
                    return;
                }
                const groupKey = groupDeleteBtn.dataset.embyGroupDelete || '';
                const entries = Array.from(selectedVersions.entries()).filter(([, entry]) => entry && entry.groupKey === groupKey);
                if (!entries.length) {
                    showInlineStatus('当前组还没有勾选要删除的版本。', 'danger');
                    return;
                }
                if (!confirm(`确认删除当前组勾选的 ${entries.length} 个版本吗？`)) {
                    return;
                }
                const originalHtml = groupDeleteBtn.innerHTML;
                dupDeleteBusy = true;
                groupDeleteBtn.disabled = true;
                groupDeleteBtn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
                try {
                    const payload = await postBulkDeletePayloads(entries.map(([, entry]) => entry.payloadStr));
                    dupDataVersion += 1;
                    entries.forEach(([rk]) => selectedVersions.delete(rk));
                    loadedGroups.delete(groupKey);
                    groupRenderedLimits.delete(groupKey);
                    await loadGroupPage(dupCurrentPage);
                    showInlineStatus(payload.message || `已删除当前组 ${entries.length} 个版本`, 'success');
                } catch (error) {
                    const errPayload = error.payload || {};
                    if (Number(errPayload.deleted || 0) > 0) {
                        dupDataVersion += 1;
                        selectedVersions.clear();
                        loadedGroups.delete(groupKey);
                        groupRenderedLimits.delete(groupKey);
                        await loadGroupPage(dupCurrentPage);
                        showInlineStatus(errPayload.message || error.message, 'danger');
                    } else {
                        showInlineStatus(`删除失败：${error.message}`, 'danger');
                    }
                    if (groupDeleteBtn.isConnected) {
                        groupDeleteBtn.disabled = !deleteAuthConfigured;
                        groupDeleteBtn.innerHTML = originalHtml;
                    }
                } finally {
                    dupDeleteBusy = false;
                }
                return;
            }

            const delVersionBtn = event.target.closest('[data-emby-delete-version]');
            if (delVersionBtn) {
                if (!deleteAuthConfigured) {
                    showInlineStatus('请先配置 Emby 删除认证。', 'danger');
                    return;
                }
                if (dupDeleteBusy) {
                    showInlineStatus('已有删除操作正在进行，请稍候。', 'loading');
                    return;
                }
                const confirmText = delVersionBtn.dataset.confirmText || '确认删除这个版本吗？';
                if (!confirm(confirmText)) {
                    return;
                }
                const itemId = delVersionBtn.dataset.itemId || '';
                const itemName = delVersionBtn.dataset.itemName || '';
                const rowKey = delVersionBtn.dataset.rowKey || '';
                const groupKey = delVersionBtn.dataset.groupKey || '';
                const originalHtml = delVersionBtn.innerHTML;
                dupDeleteBusy = true;
                delVersionBtn.disabled = true;
                delVersionBtn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
                try {
                    const formData = new FormData();
                    formData.append('action', 'delete_emby_item');
                    formData.append('tab', EMBY_BOOT.activeTab || 'duplicates');
                    formData.append('item_id', itemId);
                    formData.append('item_name', itemName);
                    const postUrl = currentManagePath();
                    const resp = await fetch(postUrl, {
                        method: 'POST',
                        body: formData,
                        headers: {
                            'X-Requested-With': 'XMLHttpRequest',
                            'Accept': 'application/json',
                        },
                    });
                    const payload = await readJsonPayload(resp, postUrl);
                    if (!resp.ok || payload.success === false) {
                        throw new Error(payload.message || (payload.errors || []).join('；') || `HTTP ${resp.status}`);
                    }
                    dupDataVersion += 1;
                    if (rowKey) {
                        selectedVersions.delete(rowKey);
                    }
                    if (itemId) {
                        Array.from(selectedVersions.entries()).forEach(([rk, entry]) => {
                            if (entry && entry.itemId === itemId) {
                                selectedVersions.delete(rk);
                            }
                        });
                    }
                    loadedGroups.delete(groupKey);
                    groupRenderedLimits.delete(groupKey);
                    await loadGroupPage(dupCurrentPage);
                    const refreshedItemEl = findGroupItemEl(groupKey);
                    if (refreshedItemEl) {
                        setGroupExpanded(refreshedItemEl, true);
                        await ensureGroupsLoaded([groupKey]);
                        renderGroupBody(groupKey, refreshedItemEl);
                    }
                    showInlineStatus(payload.message || '已删除版本', 'success');
                } catch (error) {
                    showInlineStatus(`删除失败：${error.message}`, 'danger');
                    if (delVersionBtn.isConnected) {
                        delVersionBtn.disabled = !deleteAuthConfigured;
                        delVersionBtn.innerHTML = originalHtml;
                    }
                } finally {
                    dupDeleteBusy = false;
                }
            }
        });

        dupSearchInput?.addEventListener('input', () => {
            if (dupSearchTimer) {
                window.clearTimeout(dupSearchTimer);
            }
            dupSearchTimer = window.setTimeout(() => {
                void loadGroupPage(1);
            }, 200);
        });

        dupPagePrevBtn?.addEventListener('click', () => {
            if (dupCurrentPage > 1) {
                void loadGroupPage(dupCurrentPage - 1);
            }
        });

        dupPageNextBtn?.addEventListener('click', () => {
            if (dupCurrentPage < dupTotalPages) {
                void loadGroupPage(dupCurrentPage + 1);
            }
        });

        dupExpandAllBtn?.addEventListener('click', async () => {
            const keys = dupGroupSummaries.map((g) => g.key).filter(Boolean);
            if (!keys.length) {
                return;
            }
            const origText = dupExpandAllBtn.textContent;
            dupExpandAllBtn.disabled = true;
            dupExpandAllBtn.textContent = '加载中...';
            try {
                await ensureGroupsLoaded(keys);
                keys.forEach((key) => {
                    const itemEl = findGroupItemEl(key);
                    if (!itemEl) {
                        return;
                    }
                    if (itemEl.dataset.embyGroupRendered !== '1') {
                        renderGroupBody(key, itemEl);
                    }
                    setGroupExpanded(itemEl, true);
                });
            } catch (error) {
                showInlineStatus(`展开本页失败：${error.message || error}`, 'danger');
            } finally {
                dupExpandAllBtn.disabled = false;
                dupExpandAllBtn.textContent = origText;
            }
        });

        dupCollapseAllBtn?.addEventListener('click', () => {
            dupAccordion.querySelectorAll('.accordion-item').forEach((itemEl) => {
                setGroupExpanded(itemEl, false);
            });
        });

        if (isOrganizeTab) {
            const initRule = readRule();
            if (!isRuleEmpty(initRule)) {
                dupActiveFilter = initRule;
            }
        }
        void loadGroupPage(1);
    }

    if (bulkForm) {
        bulkForm.addEventListener('submit', async (event) => {
            event.preventDefault();
            if (dupDeleteBusy) {
                showInlineStatus('已有删除操作正在进行，请稍候。', 'loading');
                return;
            }
            const count = updateBulkState();
            if (count <= 0) {
                return;
            }
            if (!confirm(`确认删除选中的 ${count} 个版本吗？`)) {
                return;
            }
            dupDeleteBusy = true;
            if (bulkButton) {
                bulkButton.disabled = true;
                bulkButton.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
            }
            try {
                if (isLazyDupMode) {
                    const payloads = Array.from(selectedVersions.values()).map((entry) => entry.payloadStr);
                    const payload = await postBulkDeletePayloads(payloads);
                    dupDataVersion += 1;
                    selectedVersions.clear();
                    loadedGroups.clear();
                    groupRenderedLimits.clear();
                    await loadGroupPage(dupCurrentPage);
                    showInlineStatus(payload.message || `已删除 ${count} 个版本`, 'success');
                } else {
                    const checked = getVersionCheckboxes().filter((item) => item.checked);
                    const payload = await postFormJson(bulkForm);
                    checked.forEach((item) => {
                        item.closest('[data-emby-version-row]')?.remove();
                    });
                    cleanupEmptyGroups();
                    updateBulkState();
                    showInlineStatus(payload.message || `已删除 ${count} 个版本`, 'success');
                }
            } catch (error) {
                const errPayload = error.payload || {};
                if (isLazyDupMode && Number(errPayload.deleted || 0) > 0) {
                    dupDataVersion += 1;
                    selectedVersions.clear();
                    loadedGroups.clear();
                    groupRenderedLimits.clear();
                    await loadGroupPage(dupCurrentPage);
                    showInlineStatus(errPayload.message || error.message, 'danger');
                } else {
                    showInlineStatus(`删除失败：${error.message}`, 'danger');
                }
            } finally {
                dupDeleteBusy = false;
                if (bulkButton) {
                    bulkButton.innerHTML = '<i class="bi bi-trash me-1"></i>批量删除所选';
                    updateBulkState();
                }
            }
        });
    }

    const lowRatingBulkForm = document.getElementById('embyLowRatingBulkDeleteForm');
    const lowRatingBulkButton = document.getElementById('embyLowRatingBulkDeleteButton');
    const lowRatingCount = document.getElementById('embyLowRatingSelectedCount');
    const lowRatingSelectAll = document.getElementById('embyLowRatingSelectAll');
    const lowRatingTbody = document.getElementById('embyLowRatingTbody');
    const isLazyLowRating = Boolean(lowRatingTbody && lowRatingTbody.dataset.embyLowRatingLazy === '1');
    const lowRatingSearch = document.getElementById('embyLowRatingSearch');
    const lowRatingTypeFilter = document.getElementById('embyLowRatingTypeFilter');
    const lowRatingPagination = document.getElementById('embyLowRatingPagination');
    const lowRatingPagePrev = document.getElementById('embyLowRatingPagePrevious');
    const lowRatingPageNext = document.getElementById('embyLowRatingPageNext');
    const lowRatingPageInfo = document.getElementById('embyLowRatingPageInfo');
    const lowRatingPageRange = document.getElementById('embyLowRatingPageRange');
    const lowRatingSelected = new Map();
    const LOW_RATING_PAGE_SIZE = 50;
    let lowRatingCurrentPage = 1;
    let lowRatingTotalPages = 1;
    let lowRatingPageItems = [];
    let lowRatingSearchTimer = null;
    let lowRatingReqSeq = 0;
    const lowRatingCanDelete = isLazyLowRating
        ? lowRatingTbody.dataset.deleteAuth === '1'
        : deleteAuthConfigured;

    const updateLowRatingBulkState = () => {
        if (isLazyLowRating) {
            const count = lowRatingSelected.size;
            if (lowRatingCount) lowRatingCount.textContent = String(count);
            if (lowRatingBulkButton) {
                lowRatingBulkButton.disabled = count === 0 || !lowRatingCanDelete;
            }
            if (lowRatingSelectAll) {
                const pageIds = lowRatingPageItems.map((it) => String(it.id || '')).filter(Boolean);
                const pageChecked = pageIds.filter((id) => lowRatingSelected.has(id)).length;
                lowRatingSelectAll.disabled = !lowRatingCanDelete || pageIds.length === 0;
                lowRatingSelectAll.checked = pageIds.length > 0 && pageChecked === pageIds.length;
                lowRatingSelectAll.indeterminate = pageChecked > 0 && pageChecked < pageIds.length;
            }
            return count;
        }
        const boxes = Array.from(document.querySelectorAll('[data-low-rating-checkbox]'));
        const enabledBoxes = boxes.filter((item) => !item.disabled);
        const checked = enabledBoxes.filter((item) => item.checked);
        if (lowRatingCount) lowRatingCount.textContent = String(checked.length);
        if (lowRatingBulkButton) lowRatingBulkButton.disabled = checked.length === 0 || lowRatingBulkButton.hasAttribute('title');
        if (lowRatingSelectAll) {
            lowRatingSelectAll.checked = enabledBoxes.length > 0 && checked.length === enabledBoxes.length;
            lowRatingSelectAll.indeterminate = checked.length > 0 && checked.length < enabledBoxes.length;
        }
        return checked;
    };

    async function loadLowRatingPage(page = 1) {
        if (!isLazyLowRating || !lowRatingTbody) {
            return;
        }
        const seq = ++lowRatingReqSeq;
        lowRatingTbody.innerHTML = '<tr><td colspan="8" class="text-center text-muted py-4"><span class="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>正在加载筛选结果…</td></tr>';
        try {
            const url = buildDupApiUrl(EMBY_BOOT.lowRatingItemsUrl, '/api/emby/duplicate_scan/low_rating_items');
            const resp = await fetch(url, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    'Accept': 'application/json',
                    'X-Requested-With': 'XMLHttpRequest',
                },
                body: JSON.stringify({
                    q: String(lowRatingSearch?.value || '').trim(),
                    media_type: String(lowRatingTypeFilter?.value || '').trim(),
                    page,
                    page_size: LOW_RATING_PAGE_SIZE,
                }),
            });
            const data = await readJsonPayload(resp, url);
            if (seq !== lowRatingReqSeq) {
                return;
            }
            if (!resp.ok || data.success === false) {
                throw new Error(data.message || `HTTP ${resp.status}`);
            }
            lowRatingPageItems = Array.isArray(data.items) ? data.items : [];
            lowRatingCurrentPage = Math.max(1, Number(data.page || 1));
            lowRatingTotalPages = Math.max(1, Number(data.total_pages || 1));
            if (lowRatingPagination) {
                lowRatingPagination.classList.toggle('d-none', lowRatingTotalPages <= 1);
            }
            if (lowRatingPagePrev) lowRatingPagePrev.disabled = lowRatingCurrentPage <= 1;
            if (lowRatingPageNext) lowRatingPageNext.disabled = lowRatingCurrentPage >= lowRatingTotalPages;
            if (lowRatingPageInfo) lowRatingPageInfo.textContent = `第 ${lowRatingCurrentPage} / ${lowRatingTotalPages} 页`;
            if (lowRatingPageRange) {
                const totalItems = Number(data.total_items || 0);
                const start = totalItems ? ((lowRatingCurrentPage - 1) * LOW_RATING_PAGE_SIZE + 1) : 0;
                const end = totalItems ? Math.min(totalItems, lowRatingCurrentPage * LOW_RATING_PAGE_SIZE) : 0;
                lowRatingPageRange.textContent = totalItems ? `显示 ${start}-${end} 部（共 ${totalItems} 部）` : '当前无匹配结果';
            }
            if (!lowRatingPageItems.length) {
                const emptyRow = document.createElement('tr');
                const emptyCell = document.createElement('td');
                emptyCell.colSpan = 8;
                emptyCell.className = 'text-center text-muted py-4';
                emptyCell.textContent = '没有符合当前搜索或类型筛选的媒体。';
                emptyRow.appendChild(emptyCell);
                lowRatingTbody.replaceChildren(emptyRow);
            } else {
                const frag = document.createDocumentFragment();
                lowRatingPageItems.forEach((item) => {
                    const tr = document.createElement('tr');
                    tr.dataset.embyVersionRow = '1';
                    const idStr = String(item.id || '');
                    const nameStr = String(item.name || '未命名媒体');

                    const checkTd = document.createElement('td');
                    const cb = document.createElement('input');
                    cb.className = 'form-check-input';
                    cb.type = 'checkbox';
                    cb.dataset.lowRatingCheckbox = '1';
                    cb.dataset.itemId = idStr;
                    cb.value = JSON.stringify({ action: 'item', item_id: idStr, label: nameStr });
                    cb.checked = lowRatingCanDelete && lowRatingSelected.has(idStr);
                    if (!lowRatingCanDelete) cb.disabled = true;
                    checkTd.appendChild(cb);
                    tr.appendChild(checkTd);

                    const mediaTd = document.createElement('td');
                    const flex = document.createElement('div');
                    flex.className = 'd-flex align-items-center gap-2';
                    if (item.image_tag) {
                        const img = document.createElement('img');
                        img.src = `/api/emby/item/${encodeURIComponent(idStr)}/primary-image?h=96&tag=${encodeURIComponent(item.image_tag)}`;
                        img.alt = '';
                        img.width = 40;
                        img.height = 60;
                        img.loading = 'lazy';
                        img.style.objectFit = 'cover';
                        img.style.borderRadius = '4px';
                        img.addEventListener('error', () => img.remove(), { once: true });
                        flex.appendChild(img);
                    }
                    const textBox = document.createElement('div');
                    const titleDiv = document.createElement('div');
                    titleDiv.className = 'fw-semibold';
                    titleDiv.textContent = nameStr;
                    textBox.appendChild(titleDiv);
                    if (item.original_title && item.original_title !== nameStr) {
                        const origDiv = document.createElement('div');
                        origDiv.className = 'text-muted small';
                        origDiv.textContent = item.original_title;
                        textBox.appendChild(origDiv);
                    }
                    flex.appendChild(textBox);
                    mediaTd.appendChild(flex);
                    tr.appendChild(mediaTd);

                    const typeTd = document.createElement('td');
                    const badge = document.createElement('span');
                    badge.className = 'badge text-bg-light';
                    badge.textContent = item.type_label || item.type || '-';
                    typeTd.appendChild(badge);
                    tr.appendChild(typeTd);

                    const yearTd = document.createElement('td');
                    yearTd.textContent = item.year || '-';
                    tr.appendChild(yearTd);

                    const ratingTd = document.createElement('td');
                    if (item.rating === null || item.rating === undefined) {
                        const muted = document.createElement('span');
                        muted.className = 'text-muted';
                        muted.textContent = '未评分';
                        ratingTd.appendChild(muted);
                    } else {
                        const strong = document.createElement('strong');
                        strong.className = 'text-danger';
                        strong.textContent = Number(item.rating).toFixed(1);
                        ratingTd.appendChild(strong);
                    }
                    tr.appendChild(ratingTd);

                    const criticTd = document.createElement('td');
                    criticTd.textContent = (item.critic_rating !== null && item.critic_rating !== undefined) ? String(item.critic_rating) : '-';
                    tr.appendChild(criticTd);

                    const pathTd = document.createElement('td');
                    const pathDiv = document.createElement('div');
                    pathDiv.className = 'emby-path';
                    pathDiv.title = item.path || '';
                    pathDiv.textContent = item.path || '-';
                    pathTd.appendChild(pathDiv);
                    tr.appendChild(pathTd);

                    const opTd = document.createElement('td');
                    opTd.className = 'text-end';
                    const delBtn = document.createElement('button');
                    delBtn.type = 'button';
                    delBtn.className = 'btn btn-outline-danger btn-sm';
                    delBtn.dataset.lowRatingDelete = '1';
                    delBtn.dataset.itemId = idStr;
                    delBtn.dataset.itemName = nameStr;
                    if (!lowRatingCanDelete) {
                        delBtn.disabled = true;
                        delBtn.title = '请先配置 Emby 删除认证';
                    }
                    delBtn.innerHTML = '<i class="bi bi-trash me-1"></i>删除';
                    opTd.appendChild(delBtn);
                    tr.appendChild(opTd);

                    frag.appendChild(tr);
                });
                lowRatingTbody.replaceChildren(frag);
            }
            updateLowRatingBulkState();
        } catch (error) {
            if (seq !== lowRatingReqSeq) {
                return;
            }
            const errTr = document.createElement('tr');
            const errTd = document.createElement('td');
            errTd.colSpan = 8;
            errTd.className = 'text-danger text-center py-4';
            errTd.textContent = `加载低评分结果失败：${error.message || error}`;
            errTr.appendChild(errTd);
            lowRatingTbody.replaceChildren(errTr);
        }
    }

    if (isLazyLowRating && lowRatingTbody) {
        lowRatingTbody.addEventListener('change', (event) => {
            const cb = event.target.closest('[data-low-rating-checkbox]');
            if (!cb) return;
            const idStr = cb.dataset.itemId || '';
            if (!idStr) return;
            if (cb.checked) {
                lowRatingSelected.set(idStr, cb.value);
            } else {
                lowRatingSelected.delete(idStr);
            }
            updateLowRatingBulkState();
        });
        lowRatingTbody.addEventListener('click', async (event) => {
            const btn = event.target.closest('[data-low-rating-delete]');
            if (!btn || !lowRatingCanDelete || dupDeleteBusy) return;
            const idStr = btn.dataset.itemId || '';
            const nameStr = btn.dataset.itemName || idStr;
            if (!confirm(`确认从 Emby 删除“${nameStr}”吗？此操作不可撤销，请先确认媒体名称和路径。`)) return;
            const origHtml = btn.innerHTML;
            dupDeleteBusy = true;
            btn.disabled = true;
            btn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
            try {
                const formData = new FormData();
                formData.append('action', 'delete_emby_item');
                formData.append('tab', 'low_rating');
                formData.append('item_id', idStr);
                formData.append('item_name', nameStr);
                const postUrl = currentManagePath();
                const resp = await fetch(postUrl, {
                    method: 'POST',
                    body: formData,
                    headers: { 'X-Requested-With': 'XMLHttpRequest', 'Accept': 'application/json' },
                });
                const payload = await readJsonPayload(resp, postUrl);
                if (!resp.ok || payload.success === false) {
                    throw new Error(payload.message || `HTTP ${resp.status}`);
                }
                lowRatingSelected.delete(idStr);
                await loadLowRatingPage(lowRatingCurrentPage);
                showInlineStatus(payload.message || `已删除 ${nameStr}`, 'success');
            } catch (error) {
                showInlineStatus(`删除失败：${error.message}`, 'danger');
                if (btn.isConnected) {
                    btn.disabled = false;
                    btn.innerHTML = origHtml;
                }
            } finally {
                dupDeleteBusy = false;
            }
        });
        lowRatingSearch?.addEventListener('input', () => {
            if (lowRatingSearchTimer) window.clearTimeout(lowRatingSearchTimer);
            lowRatingSearchTimer = window.setTimeout(() => { void loadLowRatingPage(1); }, 200);
        });
        lowRatingTypeFilter?.addEventListener('change', () => { void loadLowRatingPage(1); });
        lowRatingPagePrev?.addEventListener('click', () => { if (lowRatingCurrentPage > 1) void loadLowRatingPage(lowRatingCurrentPage - 1); });
        lowRatingPageNext?.addEventListener('click', () => { if (lowRatingCurrentPage < lowRatingTotalPages) void loadLowRatingPage(lowRatingCurrentPage + 1); });
        if (lowRatingSelectAll) {
            lowRatingSelectAll.addEventListener('change', () => {
                if (!lowRatingCanDelete) return;
                lowRatingPageItems.forEach((item) => {
                    const idStr = String(item.id || '');
                    if (!idStr) return;
                    if (lowRatingSelectAll.checked) {
                        lowRatingSelected.set(idStr, JSON.stringify({ action: 'item', item_id: idStr, label: String(item.name || '未命名媒体') }));
                    } else {
                        lowRatingSelected.delete(idStr);
                    }
                });
                lowRatingTbody.querySelectorAll('[data-low-rating-checkbox]').forEach((cb) => {
                    if (!cb.disabled) cb.checked = lowRatingSelectAll.checked;
                });
                updateLowRatingBulkState();
            });
        }
        void loadLowRatingPage(1);
    } else {
        Array.from(document.querySelectorAll('[data-low-rating-checkbox]')).forEach((checkbox) => checkbox.addEventListener('change', updateLowRatingBulkState));
        if (lowRatingSelectAll) {
            lowRatingSelectAll.addEventListener('change', () => {
                Array.from(document.querySelectorAll('[data-low-rating-checkbox]')).forEach((checkbox) => {
                    if (!checkbox.disabled) checkbox.checked = lowRatingSelectAll.checked;
                });
                updateLowRatingBulkState();
            });
        }
    }
    if (lowRatingBulkForm) {
        lowRatingBulkForm.addEventListener('submit', async (event) => {
            event.preventDefault();
            if (dupDeleteBusy) return;
            const countOrChecked = updateLowRatingBulkState();
            const count = isLazyLowRating ? countOrChecked : countOrChecked.length;
            if (!count || !confirm(`确认删除选中的 ${count} 部媒体吗？`)) return;
            dupDeleteBusy = true;
            if (lowRatingBulkButton) {
                lowRatingBulkButton.disabled = true;
                lowRatingBulkButton.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
            }
            try {
                if (isLazyLowRating) {
                    const formData = new FormData(lowRatingBulkForm);
                    formData.delete('selected_version');
                    lowRatingSelected.forEach((value) => formData.append('selected_version', value));
                    const postUrl = currentManagePath();
                    const resp = await fetch(postUrl, {
                        method: 'POST',
                        body: formData,
                        headers: { 'X-Requested-With': 'XMLHttpRequest', 'Accept': 'application/json' },
                    });
                    const payload = await readJsonPayload(resp, postUrl);
                    if (!resp.ok || payload.success === false) {
                        const err = new Error(payload.message || `HTTP ${resp.status}`);
                        err.payload = payload;
                        throw err;
                    }
                    lowRatingSelected.clear();
                    await loadLowRatingPage(lowRatingCurrentPage);
                    showInlineStatus(payload.message || `已删除 ${count} 部媒体`, 'success');
                } else {
                    const payload = await postFormJson(lowRatingBulkForm);
                    countOrChecked.forEach((checkbox) => checkbox.closest('tr')?.remove());
                    showInlineStatus(payload.message || `已删除 ${count} 部媒体`, 'success');
                    updateLowRatingBulkState();
                }
            } catch (error) {
                const errPayload = error.payload || {};
                if (isLazyLowRating && Number(errPayload.deleted || 0) > 0) {
                    lowRatingSelected.clear();
                    await loadLowRatingPage(lowRatingCurrentPage);
                    showInlineStatus(errPayload.message || error.message, 'danger');
                } else {
                    showInlineStatus(`删除失败：${error.message}`, 'danger');
                }
            } finally {
                dupDeleteBusy = false;
                if (lowRatingBulkButton) {
                    lowRatingBulkButton.innerHTML = '<i class="bi bi-trash me-1"></i>批量删除所选';
                    updateLowRatingBulkState();
                }
            }
        });
    }

    document.addEventListener('submit', async (event) => {
        const form = event.target;
        if (!(form instanceof HTMLFormElement) || !form.hasAttribute('data-emby-delete-form')) {
            return;
        }
        event.preventDefault();
        const confirmText = form.dataset.confirmText || '确认删除这个版本吗？';
        if (!confirm(confirmText)) {
            return;
        }
        const button = form.querySelector('button[type="submit"]');
        const originalButtonHtml = button ? button.innerHTML : '';
        if (button) {
            button.disabled = true;
            button.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>删除中...';
        }
        try {
            const payload = await postFormJson(form);
            const removed = removeVersionRow(findVersionRowForForm(form));
            if (removed && typeof updateLowRatingBulkState === 'function') {
                updateLowRatingBulkState();
            }
            const successMessage = payload.message || '已删除版本';
            showInlineStatus(
                removed ? successMessage : `${successMessage} 请刷新列表确认。`,
                'success'
            );
            if (!removed && button) {
                button.disabled = false;
                button.innerHTML = originalButtonHtml || '<i class="bi bi-trash me-1"></i>删除';
            }
        } catch (error) {
            showInlineStatus(`删除失败：${error.message}`, 'danger');
            if (button) {
                button.disabled = false;
                button.innerHTML = originalButtonHtml || '<i class="bi bi-trash me-1"></i>删除';
            }
        }
    });
});

document.addEventListener('DOMContentLoaded', () => {
    const panel = document.getElementById('embyPosterPanel');
    if (!panel) {
        return;
    }

    const ready = panel.dataset.posterReady === '1';
    const searchForm = document.getElementById('embyPosterSearchForm');
    const searchButton = document.getElementById('embyPosterSearchButton');
    const pauseButton = document.getElementById('embyPosterPauseButton');
    const imageModeSelect = document.getElementById('embyPosterImageMode');
    const posterFilterSelect = document.getElementById('embyPosterFilter');
    const loadMoreButton = document.getElementById('embyPosterLoadMore');
    const grid = document.getElementById('embyPosterGrid');
    const emptyState = document.getElementById('embyPosterEmpty');
    const summary = document.getElementById('embyPosterSummary');
    const globalStatus = document.getElementById('embyPosterStatus');
    const globalStatusText = document.getElementById('embyPosterStatusText');
    const bulkBar = document.getElementById('embyPosterBulkBar');
    const selectAllCheckbox = document.getElementById('embyPosterSelectAll');
    const selectAllResultsButton = document.getElementById('embyPosterSelectAllResults');
    const selectedCountElement = document.getElementById('embyPosterSelectedCount');
    const batchPreviewButton = document.getElementById('embyPosterBatchPreview');
    const batchApplyButton = document.getElementById('embyPosterBatchApply');
    const batchAutoButton = document.getElementById('embyPosterBatchAuto');
    const batchPortraitButton = document.getElementById('embyPosterBatchPortrait');
    const batchLandscapeButton = document.getElementById('embyPosterBatchLandscape');
    const deleteFailedButton = document.getElementById('embyPosterDeleteFailed');
    const pagination = document.getElementById('embyPosterPagination');
    const pagePreviousButton = document.getElementById('embyPosterPagePrevious');
    const pageNextButton = document.getElementById('embyPosterPageNext');
    const pageInfo = document.getElementById('embyPosterPageInfo');
    const pageRange = document.getElementById('embyPosterPageRange');
    const titleLocator = document.getElementById('embyPosterTitleLocator');
    const titleLocatorForm = document.getElementById('embyPosterTitleLocatorForm');
    const titleKeywordInput = document.getElementById('embyPosterTitleKeyword');
    const titleLocateButton = document.getElementById('embyPosterTitleLocateButton');
    const titlePreviousButton = document.getElementById('embyPosterTitlePrevious');
    const titleNextButton = document.getElementById('embyPosterTitleNext');
    const titleLocatorStatus = document.getElementById('embyPosterTitleLocatorStatus');
    const listUrl = EMBY_BOOT.posterListUrl || '/api/emby/poster/items';
    const previewUrl = EMBY_BOOT.posterPreviewUrl || '/api/emby/poster/preview';
    const applyUrl = EMBY_BOOT.posterApplyUrl || '/api/emby/poster/apply';
    const deleteUrl = EMBY_BOOT.posterDeleteUrl || '/api/emby/poster/delete';
    const currentImageUrlTemplate = EMBY_BOOT.posterCurrentImageUrlTemplate || '/api/emby/poster/current/__ITEM_ID__.jpg';
    const posterStateScope = panel.dataset.posterScope || 'unconfigured';
    const posterStateStorageKey = `tg-file-monitor:emby-poster:v2:${posterStateScope}`;
    const posterStateTtlMs = 2 * 60 * 60 * 1000;
    const posterStateMaxItems = 2000;
    const posterPageSize = 50;
    const batchPreviewConcurrency = 1;
    let nextStartIndex = 0;
    let hasMore = false;
    let loading = false;
    let renderedCount = 0;
    let scannedCount = 0;
    let totalCandidateCount = 0;
    let bulkWorking = false;
    let bulkOperation = '';
    let batchPreviewPauseRequested = false;
    let batchPreviewPaused = false;
    let activeBatchPreviewController = null;
    let scanPauseRequested = false;
    let scanPaused = false;
    let activeScanCriteria = null;
    let activePosterListController = null;
    let posterPageLeaving = false;
    let titleMatchQuery = '';
    let titleMatches = [];
    let titleMatchIndex = -1;
    let posterCurrentPage = 1;
    let posterLocatedItemId = '';
    const renderedIds = new Set();
    const renderedItems = new Map();
    const posterItemStates = new Map();

    function setGlobalStatus(message, tone = 'loading') {
        if (!globalStatus || !globalStatusText) {
            return;
        }
        globalStatus.classList.remove('is-loading', 'is-success', 'is-paused', 'is-danger');
        globalStatus.classList.add('is-visible');
        globalStatus.classList.add(
            tone === 'danger'
                ? 'is-danger'
                : (tone === 'success' ? 'is-success' : (tone === 'paused' ? 'is-paused' : 'is-loading'))
        );
        globalStatusText.textContent = message || '';
    }

    function setCardStatus(element, message, tone = '') {
        element.classList.remove('is-loading', 'is-success', 'is-paused', 'is-danger');
        if (tone) {
            element.classList.add(`is-${tone}`);
        }
        element.textContent = message || '';
    }

    async function guardedPosterFetch(url, options = {}) {
        while (true) {
            const response = await fetch(url, options);
            if (response.status !== 429) return response;
            const payload = await response.clone().json().catch(() => ({}));
            if (payload.code !== 'poster_wait') return response;
            const until = Number(payload.retry_at || 0) * 1000;
            if (!until || until <= Date.now()) return response;
            const waitLabel = '按请求保护配置等待后继续…';
            setGlobalStatus(waitLabel, 'paused');
            while (Date.now() < until) {
                if (options.signal?.aborted || (bulkWorking && batchPreviewPauseRequested)) {
                    throw new DOMException('已暂停', 'AbortError');
                }
                const remaining = Math.max(0, until - Date.now());
                setGlobalStatus(
                    `${waitLabel}（约 ${Math.ceil(remaining / 1000)} 秒）`,
                    'paused'
                );
                await new Promise(resolve => setTimeout(resolve, Math.min(1000, remaining)));
            }
        }
    }

    async function readJsonResponse(response) {
        const text = await response.text();
        let payload = {};
        if (text) {
            try {
                payload = JSON.parse(text);
            } catch (_) {
                const snippet = text.replace(/\s+/g, ' ').trim().slice(0, 160);
                throw new Error(snippet || `HTTP ${response.status}`);
            }
        }
        if (!response.ok || payload.success === false) {
            const error = new Error(payload.message || payload.error || `HTTP ${response.status}`);
            error.posterPaused = Boolean(payload.paused);
            error.posterRetryAt = Number(payload.retry_at || 0);
            error.posterCode = String(payload.code || '');
            if (error.posterPaused) {
                batchPreviewPauseRequested = true;
                batchPreviewPaused = true;
            }
            error.deletable = Boolean(payload.deletable);
            error.deleteItemId = String(payload.delete_item_id || '');
            error.deleteItemName = String(payload.delete_item_name || '');
            error.conflict = String(payload.conflict || '');
            error.canReplace = Boolean(payload.can_replace);
            error.existingFilename = String(payload.existing_filename || '');
            throw error;
        }
        return payload;
    }

    function appendMeta(metaBox, value) {
        if (!value) {
            return;
        }
        const badge = document.createElement('span');
        badge.textContent = value;
        metaBox.appendChild(badge);
    }

    function getPosterImageSpec(mode = '') {
        const rawMode = String(mode || imageModeSelect?.value || 'auto').toLowerCase();
        const normalizedMode = ['auto', 'portrait', 'landscape'].includes(rawMode) ? rawMode : 'auto';
        if (normalizedMode === 'auto') {
            return { mode: 'auto', modes: ['auto'], label: '跟随 Emby', filename: 'poster.jpg',
                width: 0, height: 0, dimensions: '由 Emby 媒体信息决定' };
        }
        if (normalizedMode === 'landscape') {
            return {
                mode: 'landscape',
                modes: ['landscape'],
                label: '横屏海报',
                filename: 'poster.jpg',
                width: 1920,
                height: 1080,
                dimensions: '1920 × 1080',
            };
        }
        return {
            mode: 'portrait',
            modes: ['portrait'],
            label: '竖屏海报',
            filename: 'poster.jpg',
            width: 1000,
            height: 1500,
            dimensions: '1000 × 1500',
        };
    }

    function readPosterScanCriteria() {
        const formData = new FormData(searchForm);
        return {
            q: String(formData.get('q') || ''),
            libraryId: String(formData.get('library_id') || ''),
            itemType: String(formData.get('item_type') || 'all'),
            imageMode: String(formData.get('image_mode') || 'auto'),
            posterFilter: String(formData.get('poster_filter') || 'missing'),
        };
    }

    function syncPosterScanControls() {
        const cardOperationActive = hasActivePosterCardOperation();
        if (searchButton) {
            searchButton.disabled = bulkWorking || loading || cardOperationActive || !ready;
        }
        if (imageModeSelect) {
            imageModeSelect.disabled = bulkWorking || loading || cardOperationActive;
        }
        if (posterFilterSelect) {
            posterFilterSelect.disabled = bulkWorking || loading || cardOperationActive;
        }
        if (pauseButton) {
            pauseButton.classList.toggle('d-none', !loading);
            pauseButton.disabled = !loading || scanPauseRequested;
            pauseButton.innerHTML = scanPauseRequested
                ? '<span class="spinner-border spinner-border-sm me-1"></span>正在暂停...'
                : '<i class="bi bi-pause-circle me-1"></i>暂停扫描';
        }
        if (loadMoreButton) {
            const canContinue = scanPaused || hasMore;
            loadMoreButton.disabled = bulkWorking || loading || cardOperationActive;
            loadMoreButton.classList.toggle('d-none', loading || !canContinue);
        }
        getPosterCards().forEach((card) => {
            card._posterActions?.syncControls?.();
        });
        syncPosterPagination();
    }

    function requestPosterScanPause() {
        if (!loading || scanPauseRequested) {
            return;
        }
        scanPauseRequested = true;
        setGlobalStatus(
            `正在暂停扫描；已找到的 ${renderedCount} 个条目会保留，暂停后可先补全。`,
            'loading'
        );
        syncPosterScanControls();
        if (activePosterListController) {
            activePosterListController.abort();
        }
    }

    function showPosterScanPaused(scanImageSpec) {
        scanPaused = true;
        const totalText = totalCandidateCount > 0 ? ` / 库内 ${totalCandidateCount} 个候选` : '';
        const filterLabel = getPosterFilterLabel(activeScanCriteria?.posterFilter, scanImageSpec);
        summary.textContent = `扫描已暂停：已检查 ${scannedCount} 个媒体${totalText}，保留 ${renderedCount} 个${filterLabel}条目。`;
        if (!renderedCount) {
            emptyState.classList.remove('d-none');
            emptyState.querySelector('span').textContent = '扫描已暂停，当前还没有发现缺海报媒体；可稍后继续扫描。';
        }
        setGlobalStatus(
            `扫描已暂停，可先补全已找到的 ${renderedCount} 个条目，稍后再从当前位置继续。`,
            'paused'
        );
    }

    function getPosterFilterLabel(filter, imageSpec) {
        if (filter === 'any') return '所有媒体';
        if (filter === 'all') return '已有海报的';
        if (filter === 'portrait') return '竖向海报';
        if (filter === 'landscape') return '横向海报';
        return `缺少${imageSpec.label}的`;
    }

    function getPosterCards() {
        return Array.from(grid.querySelectorAll('.emby-poster-card'));
    }

    function getPosterResultCount() {
        return renderedItems.size;
    }

    function getPosterPageCount() {
        return Math.max(1, Math.ceil(getPosterResultCount() / posterPageSize));
    }

    function clampPosterPage(page) {
        const numericPage = Number(page);
        const requestedPage = Number.isFinite(numericPage) ? Math.floor(numericPage) : 1;
        return Math.min(Math.max(1, requestedPage), getPosterPageCount());
    }

    function getPosterOrderedEntries() {
        return Array.from(renderedItems.entries());
    }

    function hasActivePosterCardOperation() {
        return getPosterCards().some((card) => Boolean(card._posterActions?.isWorking?.()));
    }

    function snapshotRenderedPosterCards() {
        getPosterCards().forEach((card) => {
            const itemId = card.dataset.itemId || '';
            if (!itemId) {
                return;
            }
            const snapshot = card._posterActions?.snapshot?.();
            if (snapshot) {
                posterItemStates.set(itemId, snapshot);
            }
        });
    }

    function syncPosterPagination() {
        const resultCount = getPosterResultCount();
        const pageCount = getPosterPageCount();
        posterCurrentPage = clampPosterPage(posterCurrentPage);
        pagination?.classList.toggle('d-none', resultCount === 0);
        if (pageInfo) {
            pageInfo.textContent = `第 ${posterCurrentPage} / ${pageCount} 页`;
        }
        if (pageRange) {
            const start = resultCount ? ((posterCurrentPage - 1) * posterPageSize) + 1 : 0;
            const end = Math.min(resultCount, posterCurrentPage * posterPageSize);
            pageRange.textContent = resultCount
                ? `显示 ${start}-${end} / ${resultCount} 个结果，每页最多 ${posterPageSize} 个`
                : `每页最多 ${posterPageSize} 个结果`;
        }
        const pageLocked = loading || bulkWorking || hasActivePosterCardOperation();
        if (pagePreviousButton) {
            pagePreviousButton.disabled = pageLocked || resultCount === 0 || posterCurrentPage <= 1;
        }
        if (pageNextButton) {
            pageNextButton.disabled = pageLocked || resultCount === 0 || posterCurrentPage >= pageCount;
        }
    }

    function renderPosterPage({ scrollToPage = false } = {}) {
        snapshotRenderedPosterCards();
        const resultCount = getPosterResultCount();
        posterCurrentPage = clampPosterPage(posterCurrentPage);
        grid.replaceChildren();
        if (resultCount) {
            const fragment = document.createDocumentFragment();
            const start = (posterCurrentPage - 1) * posterPageSize;
            const pageEntries = getPosterOrderedEntries().slice(start, start + posterPageSize);
            for (const [itemId, item] of pageEntries) {
                fragment.appendChild(createPosterCard(item, posterItemStates.get(itemId) || {}));
            }
            grid.appendChild(fragment);
        }
        renderedCount = resultCount;
        emptyState.classList.toggle('d-none', resultCount > 0);
        applyPosterTitleLocationToRenderedCards();
        syncPosterPagination();
        updatePosterBulkState();
        if (scrollToPage) {
            pagination?.scrollIntoView({ behavior: 'smooth', block: 'start', inline: 'nearest' });
        }
    }

    function canChangePosterPage() {
        if (loading) {
            setGlobalStatus('扫描中暂不能翻页；可暂停扫描后再查看其他页。', 'paused');
            return false;
        }
        if (bulkWorking || hasActivePosterCardOperation()) {
            setGlobalStatus('当前有海报正在生成或保存，完成后再翻页。', 'paused');
            return false;
        }
        return true;
    }

    function goToPosterPage(page, { scrollToPage = true } = {}) {
        const nextPage = clampPosterPage(page);
        if (nextPage === posterCurrentPage) {
            syncPosterPagination();
            return true;
        }
        if (!canChangePosterPage()) {
            syncPosterPagination();
            return false;
        }
        posterCurrentPage = nextPage;
        renderPosterPage({ scrollToPage });
        persistPosterState();
        return true;
    }

    function normalizePosterTitle(value) {
        return String(value || '')
            .normalize('NFKC')
            .toLocaleLowerCase()
            .replace(/\s+/g, ' ')
            .trim();
    }

    function clearRenderedPosterTitleMarkers() {
        getPosterCards().forEach((card) => {
            card.classList.remove('is-title-located');
            card.removeAttribute('aria-current');
        });
    }

    function applyPosterTitleLocationToRenderedCards({ scroll = false } = {}) {
        clearRenderedPosterTitleMarkers();
        if (!posterLocatedItemId) {
            return null;
        }
        const locatedCard = getPosterCards().find((card) => card.dataset.itemId === posterLocatedItemId);
        if (!locatedCard) {
            return null;
        }
        locatedCard.classList.add('is-title-located');
        locatedCard.setAttribute('aria-current', 'true');
        if (scroll) {
            locatedCard.scrollIntoView({ behavior: 'smooth', block: 'center', inline: 'nearest' });
        }
        return locatedCard;
    }

    function clearPosterTitleLocation(message = '') {
        clearRenderedPosterTitleMarkers();
        titleMatchQuery = '';
        titleMatches = [];
        titleMatchIndex = -1;
        posterLocatedItemId = '';
        if (titleLocatorStatus && message) {
            titleLocatorStatus.textContent = message;
        }
        if (titlePreviousButton) {
            titlePreviousButton.disabled = true;
        }
        if (titleNextButton) {
            titleNextButton.disabled = true;
        }
    }

    function invalidatePosterTitleMatches(message = '') {
        clearRenderedPosterTitleMarkers();
        titleMatchQuery = '';
        titleMatches = [];
        titleMatchIndex = -1;
        posterLocatedItemId = '';
        if (titleLocatorStatus && message) {
            titleLocatorStatus.textContent = message;
        }
        if (titlePreviousButton) {
            titlePreviousButton.disabled = true;
        }
        if (titleNextButton) {
            titleNextButton.disabled = true;
        }
    }

    function findPosterTitleMatches(normalizedQuery) {
        return getPosterOrderedEntries()
            .map(([itemId, item], order) => {
                const titleText = String(item?.name || item?.title || '');
                const normalizedTitle = normalizePosterTitle(titleText);
                let rank = 3;
                if (normalizedTitle === normalizedQuery) {
                    rank = 0;
                } else if (normalizedTitle.startsWith(normalizedQuery)) {
                    rank = 1;
                } else if (normalizedTitle.includes(normalizedQuery)) {
                    rank = 2;
                }
                return {
                    itemId,
                    order,
                    page: Math.floor(order / posterPageSize) + 1,
                    rank,
                    titleText,
                };
            })
            .filter((entry) => entry.rank < 3)
            .sort((left, right) => left.rank - right.rank || left.order - right.order);
    }

    function locatePosterTitle(direction = 1) {
        const rawQuery = String(titleKeywordInput?.value || '').trim();
        const normalizedQuery = normalizePosterTitle(rawQuery);
        if (!normalizedQuery) {
            clearPosterTitleLocation('请输入要查找的影片标题。');
            titleKeywordInput?.focus();
            return;
        }

        const matches = findPosterTitleMatches(normalizedQuery);
        if (!matches.length) {
            clearPosterTitleLocation(`当前 ${getPosterResultCount()} 个结果中没有标题包含“${rawQuery}”的影片。`);
            return;
        }

        const currentItemId = titleMatches[titleMatchIndex]?.itemId || posterLocatedItemId || '';
        const sameQuery = normalizedQuery === titleMatchQuery;
        const retainedIndex = sameQuery && currentItemId
            ? matches.findIndex((entry) => entry.itemId === currentItemId)
            : -1;
        const nextMatchIndex = retainedIndex >= 0
            ? (retainedIndex + direction + matches.length) % matches.length
            : (direction < 0 ? matches.length - 1 : 0);
        const match = matches[nextMatchIndex];
        if (match.page !== posterCurrentPage && !canChangePosterPage()) {
            return;
        }

        titleMatchQuery = normalizedQuery;
        titleMatches = matches;
        titleMatchIndex = nextMatchIndex;
        posterLocatedItemId = match.itemId;
        if (match.page !== posterCurrentPage) {
            posterCurrentPage = match.page;
            renderPosterPage({ scrollToPage: false });
            applyPosterTitleLocationToRenderedCards({ scroll: true });
        } else {
            applyPosterTitleLocationToRenderedCards({ scroll: true });
        }

        const pageText = getPosterPageCount() > 1 ? `（第 ${match.page} 页）` : '';
        if (titleLocatorStatus) {
            titleLocatorStatus.textContent = titleMatches.length > 1
                ? `已定位 ${titleMatchIndex + 1} / ${titleMatches.length}${pageText}：《${match.titleText}》。可切换上一个或下一个匹配。`
                : `已定位${pageText}：《${match.titleText}》。`;
        }
        if (titlePreviousButton) {
            titlePreviousButton.disabled = titleMatches.length < 2;
        }
        if (titleNextButton) {
            titleNextButton.disabled = titleMatches.length < 2;
        }
        syncPosterPagination();
        persistPosterState();
    }

    function syncPosterTitleLocator() {
        const hasResults = getPosterResultCount() > 0;
        titleLocator?.classList.toggle('d-none', !hasResults);
        if (titleKeywordInput) {
            titleKeywordInput.disabled = !hasResults;
        }
        if (titleLocateButton) {
            titleLocateButton.disabled = !hasResults;
        }
        if (!hasResults) {
            clearPosterTitleLocation('扫描出结果后，可在这里按标题快速定位影片。');
        }
    }

    function getPosterStatusTone(element) {
        if (!element) {
            return '';
        }
        return ['loading', 'success', 'paused', 'danger'].find((tone) => (
            element.classList.contains(`is-${tone}`)
        )) || '';
    }

    function clearPersistedPosterState() {
        try {
            window.sessionStorage.removeItem(posterStateStorageKey);
        } catch (_) {
            // Browser storage may be disabled; the page still works without persistence.
        }
    }

    function persistPosterState() {
        if (!activeScanCriteria && renderedItems.size === 0 && !loading) {
            return;
        }
        snapshotRenderedPosterCards();
        const cardEntries = getPosterOrderedEntries()
            .slice(0, posterStateMaxItems)
            .map(([itemId, item]) => {
                if (!item) {
                    return null;
                }
                return {
                    item,
                    state: posterItemStates.get(itemId) || {},
                };
            })
            .filter(Boolean);
        renderedCount = renderedItems.size;
        const payload = {
            version: 2,
            scope: posterStateScope,
            savedAt: Date.now(),
            criteria: activeScanCriteria ? { ...activeScanCriteria } : readPosterScanCriteria(),
            nextStartIndex,
            hasMore,
            scannedCount,
            totalCandidateCount,
            renderedCount,
            posterCurrentPage,
            posterLocatedItemId,
            titleMatchQuery,
            titleMatchIndex,
            scanPaused,
            wasLoading: loading,
            batchPreviewPaused,
            bulkOperation: bulkWorking ? bulkOperation : '',
            summaryText: summary?.textContent || '',
            emptyText: emptyState?.querySelector('span')?.textContent || '',
            statusText: globalStatusText?.textContent || '',
            statusTone: getPosterStatusTone(globalStatus),
            items: cardEntries,
        };
        try {
            window.sessionStorage.setItem(posterStateStorageKey, JSON.stringify(payload));
        } catch (_) {
            try {
                payload.items = cardEntries.slice(0, 500);
                payload.renderedCount = payload.items.length;
                payload.posterCurrentPage = Math.min(
                    payload.posterCurrentPage,
                    Math.max(1, Math.ceil(payload.items.length / posterPageSize))
                );
                window.sessionStorage.setItem(posterStateStorageKey, JSON.stringify(payload));
            } catch (_) {
                clearPersistedPosterState();
            }
        }
    }

    function restorePosterState() {
        let state;
        try {
            const raw = window.sessionStorage.getItem(posterStateStorageKey);
            state = raw ? JSON.parse(raw) : null;
        } catch (_) {
            clearPersistedPosterState();
            return false;
        }
        if (
            !state
            || state.version !== 2
            || state.scope !== posterStateScope
            || !Number.isFinite(Number(state.savedAt))
            || (Date.now() - Number(state.savedAt)) > posterStateTtlMs
            || !state.criteria
            || !Array.isArray(state.items)
        ) {
            clearPersistedPosterState();
            return false;
        }

        activeScanCriteria = {
            q: String(state.criteria.q || ''),
            libraryId: String(state.criteria.libraryId || ''),
            itemType: String(state.criteria.itemType || 'all'),
            imageMode: String(state.criteria.imageMode || 'auto'),
            posterFilter: String(state.criteria.posterFilter || 'missing'),
        };
        const keywordInput = document.getElementById('embyPosterKeyword');
        const librarySelect = document.getElementById('embyPosterLibrary');
        const itemTypeSelect = document.getElementById('embyPosterItemType');
        if (keywordInput) {
            keywordInput.value = activeScanCriteria.q;
        }
        if (librarySelect) {
            librarySelect.value = activeScanCriteria.libraryId;
        }
        if (itemTypeSelect) {
            itemTypeSelect.value = activeScanCriteria.itemType;
        }
        if (imageModeSelect) {
            imageModeSelect.value = activeScanCriteria.imageMode;
        }
        if (posterFilterSelect) {
            posterFilterSelect.value = activeScanCriteria.posterFilter;
        }

        nextStartIndex = Math.max(0, Number(state.nextStartIndex || 0));
        hasMore = Boolean(state.hasMore);
        scannedCount = Math.max(0, Number(state.scannedCount || 0));
        totalCandidateCount = Math.max(0, Number(state.totalCandidateCount || 0));
        scanPaused = Boolean(state.scanPaused || state.wasLoading || state.hasMore);
        batchPreviewPaused = Boolean(state.batchPreviewPaused || state.bulkOperation === 'preview');
        renderedIds.clear();
        renderedItems.clear();
        posterItemStates.clear();
        grid.replaceChildren();

        for (const entry of state.items.slice(0, posterStateMaxItems)) {
            const item = entry?.item;
            const itemId = String(item?.id || '');
            if (!itemId || renderedIds.has(itemId)) {
                continue;
            }
            renderedIds.add(itemId);
            renderedItems.set(itemId, item);
            posterItemStates.set(itemId, entry?.state || {});
        }
        renderedCount = renderedIds.size;
        posterCurrentPage = clampPosterPage(state.posterCurrentPage || 1);
        posterLocatedItemId = String(state.posterLocatedItemId || '');
        titleMatchQuery = String(state.titleMatchQuery || '');
        titleMatches = titleMatchQuery ? findPosterTitleMatches(titleMatchQuery) : [];
        const restoredTitleMatchIndex = Number(state.titleMatchIndex ?? -1);
        titleMatchIndex = Number.isFinite(restoredTitleMatchIndex)
            ? Math.min(Math.max(-1, restoredTitleMatchIndex), titleMatches.length - 1)
            : -1;
        if (titleMatchIndex < 0 && posterLocatedItemId) {
            titleMatchIndex = titleMatches.findIndex((entry) => entry.itemId === posterLocatedItemId);
        }
        renderPosterPage();
        if (!renderedCount && state.emptyText) {
            emptyState.querySelector('span').textContent = state.emptyText;
        }
        if (state.summaryText) {
            summary.textContent = state.summaryText;
        }

        if (state.wasLoading) {
            setGlobalStatus(
                `页面切换时扫描已暂停，已恢复 ${renderedCount} 个结果；可先补全或继续扫描。`,
                'paused'
            );
        } else if (state.bulkOperation === 'preview') {
            setGlobalStatus(
                `页面切换时批量预览已暂停，已恢复 ${renderedCount} 个扫描结果和已有预览。`,
                'paused'
            );
        } else if (state.statusText) {
            setGlobalStatus(
                state.statusText,
                state.statusTone === 'loading' ? 'paused' : (state.statusTone || 'success')
            );
        } else {
            setGlobalStatus(`已恢复上次扫描的 ${renderedCount} 个结果。`, scanPaused ? 'paused' : 'success');
        }
        return true;
    }

    function getPosterItemRequiredModes(item, state = null) {
        const stateModes = Array.isArray(state?.requiredModes)
            ? state.requiredModes.filter((mode) => ['auto', 'portrait', 'landscape'].includes(mode))
            : [];
        if (stateModes.length) {
            return stateModes;
        }
        const modes = Array.isArray(item?.missing_image_modes)
            ? item.missing_image_modes.filter((mode) => ['auto', 'portrait', 'landscape'].includes(mode))
            : [];
        return modes.length ? modes : [...(getPosterImageSpec().modes || [getPosterImageSpec().mode])];
    }

    function isPosterItemStateCompleted(item, state = {}) {
        const completedModes = new Set(Array.isArray(state.completedModes) ? state.completedModes : []);
        return getPosterItemRequiredModes(item, state).every((mode) => completedModes.has(mode));
    }

    function posterItemStateHasPreview(item, state = {}) {
        const completedModes = new Set(Array.isArray(state.completedModes) ? state.completedModes : []);
        const previewTokens = state.previewTokens && typeof state.previewTokens === 'object'
            ? state.previewTokens
            : {};
        const pendingModes = getPosterItemRequiredModes(item, state).filter((mode) => !completedModes.has(mode));
        return pendingModes.length > 0 && pendingModes.every((mode) => Boolean(previewTokens[mode]));
    }

    function getSelectedPosterEntries() {
        const renderedCardsById = new Map(getPosterCards().map((card) => [card.dataset.itemId || '', card]));
        return getPosterOrderedEntries().filter(([itemId, item]) => {
            const card = renderedCardsById.get(itemId);
            if (card) {
                const checkbox = card.querySelector('[data-poster-select]');
                return Boolean(checkbox?.checked && !card._posterActions?.isApplied());
            }
            const state = posterItemStates.get(itemId) || {};
            return Boolean(state.selected) && !isPosterItemStateCompleted(item, state);
        });
    }

    function getPosterCardForBatch(itemId, item) {
        const renderedCard = getPosterCards().find((card) => card.dataset.itemId === itemId);
        return renderedCard || createPosterCard(item, posterItemStates.get(itemId) || {});
    }

    function saveBatchPosterCardState(itemId, card) {
        const snapshot = card?._posterActions?.snapshot?.();
        if (snapshot) {
            posterItemStates.set(itemId, snapshot);
        }
    }

    function updatePosterBulkState() {
        snapshotRenderedPosterCards();
        const cards = getPosterCards();
        syncPosterTitleLocator();
        const selectable = cards.filter((card) => {
            const checkbox = card.querySelector('[data-poster-select]');
            return checkbox && !card._posterActions?.isApplied();
        });
        const pageSelected = selectable.filter((card) => card.querySelector('[data-poster-select]')?.checked);
        const selectedEntries = getSelectedPosterEntries();
        const selectableResultCount = getPosterOrderedEntries().filter(([itemId, item]) => (
            !isPosterItemStateCompleted(item, posterItemStates.get(itemId) || {})
        )).length;
        const failedResultCount = getPosterOrderedEntries().filter(([itemId, item]) => {
            const state = posterItemStates.get(itemId) || {};
            return state.previewUnplayable
                && Boolean(state.previewDeleteItemId)
                && String(item?.type || '').toLowerCase() === 'movie'
                && !isPosterItemStateCompleted(item, state);
        }).length;
        const previewReadyCount = selectedEntries.filter(([itemId, item]) => (
            posterItemStateHasPreview(item, posterItemStates.get(itemId) || {})
        )).length;
        const previewMissingCount = Math.max(0, selectedEntries.length - previewReadyCount);
        if (batchPreviewPaused && previewMissingCount === 0) {
            batchPreviewPaused = false;
        }
        if (bulkBar) {
            bulkBar.classList.toggle('d-none', getPosterResultCount() === 0);
        }
        if (selectedCountElement) {
            selectedCountElement.textContent = String(selectedEntries.length);
        }
        const controlsLocked = loading || bulkWorking || hasActivePosterCardOperation();
        if (selectAllCheckbox) {
            selectAllCheckbox.disabled = controlsLocked || selectable.length === 0;
            selectAllCheckbox.checked = selectable.length > 0 && pageSelected.length === selectable.length;
            selectAllCheckbox.indeterminate = pageSelected.length > 0 && pageSelected.length < selectable.length;
        }
        if (selectAllResultsButton) {
            const allResultsSelected = selectableResultCount > 0 && selectedEntries.length === selectableResultCount;
            selectAllResultsButton.disabled = controlsLocked || selectableResultCount === 0;
            selectAllResultsButton.innerHTML = allResultsSelected
                ? '<i class="bi bi-x-square me-1"></i>取消全部选择'
                : `<i class="bi bi-check2-square me-1"></i>全选全部 ${selectableResultCount} 项`;
        }
        if (batchPreviewButton) {
            if (bulkWorking && bulkOperation === 'preview') {
                batchPreviewButton.disabled = batchPreviewPauseRequested;
                batchPreviewButton.innerHTML = batchPreviewPauseRequested
                    ? '<span class="spinner-border spinner-border-sm me-1"></span>正在暂停...'
                    : '<i class="bi bi-pause-circle me-1"></i>暂停生成';
            } else {
                batchPreviewButton.disabled = controlsLocked || selectedEntries.length === 0;
                batchPreviewButton.innerHTML = batchPreviewPaused && previewMissingCount > 0
                    ? '<i class="bi bi-play-fill me-1"></i>继续生成预览'
                    : '<i class="bi bi-images me-1"></i>批量生成预览';
            }
        }
        if (batchApplyButton) {
            batchApplyButton.disabled = controlsLocked || previewReadyCount === 0;
        }
        if (batchAutoButton) {
            batchAutoButton.disabled = controlsLocked || selectedEntries.length === 0;
        }
        if (batchPortraitButton) {
            batchPortraitButton.disabled = controlsLocked || selectedEntries.length === 0;
        }
        if (batchLandscapeButton) {
            batchLandscapeButton.disabled = controlsLocked || selectedEntries.length === 0;
        }
        if (deleteFailedButton) {
            deleteFailedButton.disabled = controlsLocked || failedResultCount === 0;
            deleteFailedButton.innerHTML = failedResultCount
                ? `<i class="bi bi-trash me-1"></i>删除无法预览（${failedResultCount}）`
                : '<i class="bi bi-trash me-1"></i>删除无法预览';
        }
        cards.forEach((card) => {
            const checkbox = card.querySelector('[data-poster-select]');
            card.classList.toggle('is-selected', Boolean(checkbox?.checked && !card._posterActions?.isApplied()));
        });
        syncPosterPagination();
        return { cards, selectable, selectedEntries, previewReadyCount, previewMissingCount };
    }

    function setPosterBulkWorking(working, operation = '') {
        bulkWorking = Boolean(working);
        bulkOperation = bulkWorking ? String(operation || '') : '';
        getPosterCards().forEach((card) => {
            if (card._posterActions?.syncControls) {
                card._posterActions.syncControls();
                return;
            }
            const fallbackCheckbox = card.querySelector('[data-poster-select]');
            if (fallbackCheckbox) {
                fallbackCheckbox.disabled = bulkWorking;
            }
        });
        syncPosterScanControls();
        updatePosterBulkState();
    }

    function requestBatchPreviewPause() {
        if (!bulkWorking || bulkOperation !== 'preview' || batchPreviewPauseRequested) {
            return;
        }
        batchPreviewPauseRequested = true;
        batchPreviewPaused = true;
        setGlobalStatus('正在暂停批量预览生成；已生成的预览会保留…', 'loading');
        updatePosterBulkState();
        if (activeBatchPreviewController) {
            activeBatchPreviewController.abort();
        }
    }

    function createPosterCard(item, restoredState = null) {
        const requestedImageSpec = getPosterImageSpec();
        const restoredModes = Array.isArray(restoredState?.requiredModes)
            ? restoredState.requiredModes.filter((mode) => ['auto', 'portrait', 'landscape'].includes(mode))
            : [];
        const requestedModes = restoredModes.length
            ? [restoredModes[0]]
            : (requestedImageSpec.modes || [requestedImageSpec.mode]);
        const backendMissingModes = Array.isArray(item.missing_image_modes)
            ? item.missing_image_modes.filter((mode) => ['auto', 'portrait', 'landscape'].includes(mode))
            : [];
        const requiredModes = requestedModes.filter((mode) => (
            !backendMissingModes.length || backendMissingModes.includes(mode)
        ));
        if (!requiredModes.length) {
            requiredModes.push(...requestedModes);
        }
        const requiredSpecs = requiredModes.map((mode) => getPosterImageSpec(mode));
        const requiredFilenameLabel = requiredSpecs.map((spec) => spec.filename).join(' + ');
        const requiredLabel = requiredSpecs.map((spec) => spec.label).join(' + ');
        const initialPreviewMode = requiredModes[0] || 'auto';

        const card = document.createElement('article');
        card.className = 'card emby-poster-card';
        card.dataset.itemId = item.id || '';
        card.dataset.itemTitle = item.name || '';
        card.dataset.imageMode = requestedImageSpec.mode;
        card.dataset.requiredImageModes = requiredModes.join(',');

        const previewBox = document.createElement('div');
        previewBox.className = 'emby-poster-preview';
        previewBox.classList.toggle('is-landscape', initialPreviewMode === 'landscape');
        const image = document.createElement('img');
        image.alt = `${item.name || '媒体'} 随机封面预览`;
        const placeholder = document.createElement('div');
        placeholder.className = 'emby-poster-placeholder';
        const placeholderIcon = document.createElement('i');
        placeholderIcon.className = 'bi bi-image';
        const placeholderText = document.createElement('span');
        placeholderText.textContent = item.has_poster
            ? '正在载入现有 poster.jpg'
            : (item.type === 'Folder'
            ? `当前目录缺少 ${requiredFilenameLabel}`
            : `当前缺少${requiredLabel}`);
        placeholder.append(placeholderIcon, placeholderText);

        const previewSwitchButtons = new Map();
        let previewSwitch = null;
        if (requiredModes.length > 1) {
            previewSwitch = document.createElement('div');
            previewSwitch.className = 'emby-poster-preview-switch';
            requiredModes.forEach((mode) => {
                const modeSpec = getPosterImageSpec(mode);
                const switchButton = document.createElement('button');
                switchButton.type = 'button';
                switchButton.disabled = true;
                switchButton.textContent = modeSpec.label;
                switchButton.title = `${modeSpec.label} · ${modeSpec.dimensions}`;
                previewSwitchButtons.set(mode, switchButton);
                previewSwitch.appendChild(switchButton);
            });
        }

        const selectControl = document.createElement('label');
        selectControl.className = 'emby-poster-select-control';
        selectControl.title = `选择《${item.name || '该媒体'}》`;
        const selectInput = document.createElement('input');
        selectInput.type = 'checkbox';
        selectInput.className = 'form-check-input';
        selectInput.dataset.posterSelect = '1';
        selectInput.setAttribute('aria-label', `选择《${item.name || '该媒体'}》`);
        selectControl.appendChild(selectInput);
        previewBox.append(image, placeholder);
        if (previewSwitch) {
            previewBox.appendChild(previewSwitch);
        }
        previewBox.appendChild(selectControl);

        const body = document.createElement('div');
        body.className = 'emby-poster-card-body';
        const title = document.createElement('h3');
        title.className = 'emby-poster-card-title';
        title.textContent = item.name || '未命名媒体';
        title.title = item.name || '';
        const meta = document.createElement('div');
        meta.className = 'emby-poster-meta';
        appendMeta(meta, item.type_label || item.type || '媒体');
        appendMeta(meta, item.year ? `${item.year} 年` : '');
        appendMeta(meta, item.runtime_minutes ? `${item.runtime_minutes} 分钟` : '');
        appendMeta(meta, item.has_poster
            ? `当前：${item.poster_orientation === 'landscape' ? '横向' : '竖向'} · 目标：${requestedImageSpec.label}`
            : `待补：${requiredModes.map((mode) => getPosterImageSpec(mode).label).join(' + ')}`);
        const overview = document.createElement('div');
        overview.className = 'emby-poster-overview';
        overview.textContent = item.overview || '暂无简介；可直接随机截取画面作为封面。';
        const itemStatus = document.createElement('div');
        itemStatus.className = 'emby-poster-item-status';
        itemStatus.textContent = item.type === 'Series'
            ? '点击后会随机选择一个真实分集截帧。'
            : (item.type === 'Folder'
                ? '点击后会从文件夹内随机选择可播放视频截帧。'
                : '点击后会随机选择影片中的画面。');

        const actions = document.createElement('div');
        actions.className = 'emby-poster-actions';
        const directionGroup = document.createElement('div');
        directionGroup.className = 'btn-group btn-group-sm';
        directionGroup.setAttribute('role', 'group');
        directionGroup.setAttribute('aria-label', '选择海报截取方向');
        const autoButton = document.createElement('button');
        autoButton.type = 'button';
        autoButton.className = 'btn btn-outline-secondary';
        autoButton.textContent = '跟随 Emby';
        const portraitButton = document.createElement('button');
        portraitButton.type = 'button';
        portraitButton.className = 'btn btn-outline-secondary';
        portraitButton.innerHTML = '<i class="bi bi-file-image me-1"></i>竖向';
        const landscapeButton = document.createElement('button');
        landscapeButton.type = 'button';
        landscapeButton.className = 'btn btn-outline-secondary';
        landscapeButton.innerHTML = '<i class="bi bi-card-image me-1"></i>横向';
        directionGroup.append(autoButton, portraitButton, landscapeButton);
        const randomButton = document.createElement('button');
        randomButton.type = 'button';
        randomButton.className = 'btn btn-outline-primary btn-sm';
        const applyButton = document.createElement('button');
        applyButton.type = 'button';
        applyButton.className = 'btn btn-success btn-sm';
        applyButton.disabled = true;
        const deleteButton = document.createElement('button');
        deleteButton.type = 'button';
        deleteButton.className = 'btn btn-outline-danger btn-sm d-none';
        deleteButton.innerHTML = '<i class="bi bi-trash me-1"></i>删除无法预览';
        deleteButton.title = '仅删除无法生成任何预览的电影媒体';
        actions.append(directionGroup, randomButton, applyButton, deleteButton);
        body.append(title, meta, overview, itemStatus, actions);
        card.append(previewBox, body);

        const previewTokens = new Map();
        const previewData = new Map();
        const completedModes = new Set();
        const embyAppliedModes = new Set();
        let displayedMode = '';
        let cardWorking = false;
        let previewFailed = Boolean(restoredState?.previewFailed);
        let previewUnplayable = Boolean(restoredState?.previewUnplayable);
        let previewDeleteItemId = String(restoredState?.previewDeleteItemId || '');
        let previewDeleteItemName = String(restoredState?.previewDeleteItemName || '');
        const replaceExisting = Boolean(item.has_poster);

        function selectTargetMode(mode, { resetCompletion = true, deferBulkUpdate = false } = {}) {
            const normalizedMode = getPosterImageSpec(mode).mode;
            requiredModes.splice(0, requiredModes.length, normalizedMode);
            card.dataset.imageMode = normalizedMode;
            card.dataset.requiredImageModes = normalizedMode;
            if (resetCompletion) {
                completedModes.delete(normalizedMode);
                embyAppliedModes.delete(normalizedMode);
                card.classList.remove('is-applied');
            }
            autoButton.classList.toggle('btn-primary', normalizedMode === 'auto');
            autoButton.classList.toggle('btn-outline-secondary', normalizedMode !== 'auto');
            portraitButton.classList.toggle('btn-primary', normalizedMode === 'portrait');
            portraitButton.classList.toggle('btn-outline-secondary', normalizedMode !== 'portrait');
            landscapeButton.classList.toggle('btn-primary', normalizedMode === 'landscape');
            landscapeButton.classList.toggle('btn-outline-secondary', normalizedMode !== 'landscape');
            if (previewData.has(normalizedMode)) {
                showPreviewMode(normalizedMode);
            } else {
                previewBox.classList.toggle('is-landscape', normalizedMode === 'landscape');
            }
            updateActionLabels();
            syncCardControls();
            if (!deferBulkUpdate) {
                updatePosterBulkState();
            }
        }

        autoButton.addEventListener('click', () => selectTargetMode('auto'));
        portraitButton.addEventListener('click', () => selectTargetMode('portrait'));
        landscapeButton.addEventListener('click', () => selectTargetMode('landscape'));

        if (item.has_poster) {
            image.loading = 'lazy';
            image.src = currentImageUrlTemplate.replace('__ITEM_ID__', encodeURIComponent(item.id));
            image.addEventListener('load', () => {
                if (!displayedMode) {
                    previewBox.classList.toggle('is-landscape', item.poster_orientation === 'landscape');
                    previewBox.classList.add('has-image');
                }
            }, { once: true });
        }

        function getPendingModes() {
            return requiredModes.filter((mode) => !completedModes.has(mode));
        }

        function isCardCompleted() {
            return getPendingModes().length === 0;
        }

        function hasAllPendingPreviews() {
            const pendingModes = getPendingModes();
            return pendingModes.length > 0 && pendingModes.every((mode) => Boolean(previewTokens.get(mode)));
        }

        function showPreviewMode(mode) {
            const data = previewData.get(mode);
            if (!data?.url) {
                return;
            }
            displayedMode = mode;
            image.src = data.url;
            previewBox.classList.toggle('is-landscape', (data.resolvedMode || mode) === 'landscape');
            previewBox.classList.add('has-image');
            previewSwitchButtons.forEach((button, buttonMode) => {
                button.classList.toggle('is-active', buttonMode === mode);
            });
        }

        previewSwitchButtons.forEach((button, mode) => {
            button.addEventListener('click', (event) => {
                event.preventDefault();
                event.stopPropagation();
                showPreviewMode(mode);
            });
        });

        function updateActionLabels() {
            if (isCardCompleted()) {
                randomButton.innerHTML = '<i class="bi bi-check-circle me-1"></i>已完成';
                applyButton.innerHTML = '<i class="bi bi-check2-all me-1"></i>已设为封面';
                return;
            }
            const pendingModes = getPendingModes();
            const ready = hasAllPendingPreviews();
            const hasAnyPreview = pendingModes.some((mode) => Boolean(previewTokens.get(mode)));
            const hasSidecarRetry = pendingModes.some((mode) => embyAppliedModes.has(mode));
            if (hasSidecarRetry) {
                randomButton.innerHTML = '<i class="bi bi-check-circle me-1"></i>部分已写入';
                applyButton.innerHTML = '<i class="bi bi-folder-plus me-1"></i>重试未完成封面';
            } else if (ready) {
                randomButton.innerHTML = pendingModes.length > 1
                    ? '<i class="bi bi-arrow-repeat me-1"></i>换一组'
                    : '<i class="bi bi-arrow-repeat me-1"></i>换一张';
                applyButton.innerHTML = pendingModes.length > 1
                    ? '<i class="bi bi-folder-check me-1"></i>保存两种封面'
                    : '<i class="bi bi-folder-check me-1"></i>保存并设为封面';
            } else if (hasAnyPreview) {
                randomButton.innerHTML = '<i class="bi bi-plus-circle me-1"></i>继续生成';
                applyButton.innerHTML = '<i class="bi bi-hourglass me-1"></i>等待全部预览';
            } else {
                randomButton.innerHTML = pendingModes.length > 1
                    ? '<i class="bi bi-images me-1"></i>同时随机截取'
                    : '<i class="bi bi-shuffle me-1"></i>随机截取';
                applyButton.innerHTML = '<i class="bi bi-folder-check me-1"></i>保存并设为封面';
            }
        }

        function syncCardControls() {
            const completed = isCardCompleted();
            const pendingModes = getPendingModes();
            const canGenerate = pendingModes.some((mode) => !embyAppliedModes.has(mode));
            selectInput.disabled = loading || bulkWorking || completed;
            randomButton.disabled = loading || cardWorking || bulkWorking || completed || !canGenerate;
            applyButton.disabled = loading || cardWorking || bulkWorking || completed || !hasAllPendingPreviews();
            autoButton.disabled = loading || cardWorking || bulkWorking;
            portraitButton.disabled = loading || cardWorking || bulkWorking;
            landscapeButton.disabled = loading || cardWorking || bulkWorking;
            const canDelete = previewUnplayable && Boolean(previewDeleteItemId) && !cardWorking && !completed;
            deleteButton.classList.toggle('d-none', !canDelete);
            deleteButton.disabled = loading || cardWorking || bulkWorking || !canDelete;
        }

        selectTargetMode(initialPreviewMode, { resetCompletion: false, deferBulkUpdate: true });

        async function deleteUnplayableMedia({ skipConfirm = false, deferRender = false } = {}) {
            if (!previewUnplayable || !previewDeleteItemId || isCardCompleted() || cardWorking) {
                return { ok: false, error: '当前媒体不满足删除条件' };
            }
            if (!skipConfirm && !window.confirm(`确认删除无法生成海报预览的电影《${previewDeleteItemName || item.name || '未命名媒体'}》吗？此操作会调用 Emby 删除接口，并可能按 Emby 设置同时删除源媒体文件。`)) {
                return { ok: false, cancelled: true };
            }
            cardWorking = true;
            deleteButton.disabled = true;
            deleteButton.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>删除中...';
            try {
                const response = await fetch(deleteUrl, {
                    method: 'POST',
                    headers: {
                        'Accept': 'application/json',
                        'Content-Type': 'application/json',
                        'X-Requested-With': 'XMLHttpRequest',
                    },
                    body: JSON.stringify({ item_id: previewDeleteItemId }),
                });
                const payload = await readJsonResponse(response);
                renderedIds.delete(item.id);
                renderedItems.delete(item.id);
                posterItemStates.delete(item.id);
                card.remove();
                renderedCount = renderedIds.size;
                if (!deferRender) {
                    renderPosterPage();
                }
                setGlobalStatus(payload.message || '已删除无法预览的媒体。', 'success');
                return { ok: true };
            } catch (error) {
                cardWorking = false;
                deleteButton.disabled = false;
                deleteButton.innerHTML = '<i class="bi bi-trash me-1"></i>删除无法预览';
                setCardStatus(itemStatus, `删除失败：${error.message || error}`, 'danger');
                return { ok: false, error: error.message || String(error) };
            }
        }

        async function generatePreview({ reuseExisting = false, signal = null, fastMode = false } = {}) {
            if (isCardCompleted()) {
                return { ok: false, error: '该封面已经保存' };
            }
            if (cardWorking) {
                return { ok: false, error: '该条目正在处理中' };
            }
            if (signal?.aborted) {
                return { ok: false, cancelled: true, error: '预览生成已暂停' };
            }
            const pendingModes = getPendingModes();
            previewFailed = false;
            previewUnplayable = false;
            const allReadyBefore = hasAllPendingPreviews();
            const preserveExisting = reuseExisting || !allReadyBefore;
            const modesToGenerate = pendingModes.filter((mode) => (
                !embyAppliedModes.has(mode)
                && !(preserveExisting && previewTokens.get(mode))
            ));
            if (!modesToGenerate.length) {
                updateActionLabels();
                syncCardControls();
                return {
                    ok: hasAllPendingPreviews(),
                    reused: true,
                    error: hasAllPendingPreviews() ? '' : '仍有封面等待保存或重试',
                };
            }

            cardWorking = true;
            syncCardControls();
            syncPosterPagination();
            updatePosterBulkState();
            randomButton.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>截取中...';
            let generated = 0;
            let failed = 0;
            let unplayableFailures = 0;
            let failedDeleteItemId = '';
            let failedDeleteItemName = '';
            let lastError = '';
            let retryAt = 0;
            let cancelled = false;
            for (let index = 0; index < modesToGenerate.length; index += 1) {
                if (signal?.aborted) {
                    cancelled = true;
                    lastError = '预览生成已暂停';
                    break;
                }
                const mode = modesToGenerate[index];
                const modeSpec = getPosterImageSpec(mode);
                setCardStatus(
                    itemStatus,
                    `正在生成${modeSpec.label}（${index + 1} / ${modesToGenerate.length}），远程媒体可能需要几十秒…`,
                    'loading'
                );
                try {
                    const response = await guardedPosterFetch(previewUrl, {
                        method: 'POST',
                        headers: {
                            'Accept': 'application/json',
                            'Content-Type': 'application/json',
                            'X-Requested-With': 'XMLHttpRequest',
                        },
                        body: JSON.stringify({
                            item_id: item.id,
                            image_mode: mode,
                            fast_mode: Boolean(fastMode),
                            replace_existing: replaceExisting,
                        }),
                        ...(signal ? { signal } : {}),
                    });
                    const payload = await readJsonResponse(response);
                    const nextPreviewToken = payload.token || '';
                    const nextPreviewUrl = payload.preview_url || '';
                    if (!nextPreviewToken || !nextPreviewUrl) {
                        throw new Error('服务器没有返回完整的预览图片');
                    }
                    await new Promise((resolve, reject) => {
                        const loader = new Image();
                        loader.onload = resolve;
                        loader.onerror = () => reject(new Error(`${modeSpec.label}已经生成，但预览图片加载失败`));
                        loader.src = nextPreviewUrl;
                    });
                    if (signal?.aborted) {
                        cancelled = true;
                        lastError = '预览生成已暂停';
                        break;
                    }
                    previewTokens.set(mode, nextPreviewToken);
                    previewData.set(mode, {
                        url: nextPreviewUrl,
                        resolvedMode: payload.image_mode || mode,
                        sourceText: (mode === 'auto' ? `跟随 Emby：${getPosterImageSpec(payload.image_mode).label} · ` : '')
                            + (payload.source_title ? `来源：${payload.source_title}` : '影片随机画面'),
                        positionText: payload.position_label ? ` · ${payload.position_label}` : '',
                        selectionText: payload.selection_label ? ` · ${payload.selection_label}` : '',
                    });
                    const switchButton = previewSwitchButtons.get(mode);
                    if (switchButton) {
                        switchButton.disabled = false;
                    }
                    showPreviewMode(mode);
                    generated += 1;
                } catch (error) {
                    if (signal?.aborted || error?.name === 'AbortError' || error?.posterPaused) {
                        cancelled = true;
                        lastError = error?.posterPaused ? (error.message || '海报保护暂时暂停，等待冷却后继续') : '预览生成已暂停';
                        retryAt = Number(error?.posterRetryAt || 0);
                        break;
                    }
                    failed += 1;
                    if (error?.deletable) {
                        unplayableFailures += 1;
                        failedDeleteItemId = error.deleteItemId || failedDeleteItemId;
                        failedDeleteItemName = error.deleteItemName || failedDeleteItemName;
                    }
                    lastError = error.message || String(error);
                }
            }

            const ready = hasAllPendingPreviews();
            if (cancelled) {
                setCardStatus(
                    itemStatus,
                    `预览生成已暂停${generated ? `，本次已生成 ${generated} 张` : ''}；已有结果已保留，可继续生成。`,
                    'paused'
                );
            } else if (ready) {
                const displayedData = previewData.get(displayedMode);
                const readyLabel = getPendingModes()
                    .map((mode) => getPosterImageSpec(mode).label)
                    .join('、');
                const detailText = getPendingModes().length === 1 && displayedData
                    ? `${displayedData.sourceText}${displayedData.positionText}${displayedData.selectionText}；`
                    : (displayedData?.selectionText ? `当前显示画面${displayedData.selectionText}；` : '');
                setCardStatus(
                    itemStatus,
                    `${detailText}${readyLabel}预览已就绪${requiredModes.length > 1 ? '，可在图片下方切换查看' : ''}。`,
                    'success'
                );
            } else {
                previewFailed = generated === 0 && failed > 0;
                previewUnplayable = previewFailed
                    && failed === modesToGenerate.length
                    && unplayableFailures === failed
                    && Boolean(failedDeleteItemId);
                previewDeleteItemId = previewUnplayable ? failedDeleteItemId : '';
                previewDeleteItemName = previewUnplayable ? failedDeleteItemName : '';
                setCardStatus(
                    itemStatus,
                    `预览尚未全部生成：成功 ${generated}，失败 ${failed}${lastError ? `；${lastError}` : ''}。点击“继续生成”重试。`,
                    'danger'
                );
            }
            cardWorking = false;
            updateActionLabels();
            syncCardControls();
            updatePosterBulkState();
            persistPosterState();
            return {
                ok: !cancelled && failed === 0 && ready,
                cancelled,
                reused: !cancelled && generated === 0 && failed === 0,
                partial: failed > 0 && generated > 0,
                error: lastError,
                retryAt,
            };
        }

        async function applyPoster({ skipConfirm = false, conflictPolicy = null } = {}) {
            if (isCardCompleted()) {
                return { ok: true, partial: false, reused: true };
            }
            if (!hasAllPendingPreviews()) {
                return { ok: false, error: '请先生成全部缺失封面的预览' };
            }
            if (cardWorking) {
                return { ok: false, error: '该条目正在处理中' };
            }
            if (replaceExisting && conflictPolicy?.value === 'skip') {
                setCardStatus(itemStatus, '已按批量策略跳过：保留媒体目录中的现有 poster.jpg。', 'paused');
                persistPosterState();
                return { ok: true, partial: true, skipped: true };
            }
            const modesToApply = [...getPendingModes()].sort((left, right) => {
                if (left === right) {
                    return 0;
                }
                return left === 'landscape' ? -1 : 1;
            });
            const filenames = modesToApply.map((mode) => getPosterImageSpec(mode).filename).join(' 和 ');
            const labels = modesToApply.map((mode) => getPosterImageSpec(mode).label).join('和');
            const actionText = replaceExisting ? '替换现有 poster.jpg' : `在媒体目录保存 ${filenames}`;
            if (!skipConfirm && !window.confirm(`确认${actionText}，并将当前预览设为《${item.name || '该媒体'}》的${labels}吗？${replaceExisting ? '\n\n确定：覆盖；取消：跳过。' : ''}`)) {
                return { ok: false, cancelled: true };
            }

            cardWorking = true;
            syncCardControls();
            syncPosterPagination();
            updatePosterBulkState();
            applyButton.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>写入中...';
            let succeeded = 0;
            let partial = 0;
            let failed = 0;
            let skipped = 0;
            let lastError = '';
            let lastMessage = '';
            for (let index = 0; index < modesToApply.length; index += 1) {
                const mode = modesToApply[index];
                const modeSpec = getPosterImageSpec(mode);
                const previewToken = previewTokens.get(mode);
                setCardStatus(
                    itemStatus,
                    `正在写入${modeSpec.label}并保存 ${modeSpec.filename}（${index + 1} / ${modesToApply.length}）…`,
                    'loading'
                );
                try {
                    let overwriteConfirmed = conflictPolicy?.value === 'replace'
                        || (replaceExisting && conflictPolicy?.value !== 'skip');
                    let payload;
                    while (true) {
                        try {
                            const response = await fetch(applyUrl, {
                                method: 'POST',
                                headers: {
                                    'Accept': 'application/json',
                                    'Content-Type': 'application/json',
                                    'X-Requested-With': 'XMLHttpRequest',
                                },
                                body: JSON.stringify({
                                    token: previewToken,
                                    item_id: item.id,
                                    replace_existing: overwriteConfirmed,
                                }),
                            });
                            payload = await readJsonResponse(response);
                            break;
                        } catch (error) {
                            if (error?.conflict !== 'poster_exists' || !error?.canReplace) {
                                throw error;
                            }
                            const existingFilename = error.existingFilename || 'poster.jpg';
                            let shouldReplace = conflictPolicy?.value === 'replace';
                            if (conflictPolicy?.value !== 'replace' && conflictPolicy?.value !== 'skip') {
                                shouldReplace = window.confirm(
                                    conflictPolicy
                                        ? `发现媒体目录中已有 ${existingFilename}。\n\n确定：本批次全部覆盖；取消：本批次全部跳过。`
                                        : `《${item.name || '该媒体'}》的媒体目录已经存在 ${existingFilename}。\n\n确定：覆盖现有文件；取消：跳过该条目。`
                                );
                                if (conflictPolicy) {
                                    conflictPolicy.value = shouldReplace ? 'replace' : 'skip';
                                }
                            }
                            if (!shouldReplace) {
                                skipped += 1;
                                setCardStatus(itemStatus, `已跳过：保留现有 ${existingFilename}。`, 'paused');
                                break;
                            }
                            overwriteConfirmed = true;
                        }
                    }
                    if (!payload) {
                        continue;
                    }
                    lastMessage = payload.message || lastMessage;
                    if (payload.partial) {
                        embyAppliedModes.add(mode);
                        partial += 1;
                    } else {
                        completedModes.add(mode);
                        embyAppliedModes.delete(mode);
                        previewTokens.delete(mode);
                        succeeded += 1;
                    }
                } catch (error) {
                    failed += 1;
                    lastError = error.message || String(error);
                    if (error?.posterPaused) break;
                }
            }

            if (isCardCompleted()) {
                card.classList.add('is-applied');
                selectInput.checked = false;
                setCardStatus(
                    itemStatus,
                    requiredModes.length > 1
                        ? '所选海报均已写入 Emby，并保存到媒体目录。'
                        : (lastMessage || '封面已写入 Emby，并保存到媒体目录。'),
                    'success'
                );
            } else if (skipped && !failed && !partial && !succeeded) {
                setCardStatus(itemStatus, '已跳过：保留媒体目录中的现有 poster.jpg。', 'paused');
            } else {
                setCardStatus(
                    itemStatus,
                    `封面仅部分完成：成功 ${succeeded}，跳过 ${skipped}，待重试 ${partial}，失败 ${failed}${lastError ? `；${lastError}` : ''}。`,
                    'danger'
                );
            }

            cardWorking = false;
            updateActionLabels();
            syncCardControls();
            updatePosterBulkState();
            persistPosterState();
            return {
                ok: failed === 0,
                partial: !isCardCompleted(),
                skipped: skipped > 0,
                error: lastError,
                message: lastMessage,
            };
        }

        card._posterActions = {
            generatePreview,
            applyPoster,
            hasPreview: hasAllPendingPreviews,
            isApplied: isCardCompleted,
            syncControls: syncCardControls,
            isWorking: () => cardWorking,
            isPreviewFailed: () => previewFailed,
            isDeletablePreviewFailure: () => previewUnplayable
                && !isCardCompleted()
                && String(item.type || '').toLowerCase() === 'movie'
                && Boolean(previewDeleteItemId),
            deleteUnplayableMedia,
            selectTargetMode,
            requiredModes: () => [...requiredModes],
            pendingModes: () => [...getPendingModes()],
            snapshot: () => ({
                selected: Boolean(selectInput.checked),
                previewTokens: Object.fromEntries(previewTokens.entries()),
                previewData: Object.fromEntries(previewData.entries()),
                completedModes: [...completedModes],
                embyAppliedModes: [...embyAppliedModes],
                displayedMode,
                statusText: itemStatus.textContent || '',
                statusTone: getPosterStatusTone(itemStatus),
                previewFailed,
                previewUnplayable,
                previewDeleteItemId,
                previewDeleteItemName,
                requiredModes: [...requiredModes],
            }),
        };
        const saved = restoredState && typeof restoredState === 'object' ? restoredState : {};
        for (const mode of requiredModes) {
            const token = String(saved.previewTokens?.[mode] || '');
            const data = saved.previewData?.[mode];
            if (token) {
                previewTokens.set(mode, token);
            }
            if (data && typeof data === 'object' && data.url) {
                previewData.set(mode, data);
                const switchButton = previewSwitchButtons.get(mode);
                if (switchButton) {
                    switchButton.disabled = false;
                }
            }
        }
        for (const mode of Array.isArray(saved.completedModes) ? saved.completedModes : []) {
            if (requiredModes.includes(mode)) {
                completedModes.add(mode);
            }
        }
        for (const mode of Array.isArray(saved.embyAppliedModes) ? saved.embyAppliedModes : []) {
            if (requiredModes.includes(mode)) {
                embyAppliedModes.add(mode);
            }
        }
        const restoredDisplayMode = previewData.has(saved.displayedMode)
            ? saved.displayedMode
            : requiredModes.find((mode) => previewData.has(mode));
        if (restoredDisplayMode) {
            showPreviewMode(restoredDisplayMode);
        }
        if (saved.statusText) {
            setCardStatus(
                itemStatus,
                saved.statusTone === 'loading'
                    ? '页面切换时操作已暂停，可继续处理。'
                    : saved.statusText,
                saved.statusTone === 'loading' ? 'paused' : (saved.statusTone || '')
            );
        }
        if (isCardCompleted()) {
            card.classList.add('is-applied');
            selectInput.checked = false;
        } else {
            selectInput.checked = Boolean(saved.selected);
        }
        selectInput.addEventListener('change', () => {
            updatePosterBulkState();
            persistPosterState();
        });
        randomButton.addEventListener('click', () => {
            void generatePreview();
        });
        applyButton.addEventListener('click', () => {
            void applyPoster();
        });
        deleteButton.addEventListener('click', () => {
            void deleteUnplayableMedia();
        });
        updateActionLabels();
        syncCardControls();

        return card;
    }

    async function loadPosterItems(reset = false, scanAll = false) {
        if (!ready || loading || bulkWorking || hasActivePosterCardOperation() || !searchForm) {
            return;
        }
        if (reset || !activeScanCriteria) {
            activeScanCriteria = readPosterScanCriteria();
        }
        const scanCriteria = { ...activeScanCriteria };
        const scanImageSpec = getPosterImageSpec(scanCriteria.imageMode);
        const scanFilterLabel = getPosterFilterLabel(scanCriteria.posterFilter, scanImageSpec);
        const originalSearchHtml = searchButton ? searchButton.innerHTML : '';
        loading = true;
        scanPauseRequested = false;
        scanPaused = false;
        if (reset) {
            if (titleKeywordInput) {
                titleKeywordInput.value = '';
            }
            clearPosterTitleLocation('扫描出结果后，可在这里按标题快速定位影片。');
            nextStartIndex = 0;
            hasMore = false;
            renderedCount = 0;
            scannedCount = 0;
            totalCandidateCount = 0;
            batchPreviewPaused = false;
            renderedIds.clear();
            renderedItems.clear();
            posterItemStates.clear();
            posterCurrentPage = 1;
            posterLocatedItemId = '';
            grid.replaceChildren();
            if (selectAllCheckbox) {
                selectAllCheckbox.checked = false;
                selectAllCheckbox.indeterminate = false;
            }
            syncPosterPagination();
            updatePosterBulkState();
            emptyState.classList.remove('d-none');
            emptyState.querySelector('span').textContent = `正在读取${scanFilterLabel}媒体…`;
        }
        if (searchButton) {
            searchButton.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>扫描中...';
        }
        syncPosterScanControls();
        setGlobalStatus(
            reset ? `正在扫描${scanFilterLabel}媒体…` : `正在继续扫描${scanFilterLabel}媒体…`,
            'loading'
        );
        try {
            let totalAdded = 0;
            let pageGuard = 0;
            do {
                if (scanPauseRequested) {
                    break;
                }
                pageGuard += 1;
                if (pageGuard > 1000) {
                    throw new Error('扫描分页超过安全上限，请缩小媒体库范围后重试');
                }
                const requestStartIndex = nextStartIndex || 0;
                const query = new URLSearchParams();
                query.set('q', scanCriteria.q);
                query.set('library_id', scanCriteria.libraryId);
                query.set('item_type', scanCriteria.itemType);
                query.set('image_mode', scanCriteria.imageMode);
                query.set('poster_filter', scanCriteria.posterFilter);
                query.set('start_index', String(requestStartIndex));
                query.set('limit', '100');
                query.set('scan_limit', '2000');

                const requestController = typeof AbortController === 'undefined'
                    ? null
                    : new AbortController();
                activePosterListController = requestController;
                let payload;
                try {
                    const response = await guardedPosterFetch(`${listUrl}?${query.toString()}`, {
                        headers: {
                            'Accept': 'application/json',
                            'X-Requested-With': 'XMLHttpRequest',
                        },
                        ...(requestController ? { signal: requestController.signal } : {}),
                    });
                    payload = await readJsonResponse(response);
                } finally {
                    if (activePosterListController === requestController) {
                        activePosterListController = null;
                    }
                }
                const items = Array.isArray(payload.items) ? payload.items : [];
                let added = 0;
                for (const item of items) {
                    const itemId = String(item?.id || '');
                    if (!item || !itemId || renderedIds.has(itemId)) {
                        continue;
                    }
                    renderedIds.add(itemId);
                    renderedItems.set(itemId, item);
                    if (!posterItemStates.has(itemId)) {
                        posterItemStates.set(itemId, {});
                    }
                    added += 1;
                }
                renderedCount = renderedItems.size;
                if (added) {
                    if (titleKeywordInput?.value.trim()) {
                        invalidatePosterTitleMatches('扫描结果已增加，请再次定位以包含新结果。');
                    }
                    renderPosterPage();
                } else {
                    syncPosterPagination();
                    updatePosterBulkState();
                }
                totalAdded += added;
                scannedCount += Number(payload.scanned_count || 0);
                totalCandidateCount = Number(payload.total_count || totalCandidateCount || 0);
                hasMore = Boolean(payload.has_more);
                const returnedNextIndex = Number(payload.next_start_index || 0);
                if (hasMore && returnedNextIndex <= requestStartIndex) {
                    throw new Error('Emby 扫描游标没有继续前进，已停止以避免重复扫描');
                }
                nextStartIndex = returnedNextIndex;
                emptyState.classList.toggle('d-none', renderedCount > 0);
                const totalText = totalCandidateCount > 0 ? ` / 库内 ${totalCandidateCount} 个候选` : '';
                summary.textContent = `已检查 ${scannedCount} 个媒体${totalText}，当前找到 ${renderedCount} 个${scanFilterLabel}条目。`;
                persistPosterState();

                if (scanAll && hasMore && !scanPauseRequested) {
                    setGlobalStatus(
                        `扫描进行中：已检查 ${scannedCount}${totalCandidateCount > 0 ? ` / ${totalCandidateCount}` : ''} 个媒体，找到 ${renderedCount} 个${scanFilterLabel}条目…`,
                        'loading'
                    );
                    await new Promise((resolve) => setTimeout(resolve, 0));
                }
            } while (scanAll && hasMore && !scanPauseRequested);

            if (scanPauseRequested && hasMore) {
                showPosterScanPaused(scanImageSpec);
            } else if (!renderedCount) {
                scanPaused = false;
                emptyState.classList.remove('d-none');
                emptyState.querySelector('span').textContent = `当前条件下没有发现${scanFilterLabel}电影、剧集或混合库文件夹。`;
                setGlobalStatus(
                    hasMore
                        ? `本次找到 ${totalAdded} 个${scanFilterLabel}媒体，还可以继续扫描。`
                        : `全部扫描完成：共检查 ${scannedCount} 个媒体，没有发现${scanFilterLabel}条目。`,
                    'success'
                );
            } else {
                scanPaused = false;
                setGlobalStatus(
                    hasMore
                        ? `本次找到 ${totalAdded} 个${scanFilterLabel}媒体，还可以继续扫描。`
                        : `全部扫描完成：共检查 ${scannedCount} 个媒体，累计找到 ${renderedCount} 个${scanFilterLabel}条目。`,
                    'success'
                );
            }
        } catch (error) {
            if (scanPauseRequested || posterPageLeaving) {
                showPosterScanPaused(scanImageSpec);
            } else {
                scanPaused = false;
                setGlobalStatus(`查询失败：${error.message || error}`, 'danger');
                if (!renderedCount) {
                    emptyState.classList.remove('d-none');
                    emptyState.querySelector('span').textContent = '查询失败，请检查 Emby 连接后重试。';
                }
            }
        } finally {
            activePosterListController = null;
            loading = false;
            scanPauseRequested = false;
            if (searchButton) {
                searchButton.innerHTML = originalSearchHtml || '<i class="bi bi-search me-1"></i>扫描海报';
            }
            syncPosterScanControls();
            updatePosterBulkState();
            persistPosterState();
        }
    }

    selectAllCheckbox?.addEventListener('change', () => {
        if (loading || bulkWorking) {
            updatePosterBulkState();
            return;
        }
        getPosterCards().forEach((card) => {
            const checkbox = card.querySelector('[data-poster-select]');
            if (checkbox && !card._posterActions?.isApplied()) {
                checkbox.checked = selectAllCheckbox.checked;
            }
        });
        updatePosterBulkState();
        persistPosterState();
    });

    selectAllResultsButton?.addEventListener('click', () => {
        if (loading || bulkWorking || hasActivePosterCardOperation()) {
            updatePosterBulkState();
            return;
        }
        snapshotRenderedPosterCards();
        const selectableEntries = getPosterOrderedEntries().filter(([itemId, item]) => (
            !isPosterItemStateCompleted(item, posterItemStates.get(itemId) || {})
        ));
        const allSelected = selectableEntries.length > 0 && selectableEntries.every(([itemId]) => (
            Boolean((posterItemStates.get(itemId) || {}).selected)
        ));
        const nextSelected = !allSelected;
        for (const [itemId] of selectableEntries) {
            posterItemStates.set(itemId, {
                ...(posterItemStates.get(itemId) || {}),
                selected: nextSelected,
            });
        }
        getPosterCards().forEach((card) => {
            const checkbox = card.querySelector('[data-poster-select]');
            if (checkbox && !card._posterActions?.isApplied()) {
                checkbox.checked = nextSelected;
            }
        });
        updatePosterBulkState();
        persistPosterState();
    });

    function setSelectedPostersDirection(mode) {
        if (loading || bulkWorking || hasActivePosterCardOperation()) {
            updatePosterBulkState();
            return;
        }
        snapshotRenderedPosterCards();
        const normalizedMode = getPosterImageSpec(mode).mode;
        const selectedEntries = getSelectedPosterEntries();
        for (const [itemId] of selectedEntries) {
            const prevState = posterItemStates.get(itemId) || {};
            const completedModes = Array.isArray(prevState.completedModes)
                ? prevState.completedModes.filter((m) => m !== normalizedMode)
                : [];
            const embyAppliedModes = Array.isArray(prevState.embyAppliedModes)
                ? prevState.embyAppliedModes.filter((m) => m !== normalizedMode)
                : [];
            posterItemStates.set(itemId, {
                ...prevState,
                selected: true,
                requiredModes: [normalizedMode],
                completedModes,
                embyAppliedModes,
            });
        }
        renderPosterPage();
        updatePosterBulkState();
        persistPosterState();
        setGlobalStatus(
            `已将 ${selectedEntries.length} 个所选媒体的目标方向统一设为${getPosterImageSpec(normalizedMode).label}；可开始批量生成预览。`,
            'success'
        );
    }

    batchAutoButton?.addEventListener('click', () => setSelectedPostersDirection('auto'));
    batchPortraitButton?.addEventListener('click', () => setSelectedPostersDirection('portrait'));
    batchLandscapeButton?.addEventListener('click', () => setSelectedPostersDirection('landscape'));

    batchPreviewButton?.addEventListener('click', async () => {
        if (loading) {
            return;
        }
        if (bulkWorking) {
            if (bulkOperation === 'preview') {
                requestBatchPreviewPause();
            }
            return;
        }
        snapshotRenderedPosterCards();
        const selectedEntries = getSelectedPosterEntries();
        if (!selectedEntries.length) {
            return;
        }
        let generated = 0;
        let reused = 0;
        let failed = 0;
        let processed = 0;
        let paused = false;
        let pauseReason = '';
        let pauseRetryAt = 0;
        batchPreviewPauseRequested = false;
        batchPreviewPaused = false;
        const previewController = typeof AbortController === 'undefined'
            ? null
            : new AbortController();
        activeBatchPreviewController = previewController;
        setPosterBulkWorking(true, 'preview');
        try {
            let nextIndex = 0;
            let activeCount = 0;
            const updateConcurrentPreviewStatus = () => {
                setGlobalStatus(
                    `按配置间隔生成预览：已处理 ${processed} / ${selectedEntries.length}，处理中 ${activeCount}，新生成 ${generated}，已有 ${reused}，失败 ${failed}…`,
                    'loading'
                );
            };
            const runPreviewWorker = async () => {
                while (nextIndex < selectedEntries.length) {
                    if (batchPreviewPauseRequested || previewController?.signal.aborted) {
                        paused = true;
                        return;
                    }
                    const index = nextIndex;
                    nextIndex += 1;
                    const [itemId, item] = selectedEntries[index];
                    const card = getPosterCardForBatch(itemId, item);
                    activeCount += 1;
                    updateConcurrentPreviewStatus();
                    try {
                        const result = await card._posterActions.generatePreview({
                            reuseExisting: true,
                            signal: previewController?.signal || null,
                            fastMode: true,
                        });
                        saveBatchPosterCardState(itemId, card);
                        if (result.cancelled) {
                            paused = true;
                            pauseReason = result.error || '预览生成已暂停';
                            pauseRetryAt = Number(result.retryAt || 0);
                            return;
                        }
                        processed += 1;
                        if (result.ok && result.reused) {
                            reused += 1;
                        } else if (result.ok) {
                            generated += 1;
                        } else {
                            failed += 1;
                        }
                    } catch (error) {
                        processed += 1;
                        failed += 1;
                    } finally {
                        activeCount = Math.max(0, activeCount - 1);
                        updateConcurrentPreviewStatus();
                    }
                }
            };
            const workerCount = Math.min(batchPreviewConcurrency, selectedEntries.length);
            await Promise.all(Array.from({ length: workerCount }, () => runPreviewWorker()));
        } finally {
            activeBatchPreviewController = null;
            const remainingCount = Math.max(0, selectedEntries.length - processed);
            paused = (paused || batchPreviewPauseRequested) && remainingCount > 0;
            batchPreviewPaused = paused;
            batchPreviewPauseRequested = false;
            setPosterBulkWorking(false);
        }
        if (paused) {
            const retryText = pauseRetryAt > 0
                ? `预计 ${new Date(pauseRetryAt * 1000).toLocaleString()} 后可重试。`
                : '';
            setGlobalStatus(
                `批量预览已暂停：已处理 ${processed} / ${selectedEntries.length}，新生成 ${generated}，已有 ${reused}，失败 ${failed}。${pauseReason ? `原因：${pauseReason}。` : ''}${retryText}再次点击可继续。`,
                'paused'
            );
        } else {
            setGlobalStatus(
                `批量预览完成：新生成 ${generated} 个，已有预览 ${reused} 个，失败 ${failed} 个。`,
                failed && !generated && !reused ? 'danger' : 'success'
            );
        }
        persistPosterState();
    });

    batchApplyButton?.addEventListener('click', async () => {
        if (loading || bulkWorking) {
            return;
        }
        snapshotRenderedPosterCards();
        const readyEntries = getSelectedPosterEntries().filter(([itemId, item]) => (
            posterItemStateHasPreview(item, posterItemStates.get(itemId) || {})
        ));
        if (!readyEntries.length) {
            setGlobalStatus('选中的条目还没有海报预览，请先批量生成预览。', 'danger');
            return;
        }
        const batchModes = Array.from(new Set(readyEntries.flatMap(([itemId, item]) => {
            const state = posterItemStates.get(itemId) || {};
            const completedModes = new Set(Array.isArray(state.completedModes) ? state.completedModes : []);
            return getPosterItemRequiredModes(item, state).filter((mode) => !completedModes.has(mode));
        })));
        const batchImageSpec = getPosterImageSpec(
            batchModes.length > 1 ? 'both' : (batchModes[0] || getPosterImageSpec().mode)
        );
        const replacementCount = readyEntries.filter(([, item]) => item.has_poster).length;
        if (!window.confirm(`确认将选中的 ${readyEntries.length} 张预览保存为 ${batchImageSpec.filename}，并设为 Emby ${batchImageSpec.label}吗？`)) {
            return;
        }
        const conflictPolicy = { value: 'ask' };
        if (replacementCount) {
            conflictPolicy.value = window.confirm(
                `其中 ${replacementCount} 个媒体目录已有 poster.jpg。\n\n确定：全部覆盖；取消：全部跳过。`
            ) ? 'replace' : 'skip';
        }
        let succeeded = 0;
        let partial = 0;
        let skipped = 0;
        let failed = 0;
        batchPreviewPauseRequested = false;
        setPosterBulkWorking(true, 'apply');
        try {
            for (let index = 0; index < readyEntries.length; index += 1) {
                if (batchPreviewPauseRequested) break;
                setGlobalStatus(
                    `批量保存海报：${index + 1} / ${readyEntries.length}，成功 ${succeeded}，跳过 ${skipped}，待重试 ${partial}，失败 ${failed}…`,
                    'loading'
                );
                const [itemId, item] = readyEntries[index];
                const card = getPosterCardForBatch(itemId, item);
                const result = await card._posterActions.applyPoster({
                    skipConfirm: true,
                    conflictPolicy,
                });
                saveBatchPosterCardState(itemId, card);
                if (result.ok && result.skipped) {
                    skipped += 1;
                } else if (result.ok && result.partial) {
                    partial += 1;
                } else if (result.ok) {
                    succeeded += 1;
                } else {
                    failed += 1;
                }
            }
        } finally {
            setPosterBulkWorking(false);
            renderPosterPage();
        }
        setGlobalStatus(
            `${batchPreviewPauseRequested ? '批量保存已暂停' : '批量保存完成'}：成功 ${succeeded} 个，跳过 ${skipped} 个，需重试 ${batchImageSpec.filename} ${partial} 个，失败 ${failed} 个。`,
            partial || failed ? 'danger' : 'success'
        );
        persistPosterState();
    });

    deleteFailedButton?.addEventListener('click', async () => {
        if (loading || bulkWorking) {
            return;
        }
        snapshotRenderedPosterCards();
        const failedEntries = getPosterOrderedEntries().filter(([itemId, item]) => {
            const state = posterItemStates.get(itemId) || {};
            return state.previewUnplayable
                && Boolean(state.previewDeleteItemId)
                && String(item?.type || '').toLowerCase() === 'movie'
                && !isPosterItemStateCompleted(item, state);
        });
        if (!failedEntries.length) {
            return;
        }
        if (!window.confirm(`确认删除全部结果中 ${failedEntries.length} 个无法生成任何海报预览的电影吗？此操作会调用 Emby 删除接口，并可能按 Emby 设置同时删除源媒体文件。`)) {
            return;
        }
        let deleted = 0;
        let failed = 0;
        setPosterBulkWorking(true, 'delete');
        try {
            for (let index = 0; index < failedEntries.length; index += 1) {
                setGlobalStatus(`正在删除无法预览媒体：${index + 1} / ${failedEntries.length}，成功 ${deleted}，失败 ${failed}...`, 'loading');
                const [itemId, item] = failedEntries[index];
                const card = getPosterCardForBatch(itemId, item);
                const result = await card._posterActions.deleteUnplayableMedia({
                    skipConfirm: true,
                    deferRender: true,
                });
                if (result.ok) {
                    deleted += 1;
                } else {
                    failed += 1;
                }
            }
        } finally {
            setPosterBulkWorking(false);
            renderPosterPage();
        }
        setGlobalStatus(`无法预览媒体删除完成：成功 ${deleted} 个，失败 ${failed} 个。`, failed ? 'danger' : 'success');
        persistPosterState();
    });

    imageModeSelect?.addEventListener('change', () => {
        if (loading || bulkWorking || hasActivePosterCardOperation()) {
            return;
        }
        const imageSpec = getPosterImageSpec();
        nextStartIndex = 0;
        hasMore = false;
        renderedCount = 0;
        scannedCount = 0;
        totalCandidateCount = 0;
        batchPreviewPaused = false;
        batchPreviewPauseRequested = false;
        scanPaused = false;
        scanPauseRequested = false;
        activeScanCriteria = null;
        if (titleKeywordInput) {
            titleKeywordInput.value = '';
        }
        clearPosterTitleLocation('扫描出结果后，可在这里按标题快速定位影片。');
        renderedIds.clear();
        renderedItems.clear();
        posterItemStates.clear();
        posterCurrentPage = 1;
        posterLocatedItemId = '';
        grid.replaceChildren();
        if (selectAllCheckbox) {
            selectAllCheckbox.checked = false;
            selectAllCheckbox.indeterminate = false;
        }
        loadMoreButton?.classList.add('d-none');
        syncPosterPagination();
        emptyState.classList.remove('d-none');
        emptyState.querySelector('span').textContent = `已切换为${imageSpec.label}；点击上方按钮重新扫描缺少 ${imageSpec.filename} 的媒体。`;
        summary.textContent = `${imageSpec.label}模式：输出 ${imageSpec.dimensions}，保存为 ${imageSpec.filename}。`;
        setGlobalStatus(`已切换为${imageSpec.label}，请重新扫描。`, 'success');
        syncPosterScanControls();
        updatePosterBulkState();
        clearPersistedPosterState();
    });

    searchForm?.addEventListener('submit', (event) => {
        event.preventDefault();
        loadPosterItems(true, true);
    });
    titleLocatorForm?.addEventListener('submit', (event) => {
        event.preventDefault();
        locatePosterTitle(1);
    });
    titlePreviousButton?.addEventListener('click', () => {
        locatePosterTitle(-1);
    });
    titleNextButton?.addEventListener('click', () => {
        locatePosterTitle(1);
    });
    titleKeywordInput?.addEventListener('input', () => {
        if (normalizePosterTitle(titleKeywordInput.value) !== titleMatchQuery) {
            invalidatePosterTitleMatches('按回车或点击“定位”查找当前结果中的标题。');
        }
    });
    pauseButton?.addEventListener('click', requestPosterScanPause);
    loadMoreButton?.addEventListener('click', () => {
        void loadPosterItems(false, true);
    });
    pagePreviousButton?.addEventListener('click', () => {
        goToPosterPage(posterCurrentPage - 1);
    });
    pageNextButton?.addEventListener('click', () => {
        goToPosterPage(posterCurrentPage + 1);
    });
    restorePosterState();
    syncPosterScanControls();
    updatePosterBulkState();
    window.addEventListener('pagehide', () => {
        posterPageLeaving = true;
        if (loading) {
            scanPaused = true;
            scanPauseRequested = true;
        }
        if (bulkWorking && bulkOperation === 'preview') {
            batchPreviewPauseRequested = true;
            batchPreviewPaused = true;
        }
        persistPosterState();
        activePosterListController?.abort();
        activeBatchPreviewController?.abort();
    });
    window.addEventListener('pageshow', () => {
        posterPageLeaving = false;
        syncPosterScanControls();
        updatePosterBulkState();
    });

});

(() => {
    const select = document.getElementById('drama_emby_moviepilot_downloader');
    if (!select) return;
    fetch(EMBY_BOOT.moviepilotDownloadersUrl || '/api/emby/gap_fill/moviepilot_downloaders', { headers: { 'Accept': 'application/json' } })
        .then((response) => response.json())
        .then((data) => {
            if (!data || !data.ok) return;
            const saved = String(data.saved || '').trim();
            const names = Array.isArray(data.downloaders) ? data.downloaders : [];
            names.forEach((name) => {
                name = String(name || '').trim();
                if (!name || name === '__default__') return;
                if (Array.from(select.options).some((option) => option.value === name)) return;
                const option = document.createElement('option');
                option.value = name;
                option.textContent = name;
                if (name === saved) option.selected = true;
                select.appendChild(option);
            });
            if (data.default) {
                const fallback = Array.from(select.options).find((option) => option.value === '__default__');
                if (fallback) fallback.textContent = `跟随 MP 默认下载器（${data.default}）`;
            }
        })
        .catch(() => {});
})();

// 从海报补全页跳转 #poster-protection 时自动展开折叠的配置组
(function () {
    const openPosterProtection = () => {
        if (location.hash !== '#poster-protection') return;
        const box = document.getElementById('posterProtectionDetails');
        if (!box) return;
        box.open = true;
        box.scrollIntoView({ block: 'center', behavior: 'smooth' });
    };
    openPosterProtection();
    window.addEventListener('hashchange', openPosterProtection);
})();

// 入库比对路径白名单快捷预设（全部网盘 / 多选 115 / 123 / 光鸭）
(function () {
    const input = document.getElementById('drama_emby_path_prefixes');
    if (!input) return;
    const buttons = Array.from(document.querySelectorAll('[data-emby-prefix-preset]'));
    const normPrefix = (raw) => String(raw || '').trim().replace(/\\/g, '/').replace(/\/+$/, '');
    const parsePrefixes = (raw) => {
        const seen = new Set();
        const out = [];
        String(raw || '').split(/[,，;\r\n]+/).forEach((part) => {
            const cleaned = part.trim();
            const norm = normPrefix(cleaned);
            if (!norm || seen.has(norm)) return;
            seen.add(norm);
            out.push(cleaned);
        });
        return out;
    };
    const syncButtons = () => {
        const currentNorms = new Set(parsePrefixes(input.value).map(normPrefix));
        buttons.forEach((btn) => {
            const raw = btn.getAttribute('data-emby-prefix-preset') || '';
            const isActive = raw ? currentNorms.has(normPrefix(raw)) : currentNorms.size === 0;
            btn.classList.toggle('active', isActive);
            btn.classList.toggle('btn-primary', isActive);
            btn.classList.toggle('btn-outline-secondary', !isActive);
            btn.setAttribute('aria-pressed', String(isActive));
        });
    };
    buttons.forEach((btn) => {
        btn.addEventListener('click', () => {
            const raw = (btn.getAttribute('data-emby-prefix-preset') || '').trim();
            if (!raw) {
                input.value = '';
            } else {
                const targetNorm = normPrefix(raw);
                const items = parsePrefixes(input.value);
                const idx = items.findIndex((item) => normPrefix(item) === targetNorm);
                if (idx >= 0) {
                    items.splice(idx, 1);
                } else {
                    items.push(raw);
                }
                input.value = items.join(', ');
            }
            syncButtons();
            input.focus();
        });
    });
    input.addEventListener('input', syncButtons);
    syncButtons();
})();

// 通用表单提交确认委托（替代含动态变量的内联 onclick，避免含单引号剧名破坏 JS）
document.addEventListener('submit', (event) => {
    const form = event.target;
    if (!(form instanceof HTMLFormElement)) return;
    if (form.hasAttribute('data-emby-delete-form')) return;
    const submitter = event.submitter;
    const confirmText = (submitter && submitter.getAttribute('data-confirm-text'))
        || form.getAttribute('data-confirm-text')
        || '';
    if (confirmText && !window.confirm(confirmText)) {
        event.preventDefault();
    }
});

// 通用媒体库多选下拉文案同步
(() => {
    document.querySelectorAll('[data-emby-library-picker]').forEach((picker) => {
        const labelId = picker.getAttribute('data-emby-library-picker') || '';
        const labelEl = labelId ? document.getElementById(labelId) : null;
        const inputs = Array.from(picker.querySelectorAll('input[type="checkbox"]'));
        if (!labelEl || !inputs.length) return;
        const emptyLabel = picker.getAttribute('data-empty-label') || '全部媒体库';
        const prefix = picker.getAttribute('data-count-prefix') || '';
        const suffix = picker.getAttribute('data-count-suffix') || ' 个媒体库';
        const sync = () => {
            const count = inputs.filter((el) => el.checked).length;
            if (!count) {
                labelEl.textContent = emptyLabel;
            } else if (count === 1 && !prefix && inputs[0].dataset.libraryName) {
                const picked = inputs.find((el) => el.checked);
                labelEl.textContent = picked?.dataset.libraryName || `已选 1${suffix}`;
            } else {
                labelEl.textContent = `${prefix}${count}${suffix}`;
            }
        };
        inputs.forEach((el) => el.addEventListener('change', sync));
        sync();
    });
})();

// Emby 设置页：测试连接
(() => {
    const btn = document.getElementById('embyTestConnectionBtn');
    const resultEl = document.getElementById('embyTestConnectionResult');
    if (!btn || !resultEl) return;
    btn.addEventListener('click', async () => {
        const baseUrl = (document.getElementById('drama_emby_base_url')?.value || '').trim();
        const apiKey = (document.getElementById('drama_emby_api_key')?.value || '').trim();
        const userId = (document.getElementById('drama_emby_user_id')?.value || '').trim();
        resultEl.className = 'emby-conn-result is-loading';
        resultEl.textContent = '正在测试连接…';
        btn.disabled = true;
        try {
            const response = await fetch(EMBY_BOOT.testConnectionUrl || '/api/emby/test_connection', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    'Accept': 'application/json',
                    'X-Requested-With': 'XMLHttpRequest',
                },
                body: JSON.stringify({ base_url: baseUrl, api_key: apiKey, user_id: userId }),
            });
            const data = await response.json().catch(() => ({}));
            if (!response.ok || !data.success) {
                throw new Error(data.message || `HTTP ${response.status}`);
            }
            resultEl.className = 'emby-conn-result is-success';
            resultEl.textContent = data.message || '连接成功';
        } catch (error) {
            resultEl.className = 'emby-conn-result is-danger';
            resultEl.textContent = String(error?.message || error);
        } finally {
            btn.disabled = false;
        }
    });
})();

// 查漏补缺：切换资源库自动展开 MP 参数折叠区 + 缺失列表实时搜索
(() => {
    const providerSelect = document.getElementById('drama_emby_resource_provider');
    const mpDetails = document.getElementById('embyGapMpAdvanced');
    if (providerSelect && mpDetails) {
        providerSelect.addEventListener('change', () => {
            if (providerSelect.value === 'moviepilot') {
                mpDetails.open = true;
            }
        });
    }
    const missingSearch = document.getElementById('embyGapMissingSearch');
    const missingList = document.getElementById('embyGapMissingList');
    const missingPager = document.getElementById('embyGapMissingPager');
    const missingPrev = document.getElementById('embyGapMissingPrev');
    const missingNext = document.getElementById('embyGapMissingNext');
    const missingPageInfo = document.getElementById('embyGapMissingPageInfo');
    if (missingList) {
        const items = Array.from(missingList.querySelectorAll('[data-missing-title]'));
        const pageSize = 30;
        let currentPage = 1;
        let searchTimer = null;
        const renderMissingPage = () => {
            const q = String(missingSearch?.value || '').trim().toLowerCase();
            const matched = items.filter((item) => {
                if (!q) return true;
                return (item.getAttribute('data-missing-title') || '').includes(q);
            });
            const totalPages = Math.max(1, Math.ceil(matched.length / pageSize));
            if (currentPage > totalPages) currentPage = totalPages;
            const start = (currentPage - 1) * pageSize;
            const visibleSet = new Set(matched.slice(start, start + pageSize));
            items.forEach((item) => {
                item.classList.toggle('d-none', !visibleSet.has(item));
            });
            if (missingPager) {
                missingPager.classList.toggle('d-none', totalPages <= 1);
            }
            if (missingPageInfo) {
                missingPageInfo.textContent = `第 ${currentPage} / ${totalPages} 页（共 ${matched.length} 条）`;
            }
            if (missingPrev) missingPrev.disabled = currentPage <= 1;
            if (missingNext) missingNext.disabled = currentPage >= totalPages;
        };
        if (missingSearch) {
            missingSearch.addEventListener('input', () => {
                if (searchTimer) window.clearTimeout(searchTimer);
                searchTimer = window.setTimeout(() => {
                    currentPage = 1;
                    renderMissingPage();
                }, 200);
            });
        }
        missingPrev?.addEventListener('click', () => {
            if (currentPage > 1) {
                currentPage -= 1;
                renderMissingPage();
            }
        });
        missingNext?.addEventListener('click', () => {
            currentPage += 1;
            renderMissingPage();
        });
        renderMissingPage();
    }
})();

// 角色中文化：任务运行中自动轮询状态
(() => {
    if (!EMBY_BOOT.roleLocalizationRunning) return;
    const statusEl = document.getElementById('roleLocalizationLiveStatus');
    const msgEl = document.getElementById('roleLocalizationLiveMessage');
    const summaryEl = document.getElementById('roleLocalizationLiveSummary');
    let polling = false;
    let timer = null;
    const tick = async () => {
        if (polling) return;
        polling = true;
        try {
            const resp = await fetch(EMBY_BOOT.roleLocalizationStatusUrl || '/api/emby/role_localization/status', {
                headers: { 'Accept': 'application/json', 'X-Requested-With': 'XMLHttpRequest' },
                cache: 'no-store',
            });
            const data = await resp.json().catch(() => ({}));
            if (!resp.ok || typeof data !== 'object' || !('running' in data)) return;
            if (statusEl) statusEl.textContent = data.running ? '运行中' : (data.status || '空闲');
            if (msgEl) msgEl.textContent = data.message || '暂无执行记录';
            if (summaryEl && data.summary) {
                summaryEl.textContent = `扫描 ${data.summary.scanned || 0}，更新 ${data.summary.updated_items || 0}，角色 ${data.summary.translated_roles || 0}`;
            }
            if (!data.running) {
                if (timer) window.clearInterval(timer);
                window.location.reload();
            }
        } catch (_) {
            // 静默重试
        } finally {
            polling = false;
        }
    };
    timer = window.setInterval(tick, 1500);
    window.addEventListener('pagehide', () => {
        if (timer) window.clearInterval(timer);
    }, { once: true });
})();

// 弹幕下载：Webhook 地址实时更新 + 一键复制
(() => {
    const keyInput = document.getElementById('drama_danmu_webhook_api_key');
    const urlInputs = ['danmuWebhookEmbyUrl', 'danmuWebhookJellyfinUrl']
        .map((id) => document.getElementById(id))
        .filter(Boolean);
    if (keyInput && urlInputs.length) {
        keyInput.addEventListener('input', () => {
            const k = String(keyInput.value || '').trim();
            urlInputs.forEach((el) => {
                const base = el.getAttribute('data-base-url') || '';
                if (!base) return;
                el.value = k ? `${base}?api_key=${encodeURIComponent(k)}` : base;
            });
        });
    }
    document.querySelectorAll('[data-copy-target]').forEach((btn) => {
        if (!btn.dataset.origHtml) {
            btn.dataset.origHtml = btn.innerHTML;
        }
        let resetTimer = null;
        btn.addEventListener('click', async () => {
            const targetId = btn.getAttribute('data-copy-target') || '';
            const input = targetId ? document.getElementById(targetId) : null;
            if (!input) return;
            const text = input.value || '';
            let copied = false;
            try {
                if (navigator.clipboard && navigator.clipboard.writeText) {
                    await navigator.clipboard.writeText(text);
                    copied = true;
                } else {
                    input.select();
                    copied = Boolean(document.execCommand && document.execCommand('copy'));
                }
            } catch (_) {
                input.select();
            }
            if (copied) {
                btn.innerHTML = '<i class="bi bi-check2 me-1"></i>已复制';
                if (resetTimer) window.clearTimeout(resetTimer);
                resetTimer = window.setTimeout(() => {
                    btn.innerHTML = btn.dataset.origHtml || btn.innerHTML;
                    resetTimer = null;
                }, 1600);
            }
        });
    });
})();

// 移除加载失败的媒体海报图片（替代内联 onerror）
document.addEventListener('error', (event) => {
    const target = event.target;
    if (target instanceof HTMLImageElement && target.dataset.removeOnError === '1') {
        target.remove();
    }
}, true);


