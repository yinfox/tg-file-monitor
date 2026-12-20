(() => {
    const page = document.querySelector('.tool-page');
    if (!page) return;

    const refreshInterval = Math.max(1, Number(page.dataset.refreshInterval || 5) || 5);
    const browseRoot = page.dataset.browseRoot || '/';
    const logUrl = page.dataset.logUrl || '/downloader/log_data';
    const clearLogUrl = page.dataset.clearLogUrl || '/downloader/clear_log';
    const downloadUrl = page.dataset.downloadUrl || '/api/download';
    const saveDefaultUrl = page.dataset.saveDefaultUrl || '/api/downloader/default_path';
    const browseUrl = page.dataset.browseUrl || '/api/browse_dir';

    const QUALITY_LABELS = {
        super_fast_720p: '省流极速 (720p)',
        fast_compatible: '极速兼容 (1080p)',
        balanced_hd: '高清平衡 (2K/4K)',
        ultra_quality: '超清优先 (最高画质)',
    };

    const downloadForm = document.getElementById('downloadForm');
    const videoUrlInput = document.getElementById('videoUrl');
    const clearUrlBtn = document.getElementById('clearUrlBtn');
    const outputDirInput = document.getElementById('outputDir');
    const qualityModeSelect = document.getElementById('qualityMode');
    const browserCookiesSelect = document.getElementById('browserCookies');
    const cookiesFileInput = document.getElementById('cookiesFile');
    const clearCookiesFileBtn = document.getElementById('clearCookiesFileBtn');
    const cookiesBadge = document.getElementById('cookiesBadge');
    const downloadBtn = document.getElementById('downloadBtn');
    const saveDirBtn = document.getElementById('saveDirBtn');
    const saveDirStatus = document.getElementById('saveDirStatus');
    const feedbackEl = document.getElementById('downloaderFeedback');

    const heroDefaultPathChip = document.getElementById('heroDefaultPathChip');
    const heroQualityChip = document.getElementById('heroQualityChip');
    const heroRefreshChip = document.getElementById('heroRefreshChip');
    const heroStatusChip = document.getElementById('heroStatusChip');

    const lastDownloadCard = document.getElementById('lastDownloadCard');
    const lastDownloadTitle = document.getElementById('lastDownloadTitle');
    const lastDownloadResolution = document.getElementById('lastDownloadResolution');
    const lastDownloadFile = document.getElementById('lastDownloadFile');
    const lastDownloadUrl = document.getElementById('lastDownloadUrl');
    const copyLastFileBtn = document.getElementById('copyLastFileBtn');

    const logContainer = document.getElementById('logContainer');
    const logTaskStatusBadge = document.getElementById('logTaskStatusBadge');
    const autoRefreshToggle = document.getElementById('autoRefreshToggle');
    const refreshCountdown = document.getElementById('refreshCountdown');
    const refreshLogBtn = document.getElementById('refreshLogBtn');
    const copyLogBtn = document.getElementById('copyLogBtn');
    const clearLogBtn = document.getElementById('clearLogBtn');

    const explorerModalEl = document.getElementById('explorerModal');
    const explorerPathDisplay = document.getElementById('explorerPath');
    const explorerList = document.getElementById('explorerList');
    const confirmPathBtn = document.getElementById('confirmPathBtn');
    const browseDirBtn = document.getElementById('browseDirBtn');

    let autoRefresh = page.dataset.autoRefresh === '1';
    let countdown = refreshInterval;
    let countdownId = null;
    let lastKey = '';
    let polling = false;
    let feedbackTimer = null;
    let currentPath = outputDirInput?.value || browseRoot;
    let lastFilePath = '';
    let explorerModal = null;

    function showFeedback(message, tone = 'info', autoHideMs = 4500) {
        if (!feedbackEl) return;
        if (feedbackTimer) {
            window.clearTimeout(feedbackTimer);
            feedbackTimer = null;
        }
        const safeTone = ['success', 'warning', 'danger', 'info'].includes(tone) ? tone : 'info';
        feedbackEl.className = `tool-feedback is-${safeTone}`;
        feedbackEl.textContent = String(message || '');
        if (autoHideMs > 0) {
            feedbackTimer = window.setTimeout(() => {
                feedbackEl.classList.add('d-none');
            }, autoHideMs);
        }
    }

    function formatBytes(bytes) {
        const size = Number(bytes || 0);
        if (!Number.isFinite(size) || size <= 0) return '';
        const units = ['B', 'KB', 'MB', 'GB', 'TB'];
        let value = size;
        let idx = 0;
        while (value >= 1024 && idx < units.length - 1) {
            value /= 1024;
            idx += 1;
        }
        return idx === 0 ? `${Math.round(value)} ${units[idx]}` : `${value.toFixed(1)} ${units[idx]}`;
    }

    function isSafeHttpUrl(raw) {
        const text = String(raw || '').trim();
        if (!text) return '';
        try {
            const parsed = new URL(text);
            return (parsed.protocol === 'http:' || parsed.protocol === 'https:') ? parsed.href : '';
        } catch (_) {
            return '';
        }
    }

    function syncCookiesBadge() {
        const browser = browserCookiesSelect?.value || '';
        const file = cookiesFileInput?.files?.[0] || null;
        clearCookiesFileBtn?.classList.toggle('d-none', !file);
        if (!cookiesBadge) return;
        const parts = [];
        if (browser) parts.push(`浏览器: ${browser}`);
        if (file) parts.push('已选文件');
        cookiesBadge.textContent = parts.join(' · ');
        cookiesBadge.classList.toggle('d-none', parts.length === 0);
    }

    function updateTaskStatus(running, activeTasks) {
        const count = Math.max(0, Number(activeTasks || 0) || 0);
        const isRunning = Boolean(running) || count > 0;
        if (heroStatusChip) {
            heroStatusChip.textContent = isRunning ? `运行中 · ${count} 个任务` : '空闲';
            heroStatusChip.classList.toggle('is-running', isRunning);
        }
        if (logTaskStatusBadge) {
            logTaskStatusBadge.textContent = isRunning ? `运行中 · ${count}` : '空闲';
            logTaskStatusBadge.classList.toggle('is-running', isRunning);
        }
    }

    function updateRefreshChips() {
        if (heroRefreshChip) {
            heroRefreshChip.textContent = `日志刷新 ${autoRefresh ? '开启' : '关闭'}`;
            heroRefreshChip.classList.toggle('is-on', autoRefresh);
        }
    }

    function updateLastDownload(summary) {
        if (!lastDownloadCard) return;
        const last = summary || {};
        const hasLast = Boolean(last.title || last.resolution || last.file_name || last.source_url);
        lastDownloadCard.classList.toggle('d-none', !hasLast);
        if (!hasLast) {
            lastFilePath = '';
            return;
        }
        lastFilePath = last.file_name || last.file_path || '';
        lastDownloadTitle.textContent = last.title || '-';
        lastDownloadResolution.textContent = last.resolution || '-';
        lastDownloadFile.textContent = last.file_name || '-';
        lastDownloadUrl.replaceChildren();
        const safeHref = isSafeHttpUrl(last.source_url);
        if (safeHref) {
            const link = document.createElement('a');
            link.href = safeHref;
            link.target = '_blank';
            link.rel = 'noopener noreferrer';
            link.textContent = last.source_url;
            lastDownloadUrl.appendChild(link);
        } else {
            lastDownloadUrl.textContent = last.source_url || '-';
        }
    }

    async function readJsonSafe(response) {
        const text = await response.text();
        if (!text) return {};
        try {
            return JSON.parse(text);
        } catch (_) {
            return { error: text.replace(/\s+/g, ' ').trim().slice(0, 140) || `HTTP ${response.status}` };
        }
    }

    async function pollLogs({ force = false } = {}) {
        if (polling) return;
        polling = true;
        try {
            const url = new URL(logUrl, window.location.origin);
            if (!force && lastKey) {
                url.searchParams.set('last_key', lastKey);
            }
            const response = await fetch(url, {
                headers: { Accept: 'application/json' },
                cache: 'no-store',
            });
            if (!response.ok) return;
            const data = await readJsonSafe(response);
            if (data.key) {
                lastKey = data.key;
            }
            if (data.changed && typeof data.log_output === 'string') {
                logContainer.innerHTML = data.log_output;
                logContainer.scrollTop = 0;
            }
            if ('last_download' in data) {
                updateLastDownload(data.last_download);
            }
            if ('running' in data || 'active_tasks' in data) {
                updateTaskStatus(data.running, data.active_tasks);
            }
        } catch (error) {
            console.error('下载日志刷新失败:', error);
        } finally {
            polling = false;
        }
    }

    function updateCountdown() {
        if (document.hidden || !autoRefresh) return;
        countdown -= 1;
        if (countdown <= 0) {
            countdown = refreshInterval;
            void pollLogs();
        }
        if (refreshCountdown) {
            refreshCountdown.textContent = String(countdown);
        }
    }

    function startAutoRefresh() {
        if (countdownId) window.clearInterval(countdownId);
        countdownId = window.setInterval(updateCountdown, 1000);
    }

    function stopAutoRefresh() {
        if (countdownId) {
            window.clearInterval(countdownId);
            countdownId = null;
        }
    }

    async function copyText(text, triggerBtn, doneLabel = '已复制') {
        const value = String(text || '');
        if (!value) return;
        try {
            if (navigator.clipboard && navigator.clipboard.writeText) {
                await navigator.clipboard.writeText(value);
            } else {
                const area = document.createElement('textarea');
                area.value = value;
                area.className = 'visually-hidden';
                document.body.appendChild(area);
                area.select();
                document.execCommand('copy');
                area.remove();
            }
            if (triggerBtn) {
                const orig = triggerBtn.innerHTML;
                triggerBtn.textContent = doneLabel;
                window.setTimeout(() => { triggerBtn.innerHTML = orig; }, 1400);
            }
        } catch (_) {
            showFeedback('复制失败，请手动复制文本。', 'warning');
        }
    }

    function createExplorerMessage(text, isError = false) {
        const div = document.createElement('div');
        div.className = isError ? 'p-3 text-danger small' : 'text-center p-3 text-muted small';
        div.textContent = text;
        return div;
    }

    async function loadExplorer(path, allowFallback = true) {
        const target = String(path || browseRoot).trim() || browseRoot;
        if (explorerPathDisplay) explorerPathDisplay.textContent = target;
        if (explorerList) explorerList.replaceChildren(createExplorerMessage('加载中…'));
        try {
            const response = await fetch(browseUrl, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
                body: JSON.stringify({ path: target, include_files: true }),
            });
            const data = await readJsonSafe(response);
            if (!response.ok) {
                if (allowFallback && target !== browseRoot) {
                    return loadExplorer(browseRoot, false);
                }
                explorerList?.replaceChildren(createExplorerMessage(data.error || `访问失败（HTTP ${response.status}）`, true));
                return;
            }
            currentPath = data.path || target;
            if (explorerPathDisplay) explorerPathDisplay.textContent = currentPath;
            const items = Array.isArray(data.items) ? data.items : [];
            if (!items.length) {
                explorerList?.replaceChildren(createExplorerMessage('此目录为空'));
                return;
            }
            const fragment = document.createDocumentFragment();
            items.forEach((item) => {
                const isDir = item.type === 'dir';
                const row = document.createElement(isDir ? 'button' : 'div');
                if (isDir) {
                    row.type = 'button';
                }
                row.className = `list-group-item d-flex justify-content-between align-items-center p-2${isDir ? ' list-group-item-action cursor-pointer' : ''}`;

                const left = document.createElement('span');
                left.className = 'd-flex align-items-center min-w-0';
                const icon = document.createElement('i');
                icon.className = isDir
                    ? 'bi bi-folder-fill text-warning me-2 flex-shrink-0'
                    : 'bi bi-file-earmark-play text-primary me-2 flex-shrink-0';
                const name = document.createElement('span');
                name.className = 'text-truncate';
                name.textContent = String(item.name || '');
                left.append(icon, name);
                row.appendChild(left);

                if (!isDir && item.size !== undefined) {
                    const sizeEl = document.createElement('span');
                    sizeEl.className = 'tool-explorer-size text-muted small ms-2 flex-shrink-0';
                    sizeEl.textContent = formatBytes(item.size);
                    row.appendChild(sizeEl);
                }

                if (isDir) {
                    row.addEventListener('click', () => {
                        void loadExplorer(item.path, false);
                    });
                }
                fragment.appendChild(row);
            });
            explorerList?.replaceChildren(fragment);
        } catch (error) {
            explorerList?.replaceChildren(createExplorerMessage(`请求错误：${error?.message || error}`, true));
        }
    }

    // 初始化
    syncCookiesBadge();
    updateRefreshChips();
    void pollLogs({ force: true });
    if (autoRefresh) {
        startAutoRefresh();
    } else if (refreshCountdown) {
        refreshCountdown.textContent = '--';
    }

    document.addEventListener('visibilitychange', () => {
        if (!document.hidden && autoRefresh) {
            countdown = refreshInterval;
            if (refreshCountdown) refreshCountdown.textContent = String(countdown);
            void pollLogs();
        }
    });

    window.addEventListener('pagehide', stopAutoRefresh, { once: true });

    autoRefreshToggle?.addEventListener('change', () => {
        autoRefresh = autoRefreshToggle.checked;
        updateRefreshChips();
        if (!autoRefresh) {
            stopAutoRefresh();
            if (refreshCountdown) refreshCountdown.textContent = '--';
        } else {
            countdown = refreshInterval;
            if (refreshCountdown) refreshCountdown.textContent = String(countdown);
            startAutoRefresh();
            void pollLogs();
        }
    });

    refreshLogBtn?.addEventListener('click', () => {
        void pollLogs({ force: true });
        if (autoRefresh) {
            countdown = refreshInterval;
            if (refreshCountdown) refreshCountdown.textContent = String(countdown);
        }
    });

    copyLogBtn?.addEventListener('click', () => {
        void copyText(logContainer?.innerText || '', copyLogBtn, '已复制');
    });

    copyLastFileBtn?.addEventListener('click', () => {
        void copyText(lastFilePath, copyLastFileBtn, '已复制');
    });

    clearLogBtn?.addEventListener('click', async () => {
        if (!window.confirm('确认清空下载日志与最近下载信息吗？')) return;
        try {
            const response = await fetch(clearLogUrl, { method: 'POST' });
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            logContainer.textContent = '暂无日志。';
            lastKey = '';
            updateLastDownload(null);
            showFeedback('已清空下载日志。', 'success');
        } catch (error) {
            showFeedback(`清空日志失败：${error?.message || error}`, 'danger');
        }
    });

    clearUrlBtn?.addEventListener('click', () => {
        if (videoUrlInput) {
            videoUrlInput.value = '';
            videoUrlInput.focus();
        }
    });

    browserCookiesSelect?.addEventListener('change', syncCookiesBadge);
    cookiesFileInput?.addEventListener('change', syncCookiesBadge);
    clearCookiesFileBtn?.addEventListener('click', () => {
        if (cookiesFileInput) cookiesFileInput.value = '';
        syncCookiesBadge();
    });

    saveDirBtn?.addEventListener('click', async () => {
        const outputDir = (outputDirInput?.value || '').trim();
        const qualityMode = qualityModeSelect?.value || 'balanced_hd';
        const origText = saveDirBtn.textContent;
        saveDirBtn.disabled = true;
        saveDirBtn.textContent = '保存中…';
        try {
            const response = await fetch(saveDefaultUrl, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
                body: JSON.stringify({ output_dir: outputDir, quality_mode: qualityMode }),
            });
            const data = await readJsonSafe(response);
            if (!response.ok || data.error) {
                throw new Error(data.error || `HTTP ${response.status}`);
            }
            if (data.default_path) {
                outputDirInput.value = data.default_path;
                if (saveDirStatus) saveDirStatus.textContent = `默认目录：${data.default_path}`;
                if (heroDefaultPathChip) heroDefaultPathChip.textContent = `默认目录 ${data.default_path}`;
            }
            if (heroQualityChip) {
                heroQualityChip.textContent = QUALITY_LABELS[data.quality_mode || qualityMode] || qualityMode;
            }
            showFeedback('默认下载目录与画质模式已保存。', 'success');
        } catch (error) {
            showFeedback(`保存失败：${error?.message || error}`, 'danger');
        } finally {
            saveDirBtn.disabled = false;
            saveDirBtn.textContent = origText;
        }
    });

    downloadForm?.addEventListener('submit', async (event) => {
        event.preventDefault();
        const url = (videoUrlInput?.value || '').trim();
        const outputDir = (outputDirInput?.value || '').trim();
        const browser = browserCookiesSelect?.value || '';
        const qualityMode = qualityModeSelect?.value || 'balanced_hd';
        const cookieFile = cookiesFileInput?.files?.[0] || null;

        if (!url || !outputDir) {
            showFeedback('请填写视频链接和保存目录。', 'warning');
            return;
        }

        const origHtml = downloadBtn.innerHTML;
        downloadBtn.disabled = true;
        downloadBtn.textContent = '提交中…';

        const formData = new FormData();
        formData.append('url', url);
        formData.append('output_dir', outputDir);
        formData.append('quality_mode', qualityMode);
        if (browser) formData.append('browser', browser);
        if (cookieFile) formData.append('cookie_file', cookieFile);

        try {
            const response = await fetch(downloadUrl, {
                method: 'POST',
                headers: { Accept: 'application/json' },
                body: formData,
            });
            const data = await readJsonSafe(response);
            if (!response.ok || data.error) {
                throw new Error(data.error || `HTTP ${response.status}`);
            }
            videoUrlInput.value = '';
            if (data.output_dir && saveDirStatus) {
                saveDirStatus.textContent = `默认目录：${data.output_dir}`;
            }
            if (data.output_dir && heroDefaultPathChip) {
                heroDefaultPathChip.textContent = `默认目录 ${data.output_dir}`;
            }
            if (heroQualityChip) {
                heroQualityChip.textContent = QUALITY_LABELS[data.quality_mode || qualityMode] || qualityMode;
            }
            showFeedback('下载任务已提交后台，请在右侧查看实时日志。', 'success');
            countdown = refreshInterval;
            if (refreshCountdown && autoRefresh) refreshCountdown.textContent = String(countdown);
            void pollLogs({ force: true });
        } catch (error) {
            showFeedback(`提交失败：${error?.message || error}`, 'danger', 8000);
        } finally {
            downloadBtn.disabled = false;
            downloadBtn.innerHTML = origHtml;
        }
    });

    browseDirBtn?.addEventListener('click', () => {
        if (!explorerModal && explorerModalEl && window.bootstrap?.Modal) {
            explorerModal = new window.bootstrap.Modal(explorerModalEl);
        }
        void loadExplorer(outputDirInput?.value || browseRoot, true);
        explorerModal?.show();
    });

    confirmPathBtn?.addEventListener('click', () => {
        if (outputDirInput && currentPath) {
            outputDirInput.value = currentPath;
        }
        explorerModal?.hide();
    });
})();
