(() => {
    const pageRoot = document.querySelector('.avdb-page');
    if (!pageRoot) return;

    const sectionsUrl = pageRoot.dataset.sectionsUrl || '/api/avdb/sections';
    const statusUrl = pageRoot.dataset.statusUrl || '/api/avdb/status';
    const testUrl = pageRoot.dataset.testUrl || '/api/avdb/test';
    const downloadUrl = pageRoot.dataset.downloadUrl || '/api/avdb/download_tid';

    const bootElement = document.getElementById('avdbTasksBoot');
    let initialTasks = [];
    try {
        const parsed = JSON.parse(bootElement?.textContent || '[]');
        if (Array.isArray(parsed)) initialTasks = parsed;
    } catch {
        initialTasks = [];
    }

    const taskList = document.getElementById('avdbTaskList');
    const tasksInput = document.getElementById('avdbTasksJson');
    const configForm = document.getElementById('avdbConfigForm');
    const baseUrlInput = document.getElementById('avdbBaseUrl');
    const baseUrlEditButton = document.getElementById('avdbEditBaseUrl');
    const baseUrlStatus = document.getElementById('avdbBaseUrlStatus');
    const apiKeyInput = document.getElementById('avdbApiKey');
    const clearApiKeyInput = document.getElementById('clearApiKey');
    const timeoutInput = document.getElementById('avdbTimeoutSeconds');
    const feedbackEl = document.getElementById('avdbFeedback');
    const taskSearchInput = document.getElementById('avdbTaskSearch');
    const testForm = document.getElementById('avdbTestForm');
    const testBtn = document.getElementById('avdbTestBtn');
    const runNowBtn = document.getElementById('avdbRunNowBtn');

    const editorModalElement = document.getElementById('avdbTaskEditorModal');
    const editorModal = editorModalElement && window.bootstrap ? new bootstrap.Modal(editorModalElement) : null;
    const editorSections = document.getElementById('avdbEditorSections');
    const editorError = document.getElementById('avdbEditorError');
    const editorAdvancedDetails = document.getElementById('avdbEditorAdvancedDetails');
    const editorAdvancedBadge = document.getElementById('avdbEditorAdvancedBadge');
    const editorSectionStatus = document.getElementById('avdbEditorSectionStatus');
    const editorRefreshSectionsBtn = document.getElementById('avdbEditorRefreshSections');

    let currentTasks = initialTasks.map(task => ({ ...task }));
    let sectionOptions = [];
    let sectionsLoaded = false;
    let sectionsLoading = false;
    let sectionsError = '';
    let taskSequence = initialTasks.length;
    let activeTaskFilter = 'all';
    let lastRunningState = document.getElementById('avdbRunning')?.textContent?.trim() === '执行中';

    const escapeHtml = value => String(value ?? '').replace(/[&<>'"]/g, char => ({
        '&': '&amp;',
        '<': '&lt;',
        '>': '&gt;',
        "'": '&#39;',
        '"': '&quot;',
    }[char]));
    const createId = () => `task-${Date.now().toString(36)}-${(++taskSequence).toString(36)}`;
    const splitTokens = value => String(value || '').split(/[\r\n,;，；]+/).map(item => item.trim()).filter(Boolean);
    const modeLabel = mode => ({ incremental: '增量', since_date: '日期增量', full: '全量' }[mode] || '增量');
    const normalizeRenameRuleLines = rules => {
        if (Array.isArray(rules)) {
            return rules
                .map(rule => typeof rule === 'object' && rule
                    ? `${String(rule.pattern || '').trim()} => ${String(rule.replacement || '').trim()}`
                    : String(rule || '').trim())
                .filter(Boolean)
                .join('\n');
        }
        return String(rules || '').trim();
    };
    const countRenameRules = rules => {
        if (Array.isArray(rules)) return rules.filter(Boolean).length;
        return String(rules || '').split(/\r?\n/).map(line => line.trim()).filter(line => line.includes('=>')).length;
    };

    const showFeedback = (message, level = 'info', actionLink = null) => {
        if (!feedbackEl) return;
        const classMap = {
            success: 'alert-success',
            danger: 'alert-danger',
            error: 'alert-danger',
            warning: 'alert-warning',
            info: 'alert-info',
        };
        feedbackEl.className = `alert mb-0 avdb-feedback ${classMap[level] || 'alert-info'}`;
        feedbackEl.innerHTML = '';
        const span = document.createElement('span');
        span.textContent = message;
        feedbackEl.appendChild(span);
        if (actionLink && actionLink.href && actionLink.label) {
            const link = document.createElement('a');
            link.href = actionLink.href;
            link.className = 'alert-link ms-2';
            link.textContent = actionLink.label;
            feedbackEl.appendChild(link);
        }
    };

    const setEditorError = message => {
        if (!editorError) return;
        if (!message) {
            editorError.textContent = '';
            editorError.classList.add('d-none');
            return;
        }
        editorError.textContent = message;
        editorError.classList.remove('d-none');
    };

    const setBaseUrlEditing = editing => {
        if (!baseUrlInput || !baseUrlEditButton) return;
        baseUrlInput.readOnly = !editing;
        baseUrlEditButton.setAttribute('aria-pressed', editing ? 'true' : 'false');
        baseUrlEditButton.classList.toggle('btn-outline-primary', !editing);
        baseUrlEditButton.classList.toggle('btn-outline-secondary', editing);
        baseUrlEditButton.innerHTML = editing
            ? '<i class="bi bi-x-circle me-1"></i><span>取消</span>'
            : '<i class="bi bi-pencil-square me-1"></i><span>编辑</span>';
        if (baseUrlStatus) {
            baseUrlStatus.textContent = editing
                ? '地址已解锁，保存全局配置后重新锁定。'
                : '地址已锁定，点击“编辑”后才能修改。';
        }
        if (editing) {
            baseUrlInput.focus();
            const end = baseUrlInput.value.length;
            if (typeof baseUrlInput.setSelectionRange === 'function') {
                baseUrlInput.setSelectionRange(end, end);
            }
        }
    };

    const hasValidBaseUrl = () => {
        const value = (baseUrlInput?.value || '').trim();
        return /^https?:\/\/\S+/i.test(value);
    };

    const submitConfigOrPromptBaseUrl = () => {
        if (!hasValidBaseUrl()) {
            setBaseUrlEditing(true);
            showFeedback('任务更改已暂存到页面列表，请先填写有效的 API 地址（http:// 或 https://）后再点击“保存全局配置”。', 'warning');
            return false;
        }
        if (configForm) configForm.requestSubmit();
        return true;
    };

    baseUrlEditButton?.addEventListener('click', () => {
        const editing = baseUrlInput?.readOnly !== false;
        if (!editing && baseUrlInput) baseUrlInput.value = baseUrlInput.dataset.savedValue || '';
        setBaseUrlEditing(editing);
    });

    const updateSummaryStatsFromTasks = () => {
        const enabledCount = currentTasks.filter(task => task.enabled !== false).length;
        const keywordCount = currentTasks.reduce((total, task) => total + splitTokens(task.whitelist_keywords).length, 0);
        const ratioEl = document.getElementById('avdbEnabledTaskRatio');
        const taskCountEl = document.getElementById('avdbTaskCount');
        const keywordCountEl = document.getElementById('avdbKeywordCount');
        if (ratioEl) ratioEl.textContent = `${enabledCount}/${currentTasks.length}`;
        if (taskCountEl) taskCountEl.textContent = String(currentTasks.length);
        if (keywordCountEl) keywordCountEl.textContent = String(keywordCount);
    };

    const taskHtml = task => {
        const enabled = task.enabled !== false;
        const keywords = splitTokens(task.whitelist_keywords);
        const blacklist = splitTokens(task.blacklist_keywords);
        const sections = splitTokens(task.section_whitelist);
        const renameCount = countRenameRules(task.rename_rules);
        return `
        <div class="list-group-item avdb-task ${enabled ? '' : 'is-disabled'}" data-task-id="${escapeHtml(task.id)}">
            <div class="avdb-task-head">
                <div class="flex-grow-1 min-w-0">
                    <div class="avdb-task-title">
                        <span class="badge ${enabled ? 'bg-primary' : 'bg-secondary'}">${escapeHtml(modeLabel(task.scan_mode))}</span>
                        <span>${escapeHtml(task.name || '未命名任务')}</span>
                        <span class="avdb-task-destination"><i class="bi bi-arrow-right-short"></i>${escapeHtml(task.save_path || '未配置保存路径')}</span>
                    </div>
                    <div class="avdb-task-source"><i class="bi bi-search"></i><code>${escapeHtml(keywords.join('、') || '未配置白名单关键词（按板块/日期扫描）')}</code></div>
                    ${blacklist.length ? `<div class="avdb-task-source text-danger"><i class="bi bi-slash-circle"></i><code>${escapeHtml(blacklist.join('、'))}</code></div>` : ''}
                    <div class="avdb-task-meta">
                        <span><i class="bi bi-cloud-arrow-down me-1"></i>下载器 ${escapeHtml(task.downloader || '115')}</span>
                        <span><i class="bi bi-grid-3x3-gap me-1"></i>${sections.length ? `${sections.length} 个板块` : '不限板块'}</span>
                        <span><i class="bi bi-box-arrow-in-down me-1"></i>每词最多 ${Number(task.max_downloads_per_keyword || 3)}</span>
                        ${renameCount ? `<span><i class="bi bi-sliders me-1"></i>重命名 ${renameCount} 条</span>` : ''}
                    </div>
                    <div class="avdb-task-tags">
                        <span class="avdb-task-tag ${enabled ? '' : 'is-off'}">${enabled ? '任务已启用' : '任务已停用'}</span>
                        ${task.scan_mode === 'since_date' ? `<span class="avdb-task-tag">起始 ${escapeHtml(task.start_date || '未设置')}</span>` : ''}
                    </div>
                </div>
                <div class="avdb-task-actions">
                    <div class="form-check form-switch mb-0 avdb-task-switch" title="${enabled ? '停用任务' : '启用任务'}">
                        <input class="form-check-input avdb-toggle-task" type="checkbox" aria-label="切换任务启用状态" ${enabled ? 'checked' : ''}>
                    </div>
                    <button type="button" class="btn btn-sm btn-outline-primary avdb-edit-task" title="编辑任务"><i class="bi bi-pencil-square"></i></button>
                    <button type="button" class="btn btn-sm btn-outline-secondary avdb-clone-task" title="复制任务"><i class="bi bi-copy"></i></button>
                    <button type="button" class="btn btn-sm btn-outline-danger avdb-remove-task" title="删除任务"><i class="bi bi-trash"></i></button>
                </div>
            </div>
        </div>`;
    };

    const getFilteredTasks = () => {
        const keyword = (taskSearchInput?.value || '').trim().toLocaleLowerCase();
        return currentTasks.filter(task => {
            const enabled = task.enabled !== false;
            if (activeTaskFilter === 'enabled' && !enabled) return false;
            if (activeTaskFilter === 'disabled' && enabled) return false;
            if (!keyword) return true;
            const haystack = [
                task.name,
                task.save_path,
                task.downloader,
                task.whitelist_keywords,
                task.blacklist_keywords,
                task.section_whitelist,
            ].join(' ').toLocaleLowerCase();
            return haystack.includes(keyword);
        });
    };

    const renderTasks = () => {
        if (!taskList || !tasksInput) return;
        const filtered = getFilteredTasks();
        if (!currentTasks.length) {
            taskList.innerHTML = '<div class="list-group-item text-center text-muted py-4">目前没有配置任何 AVdb 下载任务</div>';
        } else if (!filtered.length) {
            taskList.innerHTML = '<div class="list-group-item text-center text-muted py-4">没有匹配当前筛选条件的任务</div>';
        } else {
            taskList.innerHTML = filtered.map(taskHtml).join('');
        }
        tasksInput.value = JSON.stringify(currentTasks);
        updateSummaryStatsFromTasks();
    };

    const updateEditorSectionStatus = () => {
        if (!editorSectionStatus || !editorSections) return;
        const count = editorSections.querySelectorAll('.avdb-section-check:checked').length;
        if (sectionsLoading) {
            editorSectionStatus.textContent = '正在读取板块列表...';
        } else if (sectionsError) {
            editorSectionStatus.textContent = `板块列表加载失败：${sectionsError}（仍保留已选板块，可点“刷新”重试）`;
        } else {
            editorSectionStatus.textContent = count ? `已选择 ${count} 个板块。` : '不勾选表示允许全部板块。';
        }
    };

    const renderEditorSections = selected => {
        if (!editorSections) return;
        const selectedNames = splitTokens(selected);
        const selectedSet = new Set(selectedNames.map(value => value.toLocaleLowerCase()));
        const optionMap = new Map();
        sectionOptions.forEach(item => {
            if (item?.name) optionMap.set(String(item.name).toLocaleLowerCase(), item);
        });
        selectedNames.forEach(name => {
            const key = name.toLocaleLowerCase();
            if (!optionMap.has(key)) optionMap.set(key, { name, count: 0, sites: [] });
        });
        const mergedOptions = Array.from(optionMap.values());
        if (!mergedOptions.length) {
            if (sectionsLoading) {
                editorSections.innerHTML = '<div class="text-muted small py-2">正在读取板块...</div>';
            } else if (sectionsError) {
                editorSections.innerHTML = '<div class="text-danger small py-2">板块加载失败，请确认 API 配置后点击“刷新”。</div>';
            } else {
                editorSections.innerHTML = '<div class="text-muted small py-2">暂无可选板块，默认允许全部板块。</div>';
            }
        } else {
            editorSections.innerHTML = mergedOptions.map(section => `
                <label class="avdb-section-option">
                    <input class="form-check-input avdb-section-check" type="checkbox" value="${escapeHtml(section.name)}" ${selectedSet.has(String(section.name).toLocaleLowerCase()) ? 'checked' : ''}>
                    <span>
                        <strong>${escapeHtml(section.name)}</strong>
                        <span class="avdb-section-meta d-block">${Number(section.count || 0).toLocaleString()} 条</span>
                    </span>
                </label>`).join('');
        }
        updateEditorSectionStatus();
    };

    const loadSections = () => {
        if (sectionsLoading) return Promise.resolve();
        sectionsLoading = true;
        sectionsError = '';
        if (editorRefreshSectionsBtn) editorRefreshSectionsBtn.disabled = true;
        const selectedBefore = Array.from(editorSections?.querySelectorAll('.avdb-section-check:checked') || [])
            .map(item => item.value)
            .join('\n');
        if (editorModalElement?.classList.contains('show')) updateEditorSectionStatus();
        return fetch(sectionsUrl, { headers: { Accept: 'application/json' } })
            .then(async response => {
                const data = await response.json().catch(() => ({}));
                if (!response.ok || !data.ok) {
                    throw new Error(data.error || `HTTP ${response.status}`);
                }
                sectionOptions = Array.isArray(data.sections) ? data.sections : [];
                sectionsLoaded = true;
                sectionsError = '';
            })
            .catch(err => {
                sectionsError = err?.message || '请求失败';
            })
            .finally(() => {
                sectionsLoading = false;
                if (editorRefreshSectionsBtn) editorRefreshSectionsBtn.disabled = false;
                if (editorModalElement?.classList.contains('show')) {
                    const selected = Array.from(editorSections?.querySelectorAll('.avdb-section-check:checked') || [])
                        .map(item => item.value)
                        .join('\n') || selectedBefore;
                    renderEditorSections(selected);
                }
            });
    };

    const updateEditorMode = () => {
        const modeEl = document.getElementById('avdbEditorMode');
        const dateWrap = document.getElementById('avdbEditorDateWrap');
        if (modeEl && dateWrap) {
            dateWrap.classList.toggle('d-none', modeEl.value !== 'since_date');
        }
    };

    const updateAdvancedBadge = () => {
        if (!editorAdvancedBadge) return;
        const blacklistCount = splitTokens(document.getElementById('avdbEditorBlacklist')?.value).length;
        const renameLines = (document.getElementById('avdbEditorRenameRules')?.value || '')
            .split(/\r?\n/)
            .map(line => line.trim())
            .filter(Boolean).length;
        const t2sEnabled = document.getElementById('avdbEditorTraditionalToSimplified')?.checked !== false;
        const parts = [];
        if (blacklistCount) parts.push(`黑名单 ${blacklistCount}`);
        if (renameLines) parts.push(`重命名 ${renameLines}`);
        if (!t2sEnabled) parts.push('不转简体');
        if (parts.length) {
            editorAdvancedBadge.textContent = parts.join(' · ');
            editorAdvancedBadge.className = 'badge bg-primary-subtle text-primary-emphasis';
        } else {
            editorAdvancedBadge.textContent = '默认';
            editorAdvancedBadge.className = 'badge bg-secondary-subtle text-secondary-emphasis';
        }
    };

    const openTaskEditor = task => {
        const editing = Boolean(task);
        setEditorError('');
        const labelEl = document.getElementById('avdbTaskEditorModalLabel');
        if (labelEl) {
            labelEl.innerHTML = `<i class="bi bi-${editing ? 'pencil-square' : 'plus-circle'} me-2"></i>${editing ? '编辑' : '新增'}下载任务`;
        }
        document.getElementById('avdbEditorTaskId').value = task?.id || '';
        document.getElementById('avdbEditorName').value = task?.name || `任务 ${currentTasks.length + 1}`;
        document.getElementById('avdbEditorDownloader').value = task?.downloader || '115';
        document.getElementById('avdbEditorEnabled').checked = task?.enabled !== false;
        document.getElementById('avdbEditorPath').value = task?.save_path || '';
        document.getElementById('avdbEditorRenameRules').value = normalizeRenameRuleLines(task?.rename_rules);
        document.getElementById('avdbEditorTraditionalToSimplified').checked = task?.traditional_to_simplified !== false;
        document.getElementById('avdbEditorMode').value = task?.scan_mode || 'incremental';
        document.getElementById('avdbEditorDate').value = task?.start_date || '';
        document.getElementById('avdbEditorLimit').value = Number(task?.max_downloads_per_keyword || 3);
        document.getElementById('avdbEditorKeywords').value = task?.whitelist_keywords || '';
        document.getElementById('avdbEditorBlacklist').value = task?.blacklist_keywords || '';
        updateAdvancedBadge();
        if (editorAdvancedDetails) editorAdvancedDetails.open = false;
        renderEditorSections(task?.section_whitelist || '');
        updateEditorMode();
        if (!sectionsLoaded && !sectionsLoading) loadSections();
        editorModal?.show();
    };

    const validateRenameRulesText = rawText => {
        const lines = String(rawText || '').split(/\r?\n/);
        for (let index = 0; index < lines.length; index += 1) {
            const line = lines[index].trim();
            if (!line) continue;
            const sepIndex = line.indexOf('=>');
            if (sepIndex < 0) {
                return `重命名规则第 ${index + 1} 行缺少 “=>” 分隔符。`;
            }
            const pattern = line.slice(0, sepIndex).trim();
            if (!pattern) {
                return `重命名规则第 ${index + 1} 行正则不能为空。`;
            }
        }
        return '';
    };

    renderTasks();

    taskSearchInput?.addEventListener('input', renderTasks);
    document.querySelectorAll('.avdb-task-filter').forEach(btn => {
        btn.addEventListener('click', () => {
            activeTaskFilter = btn.dataset.filter || 'all';
            document.querySelectorAll('.avdb-task-filter').forEach(item => {
                item.classList.toggle('active', item === btn);
            });
            renderTasks();
        });
    });

    taskList?.addEventListener('change', event => {
        const toggle = event.target.closest('.avdb-toggle-task');
        if (!toggle) return;
        const card = toggle.closest('.avdb-task');
        const task = currentTasks.find(item => item.id === card?.dataset.taskId);
        if (!task) return;
        task.enabled = toggle.checked;
        renderTasks();
        if (!submitConfigOrPromptBaseUrl()) return;
    });

    taskList?.addEventListener('click', event => {
        const card = event.target.closest('.avdb-task');
        if (!card) return;
        const task = currentTasks.find(item => item.id === card.dataset.taskId);
        if (!task) return;
        if (event.target.closest('.avdb-edit-task')) {
            openTaskEditor(task);
            return;
        }
        if (event.target.closest('.avdb-clone-task')) {
            const cloned = {
                ...task,
                id: createId(),
                name: `${task.name || '未命名任务'}（副本）`.slice(0, 80),
                enabled: false,
            };
            currentTasks.push(cloned);
            renderTasks();
            openTaskEditor(cloned);
            return;
        }
        if (event.target.closest('.avdb-remove-task') && window.confirm(`确认删除任务“${task.name || '未命名任务'}”吗？`)) {
            currentTasks = currentTasks.filter(item => item.id !== card.dataset.taskId);
            renderTasks();
            submitConfigOrPromptBaseUrl();
        }
    });

    document.getElementById('avdbAddTask')?.addEventListener('click', () => openTaskEditor(null));
    document.getElementById('avdbEditorMode')?.addEventListener('change', updateEditorMode);
    document.getElementById('avdbEditorBlacklist')?.addEventListener('input', updateAdvancedBadge);
    document.getElementById('avdbEditorRenameRules')?.addEventListener('input', updateAdvancedBadge);
    document.getElementById('avdbEditorTraditionalToSimplified')?.addEventListener('change', updateAdvancedBadge);
    editorRefreshSectionsBtn?.addEventListener('click', () => loadSections());
    document.getElementById('avdbEditorSelectSections')?.addEventListener('click', () => {
        editorSections?.querySelectorAll('.avdb-section-check').forEach(item => { item.checked = true; });
        updateEditorSectionStatus();
    });
    document.getElementById('avdbEditorClearSections')?.addEventListener('click', () => {
        editorSections?.querySelectorAll('.avdb-section-check').forEach(item => { item.checked = false; });
        updateEditorSectionStatus();
    });
    editorSections?.addEventListener('change', updateEditorSectionStatus);

    document.getElementById('avdbSaveTask')?.addEventListener('click', () => {
        const enabled = document.getElementById('avdbEditorEnabled').checked;
        const name = document.getElementById('avdbEditorName').value.trim();
        const downloader = document.getElementById('avdbEditorDownloader').value.trim();
        const savePath = document.getElementById('avdbEditorPath').value.trim();
        const scanMode = document.getElementById('avdbEditorMode').value;
        const startDate = document.getElementById('avdbEditorDate').value;
        const renameRulesText = document.getElementById('avdbEditorRenameRules').value;

        if (!name) {
            setEditorError('请填写任务名称。');
            document.getElementById('avdbEditorName').focus();
            return;
        }
        if (enabled && (!downloader || !savePath)) {
            setEditorError('启用的任务必须填写下载器和保存路径。');
            (downloader ? document.getElementById('avdbEditorPath') : document.getElementById('avdbEditorDownloader')).focus();
            return;
        }
        if (enabled && scanMode === 'since_date' && !startDate) {
            setEditorError('日期增量任务必须填写起始日期。');
            document.getElementById('avdbEditorDate').focus();
            return;
        }
        const renameError = validateRenameRulesText(renameRulesText);
        if (renameError) {
            if (editorAdvancedDetails) editorAdvancedDetails.open = true;
            setEditorError(renameError);
            document.getElementById('avdbEditorRenameRules').focus();
            return;
        }

        setEditorError('');
        const taskId = document.getElementById('avdbEditorTaskId').value || createId();
        const task = {
            id: taskId,
            name,
            enabled,
            downloader: downloader || '115',
            save_path: savePath,
            rename_rules: renameRulesText.split(/\r?\n/).map(line => line.trim()).filter(Boolean),
            traditional_to_simplified: document.getElementById('avdbEditorTraditionalToSimplified').checked,
            whitelist_keywords: document.getElementById('avdbEditorKeywords').value,
            blacklist_keywords: document.getElementById('avdbEditorBlacklist').value,
            section_whitelist: Array.from(editorSections?.querySelectorAll('.avdb-section-check:checked') || [])
                .map(item => item.value)
                .join('\n'),
            scan_mode: scanMode,
            start_date: startDate,
            max_downloads_per_keyword: document.getElementById('avdbEditorLimit').value,
        };
        const existingIndex = currentTasks.findIndex(item => item.id === taskId);
        if (existingIndex >= 0) currentTasks[existingIndex] = task;
        else currentTasks.push(task);
        renderTasks();
        editorModal?.hide();
        submitConfigOrPromptBaseUrl();
    });

    configForm?.addEventListener('submit', () => {
        if (tasksInput) tasksInput.value = JSON.stringify(currentTasks);
    });

    document.addEventListener('submit', event => {
        const form = event.target.closest('form[data-confirm-text]');
        if (!form) return;
        const text = form.dataset.confirmText || '';
        if (text && !window.confirm(text)) {
            event.preventDefault();
        }
    });

    testForm?.addEventListener('submit', event => {
        event.preventDefault();
        if (testBtn) testBtn.disabled = true;
        const payload = {
            base_url: (baseUrlInput?.value || '').trim(),
            api_key: (apiKeyInput?.value || '').trim(),
            clear_api_key: Boolean(clearApiKeyInput?.checked),
            timeout_seconds: timeoutInput?.value || '',
        };
        fetch(testUrl, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
            body: JSON.stringify(payload),
        })
            .then(async response => {
                const data = await response.json().catch(() => ({}));
                if (!response.ok || !data.ok) {
                    throw new Error(data.error || data.message || `HTTP ${response.status}`);
                }
                if (Array.isArray(data.sections)) {
                    sectionOptions = data.sections;
                    sectionsLoaded = true;
                    sectionsError = '';
                }
                showFeedback(data.message || 'AVdb API 连接和鉴权测试成功。', 'success');
            })
            .catch(err => {
                showFeedback(err?.message || 'AVdb API 测试失败。', 'danger');
            })
            .finally(() => {
                if (testBtn) testBtn.disabled = false;
            });
    });

    document.addEventListener('submit', event => {
        const form = event.target.closest('.avdb-manual-download-form');
        if (!form) return;
        event.preventDefault();
        const submitBtn = form.querySelector('button[type="submit"]');
        const tid = form.querySelector('input[name="tid"]')?.value || '';
        const taskId = form.querySelector('select[name="task_id"]')?.value || '';
        if (submitBtn) submitBtn.disabled = true;
        fetch(downloadUrl, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
            body: JSON.stringify({ tid, task_id: taskId }),
        })
            .then(async response => {
                const data = await response.json().catch(() => ({}));
                if (!response.ok || !data.ok) {
                    throw new Error(data.message || data.error || `HTTP ${response.status}`);
                }
                if (submitBtn) {
                    submitBtn.classList.remove('btn-primary');
                    submitBtn.classList.add('btn-outline-success');
                    submitBtn.textContent = '已提交';
                }
                showFeedback(data.message || `已提交 tid=${tid}。`, 'success');
            })
            .catch(err => {
                if (submitBtn) submitBtn.disabled = false;
                showFeedback(err?.message || '手动提交下载失败。', 'danger');
            });
    });

    let statusPollTimer = null;
    let statusPollInFlight = false;
    const scheduleNextPoll = isRunning => {
        if (statusPollTimer) window.clearTimeout(statusPollTimer);
        statusPollTimer = null;
        if (document.hidden) return;
        statusPollTimer = window.setTimeout(poll, isRunning ? 3000 : 12000);
    };

    const applyStatus = data => {
        const isRunning = Boolean(data.running);
        const enabledChip = document.getElementById('avdbEnabledChip');
        const runningChip = document.getElementById('avdbRunningChip');
        const runningEl = document.getElementById('avdbRunning');
        const nextRunEl = document.getElementById('avdbNextRun');
        const messageEl = document.getElementById('avdbLastMessage');
        if (enabledChip && typeof data.enabled === 'boolean') {
            enabledChip.classList.toggle('on', data.enabled);
            enabledChip.textContent = `自动任务：${data.enabled ? '已启用' : '未启用'}`;
        }
        if (runningChip) runningChip.classList.toggle('is-running', isRunning);
        if (runningEl) runningEl.textContent = isRunning ? '执行中' : '空闲';
        if (runNowBtn) runNowBtn.disabled = isRunning;
        if (nextRunEl) nextRunEl.textContent = data.next_run_at || '-';
        if (messageEl) messageEl.textContent = data.last_message || '尚未执行';

        const submittedCountEl = document.getElementById('avdbSubmittedCount');
        const baselineCountEl = document.getElementById('avdbBaselineCount');
        if (submittedCountEl && typeof data.submitted_count === 'number') {
            submittedCountEl.textContent = String(data.submitted_count);
        }
        if (baselineCountEl && typeof data.baseline_count === 'number') {
            baselineCountEl.textContent = String(data.baseline_count);
        }

        const summary = data.last_summary || {};
        const setText = (id, value) => {
            const el = document.getElementById(id);
            if (el && value !== undefined && value !== null) el.textContent = String(value);
        };
        setText('avdbSubmitted', summary.submitted ?? 0);
        setText('avdbChecked', summary.checked ?? 0);
        setText('avdbMatched', summary.matched ?? 0);
        setText('avdbFailed', summary.failed ?? 0);

        if (lastRunningState && !isRunning) {
            const level = data.last_status === 'error' ? 'danger' : (data.last_status === 'warning' ? 'warning' : 'success');
            showFeedback(
                `本轮执行已结束：${data.last_message || '已完成'}`,
                level,
                { href: window.location.pathname, label: '刷新记录' },
            );
        }
        lastRunningState = isRunning;
        scheduleNextPoll(isRunning);
    };

    const poll = () => {
        if (document.hidden || statusPollInFlight) return;
        statusPollInFlight = true;
        fetch(statusUrl, { headers: { Accept: 'application/json' } })
            .then(response => (response.ok ? response.json() : null))
            .then(data => {
                if (data) applyStatus(data);
                else scheduleNextPoll(lastRunningState);
            })
            .catch(() => {
                scheduleNextPoll(lastRunningState);
            })
            .finally(() => {
                statusPollInFlight = false;
            });
    };

    const handleVisibilityChange = () => {
        if (document.hidden) {
            if (statusPollTimer) window.clearTimeout(statusPollTimer);
            statusPollTimer = null;
            return;
        }
        poll();
    };

    document.addEventListener('visibilitychange', handleVisibilityChange);
    window.addEventListener('beforeunload', () => {
        if (statusPollTimer) window.clearTimeout(statusPollTimer);
    });

    loadSections();
    poll();
})();
