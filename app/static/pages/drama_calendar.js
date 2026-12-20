                        (function () {
                            var state = { category: '', source: '', status: '', q: '' };
                            var list = document.getElementById('lib_merged_list');
                            if (!list) return;
                            var form = document.getElementById('drama_merged_form');
                            var items = Array.prototype.slice.call(list.querySelectorAll('.lib-merged-item'));
                            var countLabel = document.getElementById('lib_count_label');
                            var emptyHint = document.getElementById('lib_empty_hint');
                            var totalHint = parseInt(list.getAttribute('data-total') || '0', 10) || items.length;
                            var mergedListLoaded = items.length > 0 || !list.getAttribute('data-items-url');
                            var mergedListLoading = false;
                            var catLabels = { movie: '电影', tv: '电视剧', animation: '动漫', variety: '综艺' };

                            function applyFilter() {
                                if (!mergedListLoaded) {
                                    if (countLabel) countLabel.textContent = '共 ' + totalHint + ' 条（展开后加载）';
                                    if (emptyHint) emptyHint.classList.add('d-none');
                                    return;
                                }
                                var shown = 0;
                                items.forEach(function (el) {
                                    var ok = true;
                                    if (state.category && el.getAttribute('data-category') !== state.category) ok = false;
                                    if (ok && state.status && el.getAttribute('data-status') !== state.status) ok = false;
                                    if (ok && state.source) {
                                        var srcs = (el.getAttribute('data-sources') || '').split(/\s+/);
                                        if (srcs.indexOf(state.source) === -1) ok = false;
                                    }
                                    if (ok && state.q) {
                                        if ((el.getAttribute('data-title') || '').indexOf(state.q) === -1) ok = false;
                                    }
                                    el.style.display = ok ? '' : 'none';
                                    if (ok) shown++;
                                });
                                if (countLabel) countLabel.textContent = '显示 ' + shown + ' / ' + items.length + ' 条';
                                if (emptyHint) emptyHint.classList.toggle('d-none', shown !== 0);
                            }

                            function buildMergedRow(item) {
                                var title = String((item && item.title) || '');
                                var category = String((item && item.category) || '');
                                var status = String((item && item.status) || '');
                                var sources = Array.isArray(item && item.sources) ? item.sources : [];
                                var sourceLabels = Array.isArray(item && item.source_labels) ? item.source_labels : [];

                                var row = document.createElement('div');
                                row.className = 'env-edit-item lib-merged-item';
                                row.setAttribute('data-category', category);
                                row.setAttribute('data-sources', sources.join(' '));
                                row.setAttribute('data-status', status);
                                row.setAttribute('data-title', title.toLowerCase());

                                var cb = document.createElement('input');
                                cb.className = 'form-check-input';
                                cb.type = 'checkbox';
                                cb.name = 'remove[]';
                                cb.value = title;
                                row.appendChild(cb);

                                var orig = document.createElement('input');
                                orig.type = 'hidden';
                                orig.name = 'orig[]';
                                orig.value = title;
                                row.appendChild(orig);

                                var input = document.createElement('input');
                                input.type = 'text';
                                input.className = 'form-control form-control-sm';
                                input.name = 'title[]';
                                input.value = title;
                                row.appendChild(input);

                                var meta = document.createElement('span');
                                meta.className = 'env-edit-item-meta text-muted small ms-1 text-nowrap';
                                if (category) {
                                    var catBadge = document.createElement('span');
                                    catBadge.className = 'badge bg-secondary lib-badge-cat';
                                    catBadge.textContent = catLabels[category] || category;
                                    meta.appendChild(catBadge);
                                    meta.appendChild(document.createTextNode(' '));
                                }
                                sourceLabels.forEach(function (lbl) {
                                    var srcBadge = document.createElement('span');
                                    srcBadge.className = 'badge bg-primary lib-badge-src';
                                    srcBadge.textContent = String(lbl || '');
                                    meta.appendChild(srcBadge);
                                    meta.appendChild(document.createTextNode(' '));
                                });
                                var suffix = item && item.tmdbid ? ('TMDB:' + item.tmdbid) : 'TMDB 待确认';
                                if (item && item.year) suffix += ' · ' + item.year;
                                if (status === 'finished') suffix += ' · 已完结';
                                meta.appendChild(document.createTextNode(suffix));
                                row.appendChild(meta);
                                return row;
                            }

                            function ensureMergedListLoaded() {
                                if (mergedListLoaded || mergedListLoading) return;
                                var url = list.getAttribute('data-items-url');
                                if (!url) {
                                    mergedListLoaded = true;
                                    applyFilter();
                                    return;
                                }
                                mergedListLoading = true;
                                var loadingHint = document.getElementById('lib_loading_hint');
                                if (loadingHint) loadingHint.textContent = '正在加载大名单条目…';
                                fetch(url, {
                                    credentials: 'same-origin',
                                    headers: { 'Accept': 'application/json' }
                                })
                                    .then(function (resp) {
                                        if (!resp.ok) throw new Error('HTTP ' + resp.status);
                                        return resp.json();
                                    })
                                    .then(function (data) {
                                        var rawItems = Array.isArray(data && data.items) ? data.items : [];
                                        var frag = document.createDocumentFragment();
                                        items = rawItems.map(function (it) {
                                            var row = buildMergedRow(it);
                                            frag.appendChild(row);
                                            return row;
                                        });
                                        list.replaceChildren(frag);
                                        mergedListLoaded = true;
                                        applyFilter();
                                    })
                                    .catch(function () {
                                        var hint = document.createElement('div');
                                        hint.className = 'env-edit-empty text-danger';
                                        hint.id = 'lib_loading_hint';
                                        hint.textContent = '大名单加载失败，请重新打开重试。';
                                        list.replaceChildren(hint);
                                    })
                                    .finally(function () {
                                        mergedListLoading = false;
                                    });
                            }

                            window.__ensureDramaMergedListLoaded = ensureMergedListLoaded;

                            var editPanel = document.getElementById('env_edit_panel');
                            if (editPanel) {
                                editPanel.addEventListener('show.bs.collapse', ensureMergedListLoaded);
                                if (editPanel.classList.contains('show')) {
                                    ensureMergedListLoaded();
                                }
                            }

                            if (form) {
                                form.addEventListener('submit', function (event) {
                                    if (!mergedListLoaded) {
                                        event.preventDefault();
                                        ensureMergedListLoaded();
                                        window.alert('大名单条目仍在加载中，请稍后再保存。');
                                    }
                                });
                            }

                            document.querySelectorAll('.lib-filter-chips').forEach(function (group) {
                                var key = group.getAttribute('data-filter-group');
                                group.querySelectorAll('.lib-chip').forEach(function (chip) {
                                    chip.addEventListener('click', function () {
                                        group.querySelectorAll('.lib-chip').forEach(function (c) { c.classList.remove('active'); });
                                        chip.classList.add('active');
                                        state[key] = chip.getAttribute('data-value') || '';
                                        ensureMergedListLoaded();
                                        applyFilter();
                                    });
                                });
                            });

                            var searchInput = document.getElementById('lib_search_input');
                            if (searchInput) {
                                searchInput.addEventListener('input', function () {
                                    state.q = (searchInput.value || '').trim().toLowerCase();
                                    ensureMergedListLoaded();
                                    applyFilter();
                                });
                            }
                            applyFilter();
                        })();

    (function () {
        const dramaSectionModalEl = document.getElementById('dramaSectionModal');
        const dramaSectionModalBody = document.getElementById('dramaSectionModalBody');
        const dramaSectionModalLabel = document.getElementById('dramaSectionModalLabel');
        const dramaSectionModalInstance = dramaSectionModalEl ? new bootstrap.Modal(dramaSectionModalEl) : null;
        const dramaModalTargets = new Set([
            '#section-whitelist',
            '#section-config-main',
            '#section-write-settings',
            '#section-moviepilot',
            '#section-finish-settings',
            '#section-schedule'
        ]);
        const dramaModalContainers = {
            '#section-whitelist': '#section-whitelist',
            '#section-config-main': '#section-config-main',
            '#section-write-settings': '#section-config-main',
            '#section-moviepilot': '#section-config-main',
            '#section-finish-settings': '#section-config-main',
            '#section-schedule': '#section-config-main'
        };
        const dramaSectionModalTitles = {
            '#section-whitelist': '大名单编辑',
            '#section-config-main': '来源配置',
            '#section-write-settings': '写入设置',
            '#section-moviepilot': 'MoviePilot 联动',
            '#section-finish-settings': 'TMDB 判定',
            '#section-schedule': '自动调度'
        };
        let currentDramaSectionState = null;
        let currentDramaScopedBlocks = [];

        function clearDramaScopedBlocks() {
            currentDramaScopedBlocks.forEach((block) => block.classList.remove('d-none'));
            currentDramaScopedBlocks = [];
        }

        function restoreDramaSectionModal() {
            if (!currentDramaSectionState) {
                return;
            }
            const { element, parent, nextSibling, hadHiddenClass } = currentDramaSectionState;
            if (nextSibling && nextSibling.parentNode === parent) {
                parent.insertBefore(element, nextSibling);
            } else {
                parent.appendChild(element);
            }
            clearDramaScopedBlocks();
            if (hadHiddenClass) {
                element.classList.add('d-none');
            }
            element.classList.remove('drama-modal-focused');
            currentDramaSectionState = null;
        }

        function applyDramaScopedBlocks(targetSelector, container) {
            clearDramaScopedBlocks();
            if (!container || container.id !== 'section-config-main') {
                return;
            }

            const visibleMap = {
                '#section-config-main': new Set(['source-select', 'source-params', 'actions', 'secondary']),
                '#section-write-settings': new Set(['write', 'actions', 'secondary']),
                '#section-moviepilot': new Set(['moviepilot', 'actions']),
                '#section-finish-settings': new Set(['finish', 'actions']),
                '#section-schedule': new Set(['schedule', 'actions'])
            };
            const visible = visibleMap[targetSelector];
            if (!visible) {
                return;
            }

            container.querySelectorAll('[data-drama-modal-block]').forEach((block) => {
                if (!visible.has(block.dataset.dramaModalBlock)) {
                    block.classList.add('d-none');
                    currentDramaScopedBlocks.push(block);
                }
            });

            const visibleActionsMap = {
                '#section-write-settings': new Set(['save', 'preview', 'apply', 'clear']),
                '#section-moviepilot': new Set(['save']),
                '#section-finish-settings': new Set(['save']),
                '#section-schedule': new Set(['save'])
            };
            const visibleActions = visibleActionsMap[targetSelector];
            if (visibleActions) {
                container.querySelectorAll('[data-drama-action]').forEach((actionEl) => {
                    if (!visibleActions.has(actionEl.dataset.dramaAction)) {
                        actionEl.classList.add('d-none');
                        currentDramaScopedBlocks.push(actionEl);
                    }
                });
            }

            if (targetSelector !== '#section-write-settings') {
                container.querySelectorAll('[data-drama-secondary]').forEach((secondaryEl) => {
                    secondaryEl.classList.add('d-none');
                    currentDramaScopedBlocks.push(secondaryEl);
                });
            }
        }

        function openDramaSectionModal(targetSelector) {
            const containerSelector = dramaModalContainers[targetSelector] || targetSelector;
            const target = document.querySelector(targetSelector);
            const container = document.querySelector(containerSelector);
            if (!target || !container || !dramaSectionModalBody || !dramaSectionModalInstance) {
                return;
            }

            restoreDramaSectionModal();
            currentDramaSectionState = {
                element: container,
                parent: container.parentNode,
                nextSibling: container.nextSibling,
                hadHiddenClass: container.classList.contains('d-none')
            };
            container.classList.remove('d-none');
            container.classList.toggle('drama-modal-focused', targetSelector !== '#section-config-main');
            applyDramaScopedBlocks(targetSelector, container);
            dramaSectionModalLabel.textContent = dramaSectionModalTitles[targetSelector] || '配置';
            dramaSectionModalBody.appendChild(container);
            dramaSectionModalInstance.show();
            if (targetSelector === '#section-whitelist' && typeof window.__ensureDramaMergedListLoaded === 'function') {
                window.__ensureDramaMergedListLoaded();
            }

            const scrollToTarget = () => {
                if (targetSelector !== containerSelector) {
                    const targetTop = target.getBoundingClientRect().top;
                    const bodyTop = dramaSectionModalBody.getBoundingClientRect().top;
                    const nextTop = dramaSectionModalBody.scrollTop + (targetTop - bodyTop) - 12;
                    dramaSectionModalBody.scrollTo({ top: Math.max(0, nextTop), behavior: 'auto' });
                } else {
                    dramaSectionModalBody.scrollTo({ top: 0, behavior: 'auto' });
                }
            };

            if (dramaSectionModalEl && !dramaSectionModalEl.classList.contains('show')) {
                dramaSectionModalEl.addEventListener('shown.bs.modal', scrollToTarget, { once: true });
            } else {
                window.requestAnimationFrame(() => {
                    window.requestAnimationFrame(scrollToTarget);
                });
            }
        }

        if (dramaSectionModalEl) {
            dramaSectionModalEl.addEventListener('hidden.bs.modal', restoreDramaSectionModal);
        }

        window.__dramaModalTargets = dramaModalTargets;
        window.__openDramaSectionModal = openDramaSectionModal;

        const allInput = document.getElementById('drama_source_all');
        const sourceInputs = Array.from(document.querySelectorAll('input[name="drama_source"]')).filter((el) => el !== allInput);
        const sourceTabsNav = document.getElementById('drama_source_tabs');
        const sourceTabItems = Array.from(document.querySelectorAll('[data-source-tab-scope]'));
        const sourceTabButtons = sourceTabItems
            .map((item) => item.querySelector('.nav-link'))
            .filter(Boolean);
        const sourceTabPanes = Array.from(document.querySelectorAll('.tab-pane[data-source-scope]'));
        const sourceFilterBlocks = Array.from(document.querySelectorAll('[data-source-filter-scope]'));

        // 「全部来源」选项已移除，allInput 可能为 null；只依赖具体来源 checkbox
        if (!sourceInputs.length) {
            return;
        }

        function scopeMatches(scopeText, activeSources) {
            const scopes = String(scopeText || '')
                .split(',')
                .map((item) => item.trim())
                .filter(Boolean);
            return scopes.some((scope) => activeSources.has(scope));
        }

        function activateSourceTab(button) {
            if (!button || button.hidden) {
                return;
            }

            sourceTabButtons.forEach((tabButton) => {
                const isActive = tabButton === button;
                tabButton.classList.toggle('active', isActive);
                tabButton.setAttribute('aria-selected', isActive ? 'true' : 'false');
            });

            sourceTabPanes.forEach((pane) => {
                const isActive = pane.id === button.dataset.sourcePane;
                pane.classList.toggle('show', isActive);
                pane.classList.toggle('active', isActive);
            });
        }

        function syncSourceTabs(activeSources, preferredSource) {
            const visibleButtons = [];

            sourceTabItems.forEach((item) => {
                const visible = scopeMatches(item.dataset.sourceTabScope, activeSources);
                item.hidden = !visible;
                const button = item.querySelector('.nav-link');
                if (visible && button) {
                    visibleButtons.push(button);
                }
            });

            sourceTabPanes.forEach((pane) => {
                const visible = scopeMatches(pane.dataset.sourceScope, activeSources);
                pane.hidden = !visible;
            });

            if (sourceTabsNav) {
                sourceTabsNav.hidden = visibleButtons.length <= 1;
            }

            let targetButton = null;
            if (preferredSource) {
                targetButton = visibleButtons.find((button) => button.id === `drama_source_tab_${preferredSource}`);
            }
            if (!targetButton) {
                targetButton = visibleButtons.find((button) => button.classList.contains('active')) || visibleButtons[0] || null;
            }
            activateSourceTab(targetButton);

            sourceFilterBlocks.forEach((block) => {
                block.hidden = !scopeMatches(block.dataset.sourceFilterScope, activeSources);
            });
        }

        function syncSourceState(changedInput) {
            if (allInput && changedInput === allInput && allInput.checked) {
                sourceInputs.forEach((input) => {
                    input.checked = false;
                });
            }

            if (allInput && changedInput !== allInput && changedInput && changedInput.checked) {
                allInput.checked = false;
            }

            const allChecked = Boolean(allInput && allInput.checked);
            const activeSources = new Set(
                allChecked
                    ? sourceInputs.map((input) => input.value)
                    : sourceInputs.filter((input) => input.checked).map((input) => input.value)
            );
            const preferredSource = (changedInput && changedInput !== allInput && changedInput.checked) ? changedInput.value : null;
            syncSourceTabs(activeSources, preferredSource);
        }

        sourceTabButtons.forEach((button) => {
            button.addEventListener('click', () => activateSourceTab(button));
        });

        [allInput, ...sourceInputs].filter(Boolean).forEach((input) => {
            input.addEventListener('change', () => syncSourceState(input));
        });

        syncSourceState();

        const mainDramaForm = document.getElementById('drama_main_form');
        const dramaActionHidden = document.getElementById('drama_action_hidden');
        function lockPendingButton(button, pendingLabel) {
            if (!button || button.dataset.pendingLocked === '1') {
                return;
            }
            button.dataset.pendingLocked = '1';
            button.disabled = true;
            if (pendingLabel) {
                button.textContent = pendingLabel;
            }
        }

        if (mainDramaForm && dramaActionHidden) {
            mainDramaForm.querySelectorAll('button[data-drama-action][name="action"]').forEach((btn) => {
                btn.addEventListener('click', () => {
                    dramaActionHidden.value = btn.value || '';
                });
            });

            mainDramaForm.addEventListener('submit', (event) => {
                const submitter = event.submitter || null;
                const actionValue = String(
                    (submitter && submitter.value) || dramaActionHidden.value || ''
                ).trim();
                if (actionValue === 'update_drama_calendar_settings' || actionValue === 'run_drama_calendar') {
                    const checkedSources = sourceInputs.filter((input) => input.checked);
                    if (!checkedSources.length) {
                        event.preventDefault();
                        window.alert('请至少选择一个数据源。');
                        return;
                    }
                }
                if (actionValue === 'update_drama_calendar_settings') {
                    lockPendingButton(submitter, '保存中...');
                } else if (actionValue === 'run_drama_calendar') {
                    lockPendingButton(submitter, '提交中...');
                }
            });
        }

        const statusCard = document.getElementById('dramaStatusCard');
        if (statusCard && statusCard.dataset.statusUrl) {
            const pillEl = statusCard.querySelector('[data-drama-status-pill]');
            const nextEl = statusCard.querySelector('[data-drama-status-next]');
            const modeEl = statusCard.querySelector('[data-drama-status-mode]');
            const lastRunEl = statusCard.querySelector('[data-drama-status-last-run]');
            const lastStatusEl = statusCard.querySelector('[data-drama-status-last-status]');
            const summaryWrap = statusCard.querySelector('[data-drama-status-summary]');
            const extractEl = statusCard.querySelector('[data-drama-status-extract]');
            const removedEl = statusCard.querySelector('[data-drama-status-removed]');
            const resultEl = statusCard.querySelector('[data-drama-status-result]');
            const messageEl = statusCard.querySelector('[data-drama-status-message]');
            let pollTimer = null;
            let wasRunning = statusCard.dataset.dramaRunning === '1';

            function applyStatusState(st) {
                if (!st || typeof st !== 'object') return;
                const running = Boolean(st.running);
                const enabled = Boolean(st.enabled);
                statusCard.dataset.dramaRunning = running ? '1' : '0';
                if (pillEl) {
                    pillEl.className = `drama-status-pill ${running ? 'running' : (enabled ? 'enabled' : 'disabled')}`;
                    pillEl.textContent = running ? '执行中' : (enabled ? '已启用' : '未启用');
                }
                if (nextEl) nextEl.textContent = st.next_run_at || '未启用';
                if (modeEl) modeEl.textContent = st.schedule_mode === 'cron' ? 'Cron' : '间隔分钟';
                if (lastRunEl) lastRunEl.textContent = st.last_run_at || '暂无';
                if (lastStatusEl) {
                    const ls = st.last_status || '';
                    lastStatusEl.className = 'drama-status-item-value ' + (
                        ls === 'success' ? 'status-success' :
                        ls === 'error' ? 'status-error' :
                        ls === 'warning' ? 'status-warning' : 'status-muted'
                    );
                    lastStatusEl.textContent = ls === 'success' ? '成功' : (ls === 'error' ? '失败' : (ls === 'warning' ? '提示' : '暂无'));
                }
                const sm = st.last_summary || {};
                const hasSummary = Boolean(sm.extract || sm.removed || sm.result);
                if (summaryWrap) summaryWrap.classList.toggle('d-none', !hasSummary);
                if (hasSummary) {
                    if (extractEl) extractEl.textContent = sm.extract || '0';
                    if (removedEl) removedEl.textContent = sm.removed || '无';
                    if (resultEl) {
                        const rText = sm.result || '暂无';
                        resultEl.textContent = rText;
                        const rClass = (rText.includes('成功') || rText.includes('已写入') || rText.includes('预览完成') || rText.includes('完成'))
                            ? 'status-success'
                            : (rText.includes('失败') || rText.includes('异常') || rText.toLowerCase().includes('error'))
                                ? 'status-error'
                                : (rText.includes('已有') || rText.includes('运行') || rText.includes('中...'))
                                    ? 'status-warning' : 'status-muted';
                        resultEl.className = `drama-status-summary-value accent-result ${rClass}`;
                    }
                }
                if (messageEl) {
                    const showMsg = !hasSummary && Boolean(st.last_message);
                    messageEl.classList.toggle('d-none', !showMsg);
                    messageEl.textContent = showMsg ? `摘要：${st.last_message}` : '';
                }
                if (wasRunning && !running) {
                    stopPolling();
                    window.dispatchEvent(new CustomEvent('drama:run-finished'));
                }
                wasRunning = running;
            }

            function stopPolling() {
                if (pollTimer) {
                    window.clearInterval(pollTimer);
                    pollTimer = null;
                }
            }

            function pollStatus() {
                fetch(statusCard.dataset.statusUrl, { headers: { 'Accept': 'application/json' } })
                    .then((resp) => (resp.ok ? resp.json() : null))
                    .then((data) => {
                        if (data && data.success && data.state) {
                            applyStatusState(data.state);
                        }
                    })
                    .catch(() => {});
            }

            if (wasRunning) {
                pollTimer = window.setInterval(pollStatus, 3000);
            }
        }

        const writePrefixInput = document.getElementById('drama_emby_path_prefixes_write');
        if (writePrefixInput) {
            const presetBtns = Array.from(document.querySelectorAll('[data-drama-write-prefix-preset]'));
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
            const syncWritePresetButtons = () => {
                const currentNorms = new Set(parsePrefixes(writePrefixInput.value).map(normPrefix));
                presetBtns.forEach((btn) => {
                    const raw = btn.getAttribute('data-drama-write-prefix-preset') || '';
                    const isActive = raw ? currentNorms.has(normPrefix(raw)) : currentNorms.size === 0;
                    btn.classList.toggle('active', isActive);
                    btn.classList.toggle('btn-primary', isActive);
                    btn.classList.toggle('btn-outline-secondary', !isActive);
                    btn.setAttribute('aria-pressed', String(isActive));
                });
            };
            presetBtns.forEach((btn) => {
                btn.addEventListener('click', () => {
                    const raw = (btn.getAttribute('data-drama-write-prefix-preset') || '').trim();
                    if (!raw) {
                        writePrefixInput.value = '';
                    } else {
                        const targetNorm = normPrefix(raw);
                        const items = parsePrefixes(writePrefixInput.value);
                        const idx = items.findIndex((item) => normPrefix(item) === targetNorm);
                        if (idx >= 0) {
                            items.splice(idx, 1);
                        } else {
                            items.push(raw);
                        }
                        writePrefixInput.value = items.join(', ');
                    }
                    syncWritePresetButtons();
                    writePrefixInput.focus();
                });
            });
            writePrefixInput.addEventListener('input', syncWritePresetButtons);
            syncWritePresetButtons();
        }

    })();

    (function () {
        const addBlocks = Array.from(document.querySelectorAll('.env-edit-add'));
        if (!addBlocks.length) {
            return;
        }

        addBlocks.forEach((block) => {
            const groupId = block.dataset.groupId;
            if (!groupId) {
                return;
            }
            const input = block.querySelector('[data-role="env-add-input"]');
            const button = block.querySelector('[data-role="env-add-btn"]');
            const list = document.querySelector(`.env-edit-title-list[data-group-id="${groupId}"]`);
            const empty = document.querySelector(`.env-edit-empty-title[data-group-id="${groupId}"]`);

            if (!input || !button || !list) {
                return;
            }

            const addItems = () => {
                const raw = (input.value || '').trim();
                if (!raw) {
                    return;
                }
                const parts = raw
                    .split(/[\n,，]+/)
                    .map((item) => item.trim())
                    .filter(Boolean);

                if (!parts.length) {
                    return;
                }

                parts.forEach((title) => {
                    const item = document.createElement('div');
                    item.className = 'env-edit-item';

                    const checkbox = document.createElement('input');
                    checkbox.className = 'form-check-input';
                    checkbox.type = 'checkbox';
                    checkbox.name = `remove_${groupId}[]`;
                    checkbox.value = title;

                    const hidden = document.createElement('input');
                    hidden.type = 'hidden';
                    hidden.name = `orig_${groupId}[]`;
                    hidden.value = title;

                    const text = document.createElement('input');
                    text.type = 'text';
                    text.className = 'form-control form-control-sm';
                    text.name = `title_${groupId}[]`;
                    text.value = title;

                    item.appendChild(checkbox);
                    item.appendChild(hidden);
                    item.appendChild(text);
                    list.appendChild(item);
                });

                if (empty) {
                    empty.classList.add('d-none');
                }
                input.value = '';
                input.focus();
            };

            button.addEventListener('click', addItems);
            input.addEventListener('keydown', (event) => {
                if (event.key === 'Enter') {
                    event.preventDefault();
                    addItems();
                }
            });
        });
    })();

    (function () {
        const navLinks = Array.from(document.querySelectorAll('[data-drama-nav]'));
        const jumpLinks = Array.from(document.querySelectorAll('[data-drama-jump]'));
        if (!navLinks.length && !jumpLinks.length) {
            return;
        }

        const sections = navLinks
            .map((link) => document.querySelector(link.getAttribute('href')))
            .filter(Boolean);
        const revealPanels = new Map([
            ['#section-whitelist', 'env_edit_panel'],
            ['#section-write-settings', 'drama_write_panel'],
            ['#section-moviepilot', 'drama_moviepilot_panel'],
            ['#section-finish-settings', 'drama_finish_panel'],
            ['#section-schedule', 'drama_auto_sync_panel']
        ]);
        let jumpTimer = null;

        function getHighlightTarget(section) {
            if (!section) {
                return null;
            }
            if (section.matches('.card, .source-panel, .overview-grid')) {
                return section;
            }
            return section.querySelector('.card, .source-panel, .overview-grid') || section;
        }

        function showPanelForTarget(targetSelector) {
            const panelId = revealPanels.get(targetSelector);
            if (!panelId) {
                return Promise.resolve();
            }

            const panelEl = document.getElementById(panelId);
            if (!panelEl || panelEl.classList.contains('show')) {
                return Promise.resolve();
            }

            return new Promise((resolve) => {
                const finish = () => {
                    panelEl.removeEventListener('shown.bs.collapse', finish);
                    resolve();
                };

                panelEl.addEventListener('shown.bs.collapse', finish, { once: true });
                bootstrap.Collapse.getOrCreateInstance(panelEl, { toggle: false }).show();
                window.setTimeout(finish, 220);
            });
        }

        async function jumpToDramaSection(targetSelector) {
            const target = document.querySelector(targetSelector);
            if (!target) {
                return;
            }

            await showPanelForTarget(targetSelector);

            if (window.__dramaModalTargets && window.__dramaModalTargets.has(targetSelector)) {
                window.__openDramaSectionModal(targetSelector);
                return;
            }

            if (jumpTimer) {
                clearTimeout(jumpTimer);
                jumpTimer = null;
            }

            document.querySelectorAll('.drama-jump-highlight').forEach((item) => {
                item.classList.remove('drama-jump-highlight');
            });

            target.scrollIntoView({ behavior: 'smooth', block: 'start' });
            const highlightTarget = getHighlightTarget(target);
            if (highlightTarget) {
                highlightTarget.classList.add('drama-jump-highlight');
                jumpTimer = window.setTimeout(() => {
                    highlightTarget.classList.remove('drama-jump-highlight');
                }, 1400);
            }
        }

        function updateDramaNav() {
            if (!sections.length) {
                return;
            }
            const visibleSections = sections.filter((section) => !section.classList.contains('d-none'));
            if (!visibleSections.length) {
                return;
            }
            const offset = window.innerWidth < 992 ? 140 : 96;
            let activeId = visibleSections[0].id;
            visibleSections.forEach((section) => {
                const rect = section.getBoundingClientRect();
                if (rect.top - offset <= 0) {
                    activeId = section.id;
                }
            });
            navLinks.forEach((link) => {
                link.classList.toggle('active', link.getAttribute('href') === `#${activeId}`);
            });
        }

        navLinks.forEach((link) => {
            link.addEventListener('click', (event) => {
                event.preventDefault();
                navLinks.forEach((item) => item.classList.remove('active'));
                link.classList.add('active');
                jumpToDramaSection(link.getAttribute('href'));
            });
        });

        jumpLinks.forEach((link) => {
            link.addEventListener('click', (event) => {
                event.preventDefault();
                jumpToDramaSection(link.getAttribute('href'));
            });
        });

        let navRafPending = false;
        function scheduleUpdateDramaNav() {
            if (navRafPending) {
                return;
            }
            navRafPending = true;
            window.requestAnimationFrame(() => {
                navRafPending = false;
                updateDramaNav();
            });
        }

        updateDramaNav();
        window.addEventListener('scroll', scheduleUpdateDramaNav, { passive: true });
        window.addEventListener('resize', scheduleUpdateDramaNav, { passive: true });

        const initialHash = window.location.hash || '';
        if (initialHash && document.querySelector(initialHash)) {
            window.setTimeout(() => {
                jumpToDramaSection(initialHash);
                updateDramaNav();
            }, 80);
        }

    })();
