const _ecBootNode = document.getElementById('extensionConfigBootData');
const EC_BOOT = _ecBootNode ? JSON.parse(_ecBootNode.textContent || '{}') : {};

                    (function () {
                        var toggle = document.getElementById('guangya_paste_toggle');
                        var panel = document.getElementById('guangya_paste_panel');
                        var input = document.getElementById('guangya_paste_input');
                        var apply = document.getElementById('guangya_paste_apply');
                        var at = document.getElementById('guangya_access_token');
                        var rt = document.getElementById('guangya_refresh_token');
                        if (!toggle || !panel || !input || !apply || !at || !rt) return;
                        toggle.addEventListener('click', function () { panel.classList.toggle('d-none'); });
                        function pick(obj, res) {
                            if (!obj || typeof obj !== 'object') return;
                            if (!res.at) res.at = obj.access_token || obj.accessToken || obj.token || '';
                            if (!res.rt) res.rt = obj.refresh_token || obj.refreshToken || '';
                            for (var k in obj) { if (!res.at || !res.rt) pick(obj[k], res); }
                        }
                        apply.addEventListener('click', function () {
                            var raw = (input.value || '').trim();
                            if (!raw) { alert('先粘贴内容再解析'); return; }
                            var res = { at: '', rt: '' };
                            try { pick(JSON.parse(raw), res); } catch (e) {}
                            if (!res.at || !res.rt) {
                                var lines = raw.split(/\r?\n/);
                                for (var i = 0; i < lines.length; i++) {
                                    var m;
                                    m = lines[i].match(/^[^:：]*[Aa]ccess\s*[Tt]oken[^:：]*\s*[:：]\s*(.+)$/);
                                    if (m && !res.at) res.at = m[1].trim();
                                    m = lines[i].match(/^[^:：]*[Rr]efresh\s*[Tt]oken[^:：]*\s*[:：]\s*(.+)$/);
                                    if (m && !res.rt) res.rt = m[1].trim();
                                }
                            }
                            if (!res.at && !res.rt) { alert('没解析出 Token，请确认粘贴的是书签弹窗内容或 credentials JSON'); return; }
                            if (res.at) at.value = res.at;
                            if (res.rt) rt.value = res.rt;
                            input.value = '';
                            panel.classList.add('d-none');
                            alert('已填入，确认无误后点「保存光鸭配置」');
                        });
                    })();

                    (function () {
                        var toggle = document.getElementById('guangya_sms_toggle');
                        var panel = document.getElementById('guangya_sms_panel');
                        var phone = document.getElementById('guangya_phone');
                        var sendBtn = document.getElementById('guangya_send_code');
                        var code = document.getElementById('guangya_sms_code');
                        var loginBtn = document.getElementById('guangya_login_code');
                        var status = document.getElementById('guangya_sms_status');
                        if (!toggle || !panel || !phone || !sendBtn || !code || !loginBtn || !status) return;
                        toggle.addEventListener('click', function () { panel.classList.toggle('d-none'); });
                        function post(url, body) {
                            return fetch(url, {
                                method: 'POST',
                                headers: { 'Content-Type': 'application/json' },
                                body: JSON.stringify(body)
                            }).then(function (r) { return r.json(); });
                        }
                        sendBtn.addEventListener('click', function () {
                            var p = phone.value.trim();
                            if (!p) { alert('先填手机号'); return; }
                            sendBtn.disabled = true;
                            status.textContent = '正在发送验证码…';
                            post('/api/guangya/send_code', { phone: p }).then(function (d) {
                                sendBtn.disabled = false;
                                if (d.success) { status.textContent = d.message + '，请查收短信并填写验证码。'; }
                                else { status.textContent = '发送失败：' + d.message; alert(d.message); }
                            }).catch(function () { sendBtn.disabled = false; status.textContent = '请求失败，请重试'; });
                        });
                        loginBtn.addEventListener('click', function () {
                            var c = code.value.trim();
                            if (!c) { alert('先填验证码'); return; }
                            loginBtn.disabled = true;
                            status.textContent = '正在登录…';
                            post('/api/guangya/login_code', { phone: phone.value.trim(), code: c }).then(function (d) {
                                loginBtn.disabled = false;
                                if (d.success) {
                                    status.textContent = d.message;
                                    alert(d.message);
                                    location.reload();
                                } else {
                                    status.textContent = '登录失败：' + d.message;
                                    alert(d.message);
                                }
                            }).catch(function () { loginBtn.disabled = false; status.textContent = '请求失败，请重试'; });
                        });
                    })();

    document.addEventListener('DOMContentLoaded', () => {
        const browse = document.getElementById('renameDirectoryBrowse');
        const modalEl = document.getElementById('renameDirectoryModal');
        const tree = document.getElementById('renameDirectoryTree');
        const selected = document.getElementById('renameDirectorySelected');
        const input = document.getElementById('rename_directory');
        const filter = document.getElementById('renameDirectoryFilter');
        let chosen = '';
        let directoryItems = [];
        const modal = modalEl && window.bootstrap ? new bootstrap.Modal(modalEl) : null;
        async function browseDirectory(path) {
            const response = await fetch('/api/browse_dir', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({path})});
            const data = await response.json();
            if (!response.ok) throw new Error(data.error || '目录读取失败');
            chosen = data.path;
            selected.textContent = `当前选择：${chosen}`;
            directoryItems = data.items || [];
            renderDirectoryItems();
        }
        function renderDirectoryItems() {
            const keyword = (filter?.value || '').trim().toLocaleLowerCase();
            tree.innerHTML = '';
            const currentPath = chosen || input?.value || (EC_BOOT.allowedBrowsePath || '/');
            const sep = currentPath.includes('/') ? '/' : '\\';
            const trimmed = currentPath.length > 1 ? currentPath.replace(/[\\/]+$/, '') : currentPath;
            const lastSep = trimmed.lastIndexOf(sep);
            const parentPath = lastSep === 0 ? sep : (lastSep > 0 ? trimmed.substring(0, lastSep) : '');
            if (trimmed !== sep && parentPath && !keyword) {
                const upRow = document.createElement('button');
                upRow.type = 'button';
                upRow.className = 'list-group-item list-group-item-action text-start';
                const upIcon = document.createElement('i');
                upIcon.className = 'bi bi-folder-symlink me-2';
                upRow.appendChild(upIcon);
                upRow.appendChild(document.createTextNode('.. (上级目录)'));
                upRow.addEventListener('click', () => browseDirectory(parentPath).catch(err => { tree.textContent = err.message; }));
                tree.appendChild(upRow);
            }
            directoryItems.filter(item => !keyword || (item.name || '').toLocaleLowerCase().includes(keyword)).forEach(item => {
                const row = document.createElement('button');
                row.type = 'button';
                row.className = 'list-group-item list-group-item-action text-start';
                const icon = document.createElement('i');
                icon.className = 'bi bi-folder me-2';
                row.appendChild(icon);
                row.appendChild(document.createTextNode(item.name || ''));
                row.addEventListener('click', () => browseDirectory(item.path).catch(err => { tree.textContent = err.message; }));
                tree.appendChild(row);
            });
            if (!tree.children.length) {
                const empty = document.createElement('div');
                empty.className = 'text-muted small p-2';
                empty.textContent = '没有匹配的目录';
                tree.appendChild(empty);
            }
        }
        filter?.addEventListener('input', renderDirectoryItems);
        browse?.addEventListener('click', () => { if (!modal) return; browseDirectory(input.value || (EC_BOOT.allowedBrowsePath || '/')).catch(err => { tree.textContent = err.message; }); modal.show(); });
        document.getElementById('renameDirectoryConfirm')?.addEventListener('click', () => { if (chosen) input.value = chosen; modal?.hide(); });
        const renameForm = document.getElementById('localRenameForm');
        const renameMode = document.getElementById('rename_mode');
        const renamePatternLabel = document.getElementById('renamePatternLabel');
        const renamePatternInput = document.getElementById('rename_pattern');
        const renameHelpText = document.getElementById('renameHelpText');
        const previewButton = document.getElementById('renamePreviewButton');
        const previewBox = document.getElementById('renamePreview');
        const previewList = document.getElementById('renamePreviewList');
        const previewCount = document.getElementById('renamePreviewCount');
        const syncRenameModeUi = () => {
            const literal = renameMode?.value === 'literal';
            if (renamePatternLabel) renamePatternLabel.textContent = literal ? '查找字符（可选）' : '查找正则（可选）';
            if (renamePatternInput) renamePatternInput.placeholder = literal ? '例如：2048.cc-2048' : '^第\\s*(\\d+)\\s*集\\.mp4$';
            if (renameHelpText) renameHelpText.innerHTML = literal
                ? '按普通文本逐字替换所有匹配内容；查找字符可留空以扫描全部文件；替换文本可留空以删除字符，支持 <code>{n}</code> 序号。'
                : '只处理所选目录的文件，不递归子目录；查找正则可留空以扫描全部文件；支持 Python 正则、分组反向引用和 <code>{n}</code>（按文件名排序，从 1 开始）。';
        };
        renameMode?.addEventListener('change', syncRenameModeUi);
        syncRenameModeUi();
        previewButton?.addEventListener('click', async () => {
            const body = new URLSearchParams(new FormData(renameForm)); body.set('action', 'rename_local_preview');
            previewButton.disabled = true;
            try {
                const response = await fetch((EC_BOOT.extensionConfigUrl || '/extension_config'), {method: 'POST', headers: {'Content-Type': 'application/x-www-form-urlencoded'}, body});
                const data = await response.json();
                if (!response.ok || !data.success) throw new Error(data.message || '预览失败');
                previewBox.style.display = ''; previewCount.textContent = `${data.items.length} 个文件`;
                previewList.innerHTML = '';
                if (!data.items.length) {
                    const empty = document.createElement('div');
                    empty.className = 'text-body-secondary';
                    empty.textContent = '暂无预览内容';
                    previewList.appendChild(empty);
                } else {
                    data.items.forEach(item => {
                        const row = document.createElement('div');
                        row.className = 'py-1 border-bottom d-flex align-items-center';
                        const src = document.createElement('span');
                        src.className = 'text-body text-truncate';
                        src.style.width = '42%';
                        src.textContent = item.source || '';
                        const arrow = document.createElement('i');
                        arrow.className = 'bi bi-arrow-right mx-2 flex-shrink-0';
                        const dst = document.createElement('span');
                        dst.className = `${item.conflict ? 'text-danger' : item.changed ? 'text-success' : 'text-body-secondary'} text-truncate`;
                        dst.style.width = '58%';
                        dst.textContent = `${item.target || '跳过'}${item.conflict ? '（目标已存在）' : ''}`;
                        row.appendChild(src);
                        row.appendChild(arrow);
                        row.appendChild(dst);
                        previewList.appendChild(row);
                    });
                }
            } catch (error) { previewBox.style.display = ''; previewCount.textContent = '错误'; previewList.textContent = error.message; }
            finally { previewButton.disabled = false; }
        });
        const guangyaFlashImportForm = document.getElementById('guangyaFlashImportForm');
        const guangyaFlashImportButton = document.getElementById('guangyaFlashImportButton');
        const guangyaFlashImportStatus = document.getElementById('guangyaFlashImportStatus');
        let guangyaFlashStatusTimer = null;
        const renderGuangyaFlashStatus = (state) => {
            if (!guangyaFlashImportStatus || !state || state.status === 'idle') return;
            const total = Number(state.total || 0);
            const processed = Number(state.processed || 0);
            const imported = Number(state.imported || 0);
            const notFound = Number(state.not_found || 0);
            const failed = Number(state.failed || 0);
            const running = !!state.running;
            guangyaFlashImportStatus.style.display = '';
            guangyaFlashImportStatus.className = `alert py-2 px-3 mt-2 mb-0 small ${
                running ? 'alert-info' : state.status === 'success' ? 'alert-success' : state.status === 'warning' ? 'alert-warning' : 'alert-danger'
            }`;
            guangyaFlashImportStatus.textContent = running
                ? `${state.message || '后台导入中'}（${processed}/${total}，成功 ${imported}，未命中 ${notFound}，失败 ${failed}）`
                : (state.message || `导入完成：成功 ${imported}，未命中 ${notFound}，失败 ${failed}`);
            if (guangyaFlashImportButton) {
                guangyaFlashImportButton.disabled = running;
                guangyaFlashImportButton.textContent = running ? `后台导入中 ${processed}/${total}` : '导入秒传 JSON';
            }
        };
        let huangguoStatusTimer = null;
        let activePanelId = '';
        const isPanelVisible = (panelId) => {
            const el = document.getElementById(panelId);
            return Boolean(el && !el.hidden);
        };
        const stopGuangyaPoll = () => {
            if (guangyaFlashStatusTimer) {
                window.clearTimeout(guangyaFlashStatusTimer);
                guangyaFlashStatusTimer = null;
            }
        };
        const stopHuangguoPoll = () => {
            if (huangguoStatusTimer) {
                window.clearTimeout(huangguoStatusTimer);
                huangguoStatusTimer = null;
            }
        };
        const pollGuangyaFlashStatus = async () => {
            stopGuangyaPoll();
            if (!guangyaFlashImportForm || !isPanelVisible('section-guangya')) return;
            try {
                const response = await fetch((EC_BOOT.guangyaFlashImportStatusUrl || '/api/guangya/flash_import/status'), { cache: 'no-store' });
                if (response.ok) {
                    const state = await response.json();
                    renderGuangyaFlashStatus(state);
                    if (state.running && isPanelVisible('section-guangya')) {
                        guangyaFlashStatusTimer = window.setTimeout(pollGuangyaFlashStatus, 1500);
                    }
                }
            } catch (err) {
                if (isPanelVisible('section-guangya')) {
                    guangyaFlashStatusTimer = window.setTimeout(pollGuangyaFlashStatus, 3000);
                }
            }
        };
        if (guangyaFlashImportForm) {
            guangyaFlashImportForm.addEventListener('submit', () => {
                stopGuangyaPoll();
                if (guangyaFlashImportButton) {
                    guangyaFlashImportButton.disabled = true;
                    guangyaFlashImportButton.textContent = '正在提交...';
                }
            });
        }

        const hub = document.getElementById('extensionHub');
        const panels = Array.from(document.querySelectorAll('.extension-panel'));
        const cards = Array.from(document.querySelectorAll('.plugin-card'));
        const filterButtons = Array.from(document.querySelectorAll('[data-extension-filter]'));
        const searchInput = document.getElementById('extensionSearchInput');
        const searchEmpty = document.getElementById('extensionSearchEmpty');
        let activeFilter = 'all';

        const onPanelActivated = (panelId) => {
            activePanelId = panelId || '';
            if (activePanelId === 'section-guangya') {
                pollGuangyaFlashStatus();
            } else {
                stopGuangyaPoll();
            }
            if (activePanelId === 'section-huangguo-short-drama') {
                if (typeof pollHuangguoStatus === 'function') pollHuangguoStatus();
            } else {
                stopHuangguoPoll();
            }
        };

        const showHub = (replaceHash = true) => {
            panels.forEach(panel => { panel.hidden = true; });
            if (hub) hub.classList.remove('is-hidden');
            onPanelActivated('');
            if (replaceHash && window.history && window.location.hash) {
                window.history.pushState(null, '', window.location.pathname);
            }
        };

        const showPanel = (panelId, replaceHash = true) => {
            const panel = document.getElementById(panelId);
            if (!panel) return false;
            if (hub) hub.classList.add('is-hidden');
            panels.forEach(item => { item.hidden = item.id !== panelId; });
            if (replaceHash && window.history) {
                window.history.pushState(null, '', `#${panelId}`);
            }
            onPanelActivated(panelId);
            window.scrollTo({ top: 0, behavior: 'smooth' });
            return true;
        };

        cards.forEach(card => {
            const target = card.getAttribute('data-open-extension');
            if (!target) return;
            card.addEventListener('click', event => {
                event.preventDefault();
                showPanel(target);
            });
        });

        document.querySelectorAll('[data-extension-back]').forEach(button => {
            button.addEventListener('click', () => showHub());
        });

        const applyFilters = () => {
            const query = (searchInput?.value || '').trim().toLocaleLowerCase();
            let visibleCount = 0;
            cards.forEach(card => {
                const category = card.getAttribute('data-category') || 'all';
                const matchCategory = activeFilter === 'all' || category === activeFilter;
                const matchSearch = !query || (card.textContent || '').toLocaleLowerCase().includes(query);
                const visible = matchCategory && matchSearch;
                card.classList.toggle('is-hidden', !visible);
                if (visible) visibleCount += 1;
            });
            if (searchEmpty) searchEmpty.classList.toggle('d-none', visibleCount > 0);
        };

        filterButtons.forEach(button => {
            button.addEventListener('click', () => {
                activeFilter = button.getAttribute('data-extension-filter') || 'all';
                filterButtons.forEach(item => item.classList.toggle('active', item === button));
                showHub();
                applyFilters();
            });
        });
        searchInput?.addEventListener('input', () => {
            if (activePanelId) showHub();
            applyFilters();
        });

        const toggleSelfServiceFields = () => {
            const publicEnabledInput = document.getElementById('self_service_public_enabled');
            const publicOptions = document.getElementById('selfServicePublicOptions');
            const rateLimitEnabledInput = document.getElementById('self_service_public_rate_limit_enabled');
            const rateLimitFields = document.getElementById('selfServicePublicRateLimitFields');
            const openApiSelect = document.getElementById('self_service_use_open_api');
            const openApiOptions = document.getElementById('selfServiceOpenApiOptions');
            const publicEnabled = !!(publicEnabledInput && publicEnabledInput.checked);
            const rateEnabled = !!(rateLimitEnabledInput && rateLimitEnabledInput.checked);
            const openApiEnabled = !!(openApiSelect && openApiSelect.value === 'on');
            if (publicOptions) publicOptions.style.display = publicEnabled ? '' : 'none';
            if (rateLimitFields) rateLimitFields.style.display = (publicEnabled && rateEnabled) ? '' : 'none';
            if (openApiOptions) openApiOptions.style.display = openApiEnabled ? '' : 'none';
        };
        ['self_service_public_enabled', 'self_service_public_rate_limit_enabled', 'self_service_use_open_api'].forEach(id => {
            const item = document.getElementById(id);
            if (item) item.addEventListener('change', toggleSelfServiceFields);
        });
        toggleSelfServiceFields();

        const hdhiveTestBtn = document.getElementById('hdhiveTestBtn');
        const hdhiveTestResult = document.getElementById('hdhiveTestResult');
        const hdhiveBaseUrlInput = document.getElementById('hdhive_base_url');
        const hdhiveSymediaRelayEnabledInput = document.getElementById('hdhive_symedia_bridge_relay_enabled');
        const hdhiveSymediaRelayBaseUrlInput = document.getElementById('hdhive_symedia_bridge_relay_base_url');
        const hdhiveSymediaRelayTokenInput = document.getElementById('hdhive_symedia_bridge_relay_token');
        const hdhiveSymediaBridgeEnabledInput = document.getElementById('hdhive_symedia_bridge_enabled');
        const hdhiveSymediaBridgeBaseUrlInput = document.getElementById('hdhive_symedia_bridge_base_url');
        const hdhiveSymediaBridgeUsernameInput = document.getElementById('hdhive_symedia_bridge_username');
        const hdhiveSymediaBridgePasswordInput = document.getElementById('hdhive_symedia_bridge_password');
        const hdhiveSymediaBridgeCloudTypeInput = document.getElementById('hdhive_symedia_bridge_cloud_type');
        const hdhiveSymediaBridgeTransferModeInput = document.getElementById('hdhive_symedia_bridge_transfer_mode');
        const hdhiveSymediaBridgeShareResolvePathInput = document.getElementById('hdhive_symedia_bridge_share_resolve_path');
        const hdhiveSymediaBridgeParentIdInput = document.getElementById('hdhive_symedia_bridge_115_parent_id');
        const hdhiveSymediaBridgeParentNameInput = document.getElementById('hdhive_symedia_bridge_115_parent_name');
        const setHdhiveTestButtons = (disabled) => {
            if (hdhiveTestBtn) hdhiveTestBtn.disabled = disabled;
        };
        const runHdhiveTest = async () => {
            if (!hdhiveTestResult) return;
            setHdhiveTestButtons(true);
            hdhiveTestResult.textContent = '正在测试...';
            hdhiveTestResult.className = 'form-text mt-2 text-muted';
            const testPayload = {
                mode: 'auto',
                hdhive_base_url: hdhiveBaseUrlInput ? hdhiveBaseUrlInput.value : '',
                hdhive_symedia_bridge_relay_enabled: hdhiveSymediaRelayEnabledInput ? hdhiveSymediaRelayEnabledInput.checked : false,
                hdhive_symedia_bridge_relay_base_url: hdhiveSymediaRelayBaseUrlInput ? hdhiveSymediaRelayBaseUrlInput.value : '',
                hdhive_symedia_bridge_relay_token: hdhiveSymediaRelayTokenInput ? hdhiveSymediaRelayTokenInput.value : '',
                hdhive_symedia_bridge_enabled: hdhiveSymediaBridgeEnabledInput ? hdhiveSymediaBridgeEnabledInput.checked : false,
                hdhive_symedia_bridge_base_url: hdhiveSymediaBridgeBaseUrlInput ? hdhiveSymediaBridgeBaseUrlInput.value : '',
                hdhive_symedia_bridge_username: hdhiveSymediaBridgeUsernameInput ? hdhiveSymediaBridgeUsernameInput.value : '',
                hdhive_symedia_bridge_password: hdhiveSymediaBridgePasswordInput ? hdhiveSymediaBridgePasswordInput.value : '',
                hdhive_symedia_bridge_cloud_type: hdhiveSymediaBridgeCloudTypeInput ? hdhiveSymediaBridgeCloudTypeInput.value : '',
                hdhive_symedia_bridge_transfer_mode: hdhiveSymediaBridgeTransferModeInput ? hdhiveSymediaBridgeTransferModeInput.value : '',
                hdhive_symedia_bridge_share_resolve_path: hdhiveSymediaBridgeShareResolvePathInput ? hdhiveSymediaBridgeShareResolvePathInput.value : '',
                hdhive_symedia_bridge_115_parent_id: hdhiveSymediaBridgeParentIdInput ? hdhiveSymediaBridgeParentIdInput.value : '',
                hdhive_symedia_bridge_115_parent_name: hdhiveSymediaBridgeParentNameInput ? hdhiveSymediaBridgeParentNameInput.value : ''
            };
            try {
                const response = await fetch((EC_BOOT.hdhiveTestConnectionUrl || '/api/hdhive/test_connection'), {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(testPayload)
                });
                const data = await response.json();
                if (data.success) {
                    hdhiveTestResult.textContent = data.message || 'API / 桥接可用';
                    hdhiveTestResult.className = 'form-text mt-2 text-success';
                } else {
                    hdhiveTestResult.textContent = data.message || 'API / 桥接不可用';
                    hdhiveTestResult.className = 'form-text mt-2 text-danger';
                }
                if (data.details && Array.isArray(data.details) && data.details.length > 0) {
                    hdhiveTestResult.textContent += ' | ' + data.details.slice(0, 3).join(' ; ');
                }
            } catch (err) {
                hdhiveTestResult.textContent = `测试失败: ${err.message}`;
                hdhiveTestResult.className = 'form-text mt-2 text-danger';
            } finally {
                setHdhiveTestButtons(false);
            }
        };
        if (hdhiveTestBtn && hdhiveTestResult) {
            hdhiveTestBtn.addEventListener('click', async () => {
                await runHdhiveTest();
            });
        }

        const hdhiveSymediaRelayCreateTokenBtn = document.getElementById('hdhiveSymediaRelayCreateTokenBtn');
        const hdhiveSymediaRelayTokenLabel = document.getElementById('hdhive_symedia_bridge_relay_token_label');
        const hdhiveSymediaRelayTokenScope = document.getElementById('hdhive_symedia_bridge_relay_token_scope');
        const hdhiveSymediaRelayTokenOutput = document.getElementById('hdhiveSymediaRelayTokenOutput');
        const hdhiveSymediaRelayTokenCopyBtn = document.getElementById('hdhiveSymediaRelayTokenCopyBtn');
        const hdhiveSymediaRelayTokenResult = document.getElementById('hdhiveSymediaRelayTokenResult');
        const setHdhiveSymediaRelayTokenButton = (loading) => {
            if (!hdhiveSymediaRelayCreateTokenBtn) return;
            hdhiveSymediaRelayCreateTokenBtn.disabled = loading;
            hdhiveSymediaRelayCreateTokenBtn.textContent = loading ? '生成中...' : '生成 Token';
        };
        if (hdhiveSymediaRelayCreateTokenBtn && hdhiveSymediaRelayTokenOutput && hdhiveSymediaRelayTokenResult) {
            hdhiveSymediaRelayCreateTokenBtn.addEventListener('click', async () => {
                setHdhiveSymediaRelayTokenButton(true);
                hdhiveSymediaRelayTokenResult.textContent = '正在生成 Token...';
                hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-muted';
                hdhiveSymediaRelayTokenOutput.value = '';
                try {
                    const response = await fetch((EC_BOOT.hdhiveRelayCreateTokenUrl || '/api/hdhive/symedia-relay/tokens'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            label: hdhiveSymediaRelayTokenLabel ? hdhiveSymediaRelayTokenLabel.value : '',
                            scope: hdhiveSymediaRelayTokenScope ? hdhiveSymediaRelayTokenScope.value : 'query resolve'
                        })
                    });
                    const data = await response.json();
                    if (data && data.success && data.token) {
                        hdhiveSymediaRelayTokenOutput.value = data.token;
                        hdhiveSymediaRelayTokenResult.textContent = data.relay_base_url ? `网关地址: ${data.relay_base_url}` : (data.message || 'Token 已生成');
                        hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-success';
                    } else {
                        hdhiveSymediaRelayTokenResult.textContent = (data && data.message) ? data.message : '生成 Token 失败';
                        hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-danger';
                    }
                } catch (err) {
                    hdhiveSymediaRelayTokenResult.textContent = `生成 Token 失败: ${err.message}`;
                    hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-danger';
                } finally {
                    setHdhiveSymediaRelayTokenButton(false);
                }
            });
        }
        if (hdhiveSymediaRelayTokenCopyBtn && hdhiveSymediaRelayTokenOutput && hdhiveSymediaRelayTokenResult) {
            hdhiveSymediaRelayTokenCopyBtn.addEventListener('click', async () => {
                const token = hdhiveSymediaRelayTokenOutput.value || '';
                if (!token) {
                    hdhiveSymediaRelayTokenResult.textContent = '当前没有可复制的 Token';
                    hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-warning';
                    return;
                }
                try {
                    await navigator.clipboard.writeText(token);
                    hdhiveSymediaRelayTokenResult.textContent = 'Token 已复制';
                    hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-success';
                } catch (err) {
                    hdhiveSymediaRelayTokenResult.textContent = `复制失败: ${err.message}`;
                    hdhiveSymediaRelayTokenResult.className = 'form-text mt-1 text-danger';
                }
            });
        }

        const hdhiveSymediaRelayManageResult = document.getElementById('hdhiveSymediaRelayManageResult');
        document.querySelectorAll('[data-hdhive-symedia-relay-revoke]').forEach(button => {
            button.addEventListener('click', async () => {
                const tokenHash = button.getAttribute('data-hdhive-symedia-relay-revoke') || '';
                if (!tokenHash) return;
                if (!window.confirm('确认撤销这个 Symedia 授权网关 Token？撤销后使用方会立刻失效。')) {
                    return;
                }
                button.disabled = true;
                const oldText = button.textContent;
                button.textContent = '撤销中';
                if (hdhiveSymediaRelayManageResult) {
                    hdhiveSymediaRelayManageResult.textContent = '正在撤销 Token...';
                    hdhiveSymediaRelayManageResult.className = 'form-text mt-1 text-muted';
                }
                try {
                    const response = await fetch((EC_BOOT.hdhiveRelayRevokeTokenUrl || '/api/hdhive/symedia-relay/tokens/revoke'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ token_hash: tokenHash })
                    });
                    const data = await response.json();
                    if (data && data.success) {
                        const row = button.closest('[data-hdhive-symedia-relay-token-row]');
                        if (row) row.classList.add('is-revoked');
                        const statusBadge = row ? row.querySelector('.badge') : null;
                        if (statusBadge) {
                            statusBadge.className = 'badge bg-secondary';
                            statusBadge.textContent = '已撤销';
                        }
                        button.textContent = '已撤销';
                        if (hdhiveSymediaRelayManageResult) {
                            hdhiveSymediaRelayManageResult.textContent = data.message || 'Token 已撤销';
                            hdhiveSymediaRelayManageResult.className = 'form-text mt-1 text-success';
                        }
                    } else {
                        button.disabled = false;
                        button.textContent = oldText;
                        if (hdhiveSymediaRelayManageResult) {
                            hdhiveSymediaRelayManageResult.textContent = (data && data.message) ? data.message : '撤销 Token 失败';
                            hdhiveSymediaRelayManageResult.className = 'form-text mt-1 text-danger';
                        }
                    }
                } catch (err) {
                    button.disabled = false;
                    button.textContent = oldText;
                    if (hdhiveSymediaRelayManageResult) {
                        hdhiveSymediaRelayManageResult.textContent = `撤销 Token 失败: ${err.message}`;
                        hdhiveSymediaRelayManageResult.className = 'form-text mt-1 text-danger';
                    }
                }
            });
        });

        const test115UploadChainBtn = document.getElementById('test115UploadChainBtn');
        const test115UploadChainResult = document.getElementById('test115UploadChainResult');
        const cookie115Input = document.getElementById('cookie_115');
        const target115CidInput = document.getElementById('target_115_cid');
        if (test115UploadChainBtn && test115UploadChainResult) {
            test115UploadChainBtn.addEventListener('click', async () => {
                const cookie115 = (cookie115Input && cookie115Input.value ? cookie115Input.value : '').trim();
                const target115Cid = (target115CidInput && target115CidInput.value ? target115CidInput.value : '').trim();
                test115UploadChainBtn.disabled = true;
                test115UploadChainResult.className = 'form-text mt-2 text-muted';
                test115UploadChainResult.textContent = '正在检测 115 上传链路...';
                try {
                    const response = await fetch((EC_BOOT.test115UploadChainUrl || '/api/115/test_upload_chain'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ cookie_115: cookie115, target_115_cid: target115Cid })
                    });
                    const data = await response.json();
                    if (data.success) {
                        test115UploadChainResult.className = 'form-text mt-2 text-success';
                        const sourceText = data.credential_source ? `（凭证来源: ${data.credential_source}）` : '';
                        test115UploadChainResult.textContent = `${data.message || '上传链路可用'}${sourceText}`;
                    } else {
                        test115UploadChainResult.className = 'form-text mt-2 text-danger';
                        const detail = data.error ? ` [${data.error}]` : '';
                        test115UploadChainResult.textContent = `${data.message || '上传链路检测失败'}${detail}`;
                    }
                } catch (err) {
                    test115UploadChainResult.className = 'form-text mt-2 text-danger';
                    test115UploadChainResult.textContent = `检测失败: ${err.message}`;
                } finally {
                    test115UploadChainBtn.disabled = false;
                }
            });
        }

        // --- 115 目录浏览器（浏览选取 CID） ---
        const cid115Box = document.getElementById('cid115BrowserBox');
        if (cid115Box) {
            const state = {
                stack: [{ cid: '0', name: '根目录' }],
                targetInput: '',
                account: 'primary',
                cookieInput: '',
            };
            const elAccount = document.getElementById('cid115BrowserAccount');
            const elPath = document.getElementById('cid115BrowserPath');
            const elCid = document.getElementById('cid115BrowserCid');
            const elStatus = document.getElementById('cid115BrowserStatus');
            const elList = document.getElementById('cid115BrowserList');

            const currentNode = () => state.stack[state.stack.length - 1];
            const renderHeader = () => {
                elAccount.textContent = state.account === 'secondary' ? '副账号' : '主账号';
                elPath.textContent = '/' + state.stack.slice(1).map(n => n.name).join('/');
                elCid.textContent = currentNode().cid;
                document.getElementById('cid115BrowserUpBtn').disabled = state.stack.length <= 1;
            };

            const loadDirs = async () => {
                renderHeader();
                elStatus.className = 'form-text mb-1 text-muted';
                elStatus.textContent = '正在读取目录...';
                elList.innerHTML = '';
                const cookieEl = document.getElementById(state.cookieInput);
                try {
                    const response = await fetch((EC_BOOT.browse115DirsUrl || '/api/115/browse_dirs'), {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            cid: currentNode().cid,
                            account: state.account,
                            cookie: cookieEl && cookieEl.value ? cookieEl.value.trim() : '',
                        })
                    });
                    const data = await response.json();
                    if (!data.success) {
                        elStatus.className = 'form-text mb-1 text-danger';
                        elStatus.textContent = data.message || '读取目录失败';
                        return;
                    }
                    const dirs = data.dirs || [];
                    elStatus.textContent = dirs.length ? `共 ${dirs.length} 个子目录，点击进入` : '该目录下没有子目录';
                    dirs.forEach(d => {
                        const btn = document.createElement('button');
                        btn.type = 'button';
                        btn.className = 'list-group-item list-group-item-action d-flex justify-content-between align-items-center py-1';
                        const nameWrap = document.createElement('span');
                        const icon = document.createElement('i');
                        icon.className = 'bi bi-folder me-1';
                        nameWrap.appendChild(icon);
                        nameWrap.appendChild(document.createTextNode(d.name || ''));
                        const cidCode = document.createElement('code');
                        cidCode.className = 'text-muted';
                        cidCode.textContent = d.cid || '';
                        btn.appendChild(nameWrap);
                        btn.appendChild(cidCode);
                        btn.addEventListener('click', () => {
                            state.stack.push({ cid: d.cid, name: d.name });
                            loadDirs();
                        });
                        elList.appendChild(btn);
                    });
                } catch (err) {
                    elStatus.className = 'form-text mb-1 text-danger';
                    elStatus.textContent = `读取失败: ${err.message}`;
                }
            };

            document.querySelectorAll('.cid115-browse-btn').forEach(btn => {
                btn.addEventListener('click', () => {
                    state.targetInput = btn.dataset.targetInput;
                    state.account = btn.dataset.account || 'primary';
                    state.cookieInput = btn.dataset.cookieInput || '';
                    state.stack = [{ cid: '0', name: '根目录' }];
                    cid115Box.style.display = '';
                    loadDirs();
                    cid115Box.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
                });
            });
            document.getElementById('cid115BrowserUpBtn').addEventListener('click', () => {
                if (state.stack.length > 1) {
                    state.stack.pop();
                    loadDirs();
                }
            });
            document.getElementById('cid115BrowserPickBtn').addEventListener('click', () => {
                const input = document.getElementById(state.targetInput);
                if (input) {
                    input.value = currentNode().cid;
                    input.classList.add('border-success');
                    setTimeout(() => input.classList.remove('border-success'), 1200);
                }
                cid115Box.style.display = 'none';
            });
            document.getElementById('cid115BrowserCloseBtn').addEventListener('click', () => {
                cid115Box.style.display = 'none';
            });
        }

        const huangguoStatusBox = document.getElementById('huangguoShortDramaStatus');
        async function pollHuangguoStatus() {
            stopHuangguoPoll();
            if (!huangguoStatusBox || !isPanelVisible('section-huangguo-short-drama')) return;
            try {
                const response = await fetch((EC_BOOT.huangguoShortDramaStatusUrl || '/api/huangguo-short-drama/status'), { cache: 'no-store' });
                if (response.ok) {
                    const state = await response.json();
                    const summary = state.last_summary || {};
                    const progress = state.progress || {};
                    const status = state.running ? '运行中' : (state.enabled ? '已启用' : '未启用');
                    const total = Number(progress.total || 0);
                    const processed = Number(progress.processed || 0);
                    const currentIndex = Number(progress.current_index || 0);
                    const currentPercent = Number(progress.current_percent || 0);
                    const batchDone = total ? Math.min(100, ((processed + (state.running ? currentPercent / 100 : 0)) / total) * 100) : 0;
                    const phaseLabel = {
                        fetching: '抓取栏目', preparing: '整理候选', downloading: '下载中',
                        completed: '已完成', error: '出错', idle: '空闲'
                    }[progress.phase] || progress.phase || '空闲';
                    const speed = progress.speed ? ` · 速度 ${progress.speed}` : '';
                    const eta = progress.eta ? ` · 剩余 ${progress.eta}` : '';
                    const current = progress.current_title ? ` · 当前：${progress.current_title}` : '';
                    const lines = [
                        `运行状态：${status}`,
                        `实时进度：${phaseLabel}${total ? ` · 批次 ${processed}/${total}（${batchDone.toFixed(1)}%）` : ''}`,
                        ...(state.running && total ? [`当前文件：${currentIndex}/${total} · ${currentPercent.toFixed(1)}%${speed}${eta}${current}`] : []),
                        `上次执行：${state.last_run_at || '暂无'}${state.last_message ? ` · ${state.last_message}` : ''}`,
                        `最近统计：抓取 ${summary.series || 0} 部内容，发现 ${summary.discovered || 0} 集，海报新增 ${summary.covers_downloaded || 0}，下载 ${summary.downloaded || 0}，跳过 ${summary.skipped || 0}，失败 ${summary.failed || 0}`,
                        ...(progress.stale_markers_removed ? [`本轮清理残留标记：${progress.stale_markers_removed} 个`] : []),
                        `下次执行：${state.next_run_at || '暂无'}`,
                    ];
                    huangguoStatusBox.textContent = lines.join('\n');
                }
            } catch (err) {
                // Status is informational; keep the last rendered state on transient failures.
            }
            if (isPanelVisible('section-huangguo-short-drama')) {
                huangguoStatusTimer = window.setTimeout(pollHuangguoStatus, 5000);
            }
        }

        const syncFromLocationHash = () => {
            const hashId = window.location.hash ? window.location.hash.slice(1) : '';
            if (hashId && document.getElementById(hashId)) {
                showPanel(hashId, false);
            } else {
                showHub(false);
            }
        };
        window.addEventListener('popstate', syncFromLocationHash);
        window.addEventListener('hashchange', syncFromLocationHash);
        syncFromLocationHash();
    });
