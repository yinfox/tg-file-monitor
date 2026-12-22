const _cfgBootNode = document.getElementById('configPageBootData');
const CFG_BOOT = _cfgBootNode ? JSON.parse(_cfgBootNode.textContent || '{}') : {};

let currentInputId = '';
let currentBrowsePath = '';
let selectedDirectory = '';
let dirBrowserModalInstance;
let restrictedEditorModalInstance;
let activeStatusFilter = 'all';

const LEGACY_EXT_HASH_MAP = {
    '#section-services': '#section-startup',
    '#section-bot': '#section-bot',
    '#startupScanCollapse': '#section-startup',
    '#hdhiveSettingsCollapse': '#section-hdhive',
    '#selfServiceSettingsCollapse': '#section-self-service',
};

function getElementsByGroup(selector, groupName) {
    return Array.from(document.querySelectorAll(selector)).filter(
        (el) => (el.dataset.group || '') === groupName
    );
}

function openDirBrowser(inputId) {
    currentInputId = inputId;
    const inputEl = document.getElementById(inputId);
    currentBrowsePath = (inputEl && inputEl.value) || (CFG_BOOT.allowedBrowsePath || '/');
    loadDirectory(currentBrowsePath);
    if (dirBrowserModalInstance) dirBrowserModalInstance.show();
}

function showDirTreeAlert(dirTree, message) {
    if (!dirTree) return;
    dirTree.innerHTML = '';
    const alertEl = document.createElement('div');
    alertEl.className = 'alert alert-danger';
    alertEl.textContent = message;
    dirTree.appendChild(alertEl);
}

async function loadDirectory(path) {
    const dirTree = document.getElementById('dirTree');
    const selectedDirDisplay = document.getElementById('selectedDirDisplay');
    const selectDirBtn = document.getElementById('selectDirBtn');

    currentBrowsePath = path;
    selectedDirectory = path;
    if (selectedDirDisplay) selectedDirDisplay.textContent = `当前选择: ${selectedDirectory}`;
    if (dirTree) dirTree.innerHTML = '<div class="text-center p-3">加载中...</div>';

    try {
        const response = await fetch('/api/browse_dir', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ path: path })
        });
        const data = await response.json();

        if (!dirTree) return;
        if (!response.ok) {
            showDirTreeAlert(dirTree, data.error || '加载目录失败');
            return;
        }

        dirTree.innerHTML = '';
        const currentPathItem = document.createElement('a');
        currentPathItem.href = '#';
        currentPathItem.classList.add('list-group-item', 'list-group-item-action', 'active');
        currentPathItem.innerHTML = '<i class="bi bi-folder-check me-2"></i>';
        currentPathItem.appendChild(document.createTextNode(`(当前目录) ${path}`));
        currentPathItem.onclick = (e) => {
            e.preventDefault();
            selectedDirectory = path;
            if (selectedDirDisplay) selectedDirDisplay.textContent = `当前选择: ${selectedDirectory}`;
            dirTree.querySelectorAll('.list-group-item').forEach((item) => item.classList.remove('active'));
            currentPathItem.classList.add('active');
        };
        dirTree.appendChild(currentPathItem);

        const separator = path.includes('/') ? '/' : '\\';
        const lastSlashIndex = path.lastIndexOf(separator);
        let parentPath = '';
        if (lastSlashIndex === 0) {
            parentPath = separator;
        } else if (lastSlashIndex > 0) {
            parentPath = path.substring(0, lastSlashIndex);
        }

        if (path !== separator && parentPath) {
            const parentPathItem = document.createElement('a');
            parentPathItem.href = '#';
            parentPathItem.classList.add('list-group-item', 'list-group-item-action');
            parentPathItem.innerHTML = '<i class="bi bi-folder-symlink me-2"></i>.. (上级目录)';
            parentPathItem.onclick = (e) => {
                e.preventDefault();
                loadDirectory(parentPath);
            };
            dirTree.appendChild(parentPathItem);
        }

        (data.items || []).forEach((item) => {
            if (item.type !== 'dir') return;
            const listItem = document.createElement('a');
            listItem.href = '#';
            listItem.classList.add('list-group-item', 'list-group-item-action');
            listItem.innerHTML = '<i class="bi bi-folder-fill me-2"></i>';
            listItem.appendChild(document.createTextNode(item.name));
            listItem.onclick = (e) => {
                e.preventDefault();
                loadDirectory(item.path);
            };
            listItem.ondblclick = (e) => {
                e.preventDefault();
                selectedDirectory = item.path;
                if (selectDirBtn) selectDirBtn.click();
            };
            dirTree.appendChild(listItem);
        });
    } catch (error) {
        showDirTreeAlert(dirTree, `请求错误: ${error.message}`);
    }
}

function syncForwardTypesVisibility() {
    const modeInput = document.getElementById('channel_mode');
    const mode = modeInput ? modeInput.value : 'forward';
    const forwardAllCb = document.getElementById('forward_all_types');
    const typesList = document.getElementById('editorMonitorTypesList');
    if (!typesList) return;
    const hideList = mode === 'forward' && Boolean(forwardAllCb && forwardAllCb.checked);
    typesList.classList.toggle('d-none', hideList);
    typesList.querySelectorAll('input[name="monitor_types"]').forEach((cb) => {
        const hiddenTextInDownload = mode === 'download' && cb.id === 'monitor_text';
        cb.disabled = hideList || hiddenTextInDownload;
    });
}

function updateEditorFoldBadges() {
    const filterBadge = document.getElementById('editorFilterBadge');
    if (filterBadge) {
        const useDrama = document.getElementById('use_drama_library');
        const forceForward = document.getElementById('force_forward_all');
        const black = document.getElementById('blacklist_keywords');
        const white = document.getElementById('whitelist_keywords');
        const hasCustom = Boolean(
            (useDrama && !useDrama.checked)
            || (forceForward && forceForward.checked)
            || (black && black.value.trim())
            || (white && white.value.trim())
        );
        filterBadge.textContent = hasCustom ? '已配置' : '默认';
        filterBadge.classList.toggle('bg-primary', hasCustom);
        filterBadge.classList.toggle('text-white', hasCustom);
        filterBadge.classList.toggle('bg-light', !hasCustom);
        filterBadge.classList.toggle('text-dark', !hasCustom);
    }

    const transferBadge = document.getElementById('editorTransferBadge');
    if (transferBadge) {
        const cid = document.getElementById('offline_target_cid');
        const clean = document.getElementById('share_folder_clean_channel');
        const guangya = document.getElementById('guangya_use_message_title_channel');
        const hasOverride = Boolean(
            (cid && cid.value.trim())
            || (clean && clean.value.trim())
            || (guangya && !guangya.checked)
        );
        transferBadge.textContent = hasOverride ? '已覆写' : '默认';
        transferBadge.classList.toggle('bg-primary', hasOverride);
        transferBadge.classList.toggle('text-white', hasOverride);
        transferBadge.classList.toggle('bg-light', !hasOverride);
        transferBadge.classList.toggle('text-dark', !hasOverride);
    }
}

function setEditorMode(mode) {
    const nextMode = ['forward', 'download', 'both'].includes(mode) ? mode : 'forward';
    const modeInput = document.getElementById('channel_mode');
    if (modeInput) modeInput.value = nextMode;

    document.querySelectorAll('[data-channel-mode]').forEach((btn) => {
        const active = btn.dataset.channelMode === nextMode;
        btn.classList.toggle('active', active);
        btn.classList.toggle('btn-primary', active);
        btn.classList.toggle('btn-outline-secondary', !active);
        btn.setAttribute('aria-pressed', String(active));
    });

    const showForward = nextMode === 'forward' || nextMode === 'both';
    const showDownload = nextMode === 'download' || nextMode === 'both';

    const forwardTargetGroup = document.getElementById('editorForwardTargetGroup');
    const downloadDirGroup = document.getElementById('editorDownloadDirGroup');
    const forwardAllWrap = document.getElementById('editorForwardAllWrap');
    const forceForwardWrap = document.getElementById('editorForceForwardWrap');
    const transferFoldWrap = document.getElementById('editorTransferFoldWrap');
    const monitorTextWrap = document.getElementById('monitor_text_wrap');
    const targetInput = document.getElementById('target_user_ids_restricted');
    const dirInput = document.getElementById('download_directory');

    if (forwardTargetGroup) forwardTargetGroup.classList.toggle('d-none', !showForward);
    if (downloadDirGroup) downloadDirGroup.classList.toggle('d-none', !showDownload);
    if (forwardAllWrap) forwardAllWrap.classList.toggle('d-none', nextMode !== 'forward');
    if (forceForwardWrap) forceForwardWrap.classList.toggle('d-none', !showForward);
    if (transferFoldWrap) transferFoldWrap.classList.toggle('d-none', !showForward);
    if (monitorTextWrap) monitorTextWrap.classList.toggle('d-none', nextMode === 'download');
    const monitorTextCb = document.getElementById('monitor_text');
    if (nextMode === 'download' && monitorTextCb) {
        monitorTextCb.checked = false;
    }
    if (targetInput) targetInput.required = showForward;
    if (dirInput) dirInput.required = showDownload;

    syncForwardTypesVisibility();
    if (nextMode === 'download' || nextMode === 'both') {
        const enabledTypeBoxes = Array.from(
            document.querySelectorAll('#editorMonitorTypesList input[name="monitor_types"]')
        ).filter((cb) => !cb.disabled);
        if (enabledTypeBoxes.length > 0 && enabledTypeBoxes.every((cb) => !cb.checked)) {
            const videoCb = document.getElementById('monitor_video');
            if (videoCb && !videoCb.disabled) {
                videoCb.checked = true;
            }
        }
    }
    updateEditorFoldBadges();
}

function editRestricted(data) {
    const safeSetValue = (id, value) => {
        const el = document.getElementById(id);
        if (el) el.value = value ?? '';
    };
    const safeSetChecked = (id, checked) => {
        const el = document.getElementById(id);
        if (el) el.checked = Boolean(checked);
    };

    safeSetValue('old_restricted_channel_id', data.channel_id);
    safeSetValue('restricted_channel_id', data.channel_id);
    safeSetValue('group_name', data.group_name || '默认分组');
    safeSetValue('channel_name', data.channel_name || '');
    safeSetValue('download_directory', data.download_directory || '');
    safeSetValue('blacklist_keywords', (data.blacklist_keywords || []).join(', '));
    safeSetValue('whitelist_keywords', (data.whitelist_keywords || []).join(', '));
    safeSetValue('target_user_ids_restricted', (data.target_user_ids || []).join(', '));
    safeSetChecked('use_drama_library', data.use_drama_library !== false);
    safeSetChecked('guangya_use_message_title_channel', data.guangya_use_message_title !== false);
    safeSetValue('offline_target_cid', data.offline_target_cid || '');
    safeSetValue('share_folder_clean_channel', data.share_folder_clean || '');
    safeSetChecked('force_forward_all', data.force_forward_all);

    const hasDir = Boolean(String(data.download_directory || '').trim());
    const isForward = Boolean(data.keep_video_message || data.force_forward_all || data.forward_only);
    const isDownload = hasDir && !data.forward_only;
    const mode = (isDownload && isForward) ? 'both' : (isDownload ? 'download' : 'forward');

    const types = Array.isArray(data.monitor_types) ? data.monitor_types : [];
    const isAllForward = mode === 'forward' && (Boolean(data.forward_only) || types.includes('all') || types.length === 0);
    safeSetChecked('forward_all_types', isAllForward);
    safeSetChecked('monitor_video', types.includes('video'));
    safeSetChecked('monitor_photo', types.includes('photo'));
    safeSetChecked('monitor_audio', types.includes('audio'));
    safeSetChecked('monitor_text', types.includes('text'));

    setEditorMode(mode);

    const submitBtn = document.getElementById('add_restricted_btn');
    const cancelBtn = document.getElementById('cancel_edit_btn');
    if (submitBtn) {
        submitBtn.textContent = '保存修改';
        submitBtn.classList.remove('btn-success');
        submitBtn.classList.add('btn-primary');
    }
    if (cancelBtn) cancelBtn.style.display = 'inline-block';

    openRestrictedEditorModal(false);

    const channelIdInput = document.getElementById('restricted_channel_id');
    if (channelIdInput) {
        setTimeout(() => channelIdInput.focus(), 220);
    }
}

function openRestrictedEditorModal(resetForm = true) {
    if (resetForm) cancelEdit(true);
    if (restrictedEditorModalInstance) restrictedEditorModalInstance.show();
}

function cancelEdit(keepOpen = false) {
    const safeReset = (id) => {
        const el = document.getElementById(id);
        if (!el) return;
        if (el.type === 'checkbox') {
            el.checked = false;
        } else {
            el.value = '';
        }
    };
    const safeSetChecked = (id, checked) => {
        const el = document.getElementById(id);
        if (el) el.checked = Boolean(checked);
    };

    safeReset('old_restricted_channel_id');
    safeReset('restricted_channel_id');
    safeReset('download_directory');
    safeReset('channel_name');
    safeReset('blacklist_keywords');
    safeReset('whitelist_keywords');
    safeReset('target_user_ids_restricted');
    safeSetChecked('use_drama_library', true);
    safeSetChecked('guangya_use_message_title_channel', true);
    safeReset('offline_target_cid');
    safeReset('share_folder_clean_channel');
    safeReset('force_forward_all');

    const groupEl = document.getElementById('group_name');
    if (groupEl) groupEl.value = '默认分组';

    safeSetChecked('forward_all_types', true);
    safeSetChecked('monitor_video', true);
    safeSetChecked('monitor_photo', false);
    safeSetChecked('monitor_audio', false);
    safeSetChecked('monitor_text', false);

    const filterFold = document.getElementById('editorFilterFold');
    const transferFold = document.getElementById('editorTransferFold');
    if (filterFold) filterFold.open = false;
    if (transferFold) transferFold.open = false;

    setEditorMode('forward');

    const submitBtn = document.getElementById('add_restricted_btn');
    const cancelBtn = document.getElementById('cancel_edit_btn');
    if (submitBtn) {
        submitBtn.textContent = '确认添加监控';
        submitBtn.classList.remove('btn-primary');
        submitBtn.classList.add('btn-success');
    }
    if (cancelBtn) cancelBtn.style.display = 'none';

    if (!keepOpen && restrictedEditorModalInstance) restrictedEditorModalInstance.hide();
}

// --- Bulk Action Logic ---
function isChannelRowVisible(checkbox) {
    if (!checkbox) return false;
    const row = checkbox.closest('.channel-item');
    if (row && row.classList.contains('d-none')) return false;
    const group = checkbox.closest('.accordion-item');
    if (group && group.classList.contains('d-none')) return false;
    return true;
}

function getVisibleSelectedCheckboxes() {
    return Array.from(document.querySelectorAll('.item-checkbox:checked')).filter(isChannelRowVisible);
}

function toggleGroup(checkbox, event) {
    if (event && typeof event.stopPropagation === 'function') event.stopPropagation();
    const groupName = checkbox.dataset.group || '';
    const items = getElementsByGroup('.item-checkbox', groupName);
    items.forEach((item) => {
        if (!isChannelRowVisible(item)) return;
        item.checked = checkbox.checked;
    });
    updateBulkUI();
}

function updateBulkUI() {
    const selected = getVisibleSelectedCheckboxes();
    const bulkBar = document.getElementById('bulkActionBar');
    const countBadge = document.getElementById('selectedCountBadge');

    if (bulkBar && countBadge) {
        if (selected.length > 0) {
            bulkBar.style.display = 'block';
            countBadge.style.display = 'inline-block';
            countBadge.textContent = `已选 ${selected.length}`;
        } else {
            bulkBar.style.display = 'none';
            countBadge.style.display = 'none';
        }
    }

    document.querySelectorAll('.group-checkbox').forEach((groupCb) => {
        const groupName = groupCb.dataset.group || '';
        const groupItems = getElementsByGroup('.item-checkbox', groupName).filter(isChannelRowVisible);
        const checkedCount = groupItems.filter((item) => item.checked).length;
        groupCb.checked = groupItems.length > 0 && checkedCount === groupItems.length;
        groupCb.indeterminate = checkedCount > 0 && checkedCount < groupItems.length;
    });
}

function confirmBulkDelete() {
    const selected = getVisibleSelectedCheckboxes();
    if (selected.length === 0) {
        alert('请先选择要删除的频道。');
        return;
    }
    if (confirm(`确定要彻底删除选中的 ${selected.length} 个监控任务吗？此操作不可撤销。`)) {
        submitBulkAction('delete');
    }
}

function submitBulkMove() {
    const selected = getVisibleSelectedCheckboxes();
    if (selected.length === 0) {
        alert('请先选择要移动的频道。');
        return;
    }
    const selectEl = document.getElementById('bulkTargetGroupSelect')
        || document.querySelector('select[name="target_group"]');
    if (!selectEl) return;
    let target = selectEl.value;
    if (!target) {
        alert('请选择目标分组。');
        return;
    }
    if (target === 'NEW_GROUP') {
        const input = prompt('请输入新分组名称:');
        if (!input || !input.trim()) return;
        target = input.trim();
        let existing = Array.from(selectEl.options).find((opt) => opt.value === target);
        if (!existing) {
            existing = document.createElement('option');
            existing.value = target;
            existing.text = target;
            selectEl.add(existing);
        }
        existing.selected = true;
    }
    submitBulkAction('move_group');
}

function submitBulkAction(subAction) {
    const selected = getVisibleSelectedCheckboxes();
    if (selected.length === 0) {
        alert('请先选择要操作的频道。');
        return;
    }
    const subActionInput = document.getElementById('bulkSubAction');
    const container = document.getElementById('selectedIdsContainer');
    const form = document.getElementById('bulkActionForm');
    if (!subActionInput || !container || !form) return;

    subActionInput.value = subAction;
    container.innerHTML = '';
    selected.forEach((cb) => {
        const hiddenInput = document.createElement('input');
        hiddenInput.type = 'hidden';
        hiddenInput.name = 'selected_ids';
        hiddenInput.value = cb.value;
        container.appendChild(hiddenInput);
    });
    form.submit();
}

function clearSelection() {
    document.querySelectorAll('.item-checkbox, .group-checkbox').forEach((cb) => {
        cb.checked = false;
        cb.indeterminate = false;
    });
    updateBulkUI();
}

// --- Channel Search / Status Filter / Expand All ---
function updateToggleAllGroupsButton() {
    const toggleBtn = document.getElementById('toggleAllGroupsBtn');
    if (!toggleBtn) return;
    const visibleGroups = Array.from(document.querySelectorAll('#channelAccordion .accordion-item'))
        .filter((item) => !item.classList.contains('d-none'));
    const allOpen = visibleGroups.length > 0 && visibleGroups.every((item) => {
        const col = item.querySelector('.accordion-collapse');
        return col && col.classList.contains('show');
    });
    toggleBtn.dataset.expanded = allOpen ? 'true' : 'false';
    toggleBtn.innerHTML = allOpen
        ? '<i class="bi bi-arrows-collapse me-1"></i>全部折叠'
        : '<i class="bi bi-arrows-expand me-1"></i>全部展开';
}

function applyChannelFilter() {
    const searchInput = document.getElementById('channelSearchInput');
    const query = (searchInput ? searchInput.value : '').trim().toLowerCase();
    const isFiltering = Boolean(query) || activeStatusFilter !== 'all';
    const accordionItems = Array.from(document.querySelectorAll('#channelAccordion .accordion-item'));
    let visibleTotal = 0;

    accordionItems.forEach((groupEl) => {
        const rows = Array.from(groupEl.querySelectorAll('.channel-item'));
        let groupMatches = 0;
        rows.forEach((row) => {
            const matchesQuery = !query || (row.dataset.search || '').includes(query);
            const matchesStatus = activeStatusFilter === 'all'
                || (activeStatusFilter === 'enabled' && row.dataset.enabled === '1')
                || (activeStatusFilter === 'paused' && row.dataset.enabled === '0');
            const show = matchesQuery && matchesStatus;
            row.classList.toggle('d-none', !show);
            if (!show) {
                const rowCheckbox = row.querySelector('.item-checkbox');
                if (rowCheckbox) rowCheckbox.checked = false;
            }
            if (show) {
                groupMatches += 1;
                visibleTotal += 1;
            }
        });
        groupEl.classList.toggle('d-none', groupMatches === 0);
        const badge = groupEl.querySelector('.group-count-badge');
        if (badge) badge.textContent = isFiltering ? `${groupMatches}/${rows.length}` : String(rows.length);
        if (isFiltering && groupMatches > 0) {
            const collapseEl = groupEl.querySelector('.accordion-collapse');
            if (collapseEl && window.bootstrap && window.bootstrap.Collapse) {
                window.bootstrap.Collapse.getOrCreateInstance(collapseEl, { toggle: false }).show();
            }
        }
    });

    const visibleBadge = document.getElementById('visibleCountBadge');
    const totalCount = document.querySelectorAll('#channelAccordion .channel-item').length;
    if (visibleBadge) {
        visibleBadge.textContent = isFiltering ? `${visibleTotal}/${totalCount}` : String(totalCount);
    }
    const emptyEl = document.getElementById('channelFilterEmpty');
    if (emptyEl) emptyEl.classList.toggle('d-none', visibleTotal > 0 || totalCount === 0);
    updateBulkUI();
    updateToggleAllGroupsButton();
}

async function fetchTitle(channelId, btnEl, targetInputId = null) {
    if (!channelId) {
        alert('请先输入频道 ID');
        return;
    }
    const icon = btnEl.querySelector('i');
    const originalClass = icon ? icon.className : '';
    if (icon) icon.className = 'bi bi-arrow-repeat spin';
    btnEl.disabled = true;

    try {
        const response = await fetch('/api/get_channel_info', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ channel_id: channelId })
        });
        const contentType = response.headers.get('content-type') || '';
        if (!contentType.includes('application/json')) {
            throw new Error('服务器返回了非 JSON 格式的内容（可能是登录过期或服务器错误）');
        }
        const data = await response.json();
        if (data.success) {
            if (targetInputId) {
                const input = document.getElementById(targetInputId);
                if (input) input.value = data.title;
                alert(`获取成功: ${data.title}`);
            } else {
                alert(`频道名称是: ${data.title}\n点击“编辑”按钮并保存即可更新到列表。`);
            }
        } else {
            alert(`获取失败: ${data.error || '未知错误'}`);
        }
    } catch (err) {
        alert(`请求错误: ${err.message}`);
    } finally {
        if (icon) icon.className = originalClass;
        btnEl.disabled = false;
    }
}

function showAllGroups(input) {
    input.setAttribute('autocomplete', 'off');
    if (input.value === '') {
        input.value = ' ';
        setTimeout(() => { if (input.value === ' ') input.value = ''; }, 1);
    }
}

document.addEventListener('DOMContentLoaded', function () {
    const legacyTarget = LEGACY_EXT_HASH_MAP[window.location.hash];
    if (legacyTarget && CFG_BOOT.extensionConfigUrl) {
        window.location.replace(`${CFG_BOOT.extensionConfigUrl}${legacyTarget}`);
        return;
    }

    const dirBrowserModalEl = document.getElementById('dirBrowserModal');
    if (dirBrowserModalEl) {
        dirBrowserModalInstance = new bootstrap.Modal(dirBrowserModalEl);
    }

    const restrictedEditorModalEl = document.getElementById('restrictedEditorModal');
    const editorSection = document.getElementById('section-editor');
    const editorCard = editorSection ? editorSection.querySelector('.card') : null;
    const editorModalBody = document.getElementById('restrictedEditorModalBody');
    if (restrictedEditorModalEl) {
        restrictedEditorModalInstance = new bootstrap.Modal(restrictedEditorModalEl);
        if (editorCard && editorModalBody && !editorModalBody.contains(editorCard)) {
            editorModalBody.appendChild(editorCard);
        }
        restrictedEditorModalEl.addEventListener('hidden.bs.modal', function () {
            cancelEdit(true);
        });
    }

    const selectDirBtn = document.getElementById('selectDirBtn');
    if (selectDirBtn) {
        selectDirBtn.addEventListener('click', () => {
            if (selectedDirectory) {
                const inputEl = document.getElementById(currentInputId);
                if (inputEl) inputEl.value = selectedDirectory;
                if (dirBrowserModalInstance) dirBrowserModalInstance.hide();
            } else {
                alert('请选择一个目录。');
            }
        });
    }

    const groupContainer = document.getElementById('channelAccordion');
    if (groupContainer && typeof Sortable === 'function') {
        new Sortable(groupContainer, {
            animation: 150,
            handle: '.group-drag-handle',
            ghostClass: 'sortable-ghost',
            onEnd: function () {
                const groups = [];
                document.querySelectorAll('#channelAccordion .accordion-item').forEach((item) => {
                    const groupName = item.dataset.group;
                    if (groupName) groups.push(groupName);
                });
                fetch('/config', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
                    body: `action=reorder_groups&group_order=${encodeURIComponent(JSON.stringify(groups))}`
                })
                    .then(async (response) => {
                        const contentType = response.headers.get('content-type') || '';
                        if (!contentType.includes('application/json')) {
                            throw new Error('服务器返回了非 JSON 格式的内容（可能是登录过期或服务器错误）');
                        }
                        const data = await response.json();
                        if (!response.ok || data.success === false) {
                            throw new Error(data.error || `HTTP ${response.status}`);
                        }
                    })
                    .catch((err) => {
                        console.error('更新分组顺序失败:', err);
                        alert(`更新分组顺序失败: ${err.message || '请刷新页面后重试'}`);
                    });
            }
        });
    }

    document.addEventListener('click', function (e) {
        const btn = e.target.closest('.edit-btn');
        if (!btn) return;
        try {
            const data = JSON.parse(btn.getAttribute('data-entry'));
            editRestricted(data);
        } catch (error) {
            console.error('编辑失败:', error);
            alert('编辑失败，请检查浏览器控制台');
        }
    });

    document.querySelectorAll('[data-channel-mode]').forEach((btn) => {
        btn.addEventListener('click', () => setEditorMode(btn.dataset.channelMode || 'forward'));
    });

    const forwardAllCb = document.getElementById('forward_all_types');
    if (forwardAllCb) {
        forwardAllCb.addEventListener('change', () => {
            if (!forwardAllCb.checked) {
                const typeBoxes = Array.from(document.querySelectorAll('#editorMonitorTypesList input[name="monitor_types"]'));
                if (typeBoxes.every((cb) => !cb.checked)) {
                    const textCb = document.getElementById('monitor_text');
                    if (textCb) textCb.checked = true;
                }
            }
            syncForwardTypesVisibility();
        });
    }

    [
        'use_drama_library',
        'force_forward_all',
        'blacklist_keywords',
        'whitelist_keywords',
        'offline_target_cid',
        'share_folder_clean_channel',
        'guangya_use_message_title_channel'
    ].forEach((id) => {
        const el = document.getElementById(id);
        if (!el) return;
        const evt = (el.type === 'text' || el.tagName === 'TEXTAREA') ? 'input' : 'change';
        el.addEventListener(evt, updateEditorFoldBadges);
    });

    const searchInput = document.getElementById('channelSearchInput');
    if (searchInput) {
        searchInput.addEventListener('input', applyChannelFilter);
    }

    const statusButtons = Array.from(document.querySelectorAll('[data-channel-status]'));
    statusButtons.forEach((btn) => {
        btn.addEventListener('click', () => {
            activeStatusFilter = btn.dataset.channelStatus || 'all';
            statusButtons.forEach((item) => {
                const active = item === btn;
                item.classList.toggle('active', active);
                item.classList.toggle('btn-primary', active);
                item.classList.toggle('btn-outline-secondary', !active);
                item.setAttribute('aria-pressed', String(active));
            });
            applyChannelFilter();
        });
    });

    const toggleAllBtn = document.getElementById('toggleAllGroupsBtn');
    if (toggleAllBtn) {
        toggleAllBtn.addEventListener('click', () => {
            const expand = toggleAllBtn.dataset.expanded !== 'true';
            document.querySelectorAll('#channelAccordion .accordion-item').forEach((item) => {
                if (item.classList.contains('d-none')) return;
                const col = item.querySelector('.accordion-collapse');
                if (!col || !window.bootstrap || !window.bootstrap.Collapse) return;
                const instance = window.bootstrap.Collapse.getOrCreateInstance(col, { toggle: false });
                if (expand) instance.show();
                else instance.hide();
            });
            toggleAllBtn.dataset.expanded = expand ? 'true' : 'false';
            toggleAllBtn.innerHTML = expand
                ? '<i class="bi bi-arrows-collapse me-1"></i>全部折叠'
                : '<i class="bi bi-arrows-expand me-1"></i>全部展开';
        });
    }

    document.querySelectorAll('#channelAccordion .accordion-collapse').forEach((col) => {
        col.addEventListener('shown.bs.collapse', updateToggleAllGroupsButton);
        col.addEventListener('hidden.bs.collapse', updateToggleAllGroupsButton);
    });

    document.querySelectorAll('[data-settings-jump]').forEach((link) => {
        link.addEventListener('click', (event) => {
            if (link.getAttribute('href') === '#section-editor') {
                event.preventDefault();
                openRestrictedEditorModal(true);
            }
        });
    });

    if (window.location.hash === '#section-editor') {
        window.setTimeout(() => openRestrictedEditorModal(true), 80);
    }

    updateBulkUI();
    setEditorMode('forward');
    updateToggleAllGroupsButton();
});
