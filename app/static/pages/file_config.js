const _fcBootNode = document.getElementById('fileConfigBootData');
const FC_BOOT = _fcBootNode ? JSON.parse(_fcBootNode.textContent || '{}') : {};

let currentInputId = '';
let selectedDirectory = '';
let dirBrowserModalInstance;
let fileTaskEditorModalInstance;
let browser115ModalInstance;
let browser115InputId = '';
let browser115Account = 'primary';
let browser115Current = { cid: '0', name: '根目录' };
let browser115Stack = [];
let activeFileStatusFilter = 'all';

const LEGACY_FILE_HASH_MAP = {
    '#section-global': () => FC_BOOT.fileGlobalUrl || '/file_config/global',
    '#section-storage': () => `${FC_BOOT.extensionConfigUrl || '/extension_config'}#section-storage`,
    '#section-risk': () => `${FC_BOOT.extensionConfigUrl || '/extension_config'}#section-risk`,
};

function appendListButton(container, label, iconClass, onClick, isActive = false, onDblClick = null) {
    const item = document.createElement('button');
    item.type = 'button';
    item.className = 'list-group-item list-group-item-action';
    if (isActive) item.classList.add('active');
    const icon = document.createElement('i');
    icon.className = `${iconClass} me-2`;
    item.appendChild(icon);
    item.appendChild(document.createTextNode(label));
    item.addEventListener('click', onClick);
    if (onDblClick) item.addEventListener('dblclick', onDblClick);
    container.appendChild(item);
    return item;
}

async function readJsonResponse(response) {
    const text = await response.text();
    if (!text) return {};
    try {
        return JSON.parse(text);
    } catch (_error) {
        return { error: `服务器返回非 JSON 响应（HTTP ${response.status}）` };
    }
}

function showTreeAlert(container, message) {
    container.innerHTML = '';
    const alertBox = document.createElement('div');
    alertBox.className = 'alert alert-danger mb-0';
    alertBox.textContent = message;
    container.appendChild(alertBox);
}

function open115Browser(inputId, accountSelectId) {
    browser115InputId = inputId;
    browser115Account = document.getElementById(accountSelectId)?.value || 'primary';
    browser115Stack = [];
    load115Directory('0', '根目录');
    if (browser115ModalInstance) browser115ModalInstance.show();
}

async function load115Directory(cid, name) {
    const tree = document.getElementById('browser115Tree');
    const selectedEl = document.getElementById('browser115Selected');
    if (!tree) return;
    tree.innerHTML = '<div class="text-center p-3">加载中...</div>';
    try {
        const response = await fetch('/api/115/browse', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ account: browser115Account, cid })
        });
        const data = await readJsonResponse(response);
        if (!response.ok) {
            showTreeAlert(tree, data.error || '目录读取失败');
            return;
        }
        browser115Current = { cid: data.cid || cid, name };
        if (selectedEl) selectedEl.textContent = `当前：${name} (CID ${browser115Current.cid})`;
        tree.innerHTML = '';
        if (browser115Stack.length) {
            appendListButton(tree, '上一级', 'bi bi-arrow-up', () => {
                const parent = browser115Stack.pop();
                load115Directory(parent.cid, parent.name);
            });
        }
        (data.items || []).forEach((item) => {
            appendListButton(tree, item.name || '', 'bi bi-folder', () => {
                browser115Stack.push(browser115Current);
                load115Directory(item.cid, item.name);
            });
        });
    } catch (error) {
        showTreeAlert(tree, `请求错误: ${error.message}`);
    }
}

function openDirBrowser(inputId) {
    currentInputId = inputId;
    const label = document.getElementById('dirBrowserModalLabel');
    if (label) label.textContent = '选择本地目录';
    const inputEl = document.getElementById(inputId);
    const startPath = (inputEl && inputEl.value) || (FC_BOOT.allowedBrowsePath || '/');
    loadDirectory(startPath);
    if (dirBrowserModalInstance) dirBrowserModalInstance.show();
}

async function loadDirectory(path) {
    const dirTree = document.getElementById('dirTree');
    const selectedDirDisplay = document.getElementById('selectedDirDisplay');
    const selectDirBtn = document.getElementById('selectDirBtn');

    selectedDirectory = path;
    if (selectedDirDisplay) selectedDirDisplay.textContent = `当前选择: ${selectedDirectory}`;
    if (dirTree) dirTree.innerHTML = '<div class="text-center p-3">加载中...</div>';

    try {
        const response = await fetch('/api/browse_dir', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ path })
        });
        const data = await readJsonResponse(response);
        if (!dirTree) return;
        if (!response.ok) {
            showTreeAlert(dirTree, data.error || '加载目录失败');
            return;
        }

        dirTree.innerHTML = '';
        const currentBtn = appendListButton(
            dirTree,
            `(当前目录) ${path}`,
            'bi bi-folder-check',
            () => {
                selectedDirectory = path;
                if (selectedDirDisplay) selectedDirDisplay.textContent = `当前选择: ${selectedDirectory}`;
                dirTree.querySelectorAll('.list-group-item').forEach((el) => el.classList.remove('active'));
                currentBtn.classList.add('active');
            },
            selectedDirectory === path
        );

        const separator = path.includes('/') ? '/' : '\\';
        const lastSlashIndex = path.lastIndexOf(separator);
        let parentPath = '';
        if (lastSlashIndex === 0) parentPath = separator;
        else if (lastSlashIndex > 0) parentPath = path.substring(0, lastSlashIndex);

        if (path !== separator && parentPath) {
            appendListButton(dirTree, '.. (上级目录)', 'bi bi-folder-symlink', () => {
                loadDirectory(parentPath);
            });
        }

        (data.items || []).forEach((item) => {
            if (item.type !== 'dir') return;
            appendListButton(
                dirTree,
                item.name || '',
                'bi bi-folder-fill',
                () => loadDirectory(item.path),
                false,
                () => {
                    selectedDirectory = item.path;
                    if (selectDirBtn) selectDirBtn.click();
                }
            );
        });
    } catch (error) {
        if (dirTree) showTreeAlert(dirTree, `请求错误: ${error.message}`);
    }
}

function setBadgeState(badgeId, active, activeText = '已配置') {
    const badge = document.getElementById(badgeId);
    if (!badge) return;
    badge.textContent = active ? activeText : '默认';
    badge.classList.toggle('bg-primary', active);
    badge.classList.toggle('text-white', active);
    badge.classList.toggle('bg-light', !active);
    badge.classList.toggle('text-dark', !active);
}

function updateFileFoldBadges() {
    const val = (id) => (document.getElementById(id)?.value || '').trim();
    const checked = (id) => Boolean(document.getElementById(id)?.checked);

    const has115Custom = Boolean(
        val('source_cid')
        || val('target_cid')
        || val('source_115_account') === 'secondary'
        || val('target_115_account') === 'secondary'
        || !checked('enable_second_transfer')
        || !checked('enable_mid_copy_check')
        || checked('delete_source_after_transfer')
    );
    setBadgeState('file115FoldBadge', has115Custom, '已覆写');

    const hasOrganizeCustom = Boolean(
        val('sync_rename_rules')
        || val('sync_keyword_routes')
        || (parseInt(val('sync_min_file_size_mb') || '0', 10) > 0)
        || checked('sync_delete_small_files')
        || checked('sync_inherit_parent_name_for_alnum_single_file')
        || checked('sync_remove_empty_subdirs')
        || checked('sync_extract_rar')
    );
    setBadgeState('fileOrganizeFoldBadge', hasOrganizeCustom, '已配置');

    const hasTimingCustom = Boolean(
        (val('stable_time') || '10') !== '10'
        || (val('dir_stable_time') || '30') !== '30'
        || (val('mid_copy_check_interval') || '30') !== '30'
        || (val('mid_copy_chunk_size_mb') || '8') !== '8'
    );
    setBadgeState('fileTimingFoldBadge', hasTimingCustom, '已调整');
}

function resetFileTaskForm() {
    const safeSetValue = (id, value) => {
        const el = document.getElementById(id);
        if (el) el.value = value;
    };
    const safeSetChecked = (id, checked) => {
        const el = document.getElementById(id);
        if (el) el.checked = Boolean(checked);
    };

    safeSetValue('old_source_dir', '');
    safeSetValue('old_destination_dir', '');
    safeSetValue('old_action', '');
    safeSetValue('source_dir', '');
    safeSetValue('destination_dir', '');
    safeSetValue('action_type', 'copy');
    safeSetValue('stable_time', '10');
    safeSetValue('dir_stable_time', '30');
    safeSetValue('source_cid', '');
    safeSetValue('target_cid', '');
    safeSetValue('source_115_account', 'primary');
    safeSetValue('target_115_account', 'primary');
    safeSetValue('handle_duplicate', 'rename');
    safeSetValue('extension_whitelist', '');
    safeSetValue('extension_filter_mode', 'whitelist');
    safeSetValue('sync_rename_rules', '');
    safeSetValue('sync_keyword_routes', '');
    safeSetValue('sync_min_file_size_mb', '0');
    safeSetValue('mid_copy_check_interval', '30');
    safeSetValue('mid_copy_chunk_size_mb', '8');
    safeSetChecked('enable_second_transfer', true);
    safeSetChecked('enable_mid_copy_check', true);
    safeSetChecked('group_recordings_by_prefix', false);
    safeSetChecked('recursive_file_sync', false);
    safeSetChecked('sync_inherit_parent_name_for_alnum_single_file', false);
    safeSetChecked('delete_source_after_transfer', false);
    safeSetChecked('sync_delete_small_files', false);
    safeSetChecked('sync_remove_empty_subdirs', false);
    safeSetChecked('sync_extract_rar', false);

    ['file115Fold', 'fileOrganizeFold', 'fileTimingFold'].forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.open = false;
    });

    const btn = document.getElementById('add_file_task_btn');
    if (btn) {
        btn.textContent = '保存任务';
        btn.classList.remove('btn-primary');
        btn.classList.add('btn-success');
    }
    const cancelBtn = document.getElementById('cancel_file_task_btn');
    if (cancelBtn) cancelBtn.style.display = 'none';

    updateFileFoldBadges();
}

function openFileTaskEditorModal(resetForm = true) {
    if (resetForm) resetFileTaskForm();
    if (fileTaskEditorModalInstance) fileTaskEditorModalInstance.show();
}

function cancelFileTaskEdit() {
    resetFileTaskForm();
    if (fileTaskEditorModalInstance) fileTaskEditorModalInstance.hide();
}

function editFileTask(data) {
    const setValue = (id, value) => {
        const el = document.getElementById(id);
        if (el) el.value = value ?? '';
    };
    const setChecked = (id, checked) => {
        const el = document.getElementById(id);
        if (el) el.checked = Boolean(checked);
    };

    setValue('old_source_dir', data.source_dir || '');
    setValue('old_destination_dir', data.destination_dir || '');
    setValue('old_action', data.action || 'copy');
    setValue('source_dir', data.source_dir || '');
    setValue('destination_dir', data.destination_dir || '');
    setValue('action_type', data.action || 'copy');
    setValue('stable_time', data.stable_time || 10);
    setValue('dir_stable_time', data.dir_stable_time || 30);
    setValue('source_cid', data.source_cid || '');
    setValue('target_cid', data.target_cid || '');
    setValue('source_115_account', data.source_115_account || 'primary');
    setValue('target_115_account', data.target_115_account || 'primary');
    setValue('handle_duplicate', data.handle_duplicate || 'rename');
    const extensionWhitelist = Array.isArray(data.extension_whitelist)
        ? data.extension_whitelist.join(', ')
        : (data.extension_whitelist || data.allowed_extensions || '');
    setValue('extension_whitelist', extensionWhitelist);
    setValue('extension_filter_mode', data.extension_filter_mode || 'whitelist');
    const renameRules = Array.isArray(data.sync_rename_rules)
        ? data.sync_rename_rules.map((rule) => `${rule.pattern || ''} => ${rule.replacement || ''}`).join('\n')
        : (data.sync_rename_rules || '');
    setValue('sync_rename_rules', renameRules);
    const keywordRoutes = Array.isArray(data.sync_keyword_routes)
        ? data.sync_keyword_routes.map((rule) => `${rule.keyword || ''} => ${rule.destination || ''}`).join('\n')
        : (data.sync_keyword_routes || '');
    setValue('sync_keyword_routes', keywordRoutes);
    setValue('sync_min_file_size_mb', data.sync_min_file_size_bytes ? Math.floor(data.sync_min_file_size_bytes / (1024 * 1024)) : 0);
    setValue('mid_copy_check_interval', data.mid_copy_check_interval || 30);
    setValue('mid_copy_chunk_size_mb', data.mid_copy_chunk_size ? Math.max(1, Math.floor(data.mid_copy_chunk_size / (1024 * 1024))) : 8);
    setChecked('enable_second_transfer', data.enable_second_transfer !== false);
    setChecked('enable_mid_copy_check', data.enable_mid_copy_check !== false);
    setChecked('group_recordings_by_prefix', data.group_recordings_by_prefix === true);
    setChecked('recursive_file_sync', data.recursive_file_sync === true || data.incremental_directory_sync === true);
    setChecked('sync_inherit_parent_name_for_alnum_single_file', data.sync_inherit_parent_name_for_alnum_single_file === true);
    setChecked('delete_source_after_transfer', data.delete_source_after_transfer === true);
    setChecked('sync_delete_small_files', data.sync_delete_small_files === true);
    setChecked('sync_remove_empty_subdirs', data.sync_remove_empty_subdirs === true);
    setChecked('sync_extract_rar', data.sync_extract_rar === true);

    ['file115Fold', 'fileOrganizeFold', 'fileTimingFold'].forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.open = false;
    });
    updateFileFoldBadges();

    const btn = document.getElementById('add_file_task_btn');
    if (btn) {
        btn.textContent = '保存编辑任务';
        btn.classList.remove('btn-success');
        btn.classList.add('btn-primary');
    }
    const cancelBtn = document.getElementById('cancel_file_task_btn');
    if (cancelBtn) cancelBtn.style.display = 'inline-block';

    openFileTaskEditorModal(false);
    const sourceInput = document.getElementById('source_dir');
    if (sourceInput) setTimeout(() => sourceInput.focus(), 220);
}

function applyFileTaskFilter() {
    const searchInput = document.getElementById('fileTaskSearchInput');
    const query = (searchInput ? searchInput.value : '').trim().toLowerCase();
    const isFiltering = Boolean(query) || activeFileStatusFilter !== 'all';
    const items = Array.from(document.querySelectorAll('#fileTaskList .file-task-item'));
    let visibleCount = 0;

    items.forEach((row) => {
        const matchesQuery = !query || (row.dataset.search || '').includes(query);
        const matchesStatus = activeFileStatusFilter === 'all'
            || (activeFileStatusFilter === 'enabled' && row.dataset.enabled === '1')
            || (activeFileStatusFilter === 'paused' && row.dataset.enabled === '0');
        const show = matchesQuery && matchesStatus;
        row.classList.toggle('d-none', !show);
        if (show) visibleCount += 1;
    });

    const badge = document.getElementById('fileTaskVisibleCount');
    if (badge) badge.textContent = isFiltering ? `${visibleCount}/${items.length}` : String(items.length);
    const emptyEl = document.getElementById('fileTaskFilterEmpty');
    if (emptyEl) emptyEl.classList.toggle('d-none', visibleCount > 0 || items.length === 0);
}

document.addEventListener('DOMContentLoaded', function () {
    const legacyResolver = LEGACY_FILE_HASH_MAP[window.location.hash];
    if (legacyResolver) {
        window.location.replace(legacyResolver());
        return;
    }

    const dirBrowserModalEl = document.getElementById('dirBrowserModal');
    if (dirBrowserModalEl) dirBrowserModalInstance = new bootstrap.Modal(dirBrowserModalEl);

    const browser115ModalEl = document.getElementById('browser115Modal');
    if (browser115ModalEl) browser115ModalInstance = new bootstrap.Modal(browser115ModalEl);

    document.getElementById('browser115Choose')?.addEventListener('click', () => {
        const input = document.getElementById(browser115InputId);
        if (input) {
            input.value = browser115Current.cid;
            input.dispatchEvent(new Event('input', { bubbles: true }));
        }
        if (browser115ModalInstance) browser115ModalInstance.hide();
    });

    const fileTaskEditorModalEl = document.getElementById('fileTaskEditorModal');
    const editorSection = document.getElementById('section-editor');
    const editorCard = editorSection ? editorSection.querySelector('.card') : null;
    const editorModalBody = document.getElementById('fileTaskEditorModalBody');
    if (fileTaskEditorModalEl) {
        fileTaskEditorModalInstance = new bootstrap.Modal(fileTaskEditorModalEl);
        if (editorCard && editorModalBody && !editorModalBody.contains(editorCard)) {
            editorModalBody.appendChild(editorCard);
        }
        fileTaskEditorModalEl.addEventListener('hidden.bs.modal', resetFileTaskForm);
    }

    const selectDirBtn = document.getElementById('selectDirBtn');
    if (selectDirBtn) {
        selectDirBtn.addEventListener('click', () => {
            if (!selectedDirectory) {
                alert('请选择一个目录。');
                return;
            }
            const targetInput = document.getElementById(currentInputId);
            if (targetInput) {
                targetInput.value = selectedDirectory;
                targetInput.dispatchEvent(new Event('input', { bubbles: true }));
            }
            if (dirBrowserModalInstance) dirBrowserModalInstance.hide();
        });
    }

    document.addEventListener('click', (e) => {
        const btn = e.target.closest('.edit-file-task-btn');
        if (!btn) return;
        try {
            const data = JSON.parse(btn.getAttribute('data-task'));
            editFileTask(data);
        } catch (error) {
            console.error('编辑文件同步任务失败:', error);
            alert('编辑失败，请检查浏览器控制台');
        }
    });

    [
        'source_cid', 'target_cid', 'source_115_account', 'target_115_account',
        'enable_second_transfer', 'enable_mid_copy_check', 'delete_source_after_transfer',
        'sync_rename_rules', 'sync_keyword_routes', 'sync_min_file_size_mb',
        'sync_delete_small_files', 'sync_inherit_parent_name_for_alnum_single_file',
        'sync_remove_empty_subdirs', 'sync_extract_rar',
        'stable_time', 'dir_stable_time', 'mid_copy_check_interval', 'mid_copy_chunk_size_mb'
    ].forEach((id) => {
        const el = document.getElementById(id);
        if (!el) return;
        const evt = (el.type === 'text' || el.type === 'number' || el.tagName === 'TEXTAREA') ? 'input' : 'change';
        el.addEventListener(evt, updateFileFoldBadges);
    });

    const searchInput = document.getElementById('fileTaskSearchInput');
    if (searchInput) searchInput.addEventListener('input', applyFileTaskFilter);

    const statusBtns = Array.from(document.querySelectorAll('[data-file-task-status]'));
    statusBtns.forEach((btn) => {
        btn.addEventListener('click', () => {
            activeFileStatusFilter = btn.dataset.fileTaskStatus || 'all';
            statusBtns.forEach((item) => {
                const active = item === btn;
                item.classList.toggle('active', active);
                item.classList.toggle('btn-primary', active);
                item.classList.toggle('btn-outline-secondary', !active);
                item.setAttribute('aria-pressed', String(active));
            });
            applyFileTaskFilter();
        });
    });

    document.querySelectorAll('[data-file-jump]').forEach((link) => {
        link.addEventListener('click', (event) => {
            if (link.getAttribute('href') === '#section-editor') {
                event.preventDefault();
                openFileTaskEditorModal(true);
            }
        });
    });

    if (window.location.hash === '#section-editor') {
        window.setTimeout(() => openFileTaskEditorModal(true), 80);
    }

    updateFileFoldBadges();
});
