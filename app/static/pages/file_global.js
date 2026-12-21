const _fgBootNode = document.getElementById('fileGlobalBootData');
const FG_BOOT = _fgBootNode ? JSON.parse(_fgBootNode.textContent || '{}') : {};

let currentInputId = '';
let selectedDirectory = '';
let dirBrowserModalInstance;

async function readJsonResponse(response) {
    const text = await response.text();
    if (!text) return {};
    try {
        return JSON.parse(text);
    } catch (_error) {
        return { error: `服务器返回非 JSON 响应（HTTP ${response.status}）` };
    }
}

function appendDirectoryItem(label, iconClass, onClick) {
    const item = document.createElement('button');
    item.type = 'button';
    item.classList.add('list-group-item', 'list-group-item-action');
    const icon = document.createElement('i');
    icon.className = `${iconClass} me-2`;
    item.appendChild(icon);
    item.appendChild(document.createTextNode(label));
    item.addEventListener('click', onClick);
    return item;
}

function openDirBrowser(inputId) {
    currentInputId = inputId;
    const inputEl = document.getElementById(inputId);
    const startPath = (inputEl && inputEl.value) || (FG_BOOT.allowedBrowsePath || '/');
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
            dirTree.innerHTML = '';
            const alertBox = document.createElement('div');
            alertBox.className = 'alert alert-danger mb-0';
            alertBox.textContent = data.error || '加载目录失败';
            dirTree.appendChild(alertBox);
            return;
        }

        dirTree.innerHTML = '';
        const currentPathItem = appendDirectoryItem(`(当前目录) ${path}`, 'bi bi-folder-check', () => {
            selectedDirectory = path;
            if (selectedDirDisplay) selectedDirDisplay.textContent = `当前选择: ${selectedDirectory}`;
            dirTree.querySelectorAll('.list-group-item').forEach((item) => item.classList.remove('active'));
            currentPathItem.classList.add('active');
        });
        currentPathItem.classList.add('active');
        dirTree.appendChild(currentPathItem);

        const separator = path.includes('/') ? '/' : '\\';
        const lastSlashIndex = path.lastIndexOf(separator);
        let parentPath = '';
        if (lastSlashIndex === 0) parentPath = separator;
        else if (lastSlashIndex > 0) parentPath = path.substring(0, lastSlashIndex);

        if (path !== separator && parentPath) {
            dirTree.appendChild(appendDirectoryItem('.. (上级目录)', 'bi bi-folder-symlink', () => {
                loadDirectory(parentPath);
            }));
        }

        (data.items || []).forEach((item) => {
            if (item.type !== 'dir') return;
            const listItem = appendDirectoryItem(item.name || '', 'bi bi-folder-fill', () => {
                loadDirectory(item.path);
            });
            listItem.addEventListener('dblclick', () => {
                selectedDirectory = item.path;
                if (selectDirBtn) selectDirBtn.click();
            });
            dirTree.appendChild(listItem);
        });
    } catch (error) {
        if (dirTree) {
            dirTree.innerHTML = '';
            const alertBox = document.createElement('div');
            alertBox.className = 'alert alert-danger mb-0';
            alertBox.textContent = `请求错误: ${error.message}`;
            dirTree.appendChild(alertBox);
        }
    }
}

document.addEventListener('DOMContentLoaded', () => {
    const dirBrowserModalEl = document.getElementById('dirBrowserModal');
    if (dirBrowserModalEl) dirBrowserModalInstance = new bootstrap.Modal(dirBrowserModalEl);

    const selectDirBtn = document.getElementById('selectDirBtn');
    if (selectDirBtn) {
        selectDirBtn.addEventListener('click', () => {
            if (!selectedDirectory) {
                alert('请选择一个目录。');
                return;
            }
            const targetInput = document.getElementById(currentInputId);
            if (targetInput) targetInput.value = selectedDirectory;
            if (dirBrowserModalInstance) dirBrowserModalInstance.hide();
        });
    }
});
