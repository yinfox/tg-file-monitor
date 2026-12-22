(() => {
    const root = document.getElementById('dramaSubscriptions');
    if (!root) return;
    const grid = document.getElementById('dramaSubscriptionsGrid');
    const message = document.getElementById('dramaSubscriptionsMessage');
    const search = document.getElementById('dramaSubscriptionsSearch');
    const refresh = document.getElementById('dramaSubscriptionsRefresh');
    const refreshBadges = document.getElementById('dramaSubscriptionsRefreshBadges');
    const driveScopeBar = document.getElementById('dramaDriveScopeBar');
    const driveCustomWrap = document.getElementById('dramaDriveCustomWrap');
    const driveCustomInput = document.getElementById('dramaDriveCustomInput');
    const driveCustomApply = document.getElementById('dramaDriveCustomApply');
    const drivePathLabel = document.getElementById('dramaDriveScopePathLabel');
    if (driveScopeBar && root.dataset.driveScopeUrl) {
        const driveButtons = [...driveScopeBar.querySelectorAll('.drama-drive-pill')];
        const presetButtons = driveButtons.filter(btn => btn.dataset.driveMode === 'preset' && btn.dataset.driveLabel);
        let selectedLabels = presetButtons
            .filter(btn => btn.classList.contains('active'))
            .map(btn => btn.dataset.driveLabel);
        const setDriveBusy = busy => {
            driveButtons.forEach(btn => { btn.disabled = busy; });
            if (driveCustomApply) driveCustomApply.disabled = busy;
        };
        const applyDriveScopeUi = (scope, pathPrefixes) => {
            if (!scope) return;
            const nextSelected = Array.isArray(scope.selected_labels)
                ? scope.selected_labels.map(v => String(v || '').trim()).filter(Boolean)
                : (scope.mode === 'preset' && scope.matched_label ? [String(scope.matched_label).trim()] : []);
            selectedLabels = scope.mode === 'preset' ? nextSelected : [];
            driveButtons.forEach(btn => {
                const mode = btn.dataset.driveMode || '';
                const isActive = (scope.mode === 'all' && mode === 'all')
                    || (scope.mode === 'custom' && mode === 'custom')
                    || (scope.mode === 'preset' && mode === 'preset' && selectedLabels.includes(btn.dataset.driveLabel));
                btn.classList.toggle('active', isActive);
                btn.setAttribute('aria-pressed', String(isActive));
            });
            if (drivePathLabel) drivePathLabel.textContent = pathPrefixes || '不过滤（合并全部网盘）';
            if (driveCustomWrap) driveCustomWrap.hidden = scope.mode !== 'custom';
            if (driveCustomInput) driveCustomInput.value = pathPrefixes || '';
            const heroChip = document.querySelector('[data-drama-drive-chip]');
            if (heroChip) heroChip.textContent = scope.active_label || '全部网盘';
            const writeInput = document.getElementById('drama_emby_path_prefixes_write');
            if (writeInput) {
                writeInput.value = pathPrefixes || '';
                writeInput.dispatchEvent(new Event('input', {bubbles: true}));
            }
        };
        const submitDriveScope = body => {
            setDriveBusy(true);
            fetch(root.dataset.driveScopeUrl, {
                method: 'POST',
                headers: {'Content-Type': 'application/json', 'Accept': 'application/json'},
                body: JSON.stringify(body),
            }).then(resp => resp.json().then(data => ({ok: resp.ok, data}))).then(({ok, data}) => {
                if (!ok || !data.success) throw new Error(data.message || '切换统计网盘失败');
                applyDriveScopeUi(data.scope, data.path_prefixes);
                showMessage(data.message || '统计网盘已更新');
                [3000, 10000, 22000].forEach(delay => {
                    window.setTimeout(() => { if (document.getElementById('dramaSubscriptions')) loadLibrary(false); }, delay);
                });
            }).catch(error => {
                showMessage(error.message || '切换统计网盘失败，请重试。');
            }).finally(() => {
                setDriveBusy(false);
            });
        };
        driveButtons.forEach(btn => {
            btn.addEventListener('click', () => {
                const mode = btn.dataset.driveMode || 'all';
                if (mode === 'custom') {
                    if (driveCustomWrap) driveCustomWrap.hidden = false;
                    if (driveCustomInput) driveCustomInput.focus();
                    return;
                }
                if (mode === 'all') {
                    submitDriveScope({mode: 'all'});
                    return;
                }
                const targetLabel = (btn.dataset.driveLabel || '').trim();
                const currentSet = new Set(selectedLabels);
                if (currentSet.has(targetLabel)) {
                    currentSet.delete(targetLabel);
                } else if (targetLabel) {
                    currentSet.add(targetLabel);
                }
                const orderedLabels = presetButtons
                    .map(b => (b.dataset.driveLabel || '').trim())
                    .filter(lbl => lbl && currentSet.has(lbl));
                if (orderedLabels.length === 0) {
                    submitDriveScope({mode: 'all'});
                } else {
                    submitDriveScope({mode: 'preset', labels: orderedLabels});
                }
            });
        });
        if (driveCustomApply && driveCustomInput) {
            const applyCustom = () => {
                const val = driveCustomInput.value.trim();
                submitDriveScope({mode: val ? 'custom' : 'all', path_prefixes: val});
            };
            driveCustomApply.addEventListener('click', applyCustom);
            driveCustomInput.addEventListener('keydown', event => {
                if (event.key === 'Enter') {
                    event.preventDefault();
                    applyCustom();
                }
            });
        }
    }
    const filters = [...root.querySelectorAll('[data-subscription-filter]')];
    const sourceFilters = document.getElementById('dramaSubscriptionsSourceFilters');
    let items = [], filter = 'all', regionFilter = '', libraryFilter = '', generation = 0, controller;
    let tmdbConfigured = false, posterWorkers = 0, posterQueue = [];
    let libraryRequest = 0;

    function itemCategory(item) {
        return item.category || item.media_type || '';
    }

    function normTitle(text) {
        return String(text || '').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, '');
    }

    function libraryKey(item) {
        let key = `${item.media_type}:${item.tmdb_id || 0}:${item.season || 0}`;
        if (!item.tmdb_id) key += `:${normTitle(item.title)}`;
        return key;
    }

    // 「未入库」判定：Emby 查询已有结论（非 unknown/loading）且入库数为 0。
    function isNotInLibrary(item) {
        const lib = item.library;
        if (!lib || lib.state === 'unknown' || lib.state === 'loading') return false;
        return (lib.count || 0) === 0;
    }

    // 「完结已入库」判定：名单已标完结，且 Emby 查询结论为已全部入库。
    function isFinishedInLibrary(item) {
        if (item.status !== 'finished') return false;
        const lib = item.library;
        if (!lib || lib.state === 'unknown' || lib.state === 'loading') return false;
        return lib.state === 'complete';
    }

    // 地区匹配：item.region 多地区用 | 连接（大陆/港台/日韩/欧美/其他）。
    function matchesRegion(item, region) {
        if (!region) return true;
        const regions = String(item.region || '').split('|').map(s => s.trim()).filter(Boolean);
        return regions.includes(region);
    }

    async function loadLibrary(force = false) {
        if (!items.length || document.hidden) return;
        const current = generation;
        const requestId = ++libraryRequest;
        const batch = items.slice();
        try {
            for (let start = 0; start < batch.length; start += 200) {
                const chunk = batch.slice(start, start + 200);
                const response = await fetch(root.dataset.libraryUrl, {
                    method: 'POST', signal: controller.signal,
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({items: chunk.map(({media_type, tmdb_id, season, total_episode, title}) => ({media_type, tmdb_id, season, total_episode, title})), refresh: force})
                });
                if (!response.ok) throw new Error('Emby unavailable');
                const data = await response.json();
                if (current !== generation || requestId !== libraryRequest) return;
                chunk.forEach(item => {
                    item.library = data.states?.[libraryKey(item)] || {state: 'unknown', label: 'Emby 状态未知'};
                });
                // 后台仍在查 Emby：8 秒后再拉一次（单链，避免多触发源叠出重试风暴）。
                if (data.pending > 0) {
                    const retries = (loadLibrary.pendingRetries || 0) + 1;
                    if (retries <= 40 && !loadLibrary.pendingTimer) {
                        loadLibrary.pendingRetries = retries;
                        loadLibrary.pendingTimer = setTimeout(() => {
                            loadLibrary.pendingTimer = null;
                            if (current === generation) loadLibrary();
                        }, 8000);
                    }
                } else {
                    loadLibrary.pendingRetries = 0;
                }
            }
        } catch (error) {
            if (current !== generation || requestId !== libraryRequest) return;
            items.forEach(item => { item.library = {state: 'unknown', label: 'Emby 暂时无法连接'}; });
        }
        if (current === generation) render();
    }

    let libraryRefreshTimer = null;
    function scheduleLibraryRefresh() {
        // 海报陆续回填 tmdb_id/总集数时不必每张都重查角标，合并成一次。
        if (libraryRefreshTimer) return;
        libraryRefreshTimer = setTimeout(() => { libraryRefreshTimer = null; loadLibrary(); }, 2000);
    }

    function queuePoster(item) {
        if (!tmdbConfigured || item.lookupStarted) return;
        item.lookupStarted = true;
        item.posterRetries = 0;
        posterQueue.push({item, current: generation, signal: controller.signal});
        pumpPosters();
    }

    function pumpPosters() {
        while (posterWorkers < 4 && posterQueue.length) {
            const {item, current, signal} = posterQueue.shift();
            posterWorkers++;
            const params = new URLSearchParams({title: item.title, media_type: item.media_type, tmdb_id: item.tmdb_id, year: item.year, aliases: JSON.stringify((item.aliases || []).slice(0, 5))});
            readJson(`${root.dataset.posterUrl}?${params}`, signal).then(poster => {
                if (current !== generation) return;
                if (poster.poster && poster.poster !== item.poster) {
                    item.poster = poster.poster;
                    item.posterFailed = false;
                }
                if (poster.media_type) item.media_type = poster.media_type;
                if (poster.tmdb_url) item.tmdb_url = poster.tmdb_url;
                const identityChanged = (poster.tmdb_id && poster.tmdb_id !== item.tmdb_id) || (poster.total_episode && poster.total_episode !== item.total_episode);
                if (poster.tmdb_id) item.tmdb_id = poster.tmdb_id;
                if (poster.year) item.year = poster.year;
                if (poster.total_episode) item.total_episode = poster.total_episode;
                render();
                if (identityChanged) scheduleLibraryRefresh();
                // 后台正在解析：延迟重试，命中缓存后海报自动补上。
                if (!poster.poster && poster.pending && (item.posterRetries || 0) < 40) {
                    item.posterRetries = (item.posterRetries || 0) + 1;
                    setTimeout(() => {
                        if (current === generation && !item.poster) {
                            posterQueue.push({item, current, signal});
                            pumpPosters();
                        }
                    }, 5000);
                }
            }).catch(() => {}).finally(() => {
                posterWorkers--;
                pumpPosters();
            });
        }
    }

    function element(tag, className, text) {
        const node = document.createElement(tag);
        if (className) node.className = className;
        if (text !== undefined) node.textContent = text;
        return node;
    }

    function showMessage(text) {
        message.textContent = text;
        message.hidden = !text;
    }

    // 分面计数：每个 chip 的计数 = 其它维度已选条件下的数量（自身维度不参与），
    // 选了「电影」后「日韩」显示的是日韩电影数，而不是日韩全量。
    function matchesOtherDims(item, self) {
        if (self !== 'category' && filter !== 'all' && itemCategory(item) !== filter) return false;
        if (self !== 'region' && regionFilter && !matchesRegion(item, regionFilter)) return false;
        if (self !== 'library' && libraryFilter === 'missing' && !isNotInLibrary(item)) return false;
        if (self !== 'library' && libraryFilter === 'finished_in_library' && !isFinishedInLibrary(item)) return false;
        return true;
    }

    function render() {
        const query = search.value.trim().toLocaleLowerCase();
        filters.forEach(button => {
            const kind = button.dataset.subscriptionFilter;
            button.querySelector('span').textContent = items.filter(item =>
                matchesOtherDims(item, 'category') && (kind === 'all' || itemCategory(item) === kind)).length;
            button.classList.toggle('active', kind === filter);
            button.setAttribute('aria-pressed', String(kind === filter));
        });
        if (sourceFilters) {
            [...sourceFilters.querySelectorAll('button')].forEach(button => {
                const libKind = button.dataset.libraryFilter || '';
                const region = button.dataset.regionFilter || '';
                let count, active;
                if (libKind) {
                    const pred = libKind === 'missing' ? isNotInLibrary : isFinishedInLibrary;
                    count = items.filter(item => matchesOtherDims(item, 'library') && pred(item)).length;
                    active = libraryFilter === libKind;
                } else {
                    count = items.filter(item => matchesOtherDims(item, 'region') && matchesRegion(item, region)).length;
                    active = region === regionFilter;
                }
                button.querySelector('span').textContent = count;
                button.classList.toggle('active', active);
                button.setAttribute('aria-pressed', String(active));
            });
        }
        const visible = items.filter(item =>
            (filter === 'all' || itemCategory(item) === filter) &&
            (libraryFilter === 'missing' ? isNotInLibrary(item) : libraryFilter === 'finished_in_library' ? isFinishedInLibrary(item) : true) &&
            matchesRegion(item, regionFilter) &&
            item.title.toLocaleLowerCase().includes(query));
        grid.replaceChildren();
        if (!visible.length) {
            grid.append(element('p', 'drama-subscriptions-empty', items.length ? '没有符合条件的条目' : '大名单为空，可在下方添加关键词或执行来源抓取。'));
            return;
        }
        const fragment = document.createDocumentFragment();
        visible.forEach(item => {
            const card = element('article', 'drama-subscription');
            const art = element(item.tmdb_url ? 'a' : 'div', 'drama-subscription-art');
            if (item.tmdb_url) {
                art.href = item.tmdb_url;
                art.target = '_blank';
                art.rel = 'noopener noreferrer';
                art.setAttribute('aria-label', `在 TMDB 查看 ${item.title}`);
            }
            const fallback = element('div', `drama-subscription-fallback fb-${itemCategory(item) || 'unknown'}`);
            // 首字大字 + 类型小图标，无海报也能一眼认出是哪部
            const fbIcons = {movie: 'bi-film', tv: 'bi-tv', animation: 'bi-stars', variety: 'bi-collection-play'};
            const initial = [...(item.title || '')].slice(0, 1).join('') || '·';
            fallback.append(
                element('span', 'drama-subscription-initial', initial),
                element('i', `bi ${fbIcons[itemCategory(item)] || 'bi-film'} drama-subscription-fallback-icon`),
                element('span', 'drama-subscription-fallback-text', '暂无海报'),
            );
            art.append(fallback);
            if (item.poster && !item.posterFailed) {
                const img = element('img');
                img.alt = `${item.title} 海报`;
                img.loading = 'lazy';
                img.decoding = 'async';
                img.referrerPolicy = 'no-referrer';
                img.addEventListener('error', () => {
                    img.hidden = true;
                    item.posterFailed = true;
                    if (items.includes(item)) queuePoster(item);
                }, {once: true});
                img.src = item.poster;
                art.append(img);
            }
            const catLabels = {movie: '电影', tv: '电视剧', animation: '动漫', variety: '综艺'};
            const type = catLabels[itemCategory(item)] || '待匹配';
            const typeClass = itemCategory(item) === 'movie' ? 'is-movie' : ['tv', 'animation', 'variety'].includes(itemCategory(item)) ? 'is-tv' : 'is-unknown';
            art.append(element('span', `drama-subscription-badge ${typeClass}`, type));
            const library = item.library || {state: 'unknown', label: '等待调度自动刷新'};
            const total = item.media_type === 'movie' ? 1 : (library.total || item.total_episode || '—');
            const count = (library.state === 'unknown' || library.state === 'loading') ? '—' : (library.count || 0);
            // 兜底：loading 超过 2 分钟不再永远转圈，显示「查询超时」（60s 周期刷新仍会重试）。
            let loadingTimedOut = false;
            if (library.state === 'loading') {
                item.libraryLoadingSince = item.libraryLoadingSince || Date.now();
                loadingTimedOut = Date.now() - item.libraryLoadingSince > 120000;
            } else {
                item.libraryLoadingSince = 0;
            }
            const isMovie = item.media_type === 'movie';
            const badgeText = library.state === 'loading'
                ? (loadingTimedOut ? '查询超时' : '查询中…')
                : (count === 0 ? '未入库' : (count === '—' ? '—' : (isMovie ? '已入库' : (total === '—' ? `${count} 集` : `${count}/${total}`))));
            const libraryBadge = element('span', `drama-subscription-library is-${library.state}`, badgeText);
            libraryBadge.setAttribute('aria-label', library.label);
            const tooltipParts = [library.label];
            if (library.episodes?.length) tooltipParts.push(`已入库集号：${library.episodes.join('、')}`);
            if (library.filtered_by_path > 0) tooltipParts.push(`另有 ${library.filtered_by_path} 集不在路径白名单内`);
            libraryBadge.title = tooltipParts.join('；');
            art.append(libraryBadge);
            // 完结且配置了自动清理：角标下方展示剩余保留天数
            if (item.status === 'finished' && item.prune_in_days !== null && item.prune_in_days !== undefined) {
                const pruneBadge = element('span', 'drama-subscription-prune',
                    item.prune_in_days > 0 ? `完结保留 ${item.prune_in_days} 天` : '已完结 · 待清理');
                pruneBadge.title = `完结后保留 ${item.prune_in_days} 天，到期自动移出名单`;
                art.append(pruneBadge);
            }
            // 海报右下角固定「移除」标签：拉黑该条目（加入黑名单并从名单移除，来源刷新不再带回）
            const removeBtn = element('button', 'drama-subscription-remove', '移除');
            removeBtn.type = 'button';
            removeBtn.title = `移除「${item.title}」并加入黑名单`;
            removeBtn.setAttribute('aria-label', `移除 ${item.title}`);
            removeBtn.addEventListener('click', event => {
                event.preventDefault();
                event.stopPropagation();
                if (!window.confirm(`确定移除「${item.title}」？\n将加入黑名单，后续各来源刷新不会再把它带回名单。`)) return;
                removeBtn.disabled = true;
                fetch(root.dataset.blacklistUrl, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({action: 'add', title: item.title, tmdb_id: item.tmdb_id || 0, media_type: item.media_type || ''}),
                }).then(resp => resp.json()).then(data => {
                    if (!data.success) throw new Error(data.message || '移除失败');
                    items = items.filter(entry => entry !== item);
                    showMessage(data.message || '已加入黑名单');
                    render();
                    loadBlacklist();
                }).catch(error => {
                    removeBtn.disabled = false;
                    showMessage(error.message || '移除失败，请重试。');
                });
            });
            art.append(removeBtn);
            const title = element('h3', '', item.title);
            title.title = item.title;
            const metaParts = [item.year, item.season ? `第 ${item.season} 季` : ''].filter(Boolean);
            if (item.status === 'finished') metaParts.push('已完结');
            card.append(art, title, element('div', 'drama-subscription-meta', metaParts.join(' · ') || type));
            if ((item.source_labels || []).length) {
                const tagRow = element('div', 'drama-subscription-tags');
                item.source_labels.forEach(label => {
                    const kind = label === 'MP源' ? 'is-mp' : label === '自源' ? 'is-self' : 'is-manual';
                    tagRow.append(element('span', `drama-subscription-tag ${kind}`, label));
                });
                card.append(tagRow);
            }
            fragment.append(card);
        });
        grid.append(fragment);
    }

    // 黑名单面板：列出拉黑条目，支持恢复（移出黑名单）
    const blacklistToggle = document.getElementById('dramaSubscriptionsBlacklistToggle');
    const blacklistPanel = document.getElementById('dramaSubscriptionsBlacklistPanel');
    const blacklistItems = document.getElementById('dramaSubscriptionsBlacklistItems');
    const blacklistCount = document.getElementById('dramaSubscriptionsBlacklistCount');

    async function loadBlacklist() {
        if (!blacklistItems) return;
        try {
            const data = await readJson(root.dataset.blacklistUrl);
            const list = data.items || [];
            if (blacklistCount) blacklistCount.textContent = list.length;
            blacklistItems.replaceChildren();
            if (!list.length) {
                blacklistItems.append(element('p', 'drama-subscriptions-empty', '黑名单为空'));
                return;
            }
            list.forEach(entry => {
                const row = element('div', 'drama-subscriptions-blacklist-row');
                row.append(element('span', 'drama-subscriptions-blacklist-title', entry.title),
                    element('span', 'drama-subscriptions-blacklist-time', entry.added_at || ''));
                const restore = element('button', 'btn btn-outline-secondary btn-sm', '恢复');
                restore.type = 'button';
                restore.addEventListener('click', () => {
                    restore.disabled = true;
                    fetch(root.dataset.blacklistUrl, {
                        method: 'POST',
                        headers: {'Content-Type': 'application/json'},
                        body: JSON.stringify({action: 'remove', title: entry.title, tmdb_id: entry.tmdb_id || 0}),
                    }).then(resp => resp.json()).then(data => {
                        if (!data.success) throw new Error(data.message || '恢复失败');
                        showMessage(data.message || '已移出黑名单');
                        loadBlacklist();
                    }).catch(error => {
                        restore.disabled = false;
                        showMessage(error.message || '恢复失败，请重试。');
                    });
                });
                row.append(restore);
                blacklistItems.append(row);
            });
        } catch (error) { /* 黑名单读取失败不打扰主流程 */ }
    }

    if (blacklistToggle && blacklistPanel) {
        blacklistToggle.addEventListener('click', () => {
            blacklistPanel.hidden = !blacklistPanel.hidden;
            if (!blacklistPanel.hidden) loadBlacklist();
        });
        loadBlacklist();
    }

    // 手动添加订阅弹窗：输入名称实时出 TMDB 候选，点选即入名单
    const addBtn = document.getElementById('dramaSubscriptionsAdd');
    const addModal = document.getElementById('dramaSubscriptionsAddModal');
    const addInput = document.getElementById('dramaSubscriptionsAddInput');
    const addKind = document.getElementById('dramaSubscriptionsAddKind');
    const addResults = document.getElementById('dramaSubscriptionsAddResults');
    const addClose = document.getElementById('dramaSubscriptionsAddClose');
    let addSearchTimer = null, addSearchGen = 0;

    function closeAddModal() {
        if (addModal) addModal.hidden = true;
    }

    function renderAddCandidates(list, query) {
        addResults.replaceChildren();
        if (!query) {
            addResults.append(element('p', 'drama-subscriptions-empty', '输入名称后显示 TMDB 候选'));
            return;
        }
        if (!list.length) {
            addResults.append(element('p', 'drama-subscriptions-empty', `TMDB 没有找到「${query}」，换个名字或原名试试`));
            return;
        }
        list.forEach(candidate => {
            const row = element('button', 'drama-add-candidate');
            row.type = 'button';
            const poster = element('span', 'drama-add-candidate-poster');
            if (candidate.poster) {
                const img = element('img');
                img.src = candidate.poster;
                img.alt = '';
                img.loading = 'lazy';
                poster.append(img);
            } else {
                poster.append(element('i', `bi ${candidate.media_type === 'movie' ? 'bi-film' : 'bi-tv'}`));
            }
            const meta = element('span', 'drama-add-candidate-meta');
            meta.append(element('strong', '', candidate.title));
            const catLabels = {movie: '电影', tv: '电视剧', animation: '动漫', variety: '综艺'};
            const kindLabel = catLabels[candidate.category] || (candidate.media_type === 'movie' ? '电影' : '电视剧');
            const sub = [candidate.original_title && candidate.original_title !== candidate.title ? candidate.original_title : '',
                candidate.year, kindLabel].filter(Boolean).join(' · ');
            meta.append(element('small', '', sub));
            if (candidate.overview) meta.append(element('small', 'drama-add-candidate-overview', candidate.overview));
            row.append(poster, meta);
            row.addEventListener('click', () => {
                row.disabled = true;
                row.classList.add('is-adding');
                const addingTag = element('span', 'drama-add-candidate-adding', '添加中…');
                row.append(addingTag);
                fetch(root.dataset.manualAddUrl, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({title: candidate.title, tmdb_id: candidate.tmdb_id,
                        media_type: candidate.media_type, category: candidate.category || '',
                        year: candidate.year, poster: candidate.poster || ''}),
                }).then(resp => resp.json()).then(data => {
                    if (!data.success) throw new Error(data.message || '添加失败');
                    closeAddModal();
                    showMessage(data.message || '已加入名单');
                    // 不带 force：存量条目走长期缓存零重查，只有新加的这条会真实查询
                    load(false);
                }).catch(error => {
                    row.disabled = false;
                    row.classList.remove('is-adding');
                    addingTag.remove();
                    showMessage(error.message || '添加失败，请重试。');
                });
            });
            addResults.append(row);
        });
    }

    function runAddSearch() {
        const query = addInput.value.trim();
        const gen = ++addSearchGen;
        if (!query) {
            renderAddCandidates([], '');
            return;
        }
        const params = new URLSearchParams({query, media_type: addKind.value});
        readJson(`${root.dataset.tmdbSearchUrl}?${params}`).then(data => {
            if (gen !== addSearchGen) return;
            renderAddCandidates(data.results || [], query);
        }).catch(() => {
            if (gen !== addSearchGen) return;
            addResults.replaceChildren(element('p', 'drama-subscriptions-empty', 'TMDB 暂时不可用，稍后重试'));
        });
    }

    if (addBtn && addModal) {
        addBtn.addEventListener('click', () => {
            addModal.hidden = false;
            addInput.value = '';
            renderAddCandidates([], '');
            setTimeout(() => addInput.focus(), 30);
        });
        addClose.addEventListener('click', closeAddModal);
        addModal.addEventListener('click', event => {
            if (event.target === addModal) closeAddModal();
        });
        document.addEventListener('keydown', event => {
            if (event.key === 'Escape' && !addModal.hidden) closeAddModal();
        });
        addInput.addEventListener('input', () => {
            clearTimeout(addSearchTimer);
            addSearchTimer = setTimeout(runAddSearch, 350);
        });
        addKind.addEventListener('change', runAddSearch);
    }

    async function readJson(url, signal) {        const response = await fetch(url, {signal, headers: {'Accept': 'application/json'}});
        if (!response.ok || !response.headers.get('content-type')?.includes('application/json')) throw new Error('读取失败');
        const data = await response.json();
        if (!data.success) throw new Error(data.message || '读取失败');
        return data;
    }

    async function load(force = false) {
        const current = ++generation;
        controller?.abort();
        controller = new AbortController();
        posterQueue = [];
        const signal = controller.signal;
        refresh.disabled = true;
        grid.setAttribute('aria-busy', 'true');
        showMessage('');
        try {
            const data = await readJson(root.dataset.listUrl + (force ? '?refresh=1' : ''), signal);
            if (current !== generation) return;
            items = data.items;
            tmdbConfigured = data.tmdb_configured;
            document.getElementById('dramaSubscriptionsSource').textContent = data.source_label;
            if (sourceFilters) {
                sourceFilters.replaceChildren();
                const regionTags = [
                    {tag: '', label: '全部地区'},
                    {tag: '大陆', label: '国产'},
                    {tag: '港台', label: '港台'},
                    {tag: '日韩', label: '日韩'},
                    {tag: '欧美', label: '欧美'},
                    {tag: '其他', label: '其他'},
                ];
                regionTags.forEach(({tag, label}) => {
                    const button = element('button', tag === regionFilter ? 'active' : '');
                    button.type = 'button';
                    button.dataset.regionFilter = tag;
                    button.title = tag ? `按条目地区（${tag}）筛选；地区空缺的条目只在「全部地区」出现` : '';
                    button.setAttribute('aria-pressed', String(tag === regionFilter));
                    button.append(document.createTextNode(label + ' '), element('span', '', '0'));
                    button.addEventListener('click', () => { regionFilter = tag; render(); });
                    sourceFilters.append(button);
                });
                // 「未入库」筛选：Emby 状态没查完时先触发一次查询，查完 render 自动刷新计数
                const missingButton = element('button', libraryFilter === 'missing' ? 'active' : '');
                missingButton.type = 'button';
                missingButton.dataset.libraryFilter = 'missing';
                missingButton.title = '只看 Emby 里还没有的条目（查询完成后计数自动更新）';
                missingButton.setAttribute('aria-pressed', String(libraryFilter === 'missing'));
                missingButton.append(document.createTextNode('未入库 '), element('span', '', '0'));
                missingButton.addEventListener('click', () => {
                    libraryFilter = libraryFilter === 'missing' ? '' : 'missing';
                    if (items.some(item => !item.library)) loadLibrary();
                    render();
                });
                sourceFilters.append(missingButton);
                // 「完结已入库」筛选：已标完结且 Emby 判定已齐，方便清点可归档/可清理的条目
                const finishedButton = element('button', libraryFilter === 'finished_in_library' ? 'active' : '');
                finishedButton.type = 'button';
                finishedButton.dataset.libraryFilter = 'finished_in_library';
                finishedButton.title = '只看已完结且 Emby 已全部入库的条目（查询完成后计数自动更新）';
                finishedButton.setAttribute('aria-pressed', String(libraryFilter === 'finished_in_library'));
                finishedButton.append(document.createTextNode('完结已入库 '), element('span', '', '0'));
                finishedButton.addEventListener('click', () => {
                    libraryFilter = libraryFilter === 'finished_in_library' ? '' : 'finished_in_library';
                    if (items.some(item => !item.library)) loadLibrary();
                    render();
                });
                sourceFilters.append(finishedButton);
            }
            showMessage(data.message || '');
            render();
            loadLibrary(force);
            grid.setAttribute('aria-busy', 'false');
            if (data.tmdb_configured) {
                items.filter(item => !item.poster).forEach(queuePoster);
            } else if (items.some(item => !item.poster)) {
                showMessage([data.message, '配置 TMDB API Key 后可补充缺失海报。'].filter(Boolean).join(' '));
            }
        } catch (error) {
            if (signal.aborted) return;
            showMessage('订阅读取失败，请检查登录状态后重试。');
            if (!items.length) grid.replaceChildren(element('p', 'drama-subscriptions-empty', '暂时无法读取订阅，点击刷新重试。'));
        } finally {
            if (current === generation) {
                refresh.disabled = false;
                grid.setAttribute('aria-busy', 'false');
            }
        }
    }
    filters.forEach(button => button.addEventListener('click', () => {filter = button.dataset.subscriptionFilter; render();}));
    search.addEventListener('input', render);
    refresh.addEventListener('click', () => load(true));
    if (refreshBadges && root.dataset.refreshBadgesUrl) {
        refreshBadges.addEventListener('click', () => {
            refreshBadges.disabled = true;
            fetch(root.dataset.refreshBadgesUrl, {
                method: 'POST',
                headers: {'Accept': 'application/json'},
            }).then(resp => resp.json().then(data => ({ok: resp.ok, data}))).then(({ok, data}) => {
                if (!ok || !data.success) throw new Error(data.message || '触发角标刷新失败');
                showMessage(data.message || '已触发后台角标刷新，稍后自动更新');
                [4000, 12000, 25000].forEach(delay => {
                    window.setTimeout(() => { if (document.getElementById('dramaSubscriptions')) loadLibrary(false); }, delay);
                });
            }).catch(error => {
                showMessage(error.message || '触发角标刷新失败，请重试。');
            }).finally(() => {
                refreshBadges.disabled = false;
            });
        });
    }
    window.addEventListener('drama:run-finished', () => load(false));
    load();
    window.setInterval(() => loadLibrary(), 60000);
})();
