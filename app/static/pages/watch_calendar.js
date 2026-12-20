(() => {
    const page = document.querySelector('.watch-calendar-page');
    if (!page) return;

    const apiUrl = page.dataset.apiUrl || '/api/watch_calendar';
    const settingsUrl = page.dataset.settingsUrl || '/drama_calendar';

    const state = {
        month: page.dataset.initialMonth || '',
        payload: null,
        query: '',
        filterMode: 'all', // all | pending | complete | upcoming
        expandedDays: new Set(),
        eventsById: new Map(),
        activeController: null,
        requestSeq: 0,
        isLoading: false,
    };

    const monthLabel = document.getElementById('watchCalendarMonth');
    const summary = document.getElementById('watchCalendarSummary');
    const subtitle = document.getElementById('watchCalendarSubtitle');
    const warningBar = document.getElementById('watchCalendarWarning');
    const warningText = document.getElementById('watchCalendarWarningText');
    const filterEmpty = document.getElementById('watchCalendarFilterEmpty');
    const filterEmptyText = document.getElementById('watchCalendarFilterEmptyText');
    const clearFiltersBtn = document.getElementById('watchCalendarClearFilters');
    const feedback = document.getElementById('watchCalendarFeedback');
    const loading = document.getElementById('watchCalendarLoading');
    const shell = document.getElementById('watchCalendarShell');
    const errorState = document.getElementById('watchCalendarError');
    const weekdays = document.getElementById('watchCalendarWeekdays');
    const grid = document.getElementById('watchCalendarGrid');
    const mobile = document.getElementById('watchCalendarMobile');
    const search = document.getElementById('watchCalendarSearch');
    const refreshBtn = document.getElementById('watchCalendarRefresh');
    const refreshIcon = document.getElementById('watchCalendarRefreshIcon');

    const detailModalEl = document.getElementById('watchCalendarDetailModal');
    const detailPoster = document.getElementById('watchCalendarDetailPoster');
    const detailName = document.getElementById('watchCalendarDetailName');
    const detailSub = document.getElementById('watchCalendarDetailSub');
    const detailBadge = document.getElementById('watchCalendarDetailBadge');
    const detailDate = document.getElementById('watchCalendarDetailDate');
    const detailEpisodes = document.getElementById('watchCalendarDetailEpisodes');
    const detailEpTitleLabel = document.getElementById('watchCalendarDetailEpTitleLabel');
    const detailEpTitle = document.getElementById('watchCalendarDetailEpTitle');
    const detailRuntimeLabel = document.getElementById('watchCalendarDetailRuntimeLabel');
    const detailRuntime = document.getElementById('watchCalendarDetailRuntime');
    const detailLibrary = document.getElementById('watchCalendarDetailLibrary');
    const detailMissingLabel = document.getElementById('watchCalendarDetailMissingLabel');
    const detailMissing = document.getElementById('watchCalendarDetailMissing');
    const detailScopeLabel = document.getElementById('watchCalendarDetailScopeLabel');
    const detailScope = document.getElementById('watchCalendarDetailScope');
    const detailTmdb = document.getElementById('watchCalendarDetailTmdb');

    const escapeHtml = value => String(value ?? '')
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;')
        .replaceAll('"', '&quot;')
        .replaceAll("'", '&#039;');

    const isSafeHttpUrl = raw => {
        const text = String(raw || '').trim();
        if (!text) return '';
        try {
            const parsed = new URL(text, window.location.origin);
            return (parsed.protocol === 'http:' || parsed.protocol === 'https:') ? parsed.href : '';
        } catch {
            return '';
        }
    };

    const isSafeTmdbUrl = raw => {
        const text = String(raw || '').trim();
        if (!text) return '';
        try {
            const parsed = new URL(text);
            if (parsed.protocol !== 'https:') return '';
            if (parsed.hostname !== 'www.themoviedb.org' && parsed.hostname !== 'themoviedb.org') return '';
            return parsed.href;
        } catch {
            return '';
        }
    };

    function shiftMonth(ym, delta) {
        const match = /^(\d{4})-(\d{1,2})$/.exec(String(ym || '').trim());
        let year;
        let month;
        if (match) {
            year = Number(match[1]);
            month = Number(match[2]);
        } else {
            const now = new Date();
            year = now.getFullYear();
            month = now.getMonth() + 1;
        }
        const total = year * 12 + (month - 1) + delta;
        const nextYear = Math.floor(total / 12);
        const nextMonth = ((total % 12) + 12) % 12 + 1;
        return `${String(nextYear).padStart(4, '0')}-${String(nextMonth).padStart(2, '0')}`;
    }

    function formatMonthLabel(ym) {
        const match = /^(\d{4})-(\d{1,2})$/.exec(String(ym || '').trim());
        if (!match) return ym || '追剧日历';
        return `${Number(match[1])}年${Number(match[2])}月`;
    }

    function todayMonthKey() {
        const serverToday = String(state.payload?.today || '').trim();
        if (/^\d{4}-\d{2}-\d{2}$/.test(serverToday)) {
            return serverToday.slice(0, 7);
        }
        const now = new Date();
        return `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;
    }

    function formatEpisodeRanges(nums) {
        const sorted = Array.from(new Set(
            (nums || []).map(v => Number(v)).filter(v => Number.isInteger(v) && v > 0),
        )).sort((a, b) => a - b);
        if (!sorted.length) return '';
        const parts = [];
        let start = sorted[0];
        let prev = sorted[0];
        for (let i = 1; i < sorted.length; i += 1) {
            const val = sorted[i];
            if (val === prev + 1) {
                prev = val;
                continue;
            }
            parts.push(start === prev ? String(start) : `${start}-${prev}`);
            start = val;
            prev = val;
        }
        parts.push(start === prev ? String(start) : `${start}-${prev}`);
        return `第${parts.join(', ')}集`;
    }

    function libraryText(event) {
        if (event.state === 'unknown') return 'Emby 状态未知';
        const label = event.state === 'complete' ? '已入库' : event.state === 'partial' ? '部分入库' : '未入库';
        if (!event.total_episode) return label;
        return `${label} (${Number(event.library_episode || 0)}/${Number(event.total_episode || 0)})`;
    }

    function matchesQuery(event) {
        if (!state.query) return true;
        return String(event.title || '').toLowerCase().includes(state.query);
    }

    function matchesFilter(event, day) {
        if (state.filterMode === 'pending') {
            return event.state === 'none' || event.state === 'partial';
        }
        if (state.filterMode === 'complete') {
            return event.state === 'complete';
        }
        if (state.filterMode === 'upcoming') {
            const today = String(state.payload?.today || '');
            return today ? String(day.date || '') >= today : Boolean(day.is_today);
        }
        return true;
    }

    function eventMatches(event, day) {
        return matchesQuery(event) && matchesFilter(event, day);
    }

    function eventKey(event, day) {
        return `${day.date}|${event.id || event.tmdb_id || event.title}|${(event.episode_numbers || []).join(',')}`;
    }

    function eventCard(event, day) {
        const key = eventKey(event, day);
        state.eventsById.set(key, { event, day });

        const posterUrl = isSafeHttpUrl(event.poster);
        const poster = posterUrl
            ? `<img src="${escapeHtml(posterUrl)}" alt="" loading="lazy" referrerpolicy="no-referrer">`
            : '<span class="watch-calendar-poster-placeholder"><i class="bi bi-film"></i></span>';
        const check = event.state === 'complete'
            ? '<span class="watch-calendar-library-check" aria-hidden="true"><i class="bi bi-check-lg"></i></span>'
            : '';
        const tooltip = [event.title, event.episode_label, event.episode_title, libraryText(event)]
            .filter(Boolean).join(' · ');
        const update = event.updated_text
            ? `<div class="watch-calendar-card-line"><i class="bi bi-clock"></i><span>${escapeHtml(event.updated_text)}</span></div>`
            : '';
        const statusIcon = event.state === 'none'
            ? 'bi-dash-circle'
            : event.state === 'unknown'
                ? 'bi-question-circle'
                : event.state === 'partial'
                    ? 'bi-circle-half'
                    : 'bi-check-circle-fill';
        const safeState = ['complete', 'partial', 'none', 'unknown'].includes(event.state) ? event.state : 'unknown';

        return `
            <button type="button" class="watch-calendar-card is-${safeState}" data-event-key="${escapeHtml(key)}" title="${escapeHtml(tooltip)}">
                <div class="watch-calendar-poster">${poster}${check}</div>
                <div class="watch-calendar-card-content">
                    <div class="watch-calendar-card-title">${escapeHtml(event.title)}</div>
                    <div class="watch-calendar-card-line"><i class="bi bi-calendar3"></i><span>${escapeHtml(event.episode_label || `第${Number(event.season || 1)}季`)}</span></div>
                    <div class="watch-calendar-card-line is-${safeState}"><i class="bi ${statusIcon}"></i><span>${escapeHtml(libraryText(event))}</span></div>
                    ${update}
                </div>
            </button>`;
    }

    function createPlaceholderEl() {
        const span = document.createElement('span');
        span.className = 'watch-calendar-poster-placeholder';
        const icon = document.createElement('i');
        icon.className = 'bi bi-film';
        span.appendChild(icon);
        return span;
    }

    function openDetailModal(key) {
        const record = state.eventsById.get(key);
        if (!record || !detailModalEl) return;
        const { event, day } = record;
        const payload = state.payload || {};

        detailPoster.replaceChildren();
        const posterUrl = isSafeHttpUrl(event.poster);
        if (posterUrl) {
            const img = document.createElement('img');
            img.src = posterUrl;
            img.alt = '';
            img.referrerPolicy = 'no-referrer';
            img.addEventListener('error', () => {
                detailPoster.replaceChildren(createPlaceholderEl());
            }, { once: true });
            detailPoster.appendChild(img);
        } else {
            detailPoster.appendChild(createPlaceholderEl());
        }

        detailName.textContent = event.title || '未命名剧集';
        const subParts = [];
        if (event.year) subParts.push(event.year);
        subParts.push(`第 ${Number(event.season || 1)} 季`);
        if (event.updated_text) subParts.push(event.updated_text);
        detailSub.textContent = subParts.join(' · ');

        const safeState = ['complete', 'partial', 'none', 'unknown'].includes(event.state) ? event.state : 'unknown';
        detailBadge.className = `watch-calendar-detail-badge is-${safeState}`;
        detailBadge.textContent = libraryText(event);

        const weekdayNames = payload.weekdays || [];
        const weekText = weekdayNames[day.weekday] || '';
        detailDate.textContent = `${day.date || ''}${weekText ? `（${weekText}）` : ''}`;
        detailEpisodes.textContent = event.episode_label || `第 ${Number(event.season || 1)} 季`;

        const hasEpTitle = Boolean(String(event.episode_title || '').trim());
        detailEpTitleLabel.classList.toggle('d-none', !hasEpTitle);
        detailEpTitle.classList.toggle('d-none', !hasEpTitle);
        detailEpTitle.textContent = hasEpTitle ? event.episode_title : '';

        const hasRuntime = Number(event.runtime || 0) > 0;
        detailRuntimeLabel.classList.toggle('d-none', !hasRuntime);
        detailRuntime.classList.toggle('d-none', !hasRuntime);
        detailRuntime.textContent = hasRuntime ? `${Number(event.runtime)} 分钟` : '';

        const airedNums = Array.isArray(event.episode_numbers) ? event.episode_numbers : [];
        const inLibNums = Array.isArray(event.in_library_episodes) ? event.in_library_episodes : [];
        const inLibSet = new Set(inLibNums.map(v => Number(v)));
        const missingNums = airedNums.filter(v => !inLibSet.has(Number(v)));

        if (event.state === 'unknown') {
            detailLibrary.textContent = 'Emby 状态未知';
            detailMissingLabel.classList.add('d-none');
            detailMissing.classList.add('d-none');
        } else {
            detailLibrary.textContent = inLibNums.length ? formatEpisodeRanges(inLibNums) : '暂未入库';
            const showMissing = missingNums.length > 0;
            detailMissingLabel.classList.toggle('d-none', !showMissing);
            detailMissing.classList.toggle('d-none', !showMissing);
            detailMissing.textContent = showMissing ? formatEpisodeRanges(missingNums) : '';
        }

        const scopeInfo = payload.emby_drive_scope || {};
        const showScope = Boolean(payload.emby_configured && scopeInfo.active_label);
        detailScopeLabel.classList.toggle('d-none', !showScope);
        detailScope.classList.toggle('d-none', !showScope);
        if (showScope) {
            detailScope.textContent = scopeInfo.path_prefixes
                ? `${scopeInfo.active_label}（${scopeInfo.path_prefixes}）`
                : scopeInfo.active_label;
        }

        const tmdbHref = isSafeTmdbUrl(event.tmdb_url);
        if (tmdbHref) {
            detailTmdb.href = tmdbHref;
            detailTmdb.classList.remove('d-none');
        } else {
            detailTmdb.removeAttribute('href');
            detailTmdb.classList.add('d-none');
        }

        if (window.bootstrap?.Modal) {
            window.bootstrap.Modal.getOrCreateInstance(detailModalEl).show();
        }
    }

    function computeCounts(payload) {
        const counts = { all: 0, pending: 0, complete: 0, upcoming: 0 };
        const today = String(payload?.today || '');
        for (const day of (payload?.days || [])) {
            for (const event of (day.events || [])) {
                if (!matchesQuery(event)) continue;
                counts.all += 1;
                if (event.state === 'none' || event.state === 'partial') counts.pending += 1;
                if (event.state === 'complete') counts.complete += 1;
                if (today ? String(day.date || '') >= today : Boolean(day.is_today)) counts.upcoming += 1;
            }
        }
        return counts;
    }

    function renderSummary(payload) {
        summary.replaceChildren();
        const data = payload?.summary || {};
        const counts = computeCounts(payload);

        const filtersGroup = document.createElement('div');
        filtersGroup.className = 'watch-calendar-summary-group';
        const filterDefs = [
            { mode: 'all', icon: 'bi-calendar-event', label: '全部更新', count: counts.all },
            { mode: 'pending', icon: 'bi-exclamation-circle', label: '未齐', count: counts.pending },
            { mode: 'complete', icon: 'bi-check-circle', label: '已入库', count: counts.complete },
            { mode: 'upcoming', icon: 'bi-hourglass-split', label: '今日起', count: counts.upcoming },
        ];
        for (const def of filterDefs) {
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = `watch-calendar-summary-chip is-filter${state.filterMode === def.mode ? ' is-active' : ''}`;
            btn.dataset.filterMode = def.mode;
            btn.setAttribute('aria-pressed', state.filterMode === def.mode ? 'true' : 'false');
            btn.innerHTML = `<i class="bi ${def.icon}"></i><span>${escapeHtml(def.label)}</span><strong>${Number(def.count || 0)}</strong>`;
            filtersGroup.appendChild(btn);
        }

        const metaGroup = document.createElement('div');
        metaGroup.className = 'watch-calendar-summary-group';

        const sourceChip = document.createElement('span');
        sourceChip.className = 'watch-calendar-summary-chip';
        sourceChip.innerHTML = `<i class="bi bi-database"></i><span>来源</span><strong>${escapeHtml(payload?.source_label || '未配置')}</strong>`;
        metaGroup.appendChild(sourceChip);

        const subChip = document.createElement('span');
        subChip.className = 'watch-calendar-summary-chip';
        subChip.innerHTML = `<i class="bi bi-collection-play"></i><span>订阅</span><strong>${Number(data.subscriptions || 0)}</strong>`;
        metaGroup.appendChild(subChip);

        if (payload?.emby_configured) {
            const scope = payload.emby_drive_scope || {};
            const scopeLink = document.createElement('a');
            scopeLink.className = 'watch-calendar-summary-chip is-link';
            scopeLink.href = settingsUrl;
            scopeLink.title = scope.path_prefixes
                ? `当前 Emby 统计路径：${scope.path_prefixes}（点击前往修改）`
                : '当前统计全部网盘（点击前往指定网盘）';
            scopeLink.innerHTML = `<i class="bi bi-hdd-network"></i><span>网盘</span><strong>${escapeHtml(scope.active_label || '全部网盘')}</strong>`;
            metaGroup.appendChild(scopeLink);
        }

        summary.appendChild(filtersGroup);
        summary.appendChild(metaGroup);
    }

    function renderErrorState(icon, title, detail, showSettingsLink = false) {
        errorState.replaceChildren();
        const wrap = document.createElement('div');
        wrap.className = 'watch-calendar-state-inner';

        const iconEl = document.createElement('i');
        iconEl.className = `bi ${icon}`;
        wrap.appendChild(iconEl);

        const titleEl = document.createElement('strong');
        titleEl.textContent = title;
        wrap.appendChild(titleEl);

        const detailEl = document.createElement('span');
        detailEl.className = 'mt-2';
        detailEl.textContent = detail;
        wrap.appendChild(detailEl);

        if (showSettingsLink) {
            const link = document.createElement('a');
            link.className = 'btn btn-primary btn-sm rounded-pill mt-3';
            link.href = settingsUrl;
            const linkIcon = document.createElement('i');
            linkIcon.className = 'bi bi-gear me-1';
            link.appendChild(linkIcon);
            link.appendChild(document.createTextNode('前往配置'));
            wrap.appendChild(link);
        }

        errorState.appendChild(wrap);
    }

    function renderDesktop(payload) {
        weekdays.innerHTML = (payload.weekdays || []).map(day => `<div class="watch-calendar-weekday">${escapeHtml(day)}</div>`).join('');
        grid.innerHTML = (payload.days || []).map(day => {
            const events = (day.events || []).filter(event => eventMatches(event, day));
            const expanded = state.expandedDays.has(day.date);
            const visible = expanded ? events : events.slice(0, 5);
            let toggleBtn = '';
            if (events.length > 5) {
                toggleBtn = expanded
                    ? `<button type="button" class="watch-calendar-more is-collapse" data-expand-day="${escapeHtml(day.date)}">收起</button>`
                    : `<button type="button" class="watch-calendar-more" data-expand-day="${escapeHtml(day.date)}">+${events.length - visible.length} 展开</button>`;
            }
            const todayTag = day.is_today ? '<span class="watch-calendar-today-tag">今天</span>' : '';
            return `
                <div class="watch-calendar-day ${day.in_month ? '' : 'is-outside'} ${day.is_today ? 'is-today' : ''}" data-day-date="${escapeHtml(day.date)}">
                    <div class="watch-calendar-day-head">${todayTag}<span class="watch-calendar-day-number">${Number(day.day || 0)}</span></div>
                    <div class="watch-calendar-events">${visible.map(event => eventCard(event, day)).join('')}${toggleBtn}</div>
                </div>`;
        }).join('');
    }

    function renderMobile(payload) {
        const weekdayNames = payload.weekdays || [];
        const days = (payload.days || [])
            .map(day => ({ ...day, events: (day.events || []).filter(event => eventMatches(event, day)) }))
            .filter(day => day.events.length > 0);
        if (!days.length) {
            mobile.replaceChildren();
            const box = document.createElement('div');
            box.className = 'watch-calendar-state watch-calendar-mobile-empty';
            const icon = document.createElement('i');
            icon.className = 'bi bi-calendar-x';
            const title = document.createElement('strong');
            title.textContent = '当前筛选下没有匹配更新';
            const detail = document.createElement('span');
            detail.className = 'mt-2';
            detail.textContent = (state.query || state.filterMode !== 'all')
                ? '请尝试更换关键词或清空筛选条件。'
                : '当前月份暂无 TMDB 播出日期。';
            box.append(icon, title, detail);
            mobile.appendChild(box);
            return;
        }
        mobile.innerHTML = days.map(day => {
            const todayBadge = day.is_today ? '<span class="watch-calendar-today-tag">今天</span>' : '';
            return `
                <div class="watch-calendar-mobile-day ${day.is_today ? 'is-today' : ''}" data-day-date="${escapeHtml(day.date)}">
                    <div class="watch-calendar-mobile-date">${escapeHtml(String(day.date || '').slice(5).replace('-', '/'))}${todayBadge}<small>${escapeHtml(weekdayNames[day.weekday] || '')} · ${day.events.length} 条</small></div>
                    ${day.events.map(event => eventCard(event, day)).join('')}
                </div>`;
        }).join('');
    }

    function renderViews() {
        const payload = state.payload;
        if (!payload?.success) return;
        state.eventsById.clear();
        renderSummary(payload);
        renderDesktop(payload);
        renderMobile(payload);

        let matchedTotal = 0;
        for (const day of (payload.days || [])) {
            for (const event of (day.events || [])) {
                if (eventMatches(event, day)) matchedTotal += 1;
            }
        }
        const hasFilter = Boolean(state.query) || state.filterMode !== 'all';
        const showFilterEmpty = matchedTotal === 0 && hasFilter;
        filterEmpty.classList.toggle('d-none', !showFilterEmpty);
        if (showFilterEmpty) {
            filterEmptyText.textContent = state.query
                ? `未找到包含「${state.query}」且符合当前状态的剧集更新`
                : '当前状态筛选下暂无剧集更新';
        }
    }

    function syncWarning(message) {
        const text = String(message || '').trim();
        warningBar.classList.toggle('d-none', !text);
        warningText.textContent = text;
    }

    function setLoadingState(isLoading) {
        state.isLoading = isLoading;
        refreshBtn.disabled = isLoading;
        refreshIcon.classList.toggle('watch-calendar-spin', isLoading);
    }

    function syncUrlMonth(month, historyMode) {
        const url = new URL(window.location.href);
        if (url.searchParams.get('month') === month) return;
        url.searchParams.set('month', month);
        if (historyMode === 'push') {
            window.history.pushState({ month }, '', url);
        } else if (historyMode === 'replace') {
            window.history.replaceState({ month }, '', url);
        }
    }

    function highlightToday() {
        const todayKey = String(state.payload?.today || '');
        if (!todayKey) return;
        const desktopEl = grid.querySelector(`[data-day-date="${CSS.escape(todayKey)}"]`);
        const mobileEl = mobile.querySelector(`[data-day-date="${CSS.escape(todayKey)}"]`);
        const isMobile = window.matchMedia('(max-width: 760px)').matches;
        const target = isMobile ? mobileEl : desktopEl;
        if (!target) return;
        target.scrollIntoView({ behavior: 'smooth', block: 'center' });
        target.classList.remove('is-flash');
        void target.offsetWidth;
        target.classList.add('is-flash');
    }

    function render(payload, historyMode = 'replace') {
        state.payload = payload;
        state.month = payload.month || state.month;
        monthLabel.textContent = payload.month_label || formatMonthLabel(state.month);
        const hasEmby = Boolean(payload.emby_configured || String(payload.source_label || '').includes('Emby'));
        subtitle.textContent = `${payload.source_label || '自动选择订阅源'} · TMDB 播出日期 · ${hasEmby ? '实时入库进度' : '入库状态需联动 Emby'}`;
        syncWarning(payload.warning || '');

        loading.classList.add('d-none');
        errorState.classList.add('d-none');
        if (!payload.success) {
            feedback.classList.remove('d-none');
            errorState.classList.remove('d-none');
            shell.classList.add('d-none');
            filterEmpty.classList.add('d-none');
            summary.replaceChildren();
            mobile.replaceChildren();
            renderErrorState(
                payload.configured ? 'bi-exclamation-triangle' : 'bi-sliders',
                payload.configured ? '日历读取失败' : '追剧日历尚未配置',
                payload.error || '请检查 MoviePilot 与 TMDB 配置。',
                true,
            );
            syncUrlMonth(state.month, historyMode);
            return;
        }

        feedback.classList.add('d-none');
        shell.classList.remove('d-none');
        renderViews();
        syncUrlMonth(state.month, historyMode);
    }

    async function loadCalendar(month, { force = false, historyMode = 'replace' } = {}) {
        const targetMonth = String(month || state.month || todayMonthKey()).trim();
        state.month = targetMonth;
        state.expandedDays.clear();
        state.eventsById.clear();

        if (state.activeController) {
            state.activeController.abort();
        }
        const controller = new AbortController();
        state.activeController = controller;
        const seq = ++state.requestSeq;

        setLoadingState(true);
        feedback.classList.remove('d-none');
        loading.classList.remove('d-none');
        errorState.classList.add('d-none');
        shell.classList.add('d-none');
        filterEmpty.classList.add('d-none');
        syncWarning('');
        mobile.replaceChildren();
        monthLabel.textContent = formatMonthLabel(targetMonth);

        try {
            const url = new URL(apiUrl, window.location.origin);
            url.searchParams.set('month', targetMonth);
            if (force) url.searchParams.set('refresh', '1');
            const response = await fetch(url, {
                headers: { Accept: 'application/json' },
                signal: controller.signal,
            });
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            const data = await response.json();
            if (seq !== state.requestSeq) return;
            setLoadingState(false);
            render(data, historyMode);
        } catch (error) {
            if (error?.name === 'AbortError' || seq !== state.requestSeq) return;
            setLoadingState(false);
            loading.classList.add('d-none');
            feedback.classList.remove('d-none');
            errorState.classList.remove('d-none');
            shell.classList.add('d-none');
            renderErrorState('bi-wifi-off', '无法加载追剧日历', String(error?.message || error), false);
            syncUrlMonth(targetMonth, historyMode);
        }
    }

    function handlePosterError(event) {
        const img = event.target;
        if (!(img instanceof HTMLImageElement) || !img.closest('.watch-calendar-poster')) return;
        img.replaceWith(createPlaceholderEl());
    }

    document.addEventListener('error', handlePosterError, true);

    document.getElementById('watchCalendarPrevious').addEventListener('click', () => {
        const prevMonth = (state.payload?.month === state.month && state.payload?.previous_month)
            ? state.payload.previous_month
            : shiftMonth(state.month, -1);
        loadCalendar(prevMonth, { historyMode: 'push' });
    });

    document.getElementById('watchCalendarNext').addEventListener('click', () => {
        const nextMonth = (state.payload?.month === state.month && state.payload?.next_month)
            ? state.payload.next_month
            : shiftMonth(state.month, 1);
        loadCalendar(nextMonth, { historyMode: 'push' });
    });

    document.getElementById('watchCalendarToday').addEventListener('click', () => {
        const target = todayMonthKey();
        if (state.payload?.success && state.month === target) {
            highlightToday();
            return;
        }
        loadCalendar(target, { historyMode: 'push' });
    });

    refreshBtn.addEventListener('click', () => {
        if (state.isLoading) return;
        loadCalendar(state.month, { force: true, historyMode: 'none' });
    });

    search.addEventListener('input', event => {
        state.query = String(event.target.value || '').trim().toLowerCase();
        if (state.payload?.success) {
            renderViews();
        }
    });

    summary.addEventListener('click', event => {
        const button = event.target.closest('[data-filter-mode]');
        if (!button) return;
        const mode = button.dataset.filterMode;
        if (!mode || mode === state.filterMode) return;
        state.filterMode = mode;
        if (state.payload?.success) {
            renderViews();
        }
    });

    clearFiltersBtn.addEventListener('click', () => {
        state.query = '';
        state.filterMode = 'all';
        search.value = '';
        if (state.payload?.success) {
            renderViews();
        }
    });

    grid.addEventListener('click', event => {
        const expandBtn = event.target.closest('[data-expand-day]');
        if (expandBtn) {
            const dayKey = expandBtn.dataset.expandDay;
            if (state.expandedDays.has(dayKey)) {
                state.expandedDays.delete(dayKey);
            } else {
                state.expandedDays.add(dayKey);
            }
            renderDesktop(state.payload);
            return;
        }
        const card = event.target.closest('[data-event-key]');
        if (card) {
            openDetailModal(card.dataset.eventKey);
        }
    });

    mobile.addEventListener('click', event => {
        const card = event.target.closest('[data-event-key]');
        if (card) {
            openDetailModal(card.dataset.eventKey);
        }
    });

    window.addEventListener('popstate', () => {
        const url = new URL(window.location.href);
        const paramMonth = String(url.searchParams.get('month') || '').trim();
        const target = /^\d{4}-\d{1,2}$/.test(paramMonth) ? paramMonth : (page.dataset.initialMonth || todayMonthKey());
        if (target !== state.month) {
            loadCalendar(target, { historyMode: 'none' });
        }
    });

    document.addEventListener('keydown', event => {
        if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
        const activeTag = document.activeElement?.tagName;
        if (activeTag === 'INPUT' || activeTag === 'TEXTAREA' || activeTag === 'SELECT') return;
        if (detailModalEl?.classList.contains('show')) return;
        if (event.key === 'ArrowLeft') {
            event.preventDefault();
            document.getElementById('watchCalendarPrevious').click();
        } else if (event.key === 'ArrowRight') {
            event.preventDefault();
            document.getElementById('watchCalendarNext').click();
        }
    });

    loadCalendar(state.month, { historyMode: 'replace' });
})();
