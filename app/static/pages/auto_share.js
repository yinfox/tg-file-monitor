(() => {
    const root = document.getElementById('asApp');
    if (!root) return;

    const URLS = {
        status: root.dataset.statusUrl || '/api/auto-share/status',
        config: root.dataset.configUrl || '/api/auto-share/config',
        pause: root.dataset.pauseUrl || '/api/auto-share/pause',
        resume: root.dataset.resumeUrl || '/api/auto-share/resume',
        runNow: root.dataset.runUrl || '/api/auto-share/run-now',
        test: root.dataset.testUrl || '/api/auto-share/test-notify',
        embySearch: root.dataset.embySearchUrl || '/api/auto-share/emby-search',
        manualShare: root.dataset.manualShareUrl || '/api/auto-share/manual-share',
    };

    const els = {
        alert: document.getElementById('asAlert'),
        enabled: document.getElementById('asEnabled'),
        btnRefresh: document.getElementById('asBtnRefresh'),
        btnTogglePause: document.getElementById('asBtnTogglePause'),
        btnTogglePauseText: document.getElementById('asBtnTogglePauseText'),
        btnRunNow: document.getElementById('asBtnRunNow'),
        btnSave: document.getElementById('asBtnSave'),
        btnGenToken: document.getElementById('asBtnGenToken'),
        badgeState: document.getElementById('asBadgeState'),
        badge115: document.getElementById('asBadge115'),
        badgeTg: document.getElementById('asBadgeTg'),
        kpiPending: document.getElementById('asKpiPending'),
        kpiApprovals: document.getElementById('asKpiApprovals'),
        kpiShares: document.getElementById('asKpiShares'),
        kpiHour: document.getElementById('asKpiHour'),
        kpiDay: document.getElementById('asKpiDay'),
        pauseBanner: document.getElementById('asPauseBanner'),
        errorBanner: document.getElementById('asErrorBanner'),
        webhookToken: document.getElementById('asWebhookToken'),
        embyUrl: document.getElementById('asEmbyWebhookUrl'),
        symediaUrl: document.getElementById('asSymediaWebhookUrl'),
        pathMap: document.getElementById('asPathMap'),
        debounce: document.getElementById('asDebounce'),
        seriesDebounce: document.getElementById('asSeriesDebounce'),
        seriesRebuildCooldown: document.getElementById('asSeriesRebuildCooldown'),
        minInterval: document.getElementById('asMinInterval'),
        embyPollInterval: document.getElementById('asEmbyPollInterval'),
        embyPollEnabled: document.getElementById('asEmbyPollEnabled'),
        detectUpgrades: document.getElementById('asDetectUpgrades'),
        maxHour: document.getElementById('asMaxHour'),
        maxDay: document.getElementById('asMaxDay'),
        riskPause: document.getElementById('asRiskPause'),
        duration: document.getElementById('asDuration'),
        recvCode: document.getElementById('asRecvCode'),
        requireApproval: document.getElementById('asRequireApproval'),
        notifyUpgrade: document.getElementById('asNotifyUpgrade'),
        seriesRebuild: document.getElementById('asSeriesRebuild'),
        seriesCancelOld: document.getElementById('asSeriesCancelOld'),
        seriesEditRecent: document.getElementById('asSeriesEditRecent'),
        seriesDeleteOldMsg: document.getElementById('asSeriesDeleteOldMsg'),
        includePoster: document.getElementById('asIncludePoster'),
        includeOverview: document.getElementById('asIncludeOverview'),
        filterInclude: document.getElementById('asFilterInclude'),
        filterExclude: document.getElementById('asFilterExclude'),
        filterMinHeight: document.getElementById('asFilterMinHeight'),
        filterMaxAge: document.getElementById('asFilterMaxAge'),
        footerText: document.getElementById('asFooterText'),
        customTemplate: document.getElementById('asCustomTemplate'),
        shareChatId: document.getElementById('asShareChatId'),
        adminChatId: document.getElementById('asAdminChatId'),
        tgBotToken: document.getElementById('asTgBotToken'),
        tabApprovalCount: document.getElementById('asTabApprovalCount'),
        tabShareCount: document.getElementById('asTabShareCount'),
        approvalsBody: document.getElementById('asApprovalsBody'),
        sharesBody: document.getElementById('asSharesBody'),
        opsBody: document.getElementById('asOpsBody'),
        searchInput: document.getElementById('asSearchInput'),
        btnSearchEmby: document.getElementById('asBtnSearchEmby'),
        searchBody: document.getElementById('asSearchBody'),
        manualType: document.getElementById('asManualType'),
        manualTitle: document.getElementById('asManualTitle'),
        manualPath: document.getElementById('asManualPath'),
        manualCid: document.getElementById('asManualCid'),
        btnManualDirect: document.getElementById('asBtnManualDirect'),
    };

    let currentPaused = false;
    let alertTimer = null;

    function showAlert(msg, kind = 'success') {
        if (!els.alert) return;
        els.alert.className = `as-toast alert alert-${kind} py-2 px-3 mb-0 shadow`;
        els.alert.textContent = msg;
        if (alertTimer) clearTimeout(alertTimer);
        alertTimer = setTimeout(() => els.alert.classList.add('d-none'), 4500);
    }

    function escapeHtml(val) {
        return String(val ?? '').replace(/[&<>"']/g, ch => ({
            '&': '&amp;',
            '<': '&lt;',
            '>': '&gt;',
            '"': '&quot;',
            "'": '&#39;',
        }[ch]));
    }

    function formatTs(ts) {
        const n = Number(ts || 0);
        if (!n) return '-';
        try {
            return new Date(n * 1000).toLocaleString('zh-CN', { hour12: false });
        } catch {
            return String(ts);
        }
    }

    function updateWebhookUrls(tokenConfigured) {
        const origin = window.location.origin;
        const rawTok = (els.webhookToken.value || '').trim();
        const tok = rawTok || (tokenConfigured ? '<已保存的webhook_token>' : '<请先生成并保存>');
        els.embyUrl.value = `${origin}/api/v1/webhook/auto-share/emby?token=${encodeURIComponent(tok).replace(/%3C/g, '<').replace(/%3E/g, '>')}`;
        els.symediaUrl.value = `${origin}/api/v1/webhook/auto-share/symedia?token=${encodeURIComponent(tok).replace(/%3C/g, '<').replace(/%3E/g, '>')}`;
    }

    function applyStatus(data) {
        const cfg = data.config || {};
        const rt = data.runtime || {};
        currentPaused = !!rt.paused;

        els.enabled.checked = !!cfg.enabled;
        els.pathMap.value = cfg.path_map || '';
        els.debounce.value = cfg.debounce_seconds ?? 60;
        els.seriesDebounce.value = cfg.series_debounce_seconds ?? 600;
        els.seriesRebuildCooldown.value = cfg.series_rebuild_cooldown_seconds ?? 1800;
        els.minInterval.value = cfg.min_interval_seconds ?? 60;
        els.embyPollInterval.value = cfg.emby_poll_interval_seconds ?? 60;
        els.embyPollEnabled.checked = cfg.emby_poll_enabled !== false;
        els.detectUpgrades.checked = cfg.detect_share_upgrades !== false;
        els.maxHour.value = cfg.max_per_hour ?? 10;
        els.maxDay.value = cfg.max_per_day ?? 40;
        els.riskPause.value = cfg.risk_pause_minutes ?? 180;
        els.duration.value = cfg.share_duration_days ?? -1;
        els.recvCode.value = cfg.custom_receive_code || '';
        els.requireApproval.checked = !!cfg.require_approval;
        els.notifyUpgrade.checked = !!cfg.notify_on_movie_upgrade;
        els.seriesRebuild.checked = cfg.series_rebuild_on_update !== false;
        els.seriesCancelOld.checked = !!cfg.series_cancel_old_share;
        els.seriesEditRecent.checked = !!cfg.series_edit_recent_message;
        els.seriesDeleteOldMsg.checked = !!cfg.series_delete_old_message;
        els.includePoster.checked = cfg.include_poster !== false;
        els.includeOverview.checked = cfg.include_overview !== false;
        els.filterInclude.value = cfg.filter_include_keywords || '';
        els.filterExclude.value = cfg.filter_exclude_keywords || '';
        els.filterMinHeight.value = String(cfg.filter_min_height ?? 0);
        els.filterMaxAge.value = String(cfg.filter_max_air_age_days ?? 0);
        els.footerText.value = cfg.footer_text || '';
        els.customTemplate.value = cfg.custom_template || '';
        els.shareChatId.value = cfg.tg_share_chat_id || '';
        els.adminChatId.value = cfg.tg_admin_chat_id || '';

        els.webhookToken.value = '';
        els.webhookToken.placeholder = cfg.webhook_token_configured
            ? '已保存密钥（留空保持不变）'
            : '请点击右侧“生成”或手动填入密钥';
        els.tgBotToken.value = '';
        els.tgBotToken.placeholder = cfg.tg_bot_token_configured
            ? '已保存自定义 Bot Token（留空保持不变）'
            : '留空自动复用主配置 bot.token / TELEGRAM_BOT_TOKEN';

        updateWebhookUrls(!!cfg.webhook_token_configured);

        if (rt.paused) {
            els.badgeState.className = 'badge bg-warning text-dark';
            els.badgeState.textContent = '熔断/暂停中';
            els.btnTogglePauseText.textContent = '恢复';
            els.pauseBanner.classList.remove('d-none');
            els.pauseBanner.textContent = `当前处于暂停状态（至 ${formatTs(rt.paused_until)}）：${rt.pause_reason || '未填写原因'}`;
        } else if (cfg.enabled) {
            els.badgeState.className = 'badge bg-success';
            els.badgeState.textContent = '运行中';
            els.btnTogglePauseText.textContent = '暂停';
            els.pauseBanner.classList.add('d-none');
        } else {
            els.badgeState.className = 'badge bg-secondary';
            els.badgeState.textContent = '未启用';
            els.btnTogglePauseText.textContent = '暂停';
            els.pauseBanner.classList.add('d-none');
        }

        els.badge115.className = `badge ${data.has_115_cookie ? 'bg-success' : 'bg-danger'}`;
        els.badge115.textContent = data.has_115_cookie ? '115 Cookie 已就绪' : '缺少主 115 Cookie';

        els.badgeTg.className = `badge ${data.has_tg_bot_token ? 'bg-success' : 'bg-danger'}`;
        els.badgeTg.textContent = data.has_tg_bot_token ? 'TG Bot 已就绪' : '缺少 TG Bot Token';

        if (rt.last_error) {
            els.errorBanner.classList.remove('d-none');
            els.errorBanner.textContent = `最近错误：${rt.last_error}`;
        } else {
            els.errorBanner.classList.add('d-none');
        }

        els.kpiPending.textContent = rt.pending_count ?? 0;
        els.kpiApprovals.textContent = rt.pending_approval_count ?? 0;
        els.kpiShares.textContent = rt.shares_count ?? 0;
        els.kpiHour.textContent = `${rt.hour_ops ?? 0} / ${cfg.max_per_hour ?? 10}`;
        els.kpiDay.textContent = `${rt.day_ops ?? 0} / ${cfg.max_per_day ?? 40}`;

        els.tabApprovalCount.textContent = (data.pending_approvals || []).length;
        els.tabShareCount.textContent = (data.recent_shares || []).length;

        renderApprovals(data.pending_approvals || []);
        renderShares(data.recent_shares || []);
        renderOps(data.recent_ops || []);
    }

    function renderApprovals(items) {
        if (!items.length) {
            els.approvalsBody.innerHTML = '<tr><td colspan="5" class="text-center text-muted py-3">暂无待确认项</td></tr>';
            return;
        }
        els.approvalsBody.innerHTML = items.map(item => {
            const label = item.media_type === 'movie' ? '电影' : '剧集';
            const yearStr = item.year ? ` (${item.year})` : '';
            const eps = (item.episodes || []).join('、') || '-';
            const target = item.target_path || item.target_cid || '-';
            const mk = encodeURIComponent(item.media_key || '');
            return `
                <tr>
                    <td><span class="badge bg-info text-dark me-1">${label}</span>${escapeHtml(item.title || '')}${escapeHtml(yearStr)}</td>
                    <td class="font-monospace small">${escapeHtml(eps)}</td>
                    <td class="font-monospace small text-break">${escapeHtml(target)}</td>
                    <td class="small text-muted">${escapeHtml(formatTs(item.updated_at))}</td>
                    <td class="text-end text-nowrap">
                        <button type="button" class="btn btn-sm btn-success py-0 px-2 me-1 as-approve-btn" data-key="${mk}">确认分享</button>
                        <button type="button" class="btn btn-sm btn-outline-secondary py-0 px-2 as-skip-btn" data-key="${mk}">跳过</button>
                    </td>
                </tr>
            `;
        }).join('');
    }

    function renderShares(items) {
        if (!items.length) {
            els.sharesBody.innerHTML = '<tr><td colspan="7" class="text-center text-muted py-3">暂无分享记录</td></tr>';
            return;
        }
        els.sharesBody.innerHTML = items.map(item => {
            const label = item.media_type === 'movie' ? '电影' : '剧集';
            const yearStr = item.year ? ` (${item.year})` : '';
            const url = String(item.share_url || '');
            const mk = encodeURIComponent(item.media_key || '');
            return `
                <tr>
                    <td>${escapeHtml(item.title || '')}${escapeHtml(yearStr)}</td>
                    <td><span class="badge bg-secondary">${label}</span></td>
                    <td class="font-monospace small">${escapeHtml(item.last_episode || '-')}</td>
                    <td><a class="as-share-link font-monospace small" href="${escapeHtml(url)}" target="_blank" rel="noopener">${escapeHtml(url)}</a></td>
                    <td class="font-monospace small">${escapeHtml(item.receive_code || '-')}</td>
                    <td class="small text-muted">${escapeHtml(formatTs(item.updated_at))}</td>
                    <td class="text-end text-nowrap">
                        <button type="button" class="btn btn-sm btn-outline-primary py-0 px-2 me-1 as-share-resend-btn" data-key="${mk}">重发</button>
                        <button type="button" class="btn btn-sm btn-outline-secondary py-0 px-2 me-1 as-share-copy-btn" data-url="${escapeHtml(url)}">复制</button>
                        <button type="button" class="btn btn-sm btn-outline-danger py-0 px-2 as-share-del-btn" data-key="${mk}">删除</button>
                    </td>
                </tr>
            `;
        }).join('');
    }

    function renderOps(items) {
        if (!items.length) {
            els.opsBody.innerHTML = '<tr><td colspan="4" class="text-center text-muted py-3">暂无操作记录</td></tr>';
            return;
        }
        const badgeMap = {
            ok: ['bg-success', '成功'],
            risk_control: ['bg-danger', '风控'],
            failed: ['bg-warning text-dark', '失败'],
            approved_skip: ['bg-secondary', '已跳过'],
            filtered: ['bg-info text-dark', '已筛选'],
        };
        els.opsBody.innerHTML = items.map(item => {
            const [cls, text] = badgeMap[item.status] || ['bg-secondary', item.status || '-'];
            return `
                <tr>
                    <td class="small text-muted text-nowrap">${escapeHtml(formatTs(item.created_at))}</td>
                    <td><span class="badge ${cls}">${escapeHtml(text)}</span></td>
                    <td class="font-monospace small">${escapeHtml(item.media_key || '')}</td>
                    <td class="small text-break">${escapeHtml(item.detail || '')}</td>
                </tr>
            `;
        }).join('');
    }

    async function fetchStatus() {
        try {
            const resp = await fetch(URLS.status, { credentials: 'same-origin' });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '读取状态失败');
            applyStatus(data);
        } catch (err) {
            showAlert(`刷新状态失败：${err.message}`, 'danger');
        }
    }

    async function saveConfig() {
        const payload = {
            enabled: els.enabled.checked,
            path_map: els.pathMap.value.trim(),
            debounce_seconds: Number(els.debounce.value || 60),
            series_debounce_seconds: Number(els.seriesDebounce.value ?? 600),
            series_rebuild_cooldown_seconds: Number(els.seriesRebuildCooldown.value ?? 1800),
            min_interval_seconds: Number(els.minInterval.value || 60),
            emby_poll_interval_seconds: Number(els.embyPollInterval.value || 60),
            emby_poll_enabled: els.embyPollEnabled.checked,
            detect_share_upgrades: els.detectUpgrades.checked,
            max_per_hour: Number(els.maxHour.value || 10),
            max_per_day: Number(els.maxDay.value || 40),
            risk_pause_minutes: Number(els.riskPause.value || 180),
            share_duration_days: Number(els.duration.value || -1),
            custom_receive_code: els.recvCode.value.trim(),
            require_approval: els.requireApproval.checked,
            notify_on_movie_upgrade: els.notifyUpgrade.checked,
            series_rebuild_on_update: els.seriesRebuild.checked,
            series_cancel_old_share: els.seriesCancelOld.checked,
            series_edit_recent_message: els.seriesEditRecent.checked,
            series_delete_old_message: els.seriesDeleteOldMsg.checked,
            include_poster: els.includePoster.checked,
            include_overview: els.includeOverview.checked,
            filter_include_keywords: els.filterInclude.value.trim(),
            filter_exclude_keywords: els.filterExclude.value.trim(),
            filter_min_height: Number(els.filterMinHeight.value || 0),
            filter_max_air_age_days: Number(els.filterMaxAge.value || 0),
            footer_text: els.footerText.value.trim(),
            custom_template: els.customTemplate.value.trim(),
            tg_share_chat_id: els.shareChatId.value.trim(),
            tg_admin_chat_id: els.adminChatId.value.trim(),
        };
        const tok = els.webhookToken.value.trim();
        if (tok) payload.webhook_token = tok;
        const botTok = els.tgBotToken.value.trim();
        if (botTok) payload.tg_bot_token = botTok;

        try {
            const resp = await fetch(URLS.config, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(payload),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '保存失败');
            showAlert('配置已保存并生效', 'success');
            await fetchStatus();
        } catch (err) {
            showAlert(`保存失败：${err.message}`, 'danger');
        }
    }

    els.btnRefresh.addEventListener('click', fetchStatus);
    els.btnSave.addEventListener('click', saveConfig);

    els.btnGenToken.addEventListener('click', () => {
        const bytes = new Uint8Array(18);
        crypto.getRandomValues(bytes);
        const token = Array.from(bytes, b => b.toString(16).padStart(2, '0')).join('');
        els.webhookToken.value = token;
        updateWebhookUrls(true);
        showAlert('已生成随机密钥，请点击右上角“保存配置”生效', 'info');
    });

    els.webhookToken.addEventListener('input', () => updateWebhookUrls(false));

    els.btnTogglePause.addEventListener('click', async () => {
        const url = currentPaused ? URLS.resume : URLS.pause;
        try {
            const resp = await fetch(url, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify(currentPaused ? {} : { minutes: Number(els.riskPause.value || 180), reason: '手动暂停' }),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '操作失败');
            showAlert(currentPaused ? '已恢复自动分享' : '已暂停自动分享', 'info');
            await fetchStatus();
        } catch (err) {
            showAlert(`操作失败：${err.message}`, 'danger');
        }
    });

    els.btnRunNow.addEventListener('click', async () => {
        try {
            const resp = await fetch(URLS.runNow, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                credentials: 'same-origin',
                body: JSON.stringify({ force_all: false }),
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '执行失败');
            showAlert(`执行完成：处理 ${data.processed || 0} 条（状态：${data.status}）`, 'success');
            await fetchStatus();
        } catch (err) {
            showAlert(`执行失败：${err.message}`, 'danger');
        }
    });

    root.querySelectorAll('.as-copy-btn').forEach(btn => {
        btn.addEventListener('click', async () => {
            const target = document.getElementById(btn.dataset.copyTarget);
            if (!target) return;
            try {
                await navigator.clipboard.writeText(target.value);
                showAlert('地址已复制到剪贴板', 'success');
            } catch {
                target.select();
                document.execCommand('copy');
                showAlert('地址已复制', 'success');
            }
        });
    });

    root.querySelectorAll('.as-test-btn').forEach(btn => {
        btn.addEventListener('click', async () => {
            const target = btn.dataset.target || 'admin';
            try {
                const resp = await fetch(URLS.test, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({ target }),
                });
                const data = await resp.json();
                if (!resp.ok || !data.success) throw new Error(data.message || '发送失败');
                showAlert(`测试消息已发送到 ${target === 'share' ? '分享频道' : '管理告警 Chat'}`, 'success');
            } catch (err) {
                showAlert(`测试发送失败：${err.message}`, 'danger');
            }
        });
    });

    els.approvalsBody.addEventListener('click', async (ev) => {
        const approveBtn = ev.target.closest('.as-approve-btn');
        const skipBtn = ev.target.closest('.as-skip-btn');
        if (!approveBtn && !skipBtn) return;
        const btn = approveBtn || skipBtn;
        const encodedKey = btn.dataset.key || '';
        const action = approveBtn ? 'approve' : 'skip';
        btn.disabled = true;
        try {
            const resp = await fetch(`/api/auto-share/approvals/${encodedKey}/${action}`, {
                method: 'POST',
                credentials: 'same-origin',
            });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '操作失败');
            showAlert(approveBtn ? '已确认创建并推送分享' : '已跳过该条待确认项', 'success');
            await fetchStatus();
        } catch (err) {
            showAlert(`操作失败：${err.message}`, 'danger');
            btn.disabled = false;
        }
    });


    let lastSearchItems = [];

    function renderSearchResults(items) {
        lastSearchItems = items || [];
        if (!els.searchBody) return;
        if (!lastSearchItems.length) {
            els.searchBody.innerHTML = '<tr><td colspan="4" class="text-center text-muted py-3">未找到匹配的 Emby 电影或剧集</td></tr>';
            return;
        }
        els.searchBody.innerHTML = lastSearchItems.map((item, idx) => {
            const label = item.media_type === 'movie' ? '电影' : '剧集';
            const yearStr = item.year ? ` (${item.year})` : '';
            const tmdbBadge = item.tmdb_id ? ` <span class="badge bg-light text-dark border font-monospace">TMDB ${escapeHtml(item.tmdb_id)}</span>` : '';
            const pathHtml = item.in_whitelist
                ? `<span class="font-monospace small text-break">${escapeHtml(item.target_path || '')}</span>`
                : `<span class="small text-danger">${escapeHtml(item.map_error || '不在白名单内')}</span><div class="font-monospace small text-muted text-break">${escapeHtml(item.local_path || '')}</div>`;
            const statusHtml = item.already_shared
                ? `<span class="badge bg-success">已分享</span>${item.share_url ? ` <a class="small ms-1" href="${escapeHtml(item.share_url)}" target="_blank" rel="noopener">查看</a>` : ''}`
                : `<span class="badge bg-secondary">未分享</span>`;
            const btnHtml = !item.in_whitelist
                ? `<button type="button" class="btn btn-sm btn-outline-secondary py-0 px-2" disabled>不在白名单</button>`
                : (item.already_shared
                    ? `<button type="button" class="btn btn-sm btn-outline-primary py-0 px-2 as-manual-item-btn" data-idx="${idx}">重发原链接</button>`
                    : `<button type="button" class="btn btn-sm btn-success py-0 px-2 as-manual-item-btn" data-idx="${idx}">创建并分享</button>`);
            return `
                <tr>
                    <td><span class="badge bg-info text-dark me-1">${label}</span>${escapeHtml(item.title || '')}${escapeHtml(yearStr)}${tmdbBadge}</td>
                    <td>${pathHtml}</td>
                    <td>${statusHtml}</td>
                    <td class="text-end text-nowrap">${btnHtml}</td>
                </tr>
            `;
        }).join('');
    }

    async function searchEmby() {
        const q = (els.searchInput.value || '').trim();
        if (!q) {
            showAlert('请输入片名或剧名关键词', 'warning');
            return;
        }
        els.btnSearchEmby.disabled = true;
        try {
            const resp = await fetch(`${URLS.embySearch}?q=${encodeURIComponent(q)}&limit=20`, { credentials: 'same-origin' });
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '搜索失败');
            renderSearchResults(data.items || []);
            showAlert(`找到 ${(data.items || []).length} 条匹配结果`, 'info');
        } catch (err) {
            showAlert(`搜索失败：${err.message}`, 'danger');
        } finally {
            els.btnSearchEmby.disabled = false;
        }
    }

    if (els.btnSearchEmby) {
        els.btnSearchEmby.addEventListener('click', searchEmby);
    }
    if (els.searchInput) {
        els.searchInput.addEventListener('keydown', (ev) => {
            if (ev.key === 'Enter') {
                ev.preventDefault();
                searchEmby();
            }
        });
    }
    if (els.searchBody) {
        els.searchBody.addEventListener('click', async (ev) => {
            const btn = ev.target.closest('.as-manual-item-btn');
            if (!btn) return;
            const item = lastSearchItems[Number(btn.dataset.idx)];
            if (!item) return;
            btn.disabled = true;
            const origText = btn.textContent;
            btn.textContent = '处理中...';
            try {
                const resp = await fetch(URLS.manualShare, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({
                        media_key: item.media_key,
                        media_type: item.media_type,
                        title: item.title,
                        year: item.year,
                        item_id: item.item_id,
                        tmdb_id: item.tmdb_id,
                        local_path: item.local_path,
                        resend_if_exists: true,
                    }),
                });
                const data = await resp.json();
                if (!resp.ok || !data.success) throw new Error(data.message || '分享失败');
                showAlert(data.message || '操作成功', 'success');
                await fetchStatus();
                await searchEmby();
            } catch (err) {
                showAlert(`分享失败：${err.message}`, 'danger');
                btn.disabled = false;
                btn.textContent = origText;
            }
        });
    }
    if (els.btnManualDirect) {
        els.btnManualDirect.addEventListener('click', async () => {
            const p115Path = (els.manualPath.value || '').trim();
            const p115Cid = (els.manualCid.value || '').trim();
            if (!p115Path && !p115Cid) {
                showAlert('请填写 115 路径或目录 CID', 'warning');
                return;
            }
            els.btnManualDirect.disabled = true;
            try {
                const resp = await fetch(URLS.manualShare, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    credentials: 'same-origin',
                    body: JSON.stringify({
                        media_type: els.manualType.value || 'series',
                        title: (els.manualTitle.value || '').trim(),
                        p115_path: p115Path,
                        p115_cid: p115Cid,
                        resend_if_exists: true,
                    }),
                });
                const data = await resp.json();
                if (!resp.ok || !data.success) throw new Error(data.message || '分享失败');
                showAlert(data.message || '操作成功', 'success');
                await fetchStatus();
            } catch (err) {
                showAlert(`分享失败：${err.message}`, 'danger');
            } finally {
                els.btnManualDirect.disabled = false;
            }
        });
    }


    els.sharesBody.addEventListener('click', async (ev) => {
        const copyBtn = ev.target.closest('.as-share-copy-btn');
        if (copyBtn) {
            const url = copyBtn.dataset.url || '';
            try {
                await navigator.clipboard.writeText(url);
                showAlert('分享链接已复制', 'success');
            } catch {
                showAlert('复制失败，请手动复制链接', 'warning');
            }
            return;
        }
        const resendBtn = ev.target.closest('.as-share-resend-btn');
        const delBtn = ev.target.closest('.as-share-del-btn');
        if (!resendBtn && !delBtn) return;
        const btn = resendBtn || delBtn;
        const mk = btn.dataset.key || '';
        if (delBtn && !confirm('确定删除该条已分享记录吗？删除后可重新创建 115 分享链接。')) return;
        btn.disabled = true;
        try {
            const resp = await fetch(
                resendBtn ? `/api/auto-share/shares/${mk}/resend` : `/api/auto-share/shares/${mk}`,
                { method: resendBtn ? 'POST' : 'DELETE', credentials: 'same-origin' }
            );
            const data = await resp.json();
            if (!resp.ok || !data.success) throw new Error(data.message || '操作失败');
            showAlert(data.message || (resendBtn ? '已重发原链接' : '已删除分享记录'), 'success');
            await fetchStatus();
        } catch (err) {
            showAlert(`操作失败：${err.message}`, 'danger');
            btn.disabled = false;
        }
    });

    fetchStatus();
})();
