(() => {
    document.addEventListener('DOMContentLoaded', () => {
        const appRoot = document.getElementById('ppApp');
        if (!appRoot) return;

        const $ = (sel, root) => (root || document).querySelector(sel);
        const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));

        function esc(s) {
            return String(s ?? '').replace(/[&<>"']/g, c => ({
                '&': '&amp;',
                '<': '&lt;',
                '>': '&gt;',
                '"': '&quot;',
                "'": '&#39;',
            }[c]));
        }

        function toast(msg, ok) {
            const el = document.createElement('div');
            el.className = 'alert alert-' + (ok === false ? 'danger' : 'success') + ' position-fixed top-0 start-50 translate-middle-x mt-3 shadow pp-toast';
            el.textContent = msg;
            document.body.appendChild(el);
            window.setTimeout(() => el.remove(), 3500);
        }

        function copyText(text) {
            if (navigator.clipboard && window.isSecureContext) {
                return navigator.clipboard.writeText(text);
            }
            return new Promise((resolve, reject) => {
                try {
                    const ta = document.createElement('textarea');
                    ta.value = text;
                    ta.className = 'pp-copy-buffer';
                    document.body.appendChild(ta);
                    ta.focus();
                    ta.select();
                    const ok = document.execCommand('copy');
                    document.body.removeChild(ta);
                    if (ok) resolve();
                    else reject(new Error('copy failed'));
                } catch (err) {
                    reject(err);
                }
            });
        }

        function activateTab(tabBtnId) {
            const btn = $('#' + tabBtnId);
            if (!btn) return;
            if (window.bootstrap && bootstrap.Tab) {
                bootstrap.Tab.getOrCreateInstance(btn).show();
            } else {
                btn.click();
            }
        }

        function refreshTabCounts() {
            const nSrv = $$('.server-item').length;
            const n115 = $$('.account-item').length;
            const n123 = $$('.account123-item').length;
            const nGy = $$('.account-guangya-item').length;
            $('#cntServers').textContent = nSrv;
            $('#cntAcc115').textContent = n115;
            $('#cntAcc123').textContent = n123;
            $('#cntAccGy').textContent = nGy;
            $('#serversEmpty').classList.toggle('d-none', nSrv > 0);
            $('#accountsEmpty').classList.toggle('d-none', n115 > 0);
            $('#accounts123Empty').classList.toggle('d-none', n123 > 0);
            $('#accountsGuangyaEmpty').classList.toggle('d-none', nGy > 0);
        }

        function refreshTestServerOptions() {
            const sel = $('#testServer');
            if (!sel) return;
            const current = sel.value;
            sel.innerHTML = '';
            let count = 0;
            $$('.server-item').forEach(item => {
                const name = $('.srv-name', item).value.trim();
                if (!name) return;
                const opt = document.createElement('option');
                opt.value = name;
                opt.textContent = name;
                sel.appendChild(opt);
                count += 1;
            });
            if (!count) {
                const opt = document.createElement('option');
                opt.value = '';
                opt.textContent = '（先在「Emby 入口」中添加并保存）';
                sel.appendChild(opt);
            } else if (current) {
                sel.value = current;
            }
        }

        function refreshGyFallback115DatalistFromDom() {
            const accounts = $$('.account-item').map(el => ({
                name: ($('.acc-name', el)?.value || '').trim(),
            })).filter(a => a.name);
            refreshGyFallback115Options(accounts);
        }

        function addAccount(data) {
            const node = $('#tplAccount').content.cloneNode(true);
            const item = $('.account-item', node);
            $('.acc-name', item).value = data?.name || '';
            $('.acc-copydir', item).value = data?.play_copy_dir || 'RediaPlay';
            $('.acc-del-hour', item).value = data?.auto_delete_hour ?? 3;
            $('.acc-del-minute', item).value = data?.auto_delete_minute ?? 30;
            $('.acc-autodel', item).checked = data?.auto_delete !== false;
            $('.acc-regions', item).value = data?.allowed_regions || '';
            if (data?.cookie_masked) {
                $('.acc-cookie-hint', item).textContent = `(已保存 ${data.cookie_masked})`;
            }
            $('.acc-remove', item).addEventListener('click', () => {
                item.remove();
                refreshTabCounts();
                refreshGyFallback115DatalistFromDom();
                refreshAllFlowBuilders();
            });
            $('.acc-clean-copies', item)?.addEventListener('click', async e => {
                const btn = e.currentTarget;
                const name = ($('.acc-name', item)?.value || '').trim();
                if (!name) {
                    toast('请先填写并保存账号名', false);
                    return;
                }
                if (!window.confirm(`确认立即清理 115 账号「${name}」的播放副本？`)) return;
                btn.disabled = true;
                try {
                    const resp = await fetch('/api/playback_proxy/clean_copies', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ account: name }),
                    });
                    const res = await resp.json().catch(() => ({}));
                    if (!resp.ok || !res.success) {
                        throw new Error(res.message || '清理失败');
                    }
                    const r = res.result || {};
                    toast(`账号「${name}」已清理 ${r.deleted || 0} 个副本（跳过近期保护 ${r.skipped_recent || 0} 个）`, true);
                    loadStatus();
                } catch (err) {
                    toast(err?.message || '清理失败', false);
                } finally {
                    btn.disabled = false;
                }
            });
            const syncAccTitle = () => {
                const titleEl = $('.acc-title-display', item);
                if (titleEl) titleEl.textContent = ($('.acc-name', item)?.value || '').trim() || '未命名账号';
            };
            syncAccTitle();
            $('.acc-name', item).addEventListener('input', () => {
                syncAccTitle();
                refreshGyFallback115DatalistFromDom();
                refreshAllFlowBuilders();
            });
            $('.acc-regions', item).addEventListener('input', refreshAllFlowBuilders);
            $('#accountsList').appendChild(node);
            refreshTabCounts();
            refreshGyFallback115DatalistFromDom();
            refreshAllFlowBuilders();
        }

        function addAccount123(data) {
            const node = $('#tplAccount123').content.cloneNode(true);
            const item = $('.account123-item', node);
            $('.acc123-name', item).value = data?.name || '';
            $('.acc123-username', item).value = data?.username || '';
            if (data?.password_masked) $('.acc123-password-hint', item).textContent = '(已保存)';
            $('.acc123-clientid', item).value = data?.client_id || '';
            if (data?.client_secret_masked) $('.acc123-secret-hint', item).textContent = '(已保存)';
            $('.acc123-remove', item).addEventListener('click', () => {
                item.remove();
                refreshTabCounts();
                refreshAllFlowBuilders();
            });
            const syncAcc123Title = () => {
                const titleEl = $('.acc123-title-display', item);
                if (titleEl) titleEl.textContent = ($('.acc123-name', item)?.value || '').trim() || '未命名账号';
            };
            syncAcc123Title();
            $('.acc123-name', item).addEventListener('input', () => {
                syncAcc123Title();
                refreshAllFlowBuilders();
            });
            $('#accounts123List').appendChild(node);
            refreshTabCounts();
            refreshAllFlowBuilders();
        }

        function addAccountGuangya(data) {
            const node = $('#tplAccountGuangya').content.cloneNode(true);
            const item = $('.account-guangya-item', node);
            $('.accgy-name', item).value = data?.name || '';
            if (data?.access_token_masked) $('.accgy-token-hint', item).textContent = '(已保存)';
            if (data?.refresh_token_masked) $('.accgy-refresh-hint', item).textContent = '(已保存)';
            $('.accgy-remove', item).addEventListener('click', () => {
                item.remove();
                refreshTabCounts();
                refreshAllFlowBuilders();
            });
            const syncAccGyTitle = () => {
                const titleEl = $('.accgy-title-display', item);
                if (titleEl) titleEl.textContent = ($('.accgy-name', item)?.value || '').trim() || '未命名账号';
            };
            syncAccGyTitle();
            $('.accgy-name', item).addEventListener('input', () => {
                syncAccGyTitle();
                refreshAllFlowBuilders();
            });
            $('#accountsGuangyaList').appendChild(node);
            refreshTabCounts();
            refreshAllFlowBuilders();
        }

        // ---------- 可视化路由流程图引擎（双向无损同步 filepath_mapping） ----------
        function getKnownAccounts() {
            const a115 = $$('.account-item').map(el => ({
                name: $('.acc-name', el).value.trim(),
                regions: ($('.acc-regions', el)?.value || '').trim(),
            })).filter(a => a.name);
            const a123 = $$('.account123-item').map(el => $('.acc123-name', el).value.trim()).filter(Boolean);
            const agy = $$('.account-guangya-item').map(el => $('.accgy-name', el).value.trim()).filter(Boolean);
            const regionMap = {};
            a115.forEach(a => { regionMap[a.name] = a.regions; });
            return { a115, a123, agy, regionMap };
        }

        function parseMappingTextToFlow(text) {
            const known = getKnownAccounts();
            const set123 = new Set(known.a123);
            const setGy = new Set(known.agy);
            const rules = [];
            const comments = [];
            for (const rawLine of String(text || '').split(/\r?\n/)) {
                const line = rawLine.trim();
                if (!line) continue;
                if (line.startsWith('#') || !line.includes('=>')) {
                    comments.push(rawLine);
                    continue;
                }
                const idx = line.indexOf('=>');
                const prefix = line.slice(0, idx).trim();
                let target = line.slice(idx + 2).trim();
                if (!prefix || !target) continue;

                let relay = false;
                if (/^proxy\s+/i.test(target)) {
                    relay = true;
                    target = target.replace(/^proxy\s+/i, '').trim();
                }
                if (/^https?:\/\//i.test(target)) {
                    rules.push({ prefix, mode: 'http', url: target, relay });
                    continue;
                }
                if (target.includes('>>')) {
                    const [srcRaw, dstRaw] = target.split('>>', 2);
                    const src = srcRaw.trim().replace(/^\/+|\/+$/g, '');
                    const dsts = dstRaw.split(/[,，]/).map(s => s.trim().replace(/^\/+|\/+$/g, '')).filter(Boolean);
                    rules.push({
                        prefix,
                        mode: 'copy',
                        source: src,
                        nodes: dsts.map(name => ({ name, threshold: '' })),
                    });
                    continue;
                }
                if (target.includes('>')) {
                    const nodes = target.split('>').map(p => {
                        const clean = p.trim().replace(/^\/+|\/+$/g, '');
                        if (!clean) return null;
                        if (clean.includes('@')) {
                            const [n, t] = clean.split('@', 2);
                            const tn = t.trim();
                            return { name: n.trim().replace(/^\/+|\/+$/g, ''), threshold: /^\d+$/.test(tn) ? tn : '' };
                        }
                        return { name: clean, threshold: '' };
                    }).filter(n => n && n.name);
                    rules.push({ prefix, mode: 'priority', nodes });
                    continue;
                }
                const parts = target.split(/[,，]/).map(s => s.trim().replace(/^\/+|\/+$/g, '')).filter(Boolean);
                if (parts.length === 1 && set123.has(parts[0])) {
                    rules.push({ prefix, mode: 'c123', account: parts[0] });
                } else if (parts.length === 1 && setGy.has(parts[0])) {
                    rules.push({ prefix, mode: 'guangya', account: parts[0] });
                } else if (parts.length === 1) {
                    rules.push({ prefix, mode: 'priority', nodes: [{ name: parts[0], threshold: '' }] });
                } else {
                    rules.push({ prefix, mode: 'pool', nodes: parts.map(name => ({ name, threshold: '' })) });
                }
            }
            return { rules, comments };
        }

        function serializeFlowToMappingText(state) {
            const lines = [];
            for (const r of (state.rules || [])) {
                const prefix = (r.prefix || '').trim();
                if (!prefix) continue;
                if (r.mode === 'http') {
                    const url = (r.url || '').trim();
                    if (!url) continue;
                    lines.push(`${prefix} => ${r.relay ? 'proxy ' : ''}${url}`);
                } else if (r.mode === 'c123') {
                    const acc = (r.account || '').trim();
                    if (!acc) continue;
                    lines.push(`${prefix} => ${acc}/`);
                } else if (r.mode === 'guangya') {
                    const acc = (r.account || '').trim();
                    if (!acc) continue;
                    lines.push(`${prefix} => ${acc}`);
                } else if (r.mode === 'copy') {
                    const src = (r.source || '').trim();
                    const dsts = (r.nodes || []).map(n => (n.name || '').trim()).filter(Boolean);
                    if (!src || !dsts.length) continue;
                    lines.push(`${prefix} => ${src} >> ${dsts.join(',')}`);
                } else if (r.mode === 'pool') {
                    const names = (r.nodes || []).map(n => (n.name || '').trim()).filter(Boolean);
                    if (!names.length) continue;
                    lines.push(`${prefix} => ${names.join(',')}`);
                } else {
                    const parts = (r.nodes || []).map(n => {
                        const nm = (n.name || '').trim();
                        if (!nm) return '';
                        const thr = String(n.threshold ?? '').trim();
                        return /^\d+$/.test(thr) && Number(thr) > 0 ? `${nm}@${Number(thr)}` : nm;
                    }).filter(Boolean);
                    if (!parts.length) continue;
                    lines.push(`${prefix} => ${parts.join(' > ')}`);
                }
            }
            for (const c of (state.comments || [])) {
                if (String(c).trim()) lines.push(c);
            }
            return lines.join('\n');
        }

        function explainFlowRule(rule, known) {
            const p = esc(rule.prefix || '(未填路径)');
            const blockPrimary = $('#ppRemoteBlockPrimary')?.checked !== false;
            const cityAffinity = !!$('#ppRemoteCityAffinity')?.checked;
            const geoTag = name => {
                const reg = known.regionMap[name];
                return reg ? `<span class="text-success">·仅${esc(reg)}</span>` : '';
            };
            if (rule.mode === 'c123') {
                return `匹配 <strong>${p}</strong> → 由 123 账号 <strong>${esc(rule.account || '未选')}</strong> 直接生成 302 播放直链`;
            }
            if (rule.mode === 'guangya') {
                return `匹配 <strong>${p}</strong> → 由光鸭账号 <strong>${esc(rule.account || '未选')}</strong> 原生 API 直接出链`;
            }
            if (rule.mode === 'http') {
                const act = rule.relay ? '服务端代拉流转发（relay）' : '服务端代拉 302 跳转';
                return `匹配 <strong>${p}</strong> → ${act}至 <code>${esc(rule.url || '未填地址')}</code>`;
            }
            if (rule.mode === 'copy') {
                const dsts = (rule.nodes || []).filter(n => n.name);
                const namesHtml = dsts.map(n => `<strong>${esc(n.name)}</strong>${geoTag(n.name)}`).join(' / ') || '未选小号';
                const sched = dsts.length > 1
                    ? (cityAffinity ? '（同 IP 粘性 + 同城亲和自动分流）' : '（多号均衡分流）')
                    : '';
                const fb = blockPrimary ? '；外网失败严禁回退源号' : '；全部失败回退源号';
                return `匹配 <strong>${p}</strong> → 由 <strong>${esc(rule.source || '未选源号')}</strong> 定位并秒传到 ${namesHtml} 出链${sched}${fb}`;
            }
            if (rule.mode === 'pool') {
                const ns = (rule.nodes || []).filter(n => n.name);
                const namesHtml = ns.map(n => `<strong>${esc(n.name)}</strong>${geoTag(n.name)}`).join(' ⇄ ') || '未选账号';
                const sched = ns.length > 1
                    ? (cityAffinity ? '按同 IP 粘性与同城亲和自动聚拢/隔离' : '按同 IP 粘性与最少异地 IP 自动均衡')
                    : '单账号直出';
                return `匹配 <strong>${p}</strong> → 平级池（${namesHtml}）${sched}，缺文件自动跨号秒传兜底`;
            }
            const ns = (rule.nodes || []).filter(n => n.name);
            if (!ns.length) return `匹配 <strong>${p}</strong> → 请至少添加一个 115 账号节点`;
            if (ns.length === 1) {
                const n0 = ns[0];
                return `匹配 <strong>${p}</strong> → 直接使用 <strong>${esc(n0.name)}</strong>${geoTag(n0.name)} 出 302 直链`;
            }
            const frontline = ns.filter(n => /^\d+$/.test(String(n.threshold || '').trim()) && Number(n.threshold) > 0);
            const fallback = ns.filter(n => !(/^\d+$/.test(String(n.threshold || '').trim()) && Number(n.threshold) > 0));
            const chainParts = ns.map((n, i) => {
                const thr = String(n.threshold || '').trim();
                const hasThr = /^\d+$/.test(thr) && Number(thr) > 0;
                const desc = hasThr ? `限${thr}并发` : (frontline.length ? '不限·兜底' : '不限');
                const prefixTxt = i === 0 ? '永远优先 ' : (hasThr ? '满载/熔断/拦截切 ' : (blockPrimary && frontline.length ? '仅内网兜底 ' : '兜底切 '));
                return `${prefixTxt}<strong>${esc(n.name)}</strong>（${desc}${geoTag(n.name)}）`;
            });
            const extra = (blockPrimary && frontline.length && fallback.length) ? '；外网严禁回退尾部兜底号' : '';
            return `匹配 <strong>${p}</strong> → ${chainParts.join(' → ')}${extra}`;
        }

        function buildAccountSelectHtml(options, selected, extraCls) {
            const list = [...options];
            if (selected && !list.includes(selected)) list.unshift(selected);
            if (!list.length) list.push('');
            return `<select class="form-select form-select-sm ${extraCls || 'pp-flow-node-select'}">${list.map(name =>
                `<option value="${esc(name)}" ${name === selected ? 'selected' : ''}>${esc(name || '（请先添加账号）')}</option>`
            ).join('')}</select>`;
        }

        function mountFlowBuilder(serverItem) {
            const ta = $('.srv-mapping', serverItem);
            const listEl = $('.srv-flow-list', serverItem);
            const countEl = $('.srv-flow-count', serverItem);
            const btnVisual = $('.srv-mode-visual', serverItem);
            const btnRaw = $('.srv-mode-raw', serverItem);
            const btnAdd = $('.srv-flow-add', serverItem);

            let state = parseMappingTextToFlow(ta.value);
            let rawMode = false;

            function syncToTextarea() {
                ta.value = serializeFlowToMappingText(state);
            }

            function render() {
                const known = getKnownAccounts();
                const names115 = known.a115.map(a => a.name);
                const names123 = known.a123;
                const namesGy = known.agy;
                const blockPrimary = $('#ppRemoteBlockPrimary')?.checked !== false;
                countEl.textContent = `${state.rules.length} 条`;

                if (!state.rules.length) {
                    listEl.innerHTML = '<div class="pp-empty-box py-2">暂无路由规则，点右上角「+ 添加路由」开始拖曳配置</div>';
                    return;
                }

                listEl.innerHTML = state.rules.map((rule, rIdx) => {
                    const stepArrow = '<div class="pp-flow-arrow"><span class="pp-flow-arrow-icon"><i class="bi bi-arrow-right"></i></span></div>';
                    let canvasHtml = '';

                    if (rule.mode === 'c123') {
                        canvasHtml = `
                            <div class="pp-flow-node is-cloud is-c123">
                                <div class="pp-flow-node-top">
                                    <span class="pp-flow-step is-c123"><i class="bi bi-cloud-fill"></i></span>
                                    ${buildAccountSelectHtml(names123, rule.account, 'pp-flow-node-select flow-single-acct')}
                                </div>
                                <div class="pp-flow-node-meta"><span class="pp-flow-badge is-c123">123 网盘直出</span></div>
                            </div>
                            ${stepArrow}<span class="pp-flow-end-pill is-c123"><i class="bi bi-lightning-charge-fill"></i>302 直链</span>`;
                    } else if (rule.mode === 'guangya') {
                        canvasHtml = `
                            <div class="pp-flow-node is-cloud is-guangya">
                                <div class="pp-flow-node-top">
                                    <span class="pp-flow-step is-guangya"><i class="bi bi-feather"></i></span>
                                    ${buildAccountSelectHtml(namesGy, rule.account, 'pp-flow-node-select flow-single-acct')}
                                </div>
                                <div class="pp-flow-node-meta"><span class="pp-flow-badge is-guangya">光鸭原生 API</span></div>
                            </div>
                            ${stepArrow}<span class="pp-flow-end-pill is-guangya"><i class="bi bi-lightning-charge-fill"></i>302 直链</span>`;
                    } else if (rule.mode === 'http') {
                        canvasHtml = `
                            <div class="pp-flow-node is-http">
                                <div class="pp-flow-node-top">
                                    <span class="pp-flow-step is-http"><i class="bi bi-globe2"></i></span>
                                    <input type="text" class="form-control form-control-sm flow-http-url pp-http-url-input"
                                        value="${esc(rule.url || '')}" placeholder="http://192.168.1.10:5244/d/网盘/">
                                </div>
                                <div class="pp-flow-node-meta">
                                    <div class="form-check form-switch m-0 d-inline-flex align-items-center gap-1">
                                        <input class="form-check-input ms-0 flow-http-relay" type="checkbox" ${rule.relay ? 'checked' : ''}>
                                        <label class="form-check-label small text-nowrap">流转发 (relay)</label>
                                    </div>
                                    <span class="pp-flow-badge is-http">${rule.relay ? '代理回源' : '代拉重定向'}</span>
                                </div>
                            </div>
                            ${stepArrow}<span class="pp-flow-end-pill is-http"><i class="bi bi-globe"></i>${rule.relay ? '服务端转发' : '代拉 302'}</span>`;
                    } else {
                        const nodes = rule.nodes || [];
                        const hasFrontline = rule.mode === 'priority' && nodes.some(n => /^\d+$/.test(String(n.threshold || '').trim()) && Number(n.threshold) > 0);
                        const sourceHtml = rule.mode === 'copy' ? `
                            <div class="pp-flow-node is-source">
                                <div class="pp-flow-node-top">
                                    <span class="pp-flow-step">源</span>
                                    ${buildAccountSelectHtml(names115, rule.source, 'pp-flow-node-select flow-copy-src')}
                                </div>
                                <div class="pp-flow-node-meta"><span class="pp-flow-badge is-source">115 源盘定位</span></div>
                            </div>
                            <div class="pp-flow-arrow"><span class="pp-flow-arrow-label">秒传副本</span><span class="pp-flow-arrow-icon"><i class="bi bi-arrow-right"></i></span></div>` : '';

                        const nodesHtml = nodes.map((nd, nIdx) => {
                            const reg = known.regionMap[nd.name];
                            const thr = String(nd.threshold ?? '').trim();
                            const hasThr = /^\d+$/.test(thr) && Number(thr) > 0;
                            const isFallback = rule.mode === 'priority' && hasFrontline && !hasThr;
                            const geoBadge = reg
                                ? `<span class="pp-flow-badge is-geo" title="地域白名单：仅放行 ${esc(reg)}"><i class="bi bi-geo-alt-fill"></i>仅${esc(reg)}</span>`
                                : '<span class="pp-flow-badge is-any"><i class="bi bi-globe2"></i>不限地区</span>';
                            const fbBadge = isFallback
                                ? `<span class="pp-flow-badge is-fb" title="${blockPrimary ? '外网禁止回退，仅内网兜底' : '兜底账号'}"><i class="bi bi-shield-lock"></i>${blockPrimary ? '内网兜底' : '兜底'}</span>`
                                : '';

                            let arrowHtml = '';
                            if (nIdx > 0) {
                                let label = '或';
                                let icon = 'bi-arrow-left-right';
                                if (rule.mode === 'priority') {
                                    const prev = nodes[nIdx - 1];
                                    const pThr = String(prev.threshold ?? '').trim();
                                    const prevReg = known.regionMap[prev.name];
                                    if (isFallback && blockPrimary) {
                                        label = '仅内网兜底';
                                    } else if (/^\d+$/.test(pThr) && Number(pThr) > 0) {
                                        label = prevReg ? `满${pThr}/非${prevReg}` : `满${pThr}/熔断`;
                                    } else {
                                        label = prevReg ? `非${prevReg}/不可用` : '降级';
                                    }
                                    icon = 'bi-arrow-right';
                                } else if (rule.mode === 'pool') {
                                    label = $('#ppRemoteCityAffinity')?.checked ? '同城分流' : '平级均衡';
                                    icon = 'bi-arrow-left-right';
                                } else if (rule.mode === 'copy') {
                                    label = $('#ppRemoteCityAffinity')?.checked ? '同城分流' : '多号秒传';
                                    icon = 'bi-arrow-left-right';
                                }
                                arrowHtml = `<div class="pp-flow-arrow"><span class="pp-flow-arrow-label">${esc(label)}</span><span class="pp-flow-arrow-icon"><i class="bi ${icon}"></i></span></div>`;
                            }

                            const thrRow = rule.mode === 'priority' ? `
                                <span class="pp-flow-thr-wrap">
                                    限<input type="number" min="0" class="form-control form-control-sm pp-flow-thr-input flow-node-thr"
                                        value="${esc(thr)}" placeholder="不限" title="并发上限（留空=不限/兜底）">并发
                                </span>` : '';

                            return `${arrowHtml}
                            <div class="pp-flow-node is-115 ${isFallback ? 'is-fallback' : ''}" draggable="true" data-ridx="${rIdx}" data-nidx="${nIdx}">
                                <div class="pp-flow-node-top">
                                    <span class="pp-flow-grip" title="按住拖曳调整顺序"><i class="bi bi-grip-vertical"></i></span>
                                    <span class="pp-flow-step">${nIdx + 1}</span>
                                    ${buildAccountSelectHtml(names115, nd.name, 'pp-flow-node-select flow-node-acct')}
                                    ${nIdx > 0 ? '<button type="button" class="pp-flow-mini-btn flow-node-left" title="左移一位"><i class="bi bi-chevron-left"></i></button>' : ''}
                                    ${nIdx < nodes.length - 1 ? '<button type="button" class="pp-flow-mini-btn flow-node-right" title="右移一位"><i class="bi bi-chevron-right"></i></button>' : ''}
                                    ${nodes.length > 1 ? '<button type="button" class="pp-flow-mini-btn btn-del flow-node-del" title="移除此节点"><i class="bi bi-x-lg"></i></button>' : ''}
                                </div>
                                <div class="pp-flow-node-meta">
                                    ${thrRow}
                                    ${geoBadge}
                                    ${fbBadge}
                                </div>
                            </div>`;
                        }).join('');

                        const addBtnLabel = rule.mode === 'copy' ? '加目标小号' : '加账号节点';
                        canvasHtml = `
                            ${sourceHtml}${nodesHtml}
                            <button type="button" class="btn btn-sm btn-outline-primary pp-flow-add-node flow-node-add" data-ridx="${rIdx}">
                                <i class="bi bi-plus-circle me-1"></i>${addBtnLabel}
                            </button>
                            ${stepArrow}<span class="pp-flow-end-pill is-115"><i class="bi bi-lightning-charge-fill"></i>302 直链</span>`;
                    }

                    return `
                    <div class="pp-flow-rule" data-ridx="${rIdx}" data-mode="${esc(rule.mode)}">
                        <div class="pp-flow-rule-bar">
                            <span class="pp-flow-idx">#${rIdx + 1}</span>
                            <div class="input-group input-group-sm pp-flow-path-box">
                                <span class="input-group-text text-muted"><i class="bi bi-folder2-open"></i></span>
                                <input type="text" class="form-control flow-prefix" list="ppPathPresets" value="${esc(rule.prefix || '')}" placeholder="/CloudNAS/115open/">
                            </div>
                            <select class="form-select form-select-sm pp-flow-mode-select flow-mode">
                                <option value="priority" ${rule.mode === 'priority' ? 'selected' : ''}>115 顺序降级 (&gt;)</option>
                                <option value="pool" ${rule.mode === 'pool' ? 'selected' : ''}>115 平级分流 (,)</option>
                                <option value="copy" ${rule.mode === 'copy' ? 'selected' : ''}>115 跨号秒传 (&gt;&gt;)</option>
                                <option value="c123" ${rule.mode === 'c123' ? 'selected' : ''}>123 网盘直出</option>
                                <option value="guangya" ${rule.mode === 'guangya' ? 'selected' : ''}>光鸭原生直出</option>
                                <option value="http" ${rule.mode === 'http' ? 'selected' : ''}>HTTP 代拉 / 转发</option>
                            </select>
                            <button type="button" class="btn btn-sm btn-outline-danger py-0 px-2 ms-auto flow-rule-del" title="删除此条路由">
                                <i class="bi bi-trash"></i>
                            </button>
                        </div>
                        <div class="pp-flow-canvas">${canvasHtml}</div>
                        <div class="pp-flow-explain"><i class="bi bi-info-circle me-1"></i>${explainFlowRule(rule, known)}</div>
                    </div>`;
                }).join('');

                bindEvents();
            }

            function bindEvents() {
                const known = getKnownAccounts();
                const first115 = known.a115[0]?.name || '';
                const second115 = known.a115[1]?.name || first115;

                $$('.pp-flow-rule', listEl).forEach(ruleEl => {
                    const rIdx = Number(ruleEl.dataset.ridx);
                    const rule = state.rules[rIdx];
                    if (!rule) return;

                    $('.flow-prefix', ruleEl)?.addEventListener('input', e => {
                        rule.prefix = e.target.value;
                        syncToTextarea();
                        const exp = $('.pp-flow-explain', ruleEl);
                        if (exp) exp.innerHTML = `<i class="bi bi-info-circle me-1"></i>${explainFlowRule(rule, getKnownAccounts())}`;
                    });

                    $('.flow-mode', ruleEl)?.addEventListener('change', e => {
                        const m = e.target.value;
                        const existingNames = (rule.nodes || []).map(n => n.name).filter(Boolean);
                        rule.mode = m;
                        if (m === 'c123') {
                            rule.account = known.a123[0] || rule.account || '123';
                        } else if (m === 'guangya') {
                            rule.account = known.agy[0] || rule.account || '';
                        } else if (m === 'http') {
                            rule.url = rule.url || 'http://192.168.1.10:5244/d/';
                            rule.relay = !!rule.relay;
                        } else if (m === 'copy') {
                            rule.source = rule.source || first115;
                            const dsts = existingNames.filter(n => n !== rule.source);
                            rule.nodes = (dsts.length ? dsts : [second115]).filter(Boolean).map(name => ({ name, threshold: '' }));
                            if (!rule.nodes.length) rule.nodes = [{ name: first115, threshold: '' }];
                        } else if (m === 'pool') {
                            const poolNames = existingNames.length ? existingNames : [first115, second115].filter(Boolean);
                            rule.nodes = poolNames.map(name => ({ name, threshold: '' }));
                        } else {
                            const priNames = existingNames.length ? existingNames : [first115].filter(Boolean);
                            rule.nodes = priNames.map((name, i) => ({ name, threshold: i < priNames.length - 1 ? '5' : '' }));
                        }
                        syncToTextarea();
                        render();
                    });

                    $('.flow-rule-del', ruleEl)?.addEventListener('click', () => {
                        state.rules.splice(rIdx, 1);
                        syncToTextarea();
                        render();
                    });

                    $('.flow-single-acct', ruleEl)?.addEventListener('change', e => {
                        rule.account = e.target.value;
                        syncToTextarea();
                        render();
                    });

                    $('.flow-copy-src', ruleEl)?.addEventListener('change', e => {
                        rule.source = e.target.value;
                        syncToTextarea();
                        render();
                    });

                    $('.flow-http-url', ruleEl)?.addEventListener('input', e => {
                        rule.url = e.target.value;
                        syncToTextarea();
                        const exp = $('.pp-flow-explain', ruleEl);
                        if (exp) exp.innerHTML = `<i class="bi bi-lightbulb text-warning me-1"></i>${explainFlowRule(rule, getKnownAccounts())}`;
                    });

                    $('.flow-http-relay', ruleEl)?.addEventListener('change', e => {
                        rule.relay = e.target.checked;
                        syncToTextarea();
                        render();
                    });

                    $('.flow-node-add', ruleEl)?.addEventListener('click', () => {
                        const kNow = getKnownAccounts();
                        const used = new Set((rule.nodes || []).map(n => n.name));
                        if (rule.mode === 'copy' && rule.source) used.add(rule.source);
                        const nextName = (kNow.a115.find(a => !used.has(a.name)) || kNow.a115[0])?.name || '';
                        rule.nodes = rule.nodes || [];
                        rule.nodes.push({ name: nextName, threshold: '' });
                        syncToTextarea();
                        render();
                    });

                    let dragSrcIdx = null;
                    $$('.pp-flow-node[data-nidx]', ruleEl).forEach(nodeEl => {
                        const nIdx = Number(nodeEl.dataset.nidx);
                        const nd = rule.nodes[nIdx];
                        if (!nd) return;

                        $('.flow-node-acct', nodeEl)?.addEventListener('change', e => {
                            nd.name = e.target.value;
                            syncToTextarea();
                            render();
                        });
                        $('.flow-node-thr', nodeEl)?.addEventListener('change', e => {
                            const v = e.target.value.trim();
                            nd.threshold = (/^\d+$/.test(v) && Number(v) > 0) ? String(Number(v)) : '';
                            syncToTextarea();
                            render();
                        });
                        $('.flow-node-left', nodeEl)?.addEventListener('click', () => {
                            if (nIdx <= 0) return;
                            [rule.nodes[nIdx - 1], rule.nodes[nIdx]] = [rule.nodes[nIdx], rule.nodes[nIdx - 1]];
                            syncToTextarea();
                            render();
                        });
                        $('.flow-node-right', nodeEl)?.addEventListener('click', () => {
                            if (nIdx >= rule.nodes.length - 1) return;
                            [rule.nodes[nIdx + 1], rule.nodes[nIdx]] = [rule.nodes[nIdx], rule.nodes[nIdx + 1]];
                            syncToTextarea();
                            render();
                        });
                        $('.flow-node-del', nodeEl)?.addEventListener('click', () => {
                            rule.nodes.splice(nIdx, 1);
                            syncToTextarea();
                            render();
                        });

                        nodeEl.addEventListener('dragstart', e => {
                            dragSrcIdx = nIdx;
                            nodeEl.classList.add('is-dragging');
                            e.dataTransfer.effectAllowed = 'move';
                            try { e.dataTransfer.setData('text/plain', `${rIdx}:${nIdx}`); } catch (_) {}
                        });
                        nodeEl.addEventListener('dragend', () => {
                            dragSrcIdx = null;
                            nodeEl.classList.remove('is-dragging');
                            $$('.pp-flow-node.is-dragover', ruleEl).forEach(el => el.classList.remove('is-dragover'));
                        });
                        nodeEl.addEventListener('dragover', e => {
                            if (dragSrcIdx === null || dragSrcIdx === nIdx) return;
                            e.preventDefault();
                            e.dataTransfer.dropEffect = 'move';
                            nodeEl.classList.add('is-dragover');
                        });
                        nodeEl.addEventListener('dragleave', () => {
                            nodeEl.classList.remove('is-dragover');
                        });
                        nodeEl.addEventListener('drop', e => {
                            e.preventDefault();
                            nodeEl.classList.remove('is-dragover');
                            if (dragSrcIdx === null || dragSrcIdx === nIdx) return;
                            const [moved] = rule.nodes.splice(dragSrcIdx, 1);
                            rule.nodes.splice(nIdx, 0, moved);
                            dragSrcIdx = null;
                            syncToTextarea();
                            render();
                        });
                    });
                });
            }

            btnAdd.addEventListener('click', () => {
                const kNow = getKnownAccounts();
                const first = kNow.a115[0]?.name || '';
                state.rules.push({
                    prefix: '/CloudNAS/115open/',
                    mode: 'priority',
                    nodes: [{ name: first, threshold: '' }],
                });
                syncToTextarea();
                if (rawMode) {
                    rawMode = false;
                    listEl.classList.remove('d-none');
                    ta.classList.add('d-none');
                    btnVisual.classList.add('active');
                    btnRaw.classList.remove('active');
                }
                render();
            });

            btnVisual.addEventListener('click', () => {
                if (!rawMode) return;
                state = parseMappingTextToFlow(ta.value);
                rawMode = false;
                listEl.classList.remove('d-none');
                ta.classList.add('d-none');
                btnVisual.classList.add('active');
                btnRaw.classList.remove('active');
                render();
            });

            btnRaw.addEventListener('click', () => {
                if (rawMode) return;
                syncToTextarea();
                rawMode = true;
                listEl.classList.add('d-none');
                ta.classList.remove('d-none');
                btnRaw.classList.add('active');
                btnVisual.classList.remove('active');
            });

            serverItem._refreshFlow = () => {
                if (rawMode) return;
                state = parseMappingTextToFlow(ta.value);
                render();
            };

            render();
        }

        function refreshAllFlowBuilders() {
            $$('.server-item').forEach(el => {
                if (typeof el._refreshFlow === 'function') el._refreshFlow();
            });
        }

        function addServer(data) {
            const node = $('#tplServer').content.cloneNode(true);
            const item = $('.server-item', node);
            $('.srv-name', item).value = data?.name || '';
            $('.srv-host', item).value = data?.host || '';
            $('.srv-apikey', item).value = data?.api_key || '';
            $('.srv-port', item).value = data?.proxy_port || '';
            $('.srv-token', item).value = data?.token || '';
            $('.srv-mapping', item).value = data?.filepath_mapping || '';
            $('.srv-switch', item).checked = data?.switch !== false;
            $('.srv-remove', item).addEventListener('click', () => {
                item.remove();
                refreshTestServerOptions();
                refreshTabCounts();
            });
            $('.srv-copy-entry', item)?.addEventListener('click', () => {
                const name = ($('.srv-name', item)?.value || '').trim();
                const port = parseInt($('.srv-port', item)?.value, 10) || 0;
                const token = ($('.srv-token', item)?.value || '').trim();
                if (!name && !port) {
                    toast('请先填写入口名或代理端口', false);
                    return;
                }
                const base = port > 0
                    ? `${window.location.protocol}//${window.location.hostname}:${port}`
                    : `${window.location.origin}/playproxy/${encodeURIComponent(name)}`;
                const fullUrl = token ? `${base}?token=${encodeURIComponent(token)}` : base;
                copyText(fullUrl)
                    .then(() => toast(`已复制入口地址：${fullUrl}`, true))
                    .catch(() => toast('复制失败，请手动复制', false));
            });
            const syncServerHeader = () => {
                const name = ($('.srv-name', item)?.value || '').trim();
                const port = parseInt($('.srv-port', item)?.value, 10) || 0;
                const enabled = $('.srv-switch', item)?.checked !== false;
                const titleEl = $('.srv-title-display', item);
                const portBadge = $('.srv-port-badge', item);
                const statePill = $('.srv-state-pill', item);
                if (titleEl) titleEl.textContent = name || '未命名入口';
                if (portBadge) portBadge.textContent = port > 0 ? `:${port}` : '内置路径';
                if (statePill) {
                    statePill.textContent = enabled ? '已启用' : '已停用';
                    statePill.className = `pp-srv-state-pill srv-state-pill ${enabled ? 'is-on' : 'is-off'}`;
                }
            };
            syncServerHeader();
            $('.srv-name', item).addEventListener('input', () => {
                syncServerHeader();
                refreshTestServerOptions();
            });
            $('.srv-port', item).addEventListener('input', syncServerHeader);
            $('.srv-switch', item).addEventListener('change', syncServerHeader);
            $('#serversList').appendChild(node);
            mountFlowBuilder(item);
            refreshTestServerOptions();
            refreshTabCounts();
        }

        function collectConfig() {
            return {
                enabled: $('#ppEnabled').checked,
                url_cache_expire: parseInt($('#ppUrlCacheExpire').value, 10) || 1800,
                log_level: ($('#ppLogLevel')?.value || 'INFO').trim().toUpperCase(),
                guangya_fallback_115_account: $('#ppGyFallback115').value.trim(),
                guangya_speed_probe_enabled: $('#ppGySpeedProbe').checked,
                guangya_speed_probe_bytes: (parseInt($('#ppGyProbeBytes').value, 10) || 512) * 1024,
                guangya_speed_probe_min_kbps: parseInt($('#ppGyProbeMinKbps').value, 10) || 1024,
                guangya_speed_probe_timeout: parseInt($('#ppGyProbeTimeout').value, 10) || 15,
                remote_block_primary_fallback: $('#ppRemoteBlockPrimary').checked,
                remote_max_ips_per_account: Math.max(0, parseInt($('#ppRemoteMaxIps').value, 10) || 0),
                remote_local_cidrs: $('#ppRemoteLocalCidrs').value.trim(),
                blocked_clients: ($('#ppBlockedClients')?.value || '').trim(),
                remote_city_affinity: $('#ppRemoteCityAffinity').checked,
                prewarm_playback_info: $('#ppPrewarmPlaybackInfo').checked,
                prewarm_next_episode: $('#ppPrewarmNextEpisode').checked,
                cross_source_failover: $('#ppCrossSourceFailover').checked,
                accounts_115: $$('.account-item').map(item => ({
                    name: $('.acc-name', item).value.trim(),
                    cookie: $('.acc-cookie', item).value.trim(),
                    play_copy_dir: $('.acc-copydir', item).value.trim(),
                    auto_delete: $('.acc-autodel', item).checked,
                    auto_delete_hour: parseInt($('.acc-del-hour', item).value, 10) || 0,
                    auto_delete_minute: parseInt($('.acc-del-minute', item).value, 10) || 0,
                    allowed_regions: $('.acc-regions', item).value.trim(),
                })).filter(a => a.name),
                accounts_123: $$('.account123-item').map(item => ({
                    name: $('.acc123-name', item).value.trim(),
                    username: $('.acc123-username', item).value.trim(),
                    password: $('.acc123-password', item).value,
                    client_id: $('.acc123-clientid', item).value.trim(),
                    client_secret: $('.acc123-secret', item).value,
                })).filter(a => a.name && (a.username || a.client_id)),
                accounts_guangya: $$('.account-guangya-item').map(item => ({
                    name: $('.accgy-name', item).value.trim(),
                    access_token: $('.accgy-token', item).value.trim(),
                    refresh_token: $('.accgy-refresh', item).value.trim(),
                })).filter(a => a.name),
                emby_servers: $$('.server-item').map(item => ({
                    name: $('.srv-name', item).value.trim(),
                    host: $('.srv-host', item).value.trim(),
                    api_key: $('.srv-apikey', item).value.trim(),
                    proxy_port: parseInt($('.srv-port', item).value, 10) || 0,
                    token: $('.srv-token', item).value.trim(),
                    filepath_mapping: $('.srv-mapping', item).value,
                    switch: $('.srv-switch', item).checked,
                })).filter(s => s.host),
            };
        }

        function refreshGyFallback115Options(accounts) {
            const dl = $('#ppGyFallback115List');
            if (!dl) return;
            dl.innerHTML = (accounts || []).map(a => `<option value="${esc(a.name || '')}"></option>`).join('');
        }

        function clearListsKeepEmpty(selector, emptyId) {
            const list = $(selector);
            if (!list) return;
            Array.from(list.children).forEach(child => {
                if (child.id !== emptyId) child.remove();
            });
        }

        let flowPrefsBound = false;
        async function loadConfig() {
            const resp = await fetch('/api/playback_proxy/config');
            const data = await resp.json();
            if (!data.success) return;
            const cfg = data.config;
            $('#ppEnabled').checked = !!cfg.enabled;
            $('#ppUrlCacheExpire').value = cfg.url_cache_expire || 1800;
            if ($('#ppLogLevel')) {
                const lvl = String(cfg.log_level || 'INFO').toUpperCase();
                $('#ppLogLevel').value = ['DEBUG', 'INFO', 'WARNING', 'ERROR'].includes(lvl) ? lvl : 'INFO';
            }
            $('#ppGyFallback115').value = cfg.guangya_fallback_115_account || '';
            $('#ppGySpeedProbe').checked = !!cfg.guangya_speed_probe_enabled;
            $('#ppGyProbeBytes').value = Math.round((cfg.guangya_speed_probe_bytes || 524288) / 1024);
            $('#ppGyProbeMinKbps').value = cfg.guangya_speed_probe_min_kbps || 1024;
            $('#ppGyProbeTimeout').value = cfg.guangya_speed_probe_timeout || 15;
            $('#ppRemoteBlockPrimary').checked = cfg.remote_block_primary_fallback !== false;
            $('#ppRemoteMaxIps').value = Number.isFinite(Number(cfg.remote_max_ips_per_account)) ? Number(cfg.remote_max_ips_per_account) : 0;
            $('#ppRemoteLocalCidrs').value = cfg.remote_local_cidrs || '';
            if ($('#ppBlockedClients')) $('#ppBlockedClients').value = cfg.blocked_clients || '';
            $('#ppRemoteCityAffinity').checked = !!cfg.remote_city_affinity;
            $('#ppPrewarmPlaybackInfo').checked = cfg.prewarm_playback_info !== false;
            $('#ppPrewarmNextEpisode').checked = cfg.prewarm_next_episode !== false;
            $('#ppCrossSourceFailover').checked = !!cfg.cross_source_failover;
            clearListsKeepEmpty('#accountsList', 'accountsEmpty');
            clearListsKeepEmpty('#accounts123List', 'accounts123Empty');
            clearListsKeepEmpty('#accountsGuangyaList', 'accountsGuangyaEmpty');
            clearListsKeepEmpty('#serversList', 'serversEmpty');
            refreshGyFallback115Options(cfg.accounts_115 || []);
            (cfg.accounts_115 || []).forEach(addAccount);
            (cfg.accounts_123 || []).forEach(addAccount123);
            (cfg.accounts_guangya || []).forEach(addAccountGuangya);
            (cfg.emby_servers || []).forEach(addServer);
            refreshTestServerOptions();
            refreshTabCounts();
            if (!flowPrefsBound) {
                flowPrefsBound = true;
                $('#ppRemoteBlockPrimary')?.addEventListener('change', refreshAllFlowBuilders);
                $('#ppRemoteCityAffinity')?.addEventListener('change', refreshAllFlowBuilders);
            }
        }

        function cloudToneClass(cloud) {
            const raw = String(cloud || '').trim().toLowerCase();
            if (raw === 'guangya' || raw === '光鸭') return 'chip-cloud-guangya';
            if (raw === '123') return 'chip-cloud-123';
            return 'chip-cloud-115';
        }

        function formatCloudLabel(cloud) {
            const raw = String(cloud || '').trim();
            if (!raw) return '115';
            if (raw.toLowerCase() === 'guangya') return '光鸭';
            return raw;
        }

        async function cleanCopiesFromOverview(accounts, btn) {
            const targets = [...new Set((accounts || []).map(x => String(x || '').trim()).filter(Boolean))];
            if (!targets.length) {
                toast('当前没有可清理的播放副本', true);
                return;
            }
            if (!window.confirm(`确认清理以下账号的待清理播放副本？\n${targets.join('、')}`)) return;
            if (btn) btn.disabled = true;
            let deleted = 0;
            let skipped = 0;
            const errors = [];
            try {
                for (const name of targets) {
                    const resp = await fetch('/api/playback_proxy/clean_copies', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ account: name }),
                    });
                    const res = await resp.json().catch(() => ({}));
                    if (!resp.ok || !res.success) {
                        errors.push(`${name}: ${res.message || '清理失败'}`);
                        continue;
                    }
                    const r = res.result || {};
                    deleted += Number(r.deleted || 0);
                    skipped += Number(r.skipped_recent || 0);
                }
                if (errors.length) {
                    toast(`已清理 ${deleted} 个副本，部分失败：${errors.join('；')}`, false);
                } else {
                    toast(`已清理 ${deleted} 个副本（跳过近期保护 ${skipped} 个）`, true);
                }
                loadStatus();
            } catch (err) {
                toast(err?.message || '清理失败', false);
            } finally {
                if (btn) btn.disabled = false;
            }
        }

        let statusTimer = null;
        let statusInFlight = false;
        function scheduleNextStatus() {
            if (statusTimer) window.clearTimeout(statusTimer);
            statusTimer = null;
            if (document.hidden) return;
            statusTimer = window.setTimeout(loadStatus, 15000);
        }

        async function loadStatus() {
            if (statusInFlight) return;
            statusInFlight = true;
            try {
                const resp = await fetch('/api/playback_proxy/status');
                const data = await resp.json();
                if (!data.success) throw new Error(data.message);
                const st = data.status;

                const totalAcc = st.accounts.length;
                const okAcc = st.accounts.filter(a => a.available).length;
                const accPct = totalAcc ? Math.round((okAcc / totalAcc) * 100) : 0;
                const totalSrv = st.servers.length;
                const okSrv = st.servers.filter(s => s.proxy_port ? s.running : s.switch).length;
                const srvPct = totalSrv ? Math.round((okSrv / totalSrv) * 100) : 0;
                const cacheEntries = Number(st.url_cache.entries || 0);
                const cacheAlive = Number(st.url_cache.alive || 0);
                const cachePct = cacheEntries ? Math.round((cacheAlive / cacheEntries) * 100) : 0;
                const copyCount = st.play_copies.length;
                const copyAccounts = st.play_copies.map(r => r.account);
                const copyTip = copyCount
                    ? st.play_copies.slice(0, 20).map(r => `[${r.account}] ${r.name}`).join('\n')
                    : '暂无待清理副本';

                const healthPill = $('#overviewHealthPill');
                if (healthPill) {
                    if (!totalSrv && !totalAcc) {
                        healthPill.className = 'pp-health-pill d-none';
                        healthPill.textContent = '';
                    } else if (okSrv === totalSrv && okAcc === totalAcc) {
                        healthPill.className = 'pp-health-pill is-ok';
                        healthPill.textContent = '运行正常';
                    } else if (okSrv > 0 || okAcc > 0) {
                        healthPill.className = 'pp-health-pill is-warn';
                        healthPill.textContent = '部分降级';
                    } else {
                        healthPill.className = 'pp-health-pill is-danger';
                        healthPill.textContent = '服务异常';
                    }
                }

                const toneOf = (ok, total) => (!total ? 'muted' : (ok === total ? 'ok' : (ok > 0 ? 'warn' : 'danger')));
                const srvTone = toneOf(okSrv, totalSrv);
                const accTone = toneOf(okAcc, totalAcc);
                const kpiTile = (label, valueHtml, badgeHtml, barPct, barTone, title = '') => `
                    <div class="pp-kpi-tile"${title ? ` title="${esc(title)}"` : ''}>
                        <div class="pp-kpi-top">
                            <span class="pp-kpi-label">${label}</span>
                            ${badgeHtml}
                        </div>
                        <div class="pp-kpi-value">${valueHtml}</div>
                        <div class="pp-kpi-bar"><div class="pp-kpi-bar-fill is-${barTone}" style="width:${Math.max(0, Math.min(100, barPct))}%"></div></div>
                    </div>`;
                const kpis = [
                    kpiTile(
                        '入口运行',
                        `<span>${okSrv}</span><span class="pp-kpi-total">/${totalSrv}</span>`,
                        `<span class="pp-kpi-rate is-${srvTone}">${totalSrv ? srvPct + '%' : '-'}</span>`,
                        srvPct,
                        srvTone
                    ),
                    kpiTile(
                        '可用账号',
                        `<span>${okAcc}</span><span class="pp-kpi-total">/${totalAcc}</span>`,
                        `<span class="pp-kpi-rate is-${accTone}">${totalAcc ? accPct + '%' : '-'}</span>`,
                        accPct,
                        accTone
                    ),
                    kpiTile(
                        '直链缓存',
                        `<span>${cacheAlive}</span><span class="pp-kpi-total">/${cacheEntries}</span>`,
                        `<span class="pp-kpi-rate is-info">${cacheEntries ? cachePct + '%' : '空闲'}</span>`,
                        cachePct,
                        cacheEntries ? 'info' : 'muted'
                    ),
                    kpiTile(
                        '待清理副本',
                        `<span class="${copyCount ? 'text-warning' : 'text-muted'}">${copyCount}</span>`,
                        copyCount
                            ? '<button type="button" class="pp-kpi-clean-btn" id="btnOverviewCleanCopies" title="点击清理当前待清理副本">清理</button>'
                            : '<span class="pp-kpi-rate is-ok">整洁</span>',
                        copyCount ? 100 : 0,
                        copyCount ? 'warn' : 'muted',
                        copyTip
                    ),
                ];
                $('#kpiRow').innerHTML = kpis.join('');
                $('#btnOverviewCleanCopies')?.addEventListener('click', e => {
                    cleanCopiesFromOverview(copyAccounts, e.currentTarget);
                });

                const dot = ok => `<span class="dot" style="background:${ok ? 'var(--ui-success,#198754)' : 'var(--ui-error,#dc3545)'}"></span>`;
                const rows = [];
                if (st.servers.length) {
                    const chips = st.servers.map(s => {
                        const ok = s.proxy_port ? s.running : s.switch;
                        const t = s.proxy_port
                            ? `<span class="chip-sub">:${s.proxy_port}</span>`
                            : '<span class="chip-sub">路径</span>';
                        return `<span class="status-chip chip-entry" title="${esc(s.mounted_path)}">${dot(ok)}<b>${esc(s.name)}</b>${t}</span>`;
                    }).join('');
                    rows.push(`<div class="pp-strip-row"><span class="pp-strip-label">入口</span><div class="pp-strip-chips">${chips}</div></div>`);
                }
                if (st.accounts.length) {
                    const sorted = [...st.accounts].sort((x, y) => (y.active_plays || 0) - (x.active_plays || 0));
                    const chips = sorted.map(a => {
                        const playing = a.active_plays > 0
                            ? `<span class="pp-playing-badge" title="正在播放 ${a.active_plays} 路${a.active_remote_ips > 0 ? '（异地 IP ' + a.active_remote_ips + ' 个）' : ''}"><i class="bi bi-play-fill"></i>${a.active_plays}${a.active_remote_ips > 0 ? ' · ' + a.active_remote_ips + 'IP' : ''}</span>`
                            : '';
                        const cooldown = a.risk_cooldown_remaining > 0
                            ? `<span class="badge bg-warning text-dark ms-1" title="${esc(a.risk_reason || '风控冷却')}">冷却 ${Math.ceil(a.risk_cooldown_remaining)}s</span>`
                            : '';
                        const cloudLabel = formatCloudLabel(a.cloud);
                        const acctName = String(a.name || '').trim();
                        const showCloud = cloudLabel && acctName.toLowerCase() !== cloudLabel.toLowerCase();
                        const cloudHtml = showCloud ? `<span class="chip-sub">${esc(cloudLabel)}</span>` : '';
                        const cloudTone = cloudToneClass(a.cloud);
                        const tipParts = [a.init_error, a.risk_reason ? '风控冷却: ' + a.risk_reason : '', a.active_remote_ips > 0 ? '当前活跃异地 IP: ' + a.active_remote_ips : ''].filter(Boolean);
                        return `<span class="status-chip chip-account ${cloudTone}${a.active_plays > 0 ? ' chip-playing' : ''}" title="${esc(tipParts.join(' | '))}">${dot(a.available)}<b>${esc(a.name)}</b>${cloudHtml}${playing}${cooldown}</span>`;
                    }).join('');
                    rows.push(`<div class="pp-strip-row"><span class="pp-strip-label">账号</span><div class="pp-strip-chips">${chips}</div></div>`);
                }
                $('#statusStrip').innerHTML = rows.join('') || '<span class="text-muted small">暂无入口 / 账号</span>';
                $('#statusLastUpdated').textContent = new Date().toLocaleTimeString();
            } catch (e) {
                $('#kpiRow').innerHTML = `<div class="text-danger small">状态加载失败: ${esc(e.message)}</div>`;
            } finally {
                statusInFlight = false;
                scheduleNextStatus();
            }
        }

        function shortUA(ua) {
            if (!ua) return '';
            const m = ua.match(/^([^\s/(]+)/);
            return m ? m[1] : ua.slice(0, 20);
        }

        const TREND_COLORS = ['#8b5cf6', '#38bd6b', '#2aa8e0', '#fd7e14', '#20c997', '#d63384', '#e3a52c', '#0d6efd'];
        function renderAccessTrend(trend) {
            const box = $('#accessTrend');
            const emptyBox = $('#accessTrendEmpty');
            const summaryEl = $('#trendSummary');
            const yAxisEl = $('#accessTrendYAxis');
            const buckets = (trend && trend.buckets) || [];
            const totals = (trend && trend.account_totals) || {};
            const otherTotal = (trend && trend.total_other) || 0;
            const acctNames = Object.keys(totals).sort((a, b) => totals[b] - totals[a]);
            const grand = Object.values(totals).reduce((s, n) => s + n, 0) + otherTotal;
            if (!buckets.length || !grand) {
                box.classList.add('d-none');
                if (emptyBox) emptyBox.classList.remove('d-none');
                if (summaryEl) summaryEl.textContent = '';
                if (yAxisEl) yAxisEl.innerHTML = '';
                $('#trendLegend').innerHTML = '';
                return;
            }
            box.classList.remove('d-none');
            if (emptyBox) emptyBox.classList.add('d-none');
            const colorOf = {};
            acctNames.forEach((n, i) => { colorOf[n] = TREND_COLORS[i % TREND_COLORS.length]; });
            const series = [...acctNames, '其他'];
            const segOf = (b, name) => name === '其他' ? (b.other || 0) : ((b.accounts || {})[name] || 0);
            const bucketSum = b => series.reduce((s, n) => s + segOf(b, n), 0);
            const peak = Math.max(...buckets.map(bucketSum));
            if (summaryEl) {
                summaryEl.textContent = `共 ${grand} 次 · 峰值 ${peak}/h`;
            }
            if (yAxisEl) {
                const mid = peak <= 1 ? '' : String(Math.round(peak / 2));
                yAxisEl.innerHTML = `<span>${peak}</span><span>${mid}</span><span>0</span>`;
            }
            $('#accessTrendBars').innerHTML = buckets.map(b => {
                const sum = bucketSum(b);
                if (!sum) return '<div class="flex-fill pp-trend-col"></div>';
                const hAll = Math.max(4, Math.round(sum / peak * 100));
                const tipParts = series.filter(n => segOf(b, n)).map(n => `${n} ${segOf(b, n)} 次`);
                const tip = `${b.label}\n${tipParts.join('\n')}`;
                let segs = '';
                series.forEach(n => {
                    const v = segOf(b, n);
                    if (!v) return;
                    const h = Math.max(3, Math.round(v / sum * hAll));
                    const isFirst = !segs;
                    const color = n === '其他' ? '#adb5bd' : colorOf[n];
                    segs += `<div style="height:${h}%;background:${color};${isFirst ? 'border-radius:4px 4px 0 0' : ''}" title="${esc(tip)}"></div>`;
                });
                return `<div class="flex-fill d-flex flex-column justify-content-end pp-trend-col">${segs}</div>`;
            }).join('');
            $('#accessTrendLabels').innerHTML = buckets.map((b, i) =>
                `<div class="flex-fill text-center">${i % 3 === 0 ? esc(b.label) : ''}</div>`).join('');
            const legend = acctNames.map(n =>
                `<span class="text-body d-inline-flex align-items-center"><span class="d-inline-block rounded-circle me-1 pp-swatch" style="background:${colorOf[n]}"></span>${esc(n)} <b class="ms-1">${totals[n]}</b></span>`);
            if (otherTotal) {
                legend.push(`<span class="text-muted d-inline-flex align-items-center"><span class="d-inline-block rounded-circle me-1 pp-swatch-other"></span>其他 <b class="ms-1">${otherTotal}</b></span>`);
            }
            $('#trendLegend').innerHTML = legend.join('');
        }

        let allAccessRows = [];
        let activeAccessFilter = 'all';
        let accessTimer = null;
        let accessInFlight = false;

        function scheduleNextAccess() {
            if (accessTimer) window.clearTimeout(accessTimer);
            accessTimer = null;
            if (document.hidden) return;
            accessTimer = window.setTimeout(loadAccess, 5000);
        }

        function renderAccessRows() {
            const keyword = ($('#accessSearch')?.value || '').trim().toLocaleLowerCase();
            const filtered = allAccessRows.filter(r => {
                if (activeAccessFilter === 'playing' && !r.playing) return false;
                if (activeAccessFilter !== 'all' && activeAccessFilter !== 'playing' && r.action !== activeAccessFilter) return false;
                if (!keyword) return true;
                const haystack = [
                    r.user,
                    r.entry,
                    r.item_name,
                    r.item_id,
                    r.action,
                    r.account,
                    r.ip,
                    r.ua,
                    r.geo && r.geo.region,
                    r.geo && r.geo.isp,
                ].join(' ').toLocaleLowerCase();
                return haystack.includes(keyword);
            });

            const rows = filtered.map(r => {
                const t = r.ts ? new Date(r.ts * 1000) : null;
                const timeStr = t ? t.toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' }) : '';
                const live = r.playing ? '<span class="pp-live-badge"><i class="bi bi-broadcast me-1"></i>播放中</span>' : '';
                const user = r.user ? esc(r.user) : '<span class="text-muted">未识别</span>';
                const geoParts = [r.geo && r.geo.region, r.geo && r.geo.isp].filter(Boolean);
                const geoStr = geoParts.length ? `<span class="pp-cell-sub">${esc(geoParts.join(' · '))}</span>` : '';
                const acctStr = r.account ? `<span class="pp-cell-sub text-body"><i class="bi bi-hdd-network me-1"></i>${esc(r.account)}</span>` : '';
                const actionCls = r.action === '302直链' ? 'text-success fw-semibold' : ((r.action === '异地拦截' || r.action === '客户端拦截') ? 'text-danger fw-semibold' : (r.action === '透传反代' ? 'text-secondary' : 'text-primary'));
                return `<tr${r.playing ? ' class="row-playing"' : ''}>
                    <td class="text-nowrap text-muted">${timeStr}</td>
                    <td class="text-nowrap fw-semibold">${live}${user}</td>
                    <td class="text-nowrap">${esc(r.entry)}</td>
                    <td><div class="pp-cell-title" title="${esc(r.item_name || r.item_id)}">${esc(r.item_name || r.item_id || '-')}</div></td>
                    <td class="text-nowrap"><span class="${actionCls}">${esc(r.action)}</span>${acctStr}</td>
                    <td class="text-nowrap text-muted" title="${esc(r.ua)}">${esc(shortUA(r.ua))}</td>
                    <td class="text-nowrap text-muted">${esc(r.ip)}${geoStr}</td>
                    <td class="text-end fw-semibold">${r.count > 1 ? esc(r.count) : ''}</td>
                </tr>`;
            });

            const cards = filtered.map(r => {
                const t = r.ts ? new Date(r.ts * 1000) : null;
                const timeStr = t ? t.toLocaleString('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' }) : '';
                const live = r.playing ? '<span class="pp-live-badge"><i class="bi bi-broadcast me-1"></i>播放中</span>' : '';
                const user = r.user ? esc(r.user) : '<span class="text-muted">未识别</span>';
                const geoParts = [r.geo && r.geo.region, r.geo && r.geo.isp].filter(Boolean);
                const geoText = geoParts.length ? geoParts.join(' · ') : '';
                const actionCls = r.action === '302直链' ? 'text-success fw-semibold' : ((r.action === '异地拦截' || r.action === '客户端拦截') ? 'text-danger fw-semibold' : (r.action === '透传反代' ? 'text-secondary' : 'text-primary'));
                const cntBadge = r.count > 1 ? `<span class="pp-ac-count">×${esc(r.count)}</span>` : '';
                return `<div class="pp-access-card${r.playing ? ' is-playing' : ''}">
                    <div class="pp-ac-top">
                        <span class="pp-ac-user">${live}${user}<span class="pp-ac-entry">${esc(r.entry || '-')}</span>${cntBadge}</span>
                        <span class="pp-ac-time">${timeStr}</span>
                    </div>
                    <div class="pp-ac-title">${esc(r.item_name || r.item_id || '-')}</div>
                    <div class="pp-ac-meta">
                        <span class="pp-ac-meta-left">
                            <span class="${actionCls}">${esc(r.action)}</span>
                            ${r.account ? `<span class="text-body"><i class="bi bi-hdd-network me-1"></i>${esc(r.account)}</span>` : ''}
                        </span>
                        <span class="pp-ac-meta-right">
                            <span>${esc(shortUA(r.ua))}</span>
                            <span>${esc(r.ip)}${geoText ? ' · ' + esc(geoText) : ''}</span>
                        </span>
                    </div>
                </div>`;
            });

            const emptyText = allAccessRows.length
                ? '没有匹配当前筛选条件的播放记录'
                : '暂无播放访问记录（有人通过代理入口播放后会出现）';
            $('#accessBody').innerHTML = rows.join('') || `<tr><td colspan="8" class="text-muted text-center py-3">${emptyText}</td></tr>`;
            const cardsEl = $('#accessCards');
            if (cardsEl) {
                cardsEl.innerHTML = cards.join('') || `<div class="text-muted text-center py-3 small">${allAccessRows.length ? '没有匹配当前筛选条件的播放记录' : '暂无播放访问记录'}</div>`;
            }
        }

        async function loadAccess() {
            if (accessInFlight) return;
            accessInFlight = true;
            try {
                const resp = await fetch('/api/playback_proxy/access?limit=100');
                const data = await resp.json();
                if (!data.success) throw new Error(data.message);
                allAccessRows = (data.access || []).slice().sort((a, b) => {
                    if (!!a.playing !== !!b.playing) return a.playing ? -1 : 1;
                    return (b.ts || 0) - (a.ts || 0);
                });
                renderAccessRows();
                renderAccessTrend(data.trend);
                $('#accessLastUpdated').textContent = new Date().toLocaleTimeString();
            } catch (e) {
                $('#accessBody').innerHTML = `<tr><td colspan="8" class="text-danger text-center py-3">加载失败: ${esc(e.message)}</td></tr>`;
                const cardsEl = $('#accessCards');
                if (cardsEl) cardsEl.innerHTML = `<div class="text-danger text-center py-3 small">加载失败: ${esc(e.message)}</div>`;
            } finally {
                accessInFlight = false;
                scheduleNextAccess();
            }
        }

        $('#btnAddAccount').addEventListener('click', () => { activateTab('tabBtn115'); addAccount(); });
        $('#btnAddAccount123').addEventListener('click', () => { activateTab('tabBtn123'); addAccount123(); });
        $('#btnAddAccountGuangya').addEventListener('click', () => { activateTab('tabBtnGuangya'); addAccountGuangya(); });
        $('#btnAddServer').addEventListener('click', () => { activateTab('tabBtnServer'); addServer(); });
        $('#btnRefreshStatus').addEventListener('click', loadStatus);
        $('#btnRefreshAccess').addEventListener('click', loadAccess);

        $('#accessSearch')?.addEventListener('input', renderAccessRows);
        $$('.pp-access-filter').forEach(btn => {
            btn.addEventListener('click', () => {
                activeAccessFilter = btn.dataset.filter || 'all';
                $$('.pp-access-filter').forEach(item => item.classList.toggle('active', item === btn));
                renderAccessRows();
            });
        });

        $('#btnClearAccess').addEventListener('click', async () => {
            if (!window.confirm('确认清空播放访问记录？')) return;
            const resp = await fetch('/api/playback_proxy/access/clear', { method: 'POST' });
            const data = await resp.json();
            toast(data.message || '已清除', data.success);
            loadAccess();
        });

        $('#btnSave').addEventListener('click', async () => {
            const btn = $('#btnSave');
            btn.disabled = true;
            try {
                const cfg = collectConfig();
                const resp = await fetch('/api/playback_proxy/config', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ config: cfg }),
                });
                const data = await resp.json().catch(() => ({}));
                toast(data.message || (data.success ? '已保存' : '保存失败'), data.success);
                if (data.success) {
                    await loadConfig();
                    window.setTimeout(loadStatus, 600);
                }
            } catch (err) {
                toast(err?.message || '保存失败', false);
            } finally {
                btn.disabled = false;
            }
        });

        $('#btnTest').addEventListener('click', async () => {
            const box = $('#testResult');
            const itemId = $('#testItemId').value.trim();
            if (!itemId) {
                box.innerHTML = '<div class="alert alert-warning py-1 mb-0">请先填写 Emby Item ID。</div>';
                $('#testItemId').focus();
                return;
            }
            const btn = $('#btnTest');
            btn.disabled = true;
            box.innerHTML = '<span class="text-muted">解析中…</span>';
            try {
                const resp = await fetch('/api/playback_proxy/test', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ server: $('#testServer').value, item_id: itemId }),
                });
                const data = await resp.json().catch(() => ({}));
                if (data.success) {
                    box.innerHTML = `<div class="alert alert-success py-1 mb-0">直链：<a href="${esc(data.url)}" target="_blank" rel="noopener" class="text-break">${esc(data.url)}</a>${data.message ? '<div class="small mt-1">' + esc(data.message) + '</div>' : ''}</div>`;
                } else {
                    let extra = '';
                    if (data.recent_logs && data.recent_logs.length) {
                        extra = '<pre class="mt-1 mb-0 small text-muted pp-test-logs">' + esc(data.recent_logs.join('\n')) + '</pre>';
                    }
                    box.innerHTML = `<div class="alert alert-danger py-1 mb-0">${esc(data.message || '解析失败')}${extra}</div>`;
                }
            } catch (err) {
                box.innerHTML = `<div class="alert alert-danger py-1 mb-0">请求失败: ${esc(err?.message || '未知错误')}</div>`;
            } finally {
                btn.disabled = false;
            }
        });

        document.addEventListener('visibilitychange', () => {
            if (document.hidden) {
                if (accessTimer) window.clearTimeout(accessTimer);
                if (statusTimer) window.clearTimeout(statusTimer);
                accessTimer = null;
                statusTimer = null;
                return;
            }
            loadAccess();
            loadStatus();
        });

        window.addEventListener('beforeunload', () => {
            if (accessTimer) window.clearTimeout(accessTimer);
            if (statusTimer) window.clearTimeout(statusTimer);
        });

        function initHelpPopovers() {
            const buttons = $$('.pp-help-btn');
            if (!buttons.length || !window.bootstrap?.Popover) return;
            const instances = buttons.map(btn => {
                const pop = new window.bootstrap.Popover(btn, {
                    trigger: 'click',
                    container: 'body',
                    placement: btn.dataset.bsPlacement || 'top',
                    customClass: 'pp-help-popover',
                    sanitize: true,
                });
                btn.addEventListener('click', e => {
                    e.preventDefault();
                    e.stopPropagation();
                    instances.forEach((other, idx) => {
                        if (buttons[idx] !== btn) other.hide();
                    });
                });
                return pop;
            });
            document.addEventListener('click', e => {
                if (e.target.closest('.pp-help-btn') || e.target.closest('.pp-help-popover')) return;
                instances.forEach(pop => pop.hide());
            });
        }

        initHelpPopovers();
        loadConfig();
        loadStatus();
        loadAccess();
    });
})();
