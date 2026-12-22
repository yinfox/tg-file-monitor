(() => {
    const CANDIDATE_SELECTORS = [
        '[data-help-content]',
        '.form-text',
        '.auth-topbar-desc',
        '.auth-note-card',
        '.home-hero-desc',
        '.module-summary',
        '[class*="-desc"]',
        '[class*="-note"]',
        '[class*="-hint"]',
        '[class*="-helper"]',
        '[class*="metric-note"]'
    ].join(',');

    const TITLE_SELECTORS = [
        'h1',
        'h2',
        'h3',
        'h4',
        'h5',
        'h6',
        '.auth-card-title',
        '.auth-topbar-title',
        '.home-hero-title',
        '.module-card-title',
        '.file-section-header h4',
        '.drama-hero-title',
        '.tg-config-title',
        '.extension-title',
        '.emby-title',
        '.log-title'
    ].join(',');

    const TITLE_CONTAINERS = [
        '.card',
        '.card-body',
        '.card-header',
        '.auth-topbar',
        '.module-card',
        '.home-hero-copy',
        '.file-section-header',
        '.file-topbar-copy',
        '.drama-hero-main',
        '.tg-config-hero',
        '.extension-hero',
        '.emby-hero',
        '.log-hero'
    ].join(',');

    const SKIP_CLOSEST = [
        '[data-help-keep]',
        '.compact-help-trigger',
        '.popover',
        '.alert',
        '.modal',
        '.toast',
        '.dropdown-menu',
        '.table',
        '#embyDuplicateAccordion',
        '#embyPosterGrid',
        'script',
        'style'
    ].join(',');

    const generated = new WeakSet();

    function normalizeText(element) {
        const raw = element.getAttribute('data-help-content') || element.textContent || '';
        return raw
            .replace(/\r/g, '')
            .replace(/[ \t]+/g, ' ')
            .replace(/\n\s*\n+/g, '\n')
            .trim();
    }

    function shouldSkip(element, text) {
        if (!element || generated.has(element) || element.closest(SKIP_CLOSEST)) {
            return true;
        }
        if (element.dataset && element.dataset.helpCompacted === '1') {
            return true;
        }
        if (element.id && !element.hasAttribute('data-help-content')) {
            return true;
        }
        if (!element.hasAttribute('data-help-content') && element.querySelector('input, select, textarea, button, table, form, .btn')) {
            return true;
        }
        if (!text || text.length < 8 || text === '暂无') {
            return true;
        }
        const className = String(element.className || '');
        if (/\b(status-result-badge|badge|btn|nav-link|sidebar-version-badge)\b/.test(className)) {
            return true;
        }
        return false;
    }

    function createButton(text, label) {
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'compact-help-trigger';
        button.setAttribute('aria-label', label || '查看说明');
        button.setAttribute('title', label || '说明');
        button.setAttribute('data-bs-toggle', 'popover');
        button.setAttribute('data-bs-trigger', 'hover focus');
        button.setAttribute('data-bs-placement', 'auto');
        button.setAttribute('data-bs-custom-class', 'compact-help-popover');
        button.setAttribute('data-bs-title', label || '说明');
        button.setAttribute('data-bs-content', text);
        button.innerHTML = '<i class="bi bi-question-lg" aria-hidden="true"></i>';
        generated.add(button);
        return button;
    }

    function wrapInline(button) {
        const wrap = document.createElement('span');
        wrap.className = 'compact-help-inline';
        wrap.appendChild(button);
        generated.add(wrap);
        return wrap;
    }

    function wrapSlot(button) {
        const wrap = document.createElement('span');
        wrap.className = 'compact-help-slot';
        wrap.appendChild(button);
        generated.add(wrap);
        return wrap;
    }

    function findLabel(element) {
        // Fields also use plain divs inside CSS grids, without Bootstrap col classes.
        const parentLabel = element.parentElement?.querySelector(':scope > label, :scope > .form-label, :scope > .form-check > .form-check-label');
        if (parentLabel) {
            return parentLabel;
        }
        let cursor = element.previousElementSibling;
        while (cursor) {
            if (cursor.matches('label, .form-label, .form-check-label')) {
                return cursor;
            }
            if (cursor.matches('input, select, textarea, .input-group, .form-control, .form-select')) {
                break;
            }
            cursor = cursor.previousElementSibling;
        }

        const field = element.closest('.mb-1, .mb-2, .mb-3, .mb-4, .col, [class*="col-"], .form-group');
        if (!field) {
            return null;
        }
        return field.querySelector(':scope > label, :scope > .form-label, :scope > .form-check-label');
    }

    function findTitle(element) {
        const sourceCard = element.closest('.source-card');
        if (sourceCard) {
            return sourceCard.querySelector('.source-card-title');
        }
        let cursor = element.previousElementSibling;
        while (cursor) {
            if (cursor.matches(TITLE_SELECTORS)) {
                return cursor;
            }
            cursor = cursor.previousElementSibling;
        }

        const container = element.closest(TITLE_CONTAINERS);
        if (!container) {
            return null;
        }
        return container.querySelector(TITLE_SELECTORS);
    }

    function compactElement(element, precomputedText) {
        const text = precomputedText !== undefined ? precomputedText : normalizeText(element);
        if (shouldSkip(element, text)) {
            return;
        }

        const targetSelector = element.getAttribute('data-help-target');
        if (targetSelector) {
            const target = document.querySelector(targetSelector);
            if (!target) {
                return;
            }
            const existing = target.querySelector('.compact-help-trigger');
            if (existing) {
                existing.setAttribute('data-bs-content', `${existing.getAttribute('data-bs-content')}\n${text}`);
            } else {
                target.appendChild(wrapInline(createButton(text)));
            }
            element.remove();
            return;
        }

        const button = createButton(text);
        if (element.hasAttribute('data-help-content')) {
            element.dataset.helpCompacted = '1';
            element.appendChild(wrapInline(button));
            return;
        }

        const label = element.matches('.form-text') ? findLabel(element) : null;
        if (label && !label.querySelector('.compact-help-trigger')) {
            label.classList.add('compact-help-label');
            label.appendChild(wrapInline(button));
            element.remove();
            return;
        }

        const title = findTitle(element);
        if (title && title !== element && !title.querySelector('.compact-help-trigger')) {
            title.appendChild(wrapInline(button));
            element.remove();
            return;
        }

        // Keep unanchored drama explanations readable instead of leaving a floating icon.
        if (!element.closest('.drama-layout')) {
            element.replaceWith(wrapSlot(button));
        }
    }

    let delegateBound = false;

    function activatePopover(trigger) {
        if (!trigger || trigger.dataset.helpReady === '1') {
            return;
        }
        trigger.dataset.helpReady = '1';
        if (window.bootstrap && window.bootstrap.Popover) {
            const instance = window.bootstrap.Popover.getOrCreateInstance(trigger, {
                container: 'body',
                html: false,
                trigger: 'hover focus'
            });
            instance.show();
        }
    }

    function bindPopoverDelegate() {
        if (delegateBound) {
            return;
        }
        delegateBound = true;
        const onEnterOrFocus = (event) => {
            const target = event.target;
            if (!target || typeof target.closest !== 'function') {
                return;
            }
            const trigger = target.closest('.compact-help-trigger[data-bs-toggle="popover"]');
            if (trigger) {
                activatePopover(trigger);
            }
        };
        if ('onpointerenter' in window) {
            document.addEventListener('pointerenter', onEnterOrFocus, true);
        } else {
            document.addEventListener('mouseenter', onEnterOrFocus, true);
        }
        document.addEventListener('focusin', onEnterOrFocus, true);
        document.addEventListener('click', (event) => {
            if (window.bootstrap && window.bootstrap.Popover) {
                return;
            }
            const target = event.target;
            if (!target || typeof target.closest !== 'function') {
                return;
            }
            const trigger = target.closest('.compact-help-trigger[data-bs-toggle="popover"]');
            if (trigger) {
                window.alert(trigger.getAttribute('data-bs-content') || '');
            }
        }, true);
    }

    function initPopovers(root = document) {
        bindPopoverDelegate();
        void root;
    }

    function runCompactHelp(root = document) {
        const candidates = Array.from(root.querySelectorAll(CANDIDATE_SELECTORS));
        const items = candidates.map((element) => [element, normalizeText(element)]);
        items.forEach(([element, text]) => compactElement(element, text));
        initPopovers(root);
    }

    document.addEventListener('DOMContentLoaded', () => {
        runCompactHelp(document);
    });

    window.compactHelp = {
        refresh: runCompactHelp,
        initPopovers
    };
})();
