// Workbench client helpers: stick-to-bottom transcript auto-scroll, SSE
// disconnect visibility, collapsible rail, pane splitter, URL-hash browser
// tab continuity, Why/Rules focus preservation, and details Collapse/Expand All.
(() => {
  const NEAR_BOTTOM_PX = 64;
  const RAIL_KEY = 'datalog.railCollapsed';
  const SPLIT_KEY = 'datalog.splitPct';
  const TAB_KEY = 'datalog.browserTab';

  function isNearBottom(el) {
    return el.scrollHeight - el.scrollTop - el.clientHeight <= NEAR_BOTTOM_PX;
  }

  function setupTranscriptScroll() {
    const transcript = document.querySelector('#conv-main > .transcript');
    const jumpBtn = document.getElementById('scroll-latest');
    if (!transcript) return;

    let pinned = true;
    const hasOverflow = () => transcript.scrollHeight > transcript.clientHeight + NEAR_BOTTOM_PX;
    const syncJumpBtn = () => {
      if (!jumpBtn) return;
      jumpBtn.hidden = pinned || !hasOverflow();
    };

    const scrollToBottom = () => {
      transcript.scrollTop = transcript.scrollHeight;
      pinned = true;
      syncJumpBtn();
    };

    requestAnimationFrame(scrollToBottom);

    transcript.addEventListener('scroll', () => {
      pinned = isNearBottom(transcript);
      syncJumpBtn();
    }, { passive: true });

    if (jumpBtn) {
      jumpBtn.addEventListener('click', scrollToBottom);
    }

    const observer = new MutationObserver((mutations) => {
      let hasPermission = false;
      for (const m of mutations) {
        for (const node of m.addedNodes) {
          if (node.nodeType === 1 && (
            node.classList?.contains('permission') ||
            node.querySelector?.('.console-entry.permission')
          )) {
            hasPermission = true;
            break;
          }
        }
        if (hasPermission) break;
      }
      if (pinned || hasPermission || !hasOverflow()) {
        requestAnimationFrame(scrollToBottom);
      } else {
        syncJumpBtn();
      }
    });
    observer.observe(transcript, { childList: true, subtree: true, characterData: true });
  }

  function setupSSEStatus() {
    const sub = document.getElementById('events-sub');
    const badge = document.getElementById('sse-status');
    if (!sub || !badge) return;

    const show = (text, isError) => {
      badge.textContent = text;
      badge.hidden = !text;
      badge.classList.toggle('error', Boolean(isError));
    };

    sub.addEventListener('datastar-fetch', (evt) => {
      const detail = evt.detail || {};
      switch (detail.type) {
        case 'started':
          show('', false);
          break;
        case 'retrying':
          show('reconnecting…', false);
          break;
        case 'retries-failed':
        case 'error':
          show('disconnected — reload page', true);
          break;
      }
    });
  }

  function setupRailToggle() {
    const btn = document.getElementById('rail-toggle');
    if (!btn) return;

    const apply = (collapsed) => {
      document.body.classList.toggle('rail-collapsed', collapsed);
      btn.setAttribute('aria-expanded', collapsed ? 'false' : 'true');
    };

    let manual = localStorage.getItem(RAIL_KEY);
    if (manual === '1' || manual === '0') {
      apply(manual === '1');
    } else {
      apply(window.innerWidth < 1150);
    }

    window.addEventListener('resize', () => {
      if (manual !== '1' && manual !== '0') {
        apply(window.innerWidth < 1150);
      }
    });

    btn.addEventListener('click', () => {
      const next = !document.body.classList.contains('rail-collapsed');
      apply(next);
      manual = next ? '1' : '0';
      localStorage.setItem(RAIL_KEY, manual);
    });
  }

  function setupSplitter() {
    const main = document.getElementById('workbench');
    const splitter = document.getElementById('workbench-splitter');
    if (!main || !splitter) return;

    const applyPct = (pct) => {
      const clamped = Math.max(25, Math.min(72, pct));
      main.style.setProperty('--left-split', clamped + '%');
    };

    const saved = parseFloat(localStorage.getItem(SPLIT_KEY));
    if (!Number.isNaN(saved)) applyPct(saved);

    let dragging = false;
    splitter.addEventListener('mousedown', (e) => {
      dragging = true;
      document.body.classList.add('resizing');
      e.preventDefault();
    });
    window.addEventListener('mousemove', (e) => {
      if (!dragging) return;
      const rect = main.getBoundingClientRect();
      if (rect.width <= 0) return;
      const pct = ((e.clientX - rect.left) / rect.width) * 100;
      applyPct(pct);
    });
    window.addEventListener('mouseup', () => {
      if (!dragging) return;
      dragging = false;
      document.body.classList.remove('resizing');
      const cur = parseFloat(main.style.getPropertyValue('--left-split'));
      if (!Number.isNaN(cur)) localStorage.setItem(SPLIT_KEY, String(Math.round(cur)));
    });
  }

  function setupBrowserStateContinuity() {
    const tabBar = document.getElementById('browser-tabs');
    if (!tabBar) return;

    const validTabs = new Set(['data', 'schema', 'rules', 'facts']);
    const parseHashTab = () => {
      const m = /tab=([a-z]+)/.exec(window.location.hash || '');
      return m && validTabs.has(m[1]) ? m[1] : '';
    };

    const rememberTab = (tab) => {
      if (!validTabs.has(tab)) return;
      sessionStorage.setItem(TAB_KEY, tab);
      const nextHash = '#tab=' + tab;
      if (window.location.hash !== nextHash) {
        history.replaceState(null, '', nextHash);
      }
    };

    tabBar.addEventListener('click', (e) => {
      const btn = e.target.closest('button.browser-tab[data-tab]');
      if (btn) rememberTab(btn.dataset.tab);
    });

    // Also observe .active changes caused by FactsLink / RulesLink / SchemaLink.
    const tabObs = new MutationObserver(() => {
      const active = tabBar.querySelector('button.browser-tab.active[data-tab]');
      if (active) rememberTab(active.dataset.tab);
    });
    tabObs.observe(tabBar, { subtree: true, attributes: true, attributeFilter: ['class'] });

    // Restore tab on load after Datastar initializes signals.
    const initial = parseHashTab() || sessionStorage.getItem(TAB_KEY) || '';
    if (initial && initial !== 'data' && validTabs.has(initial)) {
      const activate = () => {
        const btn = tabBar.querySelector(`button.browser-tab[data-tab="${initial}"]`);
        if (btn) btn.click();
      };
      setTimeout(activate, 50);
    }

    // Carry the current #tab=... across rail conversation navigation.
    document.addEventListener('click', (e) => {
      const link = e.target.closest('a.conv-link');
      if (!link || !window.location.hash) return;
      const base = link.getAttribute('href').split('#')[0];
      link.setAttribute('href', base + window.location.hash);
    }, true);
  }

  function setupWhyAndRulesObservers() {
    // Scroll #why-output into view when populated (fixes first-click no-op).
    const whyOut = document.getElementById('why-output');
    if (whyOut) {
      const whyObs = new MutationObserver(() => {
        if (whyOut.childElementCount > 0) {
          requestAnimationFrame(() => whyOut.scrollIntoView({ block: 'nearest' }));
        }
      });
      whyObs.observe(whyOut, { childList: true });
    }

    // Remember active rule group across #rules-panel SSE reloads and highlight
    // the active row in #rule-groups.
    const rulesContainer = document.getElementById('browser-rules');
    if (rulesContainer) {
      let lastRule = null;
      const syncActiveRuleRow = () => {
        const detail = rulesContainer.querySelector('#rule-group-detail[data-head]');
        const activeKey = detail && detail.dataset.head
          ? `${detail.dataset.head}/${detail.dataset.arity}`
          : '';
        if (activeKey) {
          lastRule = { head: detail.dataset.head, arity: detail.dataset.arity };
        }
        for (const row of rulesContainer.querySelectorAll('#rule-groups .predicate-row')) {
          row.classList.toggle('active', activeKey !== '' && row.dataset.ruleKey === activeKey);
        }
      };
      const rulesObs = new MutationObserver(() => {
        const detail = rulesContainer.querySelector('#rule-group-detail');
        if (detail && detail.dataset.head) {
          syncActiveRuleRow();
          return;
        }
        if (detail && !detail.dataset.head && lastRule) {
          const target = lastRule;
          const row = rulesContainer.querySelector(
            `.predicate-row[data-rule-key="${target.head}/${target.arity}"]`
          );
          if (row) {
            setTimeout(() => row.click(), 0);
          }
        }
      });
      rulesObs.observe(rulesContainer, { childList: true, subtree: true });
    }

    // Re-apply .active & aria-current on the rail item matching the current
    // conversation URL (and keep .conv-header-title synced after auto-titling)
    // whenever publishRail() morphs #conv-rail. Observe #conversations (parent)
    // so replacing #conv-rail itself still triggers the observer.
    const convSection = document.getElementById('conversations');
    if (convSection) {
      const syncActiveConv = () => {
        const m = /^\/c\/([^/?#]+)/.exec(window.location.pathname);
        if (!m) return;
        const activeId = m[1];
        const rail = document.getElementById('conv-rail');
        if (!rail) return;
        for (const li of rail.querySelectorAll('li.conv-item[data-conv-id]')) {
          const isActive = li.dataset.convId === activeId;
          li.classList.toggle('active', isActive);
          const link = li.querySelector('a.conv-link');
          if (link) {
            if (isActive) link.setAttribute('aria-current', 'page');
            else link.removeAttribute('aria-current');
          }
          if (isActive) {
            const railTitle = li.querySelector('.conv-title')?.textContent;
            const headerTitle = document.querySelector('.conv-header-title');
            if (railTitle && headerTitle && headerTitle.textContent !== railTitle) {
              headerTitle.textContent = railTitle;
              document.title = railTitle + ' · Datalog Workbench';
            }
          }
        }
      };
      const railObs = new MutationObserver(syncActiveConv);
      railObs.observe(convSection, { childList: true, subtree: true });
    }

    // Live client-side filters for Facts predicates and Rules groups.
    const applyFactsFilter = () => {
      const input = document.getElementById('facts-filter');
      const hideEmpty = document.getElementById('facts-hide-empty');
      if (!input && !hideEmpty) return;
      const q = (input?.value || '').trim().toLowerCase();
      const hide0 = Boolean(hideEmpty?.checked);
      for (const entry of document.querySelectorAll('#browser-facts .predicate-entry')) {
        const name = entry.dataset.predName || '';
        const count = parseInt(entry.dataset.predCount || '0', 10);
        const matchText = !q || name.includes(q);
        const matchCount = !hide0 || count !== 0;
        entry.hidden = !(matchText && matchCount);
      }
    };
    document.addEventListener('input', (e) => {
      if (e.target.id === 'facts-filter') applyFactsFilter();
      if (e.target.id === 'rules-filter') {
        const q = e.target.value.trim().toLowerCase();
        for (const row of document.querySelectorAll('#rule-groups .predicate-row')) {
          const hay = row.dataset.search || '';
          row.hidden = Boolean(q) && !hay.includes(q);
        }
      }
    });
    document.addEventListener('change', (e) => {
      if (e.target.id === 'facts-hide-empty') applyFactsFilter();
    });
    const factsPanel = document.getElementById('browser-facts');
    if (factsPanel) {
      const factsObs = new MutationObserver(applyFactsFilter);
      factsObs.observe(factsPanel, { childList: true, subtree: true });
    }

    // Collapse all / Expand all toggle buttons for Why trees and JSON trees.
    document.addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-toggle-details]');
      if (!btn) return;
      const root = document.querySelector(btn.getAttribute('data-toggle-details'));
      if (!root) return;
      const all = Array.from(root.querySelectorAll('details'));
      if (all.length === 0) return;
      const anyOpen = all.some((d) => d.open);
      for (const d of all) d.open = !anyOpen;
      btn.textContent = anyOpen ? 'Expand all' : 'Collapse all';
    });
  }

  function setupComposerErgonomics() {
    const prompt = document.getElementById('prompt');
    if (!prompt) return;

    const convId = prompt.dataset.convId || 'default';
    const histKey = 'datalog.history.' + convId;
    const loadHistory = () => {
      try {
        const parsed = JSON.parse(sessionStorage.getItem(histKey) || '[]');
        return Array.isArray(parsed) ? parsed : [];
      } catch {
        return [];
      }
    };
    let history = loadHistory();
    let histIdx = history.length;
    let draft = '';

    const pushHistory = (val) => {
      const trimmed = val.trim();
      if (!trimmed) return;
      if (history[history.length - 1] !== trimmed) {
        history.push(trimmed);
        if (history.length > 100) history = history.slice(-100);
        try {
          sessionStorage.setItem(histKey, JSON.stringify(history));
        } catch {}
      }
      histIdx = history.length;
      draft = '';
    };

    const resize = () => {
      prompt.style.height = 'auto';
      const maxPx = 192; // ~12rem
      const next = Math.min(prompt.scrollHeight, maxPx);
      prompt.style.height = Math.max(next, 48) + 'px';
      prompt.style.overflowY = prompt.scrollHeight > maxPx ? 'auto' : 'hidden';
    };

    prompt.addEventListener('input', resize);
    resize();

    // Reset height when Datastar clears $prompt back to '' after send.
    const sendBtn = document.getElementById('send');
    if (sendBtn) {
      sendBtn.addEventListener('click', () => {
        pushHistory(prompt.value);
        setTimeout(resize, 60);
      }, true);
    }

    prompt.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) {
        pushHistory(prompt.value);
        setTimeout(resize, 60);
        return;
      }
      if (e.key === 'ArrowUp' && !e.shiftKey && !e.altKey && !e.ctrlKey && !e.metaKey) {
        const beforeCaret = prompt.value.slice(0, prompt.selectionStart);
        if (beforeCaret.includes('\n') || history.length === 0) return;
        e.preventDefault();
        if (histIdx === history.length) draft = prompt.value;
        if (histIdx > 0) {
          histIdx--;
          prompt.value = history[histIdx];
          prompt.dispatchEvent(new Event('input', { bubbles: true }));
          prompt.setSelectionRange(prompt.value.length, prompt.value.length);
        }
      } else if (e.key === 'ArrowDown' && !e.shiftKey && !e.altKey && !e.ctrlKey && !e.metaKey) {
        const afterCaret = prompt.value.slice(prompt.selectionEnd);
        if (afterCaret.includes('\n') || histIdx >= history.length) return;
        e.preventDefault();
        histIdx++;
        prompt.value = histIdx === history.length ? draft : history[histIdx];
        prompt.dispatchEvent(new Event('input', { bubbles: true }));
        prompt.setSelectionRange(prompt.value.length, prompt.value.length);
      }
    }, true);
  }

  function setupCopyButtons() {
    const flash = (btn, label) => {
      const orig = btn.textContent;
      btn.textContent = label;
      setTimeout(() => { btn.textContent = orig; }, 1200);
    };

    document.addEventListener('click', (e) => {
      const tsvBtn = e.target.closest('button.copy-tsv');
      if (tsvBtn) {
        const wrap = tsvBtn.closest('.query-table-wrap');
        const table = wrap && wrap.querySelector('table');
        if (!table) return;
        const lines = Array.from(table.querySelectorAll('tr')).map((tr) =>
          Array.from(tr.children).map((cell) => cell.textContent.replace(/\t|\r?\n/g, ' ')).join('\t')
        );
        navigator.clipboard?.writeText(lines.join('\n')).then(() => flash(tsvBtn, 'Copied'));
        return;
      }

      const codeBtn = e.target.closest('button.copy-code');
      if (codeBtn) {
        const wrap = codeBtn.closest('.md-code-wrap');
        const code = wrap && wrap.querySelector('pre code');
        if (!code) return;
        navigator.clipboard?.writeText(code.textContent || '').then(() => flash(codeBtn, 'Copied'));
      }
    });
  }

  function init() {
    setupTranscriptScroll();
    setupSSEStatus();
    setupRailToggle();
    setupSplitter();
    setupBrowserStateContinuity();
    setupWhyAndRulesObservers();
    setupComposerErgonomics();
    setupCopyButtons();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
