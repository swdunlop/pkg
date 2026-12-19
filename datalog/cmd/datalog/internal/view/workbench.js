// Workbench client helpers: stick-to-bottom transcript auto-scroll and SSE
// disconnect visibility. Kept minimal and dependency-free for air-gapped use.
(() => {
  const NEAR_BOTTOM_PX = 64;

  function isNearBottom(el) {
    return el.scrollHeight - el.scrollTop - el.clientHeight <= NEAR_BOTTOM_PX;
  }

  function setupTranscriptScroll() {
    const transcript = document.querySelector('#conv-main > .transcript');
    const jumpBtn = document.getElementById('scroll-latest');
    if (!transcript) return;

    let pinned = true;
    const scrollToBottom = () => {
      transcript.scrollTop = transcript.scrollHeight;
      pinned = true;
      if (jumpBtn) jumpBtn.hidden = true;
    };

    // Start scrolled to the latest entry on page load.
    requestAnimationFrame(scrollToBottom);

    transcript.addEventListener('scroll', () => {
      pinned = isNearBottom(transcript);
      if (pinned && jumpBtn) jumpBtn.hidden = true;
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
      if (pinned || hasPermission) {
        requestAnimationFrame(scrollToBottom);
      } else if (jumpBtn) {
        jumpBtn.hidden = false;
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

  function init() {
    setupTranscriptScroll();
    setupSSEStatus();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
