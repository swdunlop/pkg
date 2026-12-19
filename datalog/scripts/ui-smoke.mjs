#!/usr/bin/env node
// Zero-dependency headless Chromium CDP smoke & screenshot script for `datalog serve`.
// Usage: node scripts/ui-smoke.mjs [baseURL] [outDir]
// Respects CHROMIUM_BIN (defaults to "chromium").
import { spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';

const baseURL = (process.argv[2] || 'http://127.0.0.1:8080').replace(/\/$/, '');
const outDir = process.argv[3] || '/tmp/datalog-ui-shots';
const bin = process.env.CHROMIUM_BIN || 'chromium';
const port = Number(process.env.CDP_PORT || 9223);

mkdirSync(outDir, { recursive: true });

const chrome = spawn(bin, [
  '--headless=new',
  '--disable-gpu',
  '--no-sandbox',
  `--remote-debugging-port=${port}`,
  '--window-size=1440,900',
  'about:blank',
], { stdio: ['ignore', 'pipe', 'pipe'] });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitForCDP() {
  for (let i = 0; i < 40; i++) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/json/list`);
      const list = await res.json();
      const page = list.find((t) => t.type === 'page');
      if (page?.webSocketDebuggerUrl) return page.webSocketDebuggerUrl;
    } catch {}
    await sleep(150);
  }
  throw new Error(`CDP did not start on port ${port} using ${bin}`);
}

class CDP {
  constructor(ws) {
    this.ws = ws;
    this.id = 0;
    this.pending = new Map();
    this.warnings = [];
    this.errors = [];
    this.failedNet = [];
    ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(msg.error.message));
        else resolve(msg.result);
      } else if (msg.method === 'Runtime.consoleAPICalled') {
        const t = msg.params.type;
        if (t === 'warning' || t === 'error') {
          const text = (msg.params.args || []).map((a) => a.value ?? a.description ?? '').join(' ');
          this.warnings.push(`[${t}] ${text}`);
        }
      } else if (msg.method === 'Runtime.exceptionThrown') {
        this.errors.push(msg.params.exceptionDetails?.exception?.description || msg.params.exceptionDetails?.text || 'exception');
      } else if (msg.method === 'Network.responseReceived') {
        const s = msg.params.response?.status;
        if (s >= 400) this.failedNet.push(`${s} ${msg.params.response.url}`);
      } else if (msg.method === 'Network.loadingFailed' && msg.params.errorText !== 'net::ERR_ABORTED') {
        this.failedNet.push(`FAIL ${msg.params.errorText}`);
      }
    });
  }
  send(method, params = {}) {
    const id = ++this.id;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }
  async eval(expr) {
    const res = await this.send('Runtime.evaluate', { expression: expr, returnByValue: true, awaitPromise: true });
    if (res.exceptionDetails) {
      this.errors.push(`eval: ${res.exceptionDetails.exception?.description || res.exceptionDetails.text}`);
    }
    return res.result?.value;
  }
  async shot(name) {
    const { data } = await this.send('Page.captureScreenshot', { format: 'png' });
    writeFileSync(`${outDir}/${name}.png`, Buffer.from(data, 'base64'));
    console.log(`saved ${outDir}/${name}.png`);
  }
}

let exitCode = 0;
try {
  const wsUrl = await waitForCDP();
  const ws = new WebSocket(wsUrl);
  await new Promise((res, rej) => { ws.onopen = res; ws.onerror = rej; });
  const cdp = new CDP(ws);
  await cdp.send('Page.enable');
  await cdp.send('Runtime.enable');
  await cdp.send('Network.enable');
  await cdp.send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });
  await cdp.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'dark' }] });

  await cdp.send('Page.navigate', { url: `${baseURL}/` });
  await sleep(1000);
  await cdp.shot('01-landing-data');

  await cdp.eval(`document.querySelector('#data-table-body li:not(.data-empty)')?.click()`);
  await sleep(600);
  await cdp.shot('02-data-selected');

  await cdp.eval(`document.querySelector('button.conv-new-mode[value="query"]')?.click()`);
  await sleep(1000);

  await cdp.eval(`(() => {
    const ta = document.getElementById('prompt');
    if (!ta) return;
    ta.value = '? elevated_lateral_movement(User, Src, Dst, Path)?';
    ta.dispatchEvent(new Event('input', { bubbles: true }));
    document.getElementById('send')?.click();
  })()`);
  await sleep(900);

  await cdp.eval(`document.querySelector('button.browser-tab[data-tab="schema"]')?.click()`);
  await sleep(400);
  await cdp.shot('03-query-and-schema');

  await cdp.eval(`document.querySelector('button.browser-tab[data-tab="rules"]')?.click()`);
  await sleep(400);
  await cdp.eval(`document.querySelector('#rule-groups .predicate-row')?.click()`);
  await sleep(600);
  await cdp.shot('04-rules-detail');

  await cdp.eval(`document.querySelector('button.browser-tab[data-tab="facts"]')?.click()`);
  await sleep(400);
  await cdp.eval(`document.querySelector('#predicates-derived .predicate-row')?.click()`);
  await sleep(600);
  await cdp.eval(`document.querySelector('#predicates-derived button.why')?.click()`);
  await sleep(600);
  await cdp.shot('05-facts-why');

  await cdp.send('Emulation.setDeviceMetricsOverride', { width: 960, height: 900, deviceScaleFactor: 1, mobile: false });
  await sleep(300);
  await cdp.shot('06-halfscreen-960');

  await cdp.send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });
  await cdp.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-color-scheme', value: 'light' }] });
  await sleep(300);
  await cdp.shot('07-light-mode');

  if (cdp.warnings.length || cdp.errors.length || cdp.failedNet.length) {
    console.error('CONSOLE WARNINGS/ERRORS:', cdp.warnings);
    console.error('JS EXCEPTIONS:', cdp.errors);
    console.error('FAILED NETWORK:', cdp.failedNet);
    exitCode = 1;
  } else {
    console.log('PASS: zero console warnings, zero JS exceptions, zero failed network requests.');
  }
  ws.close();
} finally {
  chrome.kill();
}
process.exit(exitCode);
