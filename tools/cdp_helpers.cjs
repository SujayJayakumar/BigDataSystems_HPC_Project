/* Raw-CDP fallback for a Chrome session containing an unresponsive user tab.
 * Attaches only to its own target; shares the existing capture core/schema.
 * Usage: node evidence/capture_ui_raw.cjs 4a
 */
const rawFs = require('node:fs');
const rawPath = require('node:path');
const RawModule = require('node:module');

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

class RawConnection {
  constructor(socket) {
    this.socket = socket;
    this.nextId = 1;
    this.pending = new Map();
    socket.addEventListener('message', event => {
      let message;
      try { message = JSON.parse(String(event.data)); } catch { return; }
      const pending = this.pending.get(message.id);
      if (!pending) return;
      this.pending.delete(message.id);
      clearTimeout(pending.timer);
      if (message.error) pending.reject(new Error(JSON.stringify(message.error)));
      else pending.resolve(message.result || {});
    });
    socket.addEventListener('close', () => {
      for (const pending of this.pending.values()) {
        clearTimeout(pending.timer);
        pending.reject(new Error('Chrome CDP socket closed'));
      }
      this.pending.clear();
    });
  }
  call(method, params = {}, sessionId, timeout = 8000) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`CDP ${method} timed out after ${timeout}ms`));
      }, timeout);
      this.pending.set(id, { resolve, reject, timer });
      this.socket.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
    });
  }
}

class RawPage {
  constructor(connection, targetId, sessionId) {
    this.connection = connection;
    this.targetId = targetId;
    this.sessionId = sessionId;
    this.closed = false;
    this.request = { get: async url => {
      // These are Spark's read-only REST counters; use native fetch so a
      // renderer hiccup cannot lose them before the visual UI capture.
      const response = await fetch(url, { signal: AbortSignal.timeout(7000) });
      const result = { status: response.status, body: await response.text() };
      return { ok: () => result.status >= 200 && result.status < 300,
        status: () => result.status, json: async () => JSON.parse(result.body) };
    } };
  }
  call(method, params = {}, timeout) {
    return this.connection.call(method, params, this.sessionId, timeout);
  }
  async evaluate(expression) {
    const result = await this.call('Runtime.evaluate', {
      expression, awaitPromise: true, returnByValue: true,
    });
    if (result.exceptionDetails) throw new Error(JSON.stringify(result.exceptionDetails));
    return result.result && result.result.value;
  }
  async setViewportSize(size) {
    await this.call('Emulation.setDeviceMetricsOverride', { ...size, deviceScaleFactor: 1, mobile: false });
  }
  setDefaultTimeout() {}
  setDefaultNavigationTimeout() {}
  async goto(url) {
    const result = await this.call('Page.navigate', { url });
    if (result.errorText) throw new Error(result.errorText);
    const deadline = Date.now() + 9000;
    const expected = new URL(url);
    while (Date.now() < deadline) {
      const ready = await this.evaluate(`location.origin === ${JSON.stringify(expected.origin)} &&
        (${JSON.stringify(expected.pathname)} === '/' || location.pathname.replace(/\\/$/, '') === ${JSON.stringify(expected.pathname.replace(/\/$/, ''))}) &&
        document.readyState !== 'loading' && !!document.body`);
      if (ready) {
        if (url.includes('/SQL/execution/')) {
          await this.evaluate(`(() => {
            document.querySelectorAll('details').forEach(e => { e.open = true; });
            for (const element of document.querySelectorAll('a,button,span')) {
              if (/^(details|physical plan|show physical plan)$/i.test(element.textContent.trim()) && element.getAttribute('onclick')) element.click();
            }
          })()`);
        }
        return;
      }
      await pause(100);
    }
    throw new Error('Raw CDP navigation did not finish: ' + url);
  }
  async bringToFront() { await this.call('Page.bringToFront'); }
  async waitForFrontend(timeout = 8000) {
    const deadline = Date.now() + timeout;
    let state;
    do {
      state = await this.evaluate(`(() => {
        const active = window.jQuery ? window.jQuery.active : 0;
        const loading = [];
        if (document.body) {
          const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
          let node;
          while ((node = walker.nextNode())) {
            if (!/Loading\\s+Stage\\s+Page/i.test(node.nodeValue || '')) continue;
            const element = node.parentElement;
            if (!element) continue;
            const style = getComputedStyle(element);
            const rect = element.getBoundingClientRect();
            if (style.display !== 'none' && style.visibility !== 'hidden' &&
                Number(style.opacity) !== 0 && rect.width > 0 && rect.height > 0) {
              loading.push((node.nodeValue || '').trim());
            }
          }
        }
        return { ready: !!document.body && document.readyState === 'complete' &&
          active === 0 && loading.length === 0, jquery_active: active,
          ready_state: document.readyState, visible_loading_text: loading };
      })()`);
      if (state.ready) return;
      await pause(120);
    } while (Date.now() < deadline);
    throw new Error('Spark frontend remained busy after ' + timeout + 'ms: ' + JSON.stringify(state));
  }
  locator(selector) {
    if (selector !== 'body') throw new Error('Unsupported raw locator: ' + selector);
    return {
      waitFor: async () => {
        if (!await this.evaluate('!!document.body')) throw new Error('No document body');
      },
      innerText: async () => {
        await this.waitForFrontend();
        return this.evaluate('document.body.innerText');
      },
      ariaSnapshot: async () => {
        const tree = await this.call('Accessibility.getFullAXTree');
        return JSON.stringify(tree, null, 2);
      },
    };
  }
  async screenshot(options) {
    // Stage tables render after DOMContentLoaded. Wait for Spark's own AJAX
    // work and visible loading overlay to finish; never hide UI elements.
    await this.waitForFrontend();
    const metrics = await this.call('Page.getLayoutMetrics');
    const size = metrics.cssContentSize || metrics.contentSize;
    const result = await this.call('Page.captureScreenshot', {
      format: 'png', fromSurface: true, captureBeyondViewport: true,
      clip: { x: 0, y: 0, width: Math.ceil(size.width), height: Math.ceil(size.height), scale: 1 },
    }, 20000);
    rawFs.writeFileSync(options.path, Buffer.from(result.data, 'base64'));
  }
  async close() {
    if (this.closed) return;
    this.closed = true;
    await this.connection.call('Target.closeTarget', { targetId: this.targetId });
  }
}

global.__LAB07_RAW_CHROMIUM__ = { connectOverCDP: async endpoint => {
  const response = await fetch(endpoint + '/json/version', { signal: AbortSignal.timeout(7000) });
  if (!response.ok) throw new Error('Chrome CDP version endpoint: ' + response.status);
  const version = await response.json();
  const socket = new WebSocket(version.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Raw CDP socket open timed out')), 8000);
    socket.addEventListener('open', () => { clearTimeout(timer); resolve(); }, { once: true });
    socket.addEventListener('error', error => { clearTimeout(timer); reject(error); }, { once: true });
  });
  const connection = new RawConnection(socket);
  const owned = [];
  const context = { newPage: async () => {
    const { targetId } = await connection.call('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await connection.call('Target.attachToTarget', { targetId, flatten: true });
    const page = new RawPage(connection, targetId, sessionId);
    owned.push(page);
    await page.call('Page.enable');
    await page.call('Runtime.enable');
    // REST uses native fetch. UI navigation starts with the core's first route.
    return page;
  } };
  return { contexts: () => [context], close: async () => {
    for (const page of owned) await page.close().catch(() => {});
    socket.close();
  } };
} };


module.exports=global.__LAB07_RAW_CHROMIUM__;
