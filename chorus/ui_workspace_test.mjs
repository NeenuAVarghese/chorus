// Exercise the Chorus Studio workspace controller (app.js + stream.js):
// attention-first channel landing, compact scrubber-free SVG discussion map,
// single-header goal + read-only Plan split pane, tucked search, flat
// badge-free message rows, inline waiting-row lifecycle, and 16,000-char limits.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import vm from 'node:vm';

const markedSource = await readFile(new URL('./ui/marked.umd.js', import.meta.url), 'utf8');
const streamSource = await readFile(new URL('./ui/stream.js', import.meta.url), 'utf8');
const appSource = await readFile(new URL('./ui/app.js', import.meta.url), 'utf8');

// classSet simulates DOMTokenList for classList checks.
function classSet(initial = '') {
  const set = new Set(String(initial).split(/\s+/).filter(Boolean));
  return {
    add: (...names) => names.forEach((n) => set.add(n)),
    remove: (...names) => names.forEach((n) => set.delete(n)),
    contains: (n) => set.has(n),
    toggle: (n, force) => {
      const next = force === undefined ? !set.has(n) : Boolean(force);
      if (next) set.add(n);
      else set.delete(n);
      return next;
    },
    toString: () => [...set].join(' '),
  };
}

// matchesPart evaluates one compound CSS selector (tag, classes, attributes).
function matchesPart(node, raw) {
  let s = raw.trim();
  if (!s) return false;
  const attrs = [];
  s = s.replace(/\[([^\]^=]+)(?:(\^?=)["']([^"']*)["'])?\]/g, (_, name, op, val) => {
    attrs.push([name, op || '=', val]);
    return '';
  });
  const parts = s.split(/(?=[.#])/);
  for (const part of parts) {
    if (!part) continue;
    if (part.startsWith('.')) {
      if (!node.classList.contains(part.slice(1))) return false;
    } else if (part.startsWith('#')) {
      if (node.id !== part.slice(1)) return false;
    } else if (node.tagName !== part.toUpperCase()) {
      return false;
    }
  }
  for (const [name, op, val] of attrs) {
    if (name === 'hidden') {
      if (!node.hidden) return false;
    } else if (name === 'inert') {
      if (!node.inert) return false;
    } else if (name.startsWith('data-')) {
      const camel = name.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
      if (!(camel in node.dataset)) return false;
      if (val !== undefined) {
        const actual = String(node.dataset[camel]);
        if (op === '^=' ? !actual.startsWith(val) : actual !== val) return false;
      }
    } else {
      const actual = name === 'type' ? (node.type || node.attributes.type) : node.attributes[name];
      if (actual === undefined) return false;
      if (val !== undefined) {
        const str = String(actual);
        if (op === '^=' ? !str.startsWith(val) : str !== val) return false;
      }
    }
  }
  return true;
}

// matchesSelector evaluates simple and descendant CSS selectors used in tests.
function matchesSelector(node, selector) {
  return String(selector).split(',').some((branch) => {
    const chain = branch.trim().split(/\s+/).filter(Boolean);
    if (chain.length === 0 || !matchesPart(node, chain.at(-1))) return false;
    let cur = node.parentElement;
    for (let i = chain.length - 2; i >= 0; i--) {
      while (cur && cur.nodeType === 1 && !matchesPart(cur, chain[i])) {
        cur = cur.parentElement;
      }
      if (!cur || cur.nodeType !== 1) return false;
      cur = cur.parentElement;
    }
    return true;
  });
}

// nodeText concatenates visible text content across simulated DOM children.
function nodeText(node) {
  if (node === null || node === undefined) return '';
  if (typeof node === 'string') return node;
  if (node.nodeType === 3) return node.nodeValue;
  return (node.childNodes || []).map(nodeText).join('');
}

// unseenCounter supplies a private conversation count and the position
// returned by the server for the current decoded history.
function unseenCounter(source, oldest, through, count, peer) {
  const position = { source, generation: `generation-${source}`, anchor: `${1000 * through}-0`, through };
  if (peer) position.peer = peer;
  return { position, oldest_seq: oldest, count };
}

// createWorkspaceHarness boots marked.umd.js, stream.js, and app.js inside an
// isolated vm context with deterministic fetch/long-poll control.
function createWorkspaceHarness({ initialView, swarms = ['passkey-rollout'], handle = '', hash = '', conflictSender = '', reducedMotion = false, initialStorage = [], now = null } = {}) {
  let currentView = initialView;
  let currentEtag = '"v1"';
  const posted = [];
  const acknowledged = [];
  const viewRequests = [];
  // scrolledIntoView lists, in order, the message rows the page scrolled to:
  // the row's message key and the scroll behavior it asked for.
  const scrolledIntoView = [];
  const storage = new Map(handle ? [['chorus_handle', handle]] : []);
  for (const [k, v] of initialStorage) storage.set(k, String(v));

  class FakeNode {
    constructor(tag, isFragment = false) {
      this.nodeType = isFragment ? 11 : 1;
      this.tagName = isFragment ? '#FRAGMENT' : tag.toUpperCase();
      this.id = '';
      this.hidden = false;
      this.inert = false;
      this.open = false;
      this.disabled = false;
      this.readOnly = false;
      this.checked = false;
      this.value = '';
      this.placeholder = '';
      this.type = '';
      this.rows = 1;
      this.scrollTop = 0;
      this.scrollLeft = 0;
      this.scrollHeight = 400;
      this.scrollWidth = 0;
      this.clientHeight = 400;
      this.clientWidth = 0;
      this.dataset = {};
      this.attributes = {};
      this.style = {};
      this._className = '';
      this.classList = classSet('');
      this.childNodes = [];
      this.parentElement = null;
      this._listeners = new Map();
      this._activePointers = new Set();
      this._capturedPointers = new Set();
    }
    setPointerCapture(pointerId) {
      if (!this._activePointers.has(pointerId)) {
        throw new DOMException('No active pointer with the given id is found.', 'NotFoundError');
      }
      this._capturedPointers.add(pointerId);
    }
    hasPointerCapture(pointerId) {
      return this._capturedPointers.has(pointerId);
    }
    releasePointerCapture(pointerId) {
      if (!this._activePointers.has(pointerId)) {
        throw new DOMException('No active pointer with the given id is found.', 'NotFoundError');
      }
      this._capturedPointers.delete(pointerId);
    }
    get className() { return this._className; }
    set className(v) {
      this._className = String(v || '');
      this.classList = classSet(this._className);
    }
    get isConnected() {
      let cur = this;
      while (cur.parentElement) cur = cur.parentElement;
      return cur === root;
    }
    get children() { return this.childNodes.filter((c) => c.nodeType === 1); }
    get firstChild() { return this.childNodes[0] || null; }
    get lastChild() { return this.childNodes.at(-1) || null; }
    get textContent() { return nodeText(this); }
    set textContent(v) {
      this.childNodes = [];
      if (v !== '' && v !== null && v !== undefined) {
        this.append({ nodeType: 3, nodeValue: String(v), parentElement: this });
      }
    }
    setAttribute(k, v) {
      this.attributes[k] = String(v);
      if (k === 'id') this.id = String(v);
      if (k === 'class') this.className = String(v);
      if (k === 'type') this.type = String(v);
      if (k === 'value') this.value = String(v);
      if (k === 'hidden') this.hidden = true;
    }
    removeAttribute(k) {
      delete this.attributes[k];
      if (k === 'class') this.className = '';
      if (k === 'hidden') this.hidden = false;
    }
    getAttribute(k) { return this.attributes[k] ?? null; }
    addEventListener(type, cb) {
      const list = this._listeners.get(type) || [];
      list.push(cb);
      this._listeners.set(type, list);
    }
    removeEventListener(type, cb) {
      const list = this._listeners.get(type);
      if (!list) return;
      this._listeners.set(type, list.filter((fn) => fn !== cb));
    }
    async dispatch(type, init = {}) {
      if (type === 'pointerdown' && init.pointerId !== undefined && init.trusted !== false) {
        this._activePointers.add(init.pointerId);
      } else if ((type === 'pointercancel' || type === 'lostpointercapture') && init.pointerId !== undefined) {
        this._capturedPointers.delete(init.pointerId);
        this._activePointers.delete(init.pointerId);
      } else if (type === 'pointerup' && init.pointerId !== undefined && init.pointerType === 'touch') {
        this._capturedPointers.delete(init.pointerId);
        this._activePointers.delete(init.pointerId);
      }
      let prevented = false;
      let stopped = false;
      const ev = {
        type,
        target: init.target || this,
        currentTarget: this,
        key: init.key || '',
        keyCode: init.keyCode || 0,
        detail: init.detail ?? 1,
        button: init.button,
        buttons: init.buttons,
        pointerId: init.pointerId,
        pointerType: init.pointerType,
        clientX: Number(init.clientX) || 0,
        cancelable: init.cancelable ?? true,
        deltaMode: init.deltaMode ?? 0,
        deltaX: Number(init.deltaX) || 0,
        deltaY: Number(init.deltaY) || 0,
        offsetX: Number(init.offsetX) || 0,
        touches: init.touches || [],
        shiftKey: Boolean(init.shiftKey),
        metaKey: Boolean(init.metaKey),
        ctrlKey: Boolean(init.ctrlKey),
        altKey: Boolean(init.altKey),
        isComposing: Boolean(init.isComposing),
        get defaultPrevented() { return prevented; },
        get propagationStopped() { return stopped; },
        preventDefault() { prevented = true; },
        stopPropagation() { stopped = true; },
      };
      for (const cb of [...(this._listeners.get(type) || [])]) {
        await cb(ev);
      }
      if (type === 'pointerup' && init.pointerId !== undefined) {
        this._capturedPointers.delete(init.pointerId);
        this._activePointers.delete(init.pointerId);
      }
      return ev;
    }
    async click() {
      return this.dispatch('click');
    }
    append(...items) {
      for (const item of items) {
        if (item === null || item === undefined || item === false) continue;
        if (typeof item === 'string' || typeof item === 'number') {
          this.childNodes.push({ nodeType: 3, nodeValue: String(item), parentElement: this });
        } else if (item.nodeType === 11) {
          for (const ch of item.childNodes.splice(0)) {
            ch.parentElement = this;
            this.childNodes.push(ch);
          }
        } else {
          if (item.parentElement) {
            item.parentElement.childNodes = item.parentElement.childNodes.filter((c) => c !== item);
          }
          item.parentElement = this;
          this.childNodes.push(item);
        }
      }
    }
    appendChild(item) { this.append(item); return item; }
    insertBefore(item, refNode) {
      if (!refNode) return this.appendChild(item);
      if (item.parentElement) item.remove();
      const idx = this.childNodes.indexOf(refNode);
      item.parentElement = this;
      if (idx < 0) this.childNodes.push(item);
      else this.childNodes.splice(idx, 0, item);
      return item;
    }
    replaceChildren(...items) {
      for (const ch of this.childNodes) ch.parentElement = null;
      this.childNodes = [];
      this.append(...items);
    }
    remove() {
      if (!this.parentElement) return;
      this.parentElement.childNodes = this.parentElement.childNodes.filter((c) => c !== this);
      this.parentElement = null;
    }
    contains(other) {
      let cur = other;
      while (cur) {
        if (cur === this) return true;
        cur = cur.parentElement;
      }
      return false;
    }
    matches(sel) { return matchesSelector(this, sel); }
    closest(sel) {
      let cur = this;
      while (cur && cur.nodeType === 1) {
        if (cur.matches(sel)) return cur;
        cur = cur.parentElement;
      }
      return null;
    }
    querySelectorAll(sel) {
      const out = [];
      const walk = (root) => {
        for (const ch of root.childNodes) {
          if (ch.nodeType === 1) {
            if (ch.matches(sel)) out.push(ch);
            walk(ch);
          }
        }
      };
      walk(this);
      return out;
    }
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
    getBoundingClientRect() { return { top: 0, bottom: 32, left: 0, right: 200, width: 200, height: 32 }; }
    focus() { document.activeElement = this; }
    select() {}
    scrollIntoView(options = {}) {
      scrolledIntoView.push({ key: this.dataset?.messageKey || '', behavior: options.behavior || '' });
    }
  }

  const root = new FakeNode('body');
  const byId = new Map();
  const makeId = (tag, id, props = {}) => {
    const n = new FakeNode(tag);
    n.id = id;
    Object.assign(n, props);
    byId.set(id, n);
    root.append(n);
    return n;
  };

  const sidebar = makeId('aside', 'sidebar');
  sidebar.append(
    makeId('div', 'sidebar-workspace-bar'),
    makeId('div', 'swarm-single', { hidden: true }),
    makeId('div', 'swarm-picker'),
    makeId('select', 'swarm-select'),
    makeId('span', 'live-status'),
    makeId('span', 'live-dot'),
    makeId('div', 'live-retry', { hidden: true }),
    makeId('button', 'btn-toggle-search', { hidden: true }),
    makeId('button', 'btn-close-sidebar'),
  );
  const sidebarSearch = makeId('search', 'sidebar-search', { hidden: true });
  sidebarSearch.append(
    makeId('input', 'search-input'),
    makeId('button', 'btn-clear-search'),
  );
  const dmSection = makeId('div', 'dm-section', { hidden: true });
  dmSection.append(makeId('nav', 'dm-nav'));
  sidebar.append(
    sidebarSearch,
    makeId('nav', 'primary-nav'),
    dmSection,
    makeId('ul', 'team-list'),
    makeId('button', 'theme-toggle'),
  );
  const stageColumn = makeId('div', 'stage-column');
  const composerDock = makeId('footer', 'composer-dock');
  const composerForm = makeId('form', 'composer-form');
  composerDock.append(composerForm);
  stageColumn.append(
    makeId('button', 'btn-open-sidebar'),
    makeId('span', 'mobile-attention-dot', { hidden: true }),
    makeId('h1', 'active-title'),
    makeId('span', 'active-subtitle'),
    makeId('button', 'btn-toggle-map', { hidden: true }),
    makeId('button', 'btn-toggle-plan', { hidden: true }),
    makeId('section', 'discussion-map', { hidden: true }),
    makeId('div', 'message-stream'),
    makeId('button', 'btn-jump-latest', { hidden: true }),
    composerDock,
  );
  composerForm.append(
    makeId('div', 'composer-context-bar', { hidden: true }),
    makeId('span', 'question-dock-status'),
    makeId('input', 'send-target', { value: '' }),
    makeId('div', 'composer-readonly-hint', { hidden: true }),
    makeId('div', 'composer-row'),
    makeId('div', 'composer-feedback', { hidden: true }),
  );
  byId.get('composer-row').append(
    makeId('label', 'send-text-label'),
    makeId('textarea', 'send-text'),
    makeId('span', 'char-count', { hidden: true }),
    makeId('button', 'btn-send'),
  );
  makeId('aside', 'plan-pane', { hidden: true });
  makeId('div', 'sheet-backdrop', { hidden: true });
  makeId('div', 'agent-details', { hidden: true });

  const documentListeners = new Map();
  const document = {
    readyState: 'complete',
    visibilityState: 'visible',
    title: 'Chorus',
    activeElement: null,
    documentElement: { dataset: {} },
    getElementById(id) { return byId.get(id) || null; },
    querySelector(sel) { return root.querySelector(sel); },
    querySelectorAll(sel) { return root.querySelectorAll(sel); },
    createElement(tag) { return new FakeNode(tag); },
    createElementNS(_, tag) { return new FakeNode(tag); },
    createTextNode(v) { return { nodeType: 3, nodeValue: String(v), parentElement: null }; },
    createDocumentFragment() { return new FakeNode('#fragment', true); },
    addEventListener(type, cb) {
      const list = documentListeners.get(type) || [];
      list.push(cb);
      documentListeners.set(type, list);
    },
  };

  const windowListeners = new Map();
  const location = { hash };
  const window = {
    innerWidth: 1280,
    innerHeight: 820,
    location,
    addEventListener(type, cb, { signal } = {}) {
      const list = windowListeners.get(type) || [];
      list.push(cb);
      windowListeners.set(type, list);
      signal?.addEventListener('abort', () => {
        windowListeners.set(type, (windowListeners.get(type) || []).filter((fn) => fn !== cb));
      }, { once: true });
    },
    async dispatch(type, ev = { type }) {
      for (const cb of windowListeners.get(type) || []) {
        await cb(ev);
      }
    },
    matchMedia(query = '') {
      const q = String(query);
      const matches = q.includes('prefers-reduced-motion')
        ? Boolean(reducedMotion)
        : q.includes('dark');
      return { matches, addEventListener() {} };
    },
  };

  let pendingLongPolls = [];
  // heldPost, while set, makes the POST of a message wait until the test
  // releases it, so a test can act while a send is still under way.
  let heldPost = null;
  // heldView, while set, makes every view request wait the same way, so a
  // test can act between a send and the view that shows it.
  let heldView = null;
  let heldAcknowledgement = null;
  let rejectAcknowledgement = false;
  const unchangedView = { ok: false, status: 304, headers: { get: () => null } };

  // viewReply exposes a private payload only when it matches the request's
  // viewer, using a fresh response snapshot as fetch would.
  function viewReply(headers) {
    const view = structuredClone(currentView);
    if (view.attention?.viewer !== headers?.["Chorus-Viewer"]) delete view.attention;
    const etag = currentEtag;
    return {
      ok: true,
      status: 200,
      headers: { get: (k) => (k.toLowerCase() === 'etag' ? etag : null) },
      async json() { return view; },
    };
  }

  // deliverViewUpdate completes the current long polls with the saved view.
  function deliverViewUpdate() {
    for (const { resolve, headers } of pendingLongPolls.splice(0)) {
      resolve(viewReply(headers));
    }
  }

  async function fetch(url, opts = {}) {
    if (url === '/swarms') {
      return { ok: true, status: 200, headers: new Map(), async json() { return { swarms }; } };
    }
    if (url.endsWith('/seen') && opts.method === 'POST') {
      const viewer = opts.headers["Chorus-Viewer"];
      const { position } = JSON.parse(opts.body);
      acknowledged.push({ viewer, position });
      if (heldAcknowledgement) await heldAcknowledgement;
      if (rejectAcknowledgement) {
        rejectAcknowledgement = false;
        return { ok: false, status: 500 };
      }
      if (currentView.attention?.viewer === viewer) {
        const before = currentView.attention.conversations;
        const after = before.filter(({ position: current }) =>
          current.source !== position.source || current.peer !== position.peer ||
          current.generation !== position.generation || current.anchor !== position.anchor ||
          current.through > position.through);
        if (after.length !== before.length) {
          currentView.attention.conversations = after;
          currentEtag = `"seen-${acknowledged.length}"`;
          deliverViewUpdate();
        }
      }
      return { ok: true, status: 204 };
    }
    if (url.includes('/messages') && opts.method === 'POST') {
      if (heldPost) await heldPost;
      const body = JSON.parse(opts.body);
      const blocked = Array.isArray(conflictSender) ? conflictSender.includes(body.sender) : (conflictSender && body.sender === conflictSender);
      if (blocked) {
        return {
          ok: false,
          status: 409,
          headers: new Map(),
          async json() { return { message: `agent "${body.sender}" is already registered in another swarm` }; },
        };
      }
      posted.push(body);
      const seq = 99 + posted.length;
      // Use a server clock intentionally far earlier than Date.now() to verify
      // awaiting compares Redis sent_at_ms to Redis sent_at_ms without skew.
      const serverSentAtMs = 10000 + posted.length * 100;
      if (body.to.startsWith('#')) {
        const ch = currentView.channels.find((c) => c.name === body.to);
        if (ch) {
          const msg = { seq, sender: body.sender, human: true, sent_at_ms: serverSentAtMs, text: body.text, reply_to: body.reply_to };
          ch.messages.push(msg);
          if (body.pin) ch.pin = msg;
        }
      } else if (body.to.startsWith('@')) {
        const recipient = body.to.slice(1);
        let ib = currentView.inboxes.find((i) => i.recipient === recipient);
        if (!ib) {
          ib = { recipient, head_seq: 0, read_seq: 0, messages: [] };
          currentView.inboxes.push(ib);
        }
        ib.head_seq = seq;
        ib.messages.push({ seq, sender: body.sender, human: true, sent_at_ms: serverSentAtMs, text: body.text });
      }
      currentEtag = `"v${1 + posted.length}"`;
      return {
        ok: true,
        status: 200,
        headers: new Map(),
        async json() { return { target: body.to, message: { seq, sent_at_ms: serverSentAtMs } }; },
      };
    }
    viewRequests.push(url);
    if (heldView) await heldView;
    if (opts.headers["If-None-Match"] !== currentEtag) return viewReply(opts.headers);
    if (url.endsWith('/view?wait=0')) return unchangedView;
    // Hold long-polls until explicitly settled or aborted so tests stay deterministic.
    return new Promise((resolve, reject) => {
      if (opts.signal?.aborted) {
        reject(new DOMException('Aborted', 'AbortError'));
        return;
      }
      opts.signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
      pendingLongPolls.push({ resolve, headers: opts.headers });
    });
  }

  const context = {
    window,
    document,
    globalThis: null,
    Node: FakeNode,
    Element: FakeNode,
    AbortController,
    DOMException,
    URL,
    URLSearchParams,
    Intl,
    CSS: { supports: () => false },
    getComputedStyle: (el) => ({
      direction: el?.attributes?.dir || root.attributes?.dir || 'ltr',
      getPropertyValue: () => '',
    }),
    history: {
      replaceState(_, __, nextHash) { location.hash = nextHash; },
    },
    localStorage: {
      getItem: (k) => (storage.has(k) ? storage.get(k) : null),
      setItem: (k, v) => storage.set(k, String(v)),
      removeItem: (k) => storage.delete(k),
    },
    navigator: { clipboard: { async writeText() {} } },
    fetch,
    setTimeout: (fn, ms) => setTimeout(fn, ms).unref(),
    clearTimeout,
  };
  context.globalThis = context;
  // A test that moves time forward passes now: the dashboard's Date.now()
  // then follows it. Without it the scripts read the real clock.
  if (now) {
    context.Date = class extends Date {
      static now() { return now(); }
    };
  }
  vm.runInNewContext(markedSource, context);
  vm.runInNewContext(streamSource, context);
  vm.runInNewContext(appSource, context);

  const flush = () => new Promise((r) => setTimeout(r, 15));

  return {
    window,
    document,
    byId,
    posted,
    acknowledged,
    viewRequests,
    scrolledIntoView,
    storage,
    flush,
    // holdPosts makes every message POST wait until the returned function is
    // called.
    holdPosts() {
      let release;
      heldPost = new Promise((resolve) => { release = resolve; });
      return () => { heldPost = null; release(); };
    },
    // holdViews makes every view request wait until the returned function is
    // called.
    holdViews() {
      let release;
      heldView = new Promise((resolve) => { release = resolve; });
      return () => { heldView = null; release(); };
    },
    holdAcknowledgements() {
      let release;
      heldAcknowledgement = new Promise((resolve) => { release = resolve; });
      return () => { heldAcknowledgement = null; release(); };
    },
    rejectNextAcknowledgement() {
      rejectAcknowledgement = true;
    },
    async dispatchDocument(type, init = {}) {
      let prevented = false;
      const ev = {
        type,
        target: init.target || root,
        key: init.key || '',
        keyCode: init.keyCode || 0,
        shiftKey: Boolean(init.shiftKey),
        metaKey: Boolean(init.metaKey),
        ctrlKey: Boolean(init.ctrlKey),
        altKey: Boolean(init.altKey),
        isComposing: Boolean(init.isComposing),
        get defaultPrevented() { return prevented; },
        preventDefault() { prevented = true; },
        stopPropagation() {},
      };
      for (const cb of documentListeners.get(type) || []) {
        await cb(ev);
      }
      return ev;
    },
    // answerUnchanged ends every pending long-poll the way the server does
    // when its wait runs out with nothing new: 304 and no body.
    answerUnchanged() {
      for (const { resolve } of pendingLongPolls.splice(0)) {
        resolve(unchangedView);
      }
    },
    pushLiveView(nextView, nextEtag = `"v-${Date.now()}"`) {
      currentView = nextView;
      currentEtag = nextEtag;
      deliverViewUpdate();
    },
  };
}

test('connection status announces transitions once and keeps retry ticks outside the live region', async () => {
  const initialView = {
    channels: [{ name: '#ops', messages: [{ seq: 1, sender: 'api', text: 'Sync started.', sent_at_ms: 1000 }] }],
    agents: [],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView });
  const releaseViews = h.holdViews();
  const status = h.byId.get('live-status');
  const retry = h.byId.get('live-retry');
  const dot = h.byId.get('live-dot');
  const ui = h.window.ChorusUI;

  try {
    await h.flush();
    assert.equal(status.textContent, 'Connecting…');
    assert.equal(dot.title, 'Connecting…');
    assert.equal(retry.hidden, true);

    releaseViews();
    await h.flush();
    assert.equal(status.textContent, 'Live');
    assert.equal(retry.hidden, true);

    // A response without the required tag enters the next retry.
    h.pushLiveView(initialView, '');
    await h.flush();
    assert.equal(status.textContent, 'Reconnecting');
    assert.equal(retry.hidden, false);
    assert.equal(retry.textContent, 'Reconnecting (1s)');
    const announcement = status.firstChild;

    // Changes to the retry countdown redraw the visible line without
    // replacing the text node in the polite live region.
    ui.state.retryCountdownSec = 12;
    await ui.actions.revealMessage('#ops', 1);
    assert.equal(retry.textContent, 'Reconnecting (12s)');
    assert.equal(status.firstChild, announcement);

    // The server returns with the same snapshot. The retry must accept
    // an immediate 304 before it starts waiting for changes again.
    const cachedView = ui.state.view;
    const nextRequest = h.viewRequests.length;
    h.pushLiveView(initialView, '"v1"');
    await new Promise((resolve) => setTimeout(resolve, 1000));
    await h.flush();
    assert.equal(h.viewRequests[nextRequest], '/swarms/passkey-rollout/view?wait=0');
    assert.equal(ui.state.view, cachedView);
    assert.equal(retry.hidden, true);
    assert.equal(status.textContent, 'Live');
    assert.notEqual(status.firstChild, announcement);
    assert.equal(h.viewRequests[nextRequest + 1], '/swarms/passkey-rollout/view?wait=25');
    const recovered = status.firstChild;
    await ui.actions.revealMessage('#ops', 1);
    assert.equal(status.firstChild, recovered);

    h.pushLiveView(initialView, '');
    await h.flush();
    assert.equal(retry.textContent, 'Reconnecting (1s)');
  } finally {
    ui.state.pollAbort?.abort();
    releaseViews();
  }
});

test('participant cards show the terminal action only for available agents and detach when the pane closes', async () => {
  const agent = { model: 'test-model', channels: ['#ops'], last_seen_unix: 100 };
  const h = createWorkspaceHarness({ initialView: {
    swarm: 'passkey-rollout',
    agents: [
      { ...agent, handle: 'api', terminal_available: true },
      { ...agent, handle: 'db', terminal_available: false },
      { ...agent, handle: 'qa', terminal_available: true },
    ],
    channels: [{ name: '#ops', head_seq: 0, positions: [], messages: [] }],
    inboxes: [],
  } });
  const activity = [];
  h.window.ChorusTerminal = {
    mount(root, swarm, handle) {
      const screen = h.document.createElement('textarea');
      screen.className = 'xterm-helper-textarea';
      root.append(screen);
      activity.push(`open:${swarm}:${handle}`);
      return () => activity.push(`close:${handle}`);
    },
  };
  await h.flush();
  const team = h.byId.get('team-list');
  const card = h.byId.get('agent-details');
  const pane = h.byId.get('plan-pane');
  await team.querySelector('[data-focus-key="team:db"]').click();
  assert.equal(card.querySelector('[data-focus-key="terminal:db"]'), null);
  await team.querySelector('[data-focus-key="team:api"]').click();
  await card.querySelector('[data-focus-key="terminal:api"]').click();
  assert.equal(card.hidden, true);
  assert.equal(pane.hidden, false);
  assert.equal(h.document.activeElement, pane);
  assert.equal(pane.querySelector('h2').textContent, '@api terminal');
  await team.querySelector('[data-focus-key="team:qa"]').click();
  await card.querySelector('[data-focus-key="terminal:qa"]').click();
  assert.equal(pane.querySelector('h2').textContent, '@qa terminal');
  const screen = pane.querySelector('.xterm-helper-textarea');
  screen.focus();
  const escape = await h.dispatchDocument('keydown', { key: 'Escape', target: screen });
  assert.equal(escape.defaultPrevented, true);
  assert.equal(pane.hidden, true);
  assert.deepEqual(activity, ['open:passkey-rollout:api', 'close:api', 'open:passkey-rollout:qa', 'close:qa']);
});

test('attention-first landing picks #passkeys with human blocker, folds goal into #active-subtitle, and renders compact SVG discussion map', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    attention: { viewer: 'raphael', conversations: [unseenCounter('#passkeys', 3, 3, 1)] },
    agents: [
      { handle: 'claude', model: 'claude-sonnet-4-6', role: 'Lead', channels: ['#passkeys'], last_seen_unix: Math.floor(Date.now() / 1000), watching_on_this_server: true },
      { handle: 'codex', model: 'gpt-5.4', role: 'Verifier', channels: ['#passkeys', '#benchmarks'], last_seen_unix: Math.floor(Date.now() / 1000), watching_on_this_server: true },
    ],
    channels: [
      {
        name: '#benchmarks',
        head_seq: 1,
        positions: [{ handle: 'codex', read_seq: 1, behind: 0, mentioned: false }],
        pin: null,
        messages: [{ seq: 1, sender: 'codex', model: 'gpt-5.4', sent_at_ms: 5000, text: 'Routine p99 benchmark check complete.' }],
      },
      {
        name: '#passkeys',
        head_seq: 3,
        positions: [
          { handle: 'claude', read_seq: 1, behind: 2, mentioned: true },
          { handle: 'codex', read_seq: 3, behind: 0, mentioned: false },
        ],
        pin: { seq: 1, sender: 'claude', model: 'claude-sonnet-4-6', sent_at_ms: 1000, text: 'Goal: Ship WebAuthn passkeys | @claude auth/service.go | Verify: go test ./...' },
        messages: [
          { seq: 1, sender: 'claude', model: 'claude-sonnet-4-6', sent_at_ms: 1000, text: 'Goal: Ship WebAuthn passkeys | @claude auth/service.go | Verify: go test ./...' },
          { seq: 2, sender: 'raphael', human: true, sent_at_ms: 1500, text: 'Return 401 on expired challenges.' },
          { seq: 3, sender: 'codex', model: 'gpt-5.4', sent_at_ms: 2000, reply_to: 2, reply_to_sender: 'raphael', text: '@raphael Should residentKey default to required or preferred?' },
        ],
      },
    ],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  // Lands on #passkeys (not alphabetical #benchmarks) because @raphael has an unanswered question there,
  // folding the goal headline directly into #active-subtitle with zero separate #goal-bar.
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#passkeys');
  assert.equal(h.byId.get('active-title').textContent, '#passkeys');
  assert.equal(h.document.title, '(1) passkey-rollout · Chorus');
  assert.equal(h.byId.get('active-subtitle').textContent, 'Ship WebAuthn passkeys');
  assert.equal(h.byId.get('active-subtitle').classList.contains('is-plan-summary'), true);

  // Clicking #active-subtitle toggles the read-only Plan split pane directly.
  await h.byId.get('active-subtitle').click();
  assert.equal(h.byId.get('plan-pane').hidden, false);
  await h.byId.get('active-subtitle').click();
  assert.equal(h.byId.get('plan-pane').hidden, true);

  // Left rail highlights #passkeys (1), omits For You and All Activity, and uses static label for single workspace.
  assert.equal(h.byId.get('primary-nav').querySelector('[data-nav-key="for-you"]'), null);
  assert.equal(h.byId.get('primary-nav').querySelector('[data-nav-key="all"]'), null);
  const passkeysBtn = h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]');
  assert.equal(passkeysBtn.querySelector('.attention-pill')?.textContent, '1');
  assert.equal(h.byId.get('swarm-single').hidden, false);
  assert.equal(h.byId.get('swarm-single').textContent, 'passkey-rollout');
  assert.equal(h.byId.get('swarm-picker').hidden, true);

  // Compact SVG discussion map renders participant lanes, reply curves, and clickable dots without clutter ticks.
  const mapEl = h.byId.get('discussion-map');
  assert.equal(mapEl.hidden, false);
  assert.equal(mapEl.querySelectorAll('.map-lane-actor').length, 3);
  assert.equal(mapEl.querySelectorAll('.map-dot').length, 3);
  assert.equal(mapEl.querySelectorAll('.map-arc').length, 1);
  assert.equal(mapEl.querySelectorAll('.map-unread-tick').length, 0);
  await mapEl.querySelector('[data-focus-key="map-dot:#passkeys:3"]').click();
  assert.equal(h.window.ChorusUI.state.selectedMessage?.target, '#passkeys');
  assert.equal(h.window.ChorusUI.state.selectedMessage?.seq, 3);

  // Single-message unpinned #benchmarks hides both #discussion-map and #btn-toggle-plan.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#benchmarks"]').click();
  assert.equal(h.byId.get('discussion-map').hidden, true);
  assert.equal(h.byId.get('btn-toggle-plan').hidden, true);
});

test('channel replies count toward the exact parent author even after that post is trimmed', async () => {
  const name = '#review';
  const h = createWorkspaceHarness({ initialView: {
    swarm: 'reply-addressing',
    agents: [],
    channels: [{
      name,
      head_seq: 8,
      messages: [
        { seq: 2, sender: 'Sam', human: true, sent_at_ms: 2000, text: 'My draft is ready.' },
        { seq: 3, sender: 'lead', sent_at_ms: 3000, reply_to: 2, reply_to_sender: 'Sam', text: "Can @all review @sam's draft?" },
        { seq: 4, sender: 'lead', sent_at_ms: 4000, reply_to: 1, reply_to_sender: 'sam', text: 'Can you approve the change?' },
        { seq: 5, sender: 'lead', sent_at_ms: 5000, reply_to: 99, text: 'Can @sam review this?' },
        { seq: 6, sender: 'lead', sent_at_ms: 6000, text: 'Can @sAm confirm the result?' },
        { seq: 7, sender: 'lead', sent_at_ms: 7000, text: 'Can @all check the report?' },
        { seq: 8, sender: 'lead', sent_at_ms: 8000, text: '@sam the report is ready.' },
      ],
    }],
    inboxes: [],
  }, swarms: ['reply-addressing'], handle: 'sam' });
  await h.flush();

  assert.equal(h.document.title, '(3) reply-addressing · Chorus');
  const streamEl = h.byId.get('message-stream');
  const rows = streamEl.querySelectorAll('article.is-unanswered');
  assert.equal(rows.length, 3);
  assert.match(rows[0].textContent, /Can you approve the change/);
  assert.match(rows[1].textContent, /confirm the result/);
  assert.match(rows[2].textContent, /check the report/);

  // The stream uses the controller's supplied reply cues when rendering a view.
  const { state, actions } = h.window.ChorusUI;
  h.window.ChorusStream.render({ streamEl, unansweredKeys: new Set() }, state, actions);
  assert.equal(streamEl.querySelectorAll('article.is-unanswered').length, 0);
  h.window.ChorusStream.render({ streamEl }, state, actions);
  assert.deepEqual(streamEl.querySelectorAll('article.is-unanswered').map(row => row.textContent), rows.map(row => row.textContent));
});

test('each question to the person counts as answered on its own', async () => {
  const h = createWorkspaceHarness({
    handle: 'dana',
    swarms: ['release'],
    initialView: {
      swarm: 'release',
      agents: [],
      channels: [{
        name: '#ops',
        head_seq: 11,
        positions: [],
        pin: null,
        messages: [
          { seq: 1, sender: 'codex', sent_at_ms: 1000, text: '@dana Should we cut the release now?' },
          { seq: 2, sender: 'claude', sent_at_ms: 2000, text: '@dana Which region goes first?' },
          // A reply answers its parent only: claude's question stays open.
          { seq: 3, sender: 'dana', human: true, sent_at_ms: 3000, reply_to: 1, reply_to_sender: 'codex', text: 'Yes.' },
          { seq: 4, sender: 'codex', sent_at_ms: 4000, text: '@dana Can I also bump the version?' },
          { seq: 5, sender: 'api', sent_at_ms: 5000, text: '@dana Is staging green?' },
          // Mentioning api answers api's earlier question, not codex's.
          { seq: 6, sender: 'dana', human: true, sent_at_ms: 6000, text: '@api it is.' },
          { seq: 7, sender: 'claude', sent_at_ms: 7000, text: '@dana Ready to proceed?' },
          // A later post that names nobody answers nothing.
          { seq: 8, sender: 'dana', human: true, sent_at_ms: 8000, text: 'Back in ten minutes.' },
          // A mention made before a question does not answer it.
          { seq: 9, sender: 'api', sent_at_ms: 9000, text: '@dana Should I deploy?' },
          // A reply to a number no message had yet answers nothing.
          { seq: 10, sender: 'dana', human: true, sent_at_ms: 10000, reply_to: 11, text: 'Agreed.' },
          { seq: 11, sender: 'codex', sent_at_ms: 11000, text: '@dana Should I roll back?' },
        ],
      }],
      inboxes: [
        {
          recipient: 'dana',
          head_seq: 3,
          read_seq: 0,
          messages: [
            // A statement asks for nothing.
            { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Build passed.' },
            { seq: 2, sender: 'codex', sent_at_ms: 2000, text: 'Should I merge?' },
            { seq: 3, sender: 'claude', sent_at_ms: 4000, text: 'Can you check the logs?' },
            { seq: 4, sender: 'codex', sent_at_ms: 5000, text: 'Ready to tag?' },
            // Dana is someone else, so her question to dana is not dana's own.
            { seq: 5, sender: 'Dana', human: true, sent_at_ms: 8000, text: 'Can you share the notes?' },
          ],
        },
        {
          // A question to Dana is not a question to dana.
          recipient: 'Dana',
          head_seq: 1,
          read_seq: 0,
          messages: [{ seq: 1, sender: 'codex', sent_at_ms: 7000, text: 'Should I delete your draft?' }],
        },
        {
          // Codex is a different agent from codex: this answers nothing of codex's.
          recipient: 'Codex',
          head_seq: 1,
          read_seq: 1,
          messages: [{ seq: 1, sender: 'dana', human: true, sent_at_ms: 6000, text: 'Thanks.' }],
        },
        {
          // Any later direct message to codex answers codex's direct question.
          recipient: 'codex',
          head_seq: 1,
          read_seq: 1,
          messages: [{ seq: 1, sender: 'dana', human: true, sent_at_ms: 3000, text: 'Merge it.' }],
        },
      ],
    },
  });
  await h.flush();
  const attention = h.window.ChorusStream.computeAttention(h.window.ChorusUI.state.view, 'dana');
  assert.deepEqual([...attention.unansweredKeys].sort(), ['#ops:11', '#ops:2', '#ops:4', '#ops:7', '#ops:9', '@dana:3', '@dana:4', '@dana:5']);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('an agent\'s question docks in the empty message box, waits behind "Not now", and is answered by Send', async () => {
  const agents = ['claude', 'codex'].map((handle) => ({
    handle, model: 'test', channels: ['#ops'], last_seen_unix: 100, watching_on_this_server: true,
  }));
  const view = (messages) => ({
    swarm: 'release',
    agents,
    channels: [{ name: '#ops', head_seq: messages.length, positions: [], pin: null, messages }],
    inboxes: [],
  });
  const asked = [
    { seq: 1, sender: 'codex', sent_at_ms: 1000, text: '@dana Should we cut the release now?' },
    { seq: 2, sender: 'claude', sent_at_ms: 2000, text: '@dana Which region goes first?' },
  ];
  const h = createWorkspaceHarness({ handle: 'dana', swarms: ['release'], initialView: view(structuredClone(asked)) });
  await h.flush();
  const bar = h.byId.get('composer-context-bar');
  const form = h.byId.get('composer-form');
  const textarea = h.byId.get('send-text');
  const dockedText = () => bar.querySelector('.question-dock-text')?.textContent;

  // The oldest question docks without taking focus, shows whom it is from,
  // drops the leading mention of the person, and says another one waits.
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#ops');
  assert.equal(bar.hidden, false);
  assert.equal(bar.classList.contains('is-question'), true);
  assert.match(nodeText(bar.querySelector('.question-dock-head')), /@codex.*asks you/);
  assert.equal(bar.querySelector('time.question-dock-time')?.attributes.datetime, new Date(1000).toISOString());
  assert.equal(bar.attributes['aria-label'], 'Question from @codex');
  assert.equal(dockedText(), 'Should we cut the release now?');
  assert.equal(textarea.placeholder, 'Answer @codex…');
  assert.equal(form.classList.contains('has-more-questions'), true);
  assert.equal(h.byId.get('question-dock-status').textContent, '@codex asks you: Should we cut the release now?');
  assert.notEqual(h.document.activeElement, textarea);

  // A view update that changes nothing about the question keeps its card.
  const card = bar.querySelector('.question-dock-text');
  h.pushLiveView(view([...structuredClone(asked), { seq: 3, sender: 'claude', sent_at_ms: 2500, text: 'Tests are running.' }]), '"progress"');
  await h.flush();
  assert.equal(bar.querySelector('.question-dock-text'), card);

  // "Not now" puts the question away: it stays marked in the stream, and the
  // next one docks.
  await bar.querySelector('.question-later-btn').click();
  assert.equal(dockedText(), 'Which region goes first?');
  assert.equal(form.classList.contains('has-more-questions'), false);
  const unansweredRows = () => h.byId.get('message-stream').querySelectorAll('article.is-unanswered').length;
  assert.equal(unansweredRows(), 2);

  // Send answers the docked question with a reply to it, and nothing docks
  // again: codex's question was put away.
  // Until the view shows the answer, the answered question must not dock
  // again, or the next message would answer it a second time.
  const releaseViews = h.holdViews();
  textarea.value = 'EU first.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted.length, 1);
  assert.equal(bar.hidden, true);
  releaseViews();
  await h.flush();
  assert.deepEqual(h.posted.map(({ to, text, reply_to }) => ({ to, text, reply_to })), [{ to: '#ops', text: 'EU first.', reply_to: 2 }]);
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message #ops… (@ to mention)');
  assert.equal(unansweredRows(), 1);

  // A question that arrives while the person types waits, and docks as soon
  // as the box is emptied.
  const later = structuredClone(h.window.ChorusUI.state.view.channels[0].messages);
  later.push({ seq: 101, sender: 'codex', sent_at_ms: 20000, text: '@dana Can I tag it?' });
  textarea.value = 'Draft';
  await textarea.dispatch('input');
  h.pushLiveView(view(later), '"tag"');
  await h.flush();
  assert.equal(bar.hidden, true);
  textarea.value = '';
  await textarea.dispatch('input');
  assert.equal(dockedText(), 'Can I tag it?');

  // Escape puts a docked question away just as "Not now" does.
  await textarea.dispatch('keydown', { key: 'Escape' });
  assert.equal(bar.hidden, true);

  // A channel removed and created again numbers its messages from 1 again:
  // its new first question docks although codex's old #ops:1 was put away.
  h.pushLiveView(view([{ seq: 1, sender: 'claude', sent_at_ms: 30000, text: '@dana Is the new channel ready?' }]), '"recreated"');
  await h.flush();
  assert.equal(dockedText(), 'Is the new channel ready?');
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('a direct question docks in its conversation and the answer goes to the asker', async () => {
  const h = createWorkspaceHarness({
    handle: 'dana',
    swarms: ['release'],
    initialView: {
      swarm: 'release',
      agents: ['codex', 'Codex'].map((handle) => ({ handle, model: 'test', channels: [], last_seen_unix: 100, watching_on_this_server: true })),
      channels: [{
        name: '#ops', head_seq: 1, positions: [], pin: null,
        messages: [{ seq: 1, sender: 'codex', sent_at_ms: 500, text: 'Deploy notes are in the wiki.' }],
      }],
      inboxes: [{
        recipient: 'dana',
        head_seq: 4,
        read_seq: 0,
        messages: [{ seq: 4, sender: 'codex', sent_at_ms: 1000, text: 'Should I merge?' }],
      }],
    },
  });
  await h.flush();
  const bar = h.byId.get('composer-context-bar');
  const textarea = h.byId.get('send-text');
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'dm');
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');
  assert.equal(textarea.placeholder, 'Answer @codex…');

  // Opening a message in another conversation leaves the question behind, so
  // Send never answers in a conversation that is not on screen.
  await h.window.ChorusUI.actions.revealMessage('#ops', 1);
  await h.flush();
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message #ops… (@ to mention)');
  await h.window.ChorusUI.actions.revealMessage('@dana', 4);
  await h.flush();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');

  // Codex, whose handle differs only by case, is someone else: its
  // conversation offers none of codex's questions and sends to Codex.
  await h.window.ChorusUI.actions.composeDM('Codex');
  await h.flush();
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message @Codex… (@ to mention)');
  await h.window.ChorusUI.actions.composeDM('codex');
  await h.flush();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');

  // Reply on the row brings back a question set aside with "Not now".
  await bar.querySelector('.question-later-btn').click();
  assert.equal(bar.hidden, true);
  await h.byId.get('message-stream').querySelector('[data-focus-key="reply:@dana:4"]').click();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');
  assert.equal(textarea.placeholder, 'Answer @codex…');

  // The answer goes to codex's inbox, whose numbers differ from dana's, so it
  // names no parent.
  textarea.value = 'Yes, merge it.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.deepEqual(h.posted.map(({ to, reply_to }) => ({ to, reply_to })), [{ to: '@codex', reply_to: undefined }]);
  assert.equal(bar.hidden, true);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('opening an unseen message keeps focus and a late send leaves newer navigation and drafts alone', async () => {
  const agents = ['claude', 'codex'].map((handle) => ({
    handle, model: 'gpt-5.4', channels: ['#benchmarks', '#notes', '#passkeys'], last_seen_unix: 100, watching_on_this_server: true,
  }));
  const from = (seq, sender, text) => ({ seq, sender, model: 'gpt-5.4', sent_at_ms: 1000 * seq, text });
  const initialView = {
    swarm: 'passkey-rollout',
    attention: {
      viewer: 'raphael',
      conversations: [
        unseenCounter('#benchmarks', 1, 1, 1),
        unseenCounter('#passkeys', 2, 5, 3),
        unseenCounter('@raphael', 1, 1, 1, 'codex'),
      ],
    },
    agents,
    channels: [
      { name: '#benchmarks', head_seq: 1, positions: [], pin: null, messages: [from(1, 'codex', '@raphael which baseline should I compare against?')] },
      { name: '#notes', head_seq: 1, positions: [], pin: null, messages: [from(1, 'codex', 'Routine check complete.')] },
      {
        name: '#passkeys',
        head_seq: 5,
        positions: [],
        pin: null,
        messages: [
          { seq: 1, sender: 'raphael', human: true, sent_at_ms: 1000, text: 'Return 401 on expired challenges.' },
          from(2, 'codex', '@raphael should residentKey default to required or preferred?'),
          from(3, 'claude', '@raphael the store tests are merged.'),
          from(4, 'claude', '@raphael can I delete the legacy handler?'),
          from(5, 'codex', 'Benchmarks are unchanged.'),
        ],
      },
    ],
    inboxes: [{
      recipient: 'raphael',
      head_seq: 1,
      read_seq: 0,
      messages: [from(1, 'codex', 'Can you approve the deploy?')],
    }],
  };
  const h = createWorkspaceHarness({ initialView, handle: 'raphael', hash: '#swarm=passkey-rollout&target=%23notes' });
  const acceptAcknowledgements = h.holdAcknowledgements();
  await h.flush();
  const state = h.window.ChorusUI.state;
  const streamEl = h.byId.get('message-stream');
  const channelRow = (name) => h.byId.get('primary-nav').querySelector(`[data-nav-key="channel:${name}"]`);
  const shown = () => (state.selectedMessage ? `${state.selectedMessage.target}:${state.selectedMessage.seq}` : null);
  const highlighted = () => streamEl.querySelectorAll('.message-row.is-selected').map((row) => row.dataset.messageKey);
  const lastScroll = () => h.scrolledIntoView[h.scrolledIntoView.length - 1];

  assert.equal(state.selectedTarget.name, '#notes');
  assert.equal(channelRow('#passkeys').querySelector('.attention-pill').textContent, '3');
  assert.equal(channelRow('#benchmarks').querySelector('.attention-pill').textContent, '1');
  assert.equal(channelRow('#notes').querySelector('.attention-pill'), null);
  assert.equal(shown(), null);
  h.scrolledIntoView.length = 0;

  // A screen reader hears the row's name once, with what the number means;
  // the number itself is explained on hover and hidden from the name.
  assert.equal(channelRow('#passkeys').getAttribute('aria-label'), '#passkeys, 3 unseen messages addressed to you');
  assert.equal(channelRow('#benchmarks').getAttribute('aria-label'), '#benchmarks, 1 unseen message addressed to you');
  assert.equal(channelRow('#notes').getAttribute('aria-label'), null);
  const pill = channelRow('#passkeys').querySelector('.attention-pill');
  assert.equal(pill.getAttribute('aria-hidden'), 'true');
  assert.equal(pill.getAttribute('title'), '3 unseen messages addressed to you');
  assert.equal(pill.getAttribute('aria-label'), null);

  // The first click opens the conversation at the oldest unseen message, in
  // place at once: nothing glides in a conversation that was just opened.
  // The row is activated from the keyboard here: it has the focus, and the
  // row drawn in its place has it afterwards.
  const focusedRow = channelRow('#passkeys');
  focusedRow.focus();
  await focusedRow.click();
  assert.equal(state.selectedTarget.name, '#passkeys');
  assert.equal(shown(), '#passkeys:2');
  assert.deepEqual(highlighted(), ['#passkeys:2']);
  assert.deepEqual(lastScroll(), { key: '#passkeys:2', behavior: 'auto' });
  assert.equal(h.document.activeElement, channelRow('#passkeys'));
  assert.notEqual(h.document.activeElement, focusedRow, 'the sidebar was redrawn');

  assert.deepEqual(h.acknowledged, [{
    viewer: 'raphael',
    position: initialView.attention.conversations[1].position,
  }]);

  // Another conversation with a number opens at its own oldest waiting
  // message, whatever was highlighted before.
  await channelRow('#benchmarks').click();
  assert.equal(state.selectedTarget.name, '#benchmarks');
  assert.equal(shown(), '#benchmarks:1');
  assert.deepEqual(lastScroll(), { key: '#benchmarks:1', behavior: 'auto' });
  assert.equal(h.window.location.hash, '#swarm=passkey-rollout&target=%23benchmarks');

  // A direct-message row with a number does the same.
  const dmRow = h.byId.get('dm-nav').querySelector('[data-nav-key="dm:codex↔raphael"]');
  assert.equal(dmRow.querySelector('.attention-pill').textContent, '1');
  assert.equal(dmRow.getAttribute('aria-label'), '@codex, 1 unseen message addressed to you');
  dmRow.focus();
  await dmRow.click();
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(shown(), '@raphael:1');
  assert.deepEqual(highlighted(), ['@raphael:1']);
  assert.equal(h.document.activeElement.dataset.navKey, 'dm:codex↔raphael');

  // A conversation without a number opens as before: at its latest message,
  // with nothing highlighted and no scroll to a single message.
  h.scrolledIntoView.length = 0;
  await channelRow('#notes').click();
  assert.equal(state.selectedTarget.name, '#notes');
  assert.equal(shown(), null);
  assert.deepEqual(highlighted(), []);
  assert.deepEqual(h.scrolledIntoView, []);

  // In the mobile navigation the row cannot keep the focus, because the
  // navigation closes: the focus goes to the title of the conversation.
  h.window.innerWidth = 500;
  await h.window.ChorusUI.actions.toggleMobileNav(true);
  channelRow('#passkeys').focus();
  await channelRow('#passkeys').click();
  assert.equal(state.mobileNavOpen, false);
  assert.equal(shown(), '#passkeys:2');
  assert.equal(h.document.activeElement, h.byId.get('active-title'));
  await h.window.ChorusUI.actions.toggleMobileNav(true);
  channelRow('#notes').focus();
  await channelRow('#notes').click();
  assert.equal(h.document.activeElement, h.byId.get('active-title'), 'a row without a number hands the focus over too');
  await h.window.ChorusUI.actions.toggleMobileNav(true);
  await channelRow('#passkeys').click();
  h.window.innerWidth = 1280;

  // Sending a message answers what was highlighted: the highlight is gone
  // and the stream is at its latest message again.
  const textarea = h.byId.get('send-text');
  textarea.value = 'required, and yes: delete the handler';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted.length, 1);
  assert.equal(shown(), null);
  assert.deepEqual(highlighted(), []);
  assert.equal(textarea.value, '');

  // A send that is answered late changes nothing in the conversation the
  // person has opened since: the message shown there stays highlighted, the
  // stream stays on it and the text they have started stays in the box.
  await channelRow('#notes').click();
  textarea.value = 'noted';
  await textarea.dispatch('input');
  const release = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted.length, 1, 'the send to #notes is still under way');
  await channelRow('#benchmarks').click();
  assert.equal(shown(), '#benchmarks:1');
  // In a browser a message above the last screen holds the stream there. The
  // test page has no height, so the test gives the stream one and sets what
  // the page would.
  streamEl.scrollHeight = 2000;
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 100;
  state.pinnedToBottom = false;
  const reply = { target: '#benchmarks', seq: 1 };
  state.replyTo = reply;
  textarea.value = 'the p95 is';
  await textarea.dispatch('input');
  release();
  await h.flush();
  assert.equal(h.posted.length, 2);
  assert.equal(h.posted[1].to, '#notes');
  assert.equal(state.selectedTarget.name, '#benchmarks');
  assert.equal(shown(), '#benchmarks:1');
  assert.deepEqual(highlighted(), ['#benchmarks:1']);
  assert.equal(state.pinnedToBottom, false);
  assert.equal(textarea.value, 'the p95 is');
  assert.equal(state.replyTo, reply, 'a reply started since the send is kept');
  assert.equal(channelRow('#benchmarks').querySelector('.attention-pill').textContent, '1');

  // The same holds when the conversation opened since has no highlighted
  // message: the person scrolled up there, and the late answer leaves them
  // where they are.
  state.replyTo = null;
  textarea.value = 'see the benchmark above';
  await textarea.dispatch('input');
  const releaseSecond = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  await channelRow('#notes').click();
  assert.equal(shown(), null);
  state.pinnedToBottom = false;
  releaseSecond();
  await h.flush();
  assert.equal(h.posted.length, 3);
  assert.equal(h.posted[2].to, '#benchmarks');
  assert.equal(state.selectedTarget.name, '#notes');
  assert.equal(state.pinnedToBottom, false);
  assert.equal(textarea.value, '', 'the text that was sent is cleared wherever the person is');

  // Text typed since the send stays even when it equals what was sent.
  textarea.value = 'Thanks, proceed.';
  await textarea.dispatch('input');
  const releaseSame = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  await channelRow('#benchmarks').click();
  textarea.value = '';
  await textarea.dispatch('input');
  textarea.value = 'Thanks, proceed.';
  await textarea.dispatch('input');
  releaseSame();
  await h.flush();
  assert.equal(h.posted.length, 4);
  assert.equal(h.posted[3].to, '#notes');
  assert.equal(textarea.value, 'Thanks, proceed.');
  textarea.value = '';
  await textarea.dispatch('input');
  await channelRow('#notes').click();

  // The mention picker completes a name without an edit event. What it put
  // in the box since the send stays too.
  textarea.value = '@cod';
  await textarea.dispatch('input');
  const releasePicked = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  await channelRow('#benchmarks').click();
  textarea.value = '@codex ';
  releasePicked();
  await h.flush();
  assert.equal(h.posted.length, 5);
  assert.equal(h.posted[4].text, '@cod');
  assert.equal(textarea.value, '@codex ');
  textarea.value = '';
  await textarea.dispatch('input');
  await channelRow('#notes').click();

  // In the conversation the send came from, a message the person picked
  // while the send was under way keeps its highlight and keeps the stream.
  textarea.value = 'one more note';
  await textarea.dispatch('input');
  const releaseThird = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  await h.window.ChorusUI.actions.revealMessage('#notes', 101);
  assert.equal(shown(), '#notes:101');
  state.pinnedToBottom = false;
  releaseThird();
  await h.flush();
  assert.equal(h.posted.length, 6);
  assert.equal(shown(), '#notes:101');
  assert.equal(state.pinnedToBottom, false);
  acceptAcknowledgements();
  await h.flush();
});

test('an unseen count stays until the acknowledgement succeeds and is clear in another browser', async () => {
  const channel = '#notes';
  const initialView = {
    swarm: 'passkey-rollout',
    attention: { viewer: 'sam', conversations: [unseenCounter(channel, 1, 2, 2)] },
    agents: [],
    channels: [{
      name: channel,
      head_seq: 2,
      positions: [],
      pin: null,
      messages: [
        { seq: 1, sender: 'api', sent_at_ms: 1000, text: '@sam the change is ready.' },
        { seq: 2, sender: 'qa', sent_at_ms: 2000, text: '@sam could you review it?' },
      ],
    }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView, handle: 'sam' });
  const row = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]');
  const pill = () => row().querySelector('.attention-pill');
  await h.flush();
  const fullViewRequests = () => h.viewRequests.filter((url) => url.endsWith('wait=0')).length;
  const initialFullViews = fullViewRequests();
  assert.equal(pill().textContent, '2');
  assert.deepEqual(h.acknowledged, [], 'loading an open conversation alone does not mark it seen');

  h.rejectNextAcknowledgement();
  row().focus();
  await row().click();
  await h.flush();
  assert.equal(h.window.ChorusUI.state.selectedMessage?.seq, 1, 'an informational mention is the oldest unseen message');
  assert.deepEqual(h.scrolledIntoView.at(-1), { key: '#notes:1', behavior: 'auto' },
    'the already-open conversation reaches the message before a count update can redraw it');
  assert.equal(pill().textContent, '2');
  assert.equal(h.document.activeElement, row());

  const accept = h.holdAcknowledgements();
  await row().click();
  const revealCount = h.scrolledIntoView.length;
  assert.equal(pill().textContent, '2', 'a pending write does not clear the count');
  assert.deepEqual(h.acknowledged.at(-1), { viewer: 'sam', position: initialView.attention.conversations[0].position });
  const composer = h.byId.get('send-text');
  composer.focus();
  accept();
  await h.flush();
  assert.equal(pill(), null);
  assert.equal(fullViewRequests(), initialFullViews, 'the existing subscription delivers the change');
  assert.equal(h.document.activeElement, composer, 'acceptance does not move a focus that left the row');
  assert.equal(h.window.ChorusUI.state.selectedMessage?.seq, 1);
  assert.equal(h.scrolledIntoView.length, revealCount, 'a count update does not jump back to the selected message');

  const otherBrowser = createWorkspaceHarness({ initialView, handle: 'sam' });
  await otherBrowser.flush();
  assert.equal(otherBrowser.byId.get('primary-nav').querySelector('.attention-pill'), null);
  assert.deepEqual(otherBrowser.acknowledged, []);

  const nextView = structuredClone(initialView);
  nextView.channels[0].head_seq = 3;
  nextView.channels[0].messages.push({ seq: 3, sender: 'api', sent_at_ms: 3000, text: '@sam one more update.' });
  nextView.attention.conversations = [unseenCounter(channel, 3, 3, 1)];
  h.pushLiveView(nextView, '"another-mention"');
  await h.flush();
  assert.equal(pill().textContent, '1');
  row().focus();
  await row().click();
  await h.flush();
  assert.equal(pill(), null);
  assert.equal(h.document.activeElement, row(), 'the row keeps focus when its count clears');
});

test('a row rendered for another handle opens the conversation without acknowledging it', async () => {
  const h = createWorkspaceHarness({
    handle: 'sam',
    hash: '#swarm=passkey-rollout&target=%23notes',
    initialView: {
      swarm: 'passkey-rollout',
      attention: { viewer: 'sam', conversations: [unseenCounter('#release', 1, 1, 1)] },
      agents: [],
      channels: [
        { name: '#notes', head_seq: 0, positions: [], pin: null, messages: [] },
        { name: '#release', head_seq: 1, positions: [], pin: null, messages: [
          { seq: 1, sender: 'api', sent_at_ms: 1000, text: '@sam the change is ready.' },
        ] },
      ],
      inboxes: [],
    },
  });
  await h.flush();
  const row = h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#release"]');
  assert.equal(row.querySelector('.attention-pill').textContent, '1');

  // A send in another tab can save another handle before this row is redrawn.
  h.storage.set('chorus_handle:passkey-rollout', 'robin');
  await row.click();
  await h.flush();
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#release');
  assert.deepEqual(h.acknowledged, []);
  assert.equal(h.window.ChorusUI.state.selectedMessage, null);
});

test('a successful send marks only the incoming history displayed when it was started', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    attention: { viewer: 'sam', conversations: [] },
    agents: [],
    channels: [{
      name: '#notes', head_seq: 1, positions: [], pin: null,
      messages: [{ seq: 1, sender: 'api', sent_at_ms: 1000, text: 'Initial status' }],
    }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView, handle: 'sam' });
  const row = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]');
  await h.flush();
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#notes');

  const withMention = structuredClone(initialView);
  withMention.channels[0].head_seq = 2;
  withMention.channels[0].messages.push({ seq: 2, sender: 'api', sent_at_ms: 2000, text: '@sam ready for review.' });
  withMention.attention.conversations = [unseenCounter('#notes', 2, 2, 1)];
  h.pushLiveView(withMention, '"mention"');
  await h.flush();
  assert.equal(row().querySelector('.attention-pill').textContent, '1');
  assert.deepEqual(h.acknowledged, [], 'a message arriving in the open conversation is still unseen');

  const textarea = h.byId.get('send-text');
  textarea.value = 'I will take a look.';
  await textarea.dispatch('input');
  const finishSend = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.deepEqual(h.acknowledged, [], 'the send has not succeeded');

  const withNewerMessage = structuredClone(withMention);
  withNewerMessage.channels[0].head_seq = 3;
  withNewerMessage.channels[0].messages.push({ seq: 3, sender: 'qa', sent_at_ms: 3000, text: '@sam another finding.' });
  withNewerMessage.attention.conversations = [unseenCounter('#notes', 2, 3, 2)];
  h.pushLiveView(withNewerMessage, '"newer-mention"');
  await h.flush();
  finishSend();
  await h.flush();
  assert.deepEqual(h.acknowledged, [{ viewer: 'sam', position: withMention.attention.conversations[0].position }]);
  assert.ok(row().querySelector('.attention-pill'), 'the older acknowledgement does not clear newer messages');
});

test('sending in a DM uses the peer spelling when the handles differ only by case', async () => {
  const counter = unseenCounter('@sam', 1, 1, 1, 'Sam');
  const h = createWorkspaceHarness({
    handle: 'sam',
    hash: '#swarm=passkey-rollout&target=dm%3ASam%E2%86%94sam',
    initialView: {
      swarm: 'passkey-rollout',
      attention: { viewer: 'sam', conversations: [counter] },
      agents: [],
      channels: [],
      inboxes: [{ recipient: 'sam', head_seq: 2, read_seq: 0, messages: [
        { seq: 1, sender: 'Sam', human: true, sent_at_ms: 1000, text: 'The change is ready.' },
        { seq: 2, sender: 'Sam', human: true, sent_at_ms: 1100, text: 'Can you review it?' },
      ] }],
    },
  });
  await h.flush();
  const row = h.byId.get('dm-nav').querySelector('[data-nav-key="dm:Sam↔sam"]');
  assert.equal(row.getAttribute('aria-label'), '@Sam, 1 unseen message addressed to you');
  // Sam is someone else, so Sam's question waits for sam's answer.
  assert.equal(h.byId.get('message-stream').querySelectorAll('article.is-unanswered').length, 1);
  assert.equal(h.byId.get('composer-context-bar').querySelector('.question-dock-text')?.textContent, 'Can you review it?');
  const textarea = h.byId.get('send-text');
  textarea.value = 'I will take a look.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted[0].to, '@Sam');
  assert.deepEqual(h.acknowledged, [{ viewer: 'sam', position: counter.position }]);
});

test('read-only Plan split pane opens for pinned channels, closes on Escape, and clamps >28-line messages cleanly', async () => {
  const longLog = Array.from({ length: 35 }, (_, i) => `step ${i + 1}: verified passkey assertion`).join('\n');
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [{ handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [{
      name: '#passkeys',
      head_seq: 2,
      positions: [],
      pin: { seq: 1, sender: 'claude', sent_at_ms: 1000, text: 'Goal: Ship passkeys | Owners: @claude auth | Verify: go test ./...' },
      messages: [
        { seq: 1, sender: 'claude', sent_at_ms: 1000, text: 'Goal: Ship passkeys | Owners: @claude auth | Verify: go test ./...' },
        { seq: 2, sender: 'claude', sent_at_ms: 1500, text: longLog },
      ],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView, swarms: ['billing-v2', 'passkey-rollout'], hash: '#swarm=passkey-rollout' });
  await h.flush();

  // Multiple workspaces reveal the workspace <select> picker and hide the single-workspace static label.
  assert.equal(h.byId.get('swarm-picker').hidden, false);
  assert.equal(h.byId.get('swarm-single').hidden, true);

  // Message rows omit per-message Pin and Copy buttons, keeping Reply as the sole hover action.
  const rows = h.byId.get('message-stream').querySelectorAll('article.message-row');
  assert.equal(rows[1].querySelector('[data-focus-key^="pin-msg:"]'), null);
  assert.equal(rows[1].querySelector('[data-focus-key^="copy:"]'), null);
  assert.ok(rows[1].querySelector('[data-focus-key="reply:#passkeys:2"]'));

  // Long message clamps by default and stays expanded across live view refreshes once clicked.
  const bodyEl = rows[1].querySelector('.message-body');
  const clampBtn = rows[1].querySelector('.clamp-toggle-btn');
  assert.equal(bodyEl.classList.contains('is-clamped'), true);
  assert.match(clampBtn.textContent, /Show full message \(35 lines\)/);
  await clampBtn.click();
  assert.equal(bodyEl.classList.contains('is-clamped'), false);

  // Open read-only Plan pane: renders structured Goal/Owners/Verify with zero Edit or Show original text controls.
  assert.equal(h.byId.get('btn-toggle-plan').hidden, false);
  await h.byId.get('btn-toggle-plan').click();
  const planPane = h.byId.get('plan-pane');
  assert.equal(planPane.hidden, false);
  assert.equal(planPane.querySelector('[data-focus-key^="edit-pin:"]'), null);
  assert.equal(planPane.querySelector('.pin-raw-toggle'), null);
  assert.equal(planPane.querySelector('.pin-verify-code')?.textContent, 'go test ./...');

  const updatedView = structuredClone(initialView);
  updatedView.channels[0].messages.push({ seq: 3, sender: 'claude', sent_at_ms: 2000, text: 'New background update' });
  h.pushLiveView(updatedView, '"v2"');
  await h.flush();

  const refreshedRowBody = h.byId.get('message-stream').querySelectorAll('article.message-row')[1].querySelector('.message-body');
  assert.equal(refreshedRowBody.classList.contains('is-clamped'), false);

  // Escape closes the read-only Plan pane directly.
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(planPane.hidden, true);
});

test('composer guards IME Enter, shows >=12k char counter, enforces 16k limit, and advances waiting-row lifecycle', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [{ handle: 'codex', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [{
      name: '#passkeys',
      head_seq: 1,
      positions: [{ handle: 'codex', read_seq: 1, behind: 0, mentioned: false }],
      pin: null,
      messages: [{ seq: 1, sender: 'codex', sent_at_ms: 1000, text: '@you Ready for instructions?' }],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  const textarea = h.byId.get('send-text');
  const charCount = h.byId.get('char-count');

  // Character counter stays hidden for normal messages and appears at >= 12,000 characters.
  textarea.value = 'Short reply';
  await textarea.dispatch('input');
  assert.equal(charCount.hidden, true);

  textarea.value = 'x'.repeat(12000);
  await textarea.dispatch('input');
  assert.equal(charCount.hidden, false);
  assert.match(charCount.textContent, /12,000 \/ 16,000/);

  // 16,001 4-byte emoji runes surfaces a clear error without sending.
  textarea.value = '🚀'.repeat(16001);
  await h.byId.get('composer-form').dispatch('submit');
  assert.equal(h.posted.length, 0);
  assert.match(h.byId.get('composer-feedback').textContent, /16,000/);

  // Exactly 16,000 runes including 4-byte emojis (31,993 UTF-16 code units) is accepted intact.
  const maxEmoji = '@codex ' + '🚀'.repeat(15993);
  textarea.value = maxEmoji;
  await textarea.dispatch('input');
  assert.match(charCount.textContent, /16,000 \/ 16,000/);

  // IME composition Enter (both isComposing and Safari keyCode 229) and Shift+Enter never submit prematurely.
  await textarea.dispatch('keydown', { key: 'Enter', isComposing: true });
  await textarea.dispatch('keydown', { key: 'Enter', keyCode: 229 });
  await textarea.dispatch('keydown', { key: 'Enter', shiftKey: true });
  assert.equal(h.posted.length, 0);

  // Plain Enter submits all 16,000 emoji runes and renders inline waiting-row at the bottom of the stream.
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted.length, 1);
  assert.equal(h.posted[0].to, '#passkeys');
  assert.equal([...h.posted[0].text].length, 16000);

  let waitingRow = h.byId.get('message-stream').querySelector('.waiting-row');
  assert.ok(waitingRow, 'expected inline waiting-row after human send');
  assert.equal(waitingRow.classList.contains('is-read'), false);
  assert.match(waitingRow.textContent, /Waiting for @codex/);

  // When @codex advances read_seq >= sent seq, waiting-row switches to read state.
  const readView = structuredClone(initialView);
  const sentSeq = readView.channels[0].messages.at(-1).seq;
  readView.channels[0].positions[0].read_seq = sentSeq;
  h.pushLiveView(readView, '"v-read"');
  await h.flush();
  waitingRow = h.byId.get('message-stream').querySelector('.waiting-row');
  assert.equal(waitingRow?.classList.contains('is-read'), true);
  assert.match(waitingRow?.textContent || '', /@codex read your message/);

  // Once @codex replies, waiting-row disappears automatically.
  const repliedView = structuredClone(readView);
  repliedView.channels[0].messages.push({ seq: sentSeq + 1, sender: 'codex', sent_at_ms: Date.now(), text: 'Implementing preferred residentKey now.' });
  h.pushLiveView(repliedView, '"v-replied"');
  await h.flush();
  assert.equal(h.byId.get('message-stream').querySelector('.waiting-row'), null);
});

test('flat typographic stream distinguishes unanswered questions from FYI @mentions, suppresses adjacent parent quotes, and renders workspace-aware cold start', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    attention: { viewer: 'raphael', conversations: [unseenCounter('#passkeys', 3, 5, 2)] },
    agents: [
      { handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'codex', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 5,
      positions: [],
      pin: { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Goal: Ship passkeys | @codex auth/service.go | Verify: go test ./...' },
      messages: [
        { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Goal: Ship passkeys | @codex auth/service.go | Verify: go test ./...' },
        { seq: 2, sender: 'raphael', human: true, sent_at_ms: 2000, text: 'Ensure expired challenges return 401.' },
        { seq: 3, sender: 'claude', sent_at_ms: 3000, reply_to: 2, reply_to_sender: 'raphael', text: '@raphael Mapped ErrChallengeExpired to 401 challenge_expired with zero 500s.' },
        { seq: 4, sender: 'codex', sent_at_ms: 4000, reply_to: 2, reply_to_sender: 'raphael', text: '@raphael Should step-up expiry keep or clear the existing session cookie?' },
        { seq: 5, sender: 'claude', sent_at_ms: 4500, reply_to: 1, reply_to_sender: 'codex', text: 'Done auth/store.go: atomic GETDEL wired.' },
      ],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  // Both the FYI and the question are addressed to the person. The active
  // pin is outside the count, and the inline reply cue remains independent.
  const passkeysBtn = h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]');
  assert.equal(passkeysBtn.querySelector('.attention-pill')?.textContent, '2');

  // Message rows stay flat and badge-free: structured pin collapses to 1 line, adjacent reply (#3 -> #2) omits parent quote,
  // and non-adjacent reply (#4 -> #2) shows plain ↳ @raphael plus .is-unanswered left accent.
  const channelRows = h.byId.get('message-stream').querySelectorAll('article.message-row');
  assert.equal(channelRows[0].classList.contains('is-plan-event'), true);
  for (const row of channelRows) {
    assert.equal(row.querySelector('.model-pill'), null);
    assert.equal(row.querySelector('.role-pill'), null);
    assert.equal(row.querySelector('.mention-you-pill'), null);
    assert.equal(row.querySelector('.needs-reply-pill'), null);
  }
  assert.equal(channelRows[2].classList.contains('is-unanswered'), false);
  assert.equal(channelRows[2].querySelector('.message-parent-quote'), null);
  assert.equal(channelRows[3].classList.contains('is-unanswered'), true);
  assert.equal(channelRows[3].querySelector('.parent-quote-sender')?.textContent, '@raphael');
  assert.equal(channelRows[4].querySelector('.message-parent-quote'), null, 'replying to pinned plan omits raw wire pin quote');

  // A successful send also acknowledges the history displayed when it began.
  const textarea = h.byId.get('send-text');
  textarea.value = 'Keep the existing session cookie.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  const updatedPasskeysBtn = h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]');
  assert.equal(updatedPasskeysBtn.querySelector('.attention-pill'), null);

  // Empty 0-agent workspace hides search toggle/box, channel nav, and competing composer dock, leaving only the connect card.
  const emptyH = createWorkspaceHarness({
    initialView: { swarm: 'fresh-project', agents: [], channels: [], inboxes: [] },
    swarms: ['fresh-project'],
    hash: '#swarm=fresh-project',
  });
  await emptyH.flush();
  assert.equal(emptyH.byId.get('active-title').textContent, 'fresh-project');
  assert.equal(emptyH.byId.get('btn-toggle-search').hidden, true);
  assert.equal(emptyH.byId.get('sidebar-search').hidden, true);
  assert.equal(emptyH.byId.get('primary-nav').hidden, true);
  assert.equal(emptyH.byId.get('composer-dock').hidden, true);
  assert.equal(emptyH.byId.get('message-stream').querySelector('.cold-start-code')?.textContent, '/chorus use swarm fresh-project');
  const namedWorkspaceHint = emptyH.byId.get('message-stream').querySelector('.cold-start-desc')?.textContent;

  // As soon as a coding agent connects, #composer-dock appears so the user can kick off #fresh-project.
  emptyH.pushLiveView({
    swarm: 'fresh-project',
    agents: [{ handle: 'codex', model: 'gpt-5.4', channels: [], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [],
    inboxes: [],
  }, '"v-connected"');
  await emptyH.flush();
  assert.equal(emptyH.byId.get('composer-dock').hidden, false);
  assert.equal(emptyH.byId.get('send-target').value, '#fresh-project');

  // Bare http://localhost:9440/ with zero workspaces (GET /swarms -> []) also hides workspace bar,
  // search controls, channel nav, and composer dock while rendering the copyable /chorus cold-start card.
  const zeroSwarmsH = createWorkspaceHarness({
    initialView: null,
    swarms: [],
    hash: '',
  });
  await zeroSwarmsH.flush();
  assert.equal(zeroSwarmsH.byId.get('sidebar-workspace-bar').hidden, true);
  assert.equal(zeroSwarmsH.byId.get('btn-toggle-search').hidden, true);
  assert.equal(zeroSwarmsH.byId.get('sidebar-search').hidden, true);
  assert.equal(zeroSwarmsH.byId.get('primary-nav').hidden, true);
  assert.equal(zeroSwarmsH.byId.get('composer-dock').hidden, true);
  assert.equal(zeroSwarmsH.byId.get('message-stream').querySelector('.cold-start-code')?.textContent, '/chorus');
  const firstWorkspaceHint = zeroSwarmsH.byId.get('message-stream').querySelector('.cold-start-desc')?.textContent;
  assert.deepEqual([namedWorkspaceHint, firstWorkspaceHint], [
    'Paste this in Claude Code, Codex, Antigravity, or Cursor so your agents join workspace "fresh-project":',
    'Start Chorus in Claude Code, Codex, Antigravity, or Cursor so your agents join this workspace:',
  ]);
  await zeroSwarmsH.dispatchDocument('keydown', { key: '/' });
  assert.notEqual(zeroSwarmsH.document.activeElement, zeroSwarmsH.byId.get('search-input'));
  zeroSwarmsH.window.ChorusUI.state.pollAbort?.abort();
});

test('popover omits redundant filter action and light-dismisses, tucked search opens via "/" and closes on Escape, peer-only DMs stay read-only, and DM reply clears awaiting via server timestamps', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'alice', model: 'human', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'codex', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 2,
      positions: [],
      pin: { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Goal: Ship passkeys' },
      messages: [
        { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Ready for review.' },
        { seq: 2, sender: 'claude', sent_at_ms: 1200, text: 'Updated store tests.' },
      ],
    }],
    inboxes: [
      {
        recipient: 'raphael',
        head_seq: 1,
        read_seq: 0,
        messages: [{ seq: 1, sender: 'alice', human: true, sent_at_ms: 2000, text: 'Can you review PR #42?' }],
      },
      {
        recipient: 'claude',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'codex', model: 'gpt-5.4', sent_at_ms: 1500, text: 'Syncing store contract.' }],
      },
    ],
  };

  const h = createWorkspaceHarness({ initialView, handle: 'raphael' });
  await h.flush();

  // 1. Replying to another human (@alice)'s DM targets @alice, NOT self (@raphael).
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'dm');
  assert.equal(h.window.ChorusUI.state.selectedTarget.pairKey, 'alice↔raphael');
  const dmRow = h.byId.get('message-stream').querySelector('article.message-row');
  const replyAliceBtn = dmRow.querySelector('[data-focus-key="reply:@raphael:1"]');
  await replyAliceBtn.click();
  assert.equal(h.byId.get('send-target').value, '@alice');

  // 2. Open #agent-details popover: offers Direct message without Filter by @codex, and light-dismisses on action buttons.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:codex"]').click();
  assert.equal(h.byId.get('agent-details').hidden, false);
  assert.ok(h.byId.get('agent-details').querySelector('[data-focus-key="dm:codex"]'));
  assert.equal(h.byId.get('agent-details').querySelector('[data-focus-key^="filter-agent:"]'), null);
  await h.dispatchDocument('pointerdown', { target: replyAliceBtn });
  assert.equal(h.byId.get('agent-details').hidden, true);

  // 3. Tucked search box stays hidden until "/", filters @codex, closes detached message popovers when their
  // anchor row is filtered out, and restores focus to #btn-toggle-search on Escape.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]').click();
  const row2SenderBtn = h.byId.get('message-stream').querySelectorAll('article.message-row')[1].querySelector('.message-sender-btn');
  await row2SenderBtn.click();
  assert.equal(h.byId.get('agent-details').hidden, false);

  assert.equal(h.byId.get('btn-toggle-search').hidden, false);
  assert.equal(h.byId.get('sidebar-search').hidden, true);

  await h.dispatchDocument('keydown', { key: '/' });
  await h.flush();
  assert.equal(h.byId.get('sidebar-search').hidden, false);
  assert.equal(h.byId.get('btn-toggle-search').getAttribute('aria-expanded'), 'true');
  const searchInput = h.byId.get('search-input');
  assert.equal(h.document.activeElement, searchInput);
  // Synthetic CDP/automation char event inserting "/" before keyup is swallowed cleanly.
  searchInput.value = '/';
  await searchInput.dispatch('input');
  assert.equal(searchInput.value, '');
  await h.dispatchDocument('keyup', { key: '/' });
  searchInput.value = '@codex';
  await searchInput.dispatch('input');
  assert.equal(h.byId.get('message-stream').querySelectorAll('article.message-row').length, 1);
  assert.equal(h.byId.get('agent-details').hidden, true, 'popover anchored to filtered-out @claude row closes immediately');
  assert.equal(h.byId.get('discussion-map').querySelectorAll('.map-dot.is-dim').length, 1);

  await searchInput.dispatch('keydown', { key: 'Escape' });
  assert.equal(h.byId.get('sidebar-search').hidden, true);
  assert.equal(h.byId.get('btn-toggle-search').getAttribute('aria-expanded'), 'false');
  assert.equal(h.document.activeElement, h.byId.get('btn-toggle-search'), 'closing search restores keyboard focus to #btn-toggle-search');
  assert.equal(h.byId.get('message-stream').querySelectorAll('article.message-row').length, 2);

  // Switching workspaces resets any open search filter so another workspace never starts filtered out.
  await h.byId.get('btn-toggle-search').click();
  searchInput.value = '@codex';
  await searchInput.dispatch('input');
  const select = h.byId.get('swarm-select');
  select.value = 'empty-ws';
  await select.dispatch('change');
  assert.equal(h.window.ChorusUI.state.searchOpen, false);
  assert.equal(h.window.ChorusUI.state.searchQuery, '');
  assert.equal(searchInput.value, '');
  select.value = 'passkey-rollout';
  await select.dispatch('change');
  await h.flush();

  // 4. Viewing agent-to-agent DM (@claude ↔ @codex) is read-only (no recipient-picker composer),
  // while clicking Reply on @codex's message opens @codex ↔ @raphael and clears waiting-row via server sent_at_ms.
  await h.byId.get('dm-nav').querySelector('[data-nav-key="dm:claude↔codex"]').click();
  assert.equal(h.byId.get('composer-row').hidden, true);
  assert.equal(h.byId.get('composer-readonly-hint').hidden, false);
  assert.equal(h.byId.get('composer-context-bar').hidden, true);

  const peerDmRow = h.byId.get('message-stream').querySelector('article.message-row');
  await peerDmRow.querySelector('[data-focus-key="reply:@claude:1"]').click();
  assert.equal(h.window.ChorusUI.state.selectedTarget.pairKey, 'codex↔raphael');
  assert.equal(h.byId.get('composer-row').hidden, false);
  assert.equal(h.byId.get('send-target').value, '@codex');

  const textarea = h.byId.get('send-text');
  textarea.value = 'Please prioritize error wrapping';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.ok(h.byId.get('message-stream').querySelector('.waiting-row'));

  // Push @codex's reply at Redis sent_at_ms = 10200 (after serverSentAtMs = 10100, far below Date.now()).
  const dmRepliedView = structuredClone(initialView);
  dmRepliedView.inboxes.find((i) => i.recipient === 'raphael').messages.push({
    seq: 2,
    sender: 'codex',
    model: 'gpt-5.4',
    sent_at_ms: 10200,
    text: 'Wrapped with %w.',
  });
  h.pushLiveView(dmRepliedView, '"v-dm-replied"');
  await h.flush();
  assert.equal(h.byId.get('message-stream').querySelector('.waiting-row'), null);
});

test('auto-derives human handle without bottom-left footer, orders oldest-to-newest by seq, and auto-scrolls on new messages unless scrolled away', async () => {
  // 1. Fresh workspace with zero localStorage defaults to @you, and falls back to you-<swarm> on HTTP 409 handle_in_use.
  const freshView = {
    swarm: 'billing-v2',
    agents: [{ handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#invoices'], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [{
      name: '#invoices',
      head_seq: 3,
      positions: [],
      pin: null,
      // Out-of-order sent_at_ms verifies same-channel ordering stays strictly oldest (#1) at top -> newest (#3) at bottom.
      messages: [
        { seq: 1, sender: 'claude', sent_at_ms: 3000, text: 'First oldest message' },
        { seq: 2, sender: 'claude', sent_at_ms: 1000, text: 'Second middle message' },
        { seq: 3, sender: 'claude', sent_at_ms: 2000, text: 'Third newest message' },
      ],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({
    initialView: freshView,
    swarms: ['billing-v2'],
    conflictSender: 'you',
  });
  await h.flush();

  assert.equal(h.window.ChorusUI.currentUserHandle(), 'you');
  const streamEl = h.byId.get('message-stream');
  const jumpBtn = h.byId.get('btn-jump-latest');
  assert.deepEqual(
    streamEl.querySelectorAll('article.message-row').map((r) => r.dataset.messageKey),
    ['#invoices:1', '#invoices:2', '#invoices:3'],
  );

  // Simulate scrollable overflow (scrollHeight = 900, clientHeight = 400) initially anchored at the bottom (scrollTop = 500).
  streamEl.scrollHeight = 900;
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 500;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  assert.equal(jumpBtn.hidden, true);

  // A Timeline expand or Plan slide shrinks the viewport mid-transition before a queued scroll event
  // runs at the unchanged scrollTop (dist = 900 - 500 - 330 = 70px > 32px): the reader never scrolled up,
  // so the stream stays pinned and re-anchors to the bottom without showing "↓ Latest".
  streamEl.clientHeight = 330;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true, 'layout shrink beneath a pinned reader must not unpin');
  assert.equal(streamEl.scrollTop, 900, 're-anchors to the bottom after the viewport shrinks');
  assert.equal(jumpBtn.hidden, true);
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 500;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);

  // Incoming message #4 while pinned to bottom auto-scrolls to the new scrollHeight (1100).
  streamEl.scrollHeight = 1100;
  const viewWith4 = structuredClone(freshView);
  viewWith4.channels[0].head_seq = 4;
  viewWith4.channels[0].messages.push({ seq: 4, sender: 'claude', sent_at_ms: 4000, text: 'Fourth incoming message' });
  h.pushLiveView(viewWith4, '"v-4"');
  await h.flush();
  assert.equal(streamEl.scrollTop, 1100, 'auto-scrolls to newest message when user has not scrolled away');
  assert.equal(jumpBtn.hidden, true);

  // User scrolls away from the bottom (scrollTop = 200, distance = 500 > 32px): pill shows "↓ Latest".
  streamEl.scrollTop = 200;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.textContent, '↓ Latest');
  assert.equal(jumpBtn.classList.contains('has-new'), false);

  // Incoming message #5 while scrolled away preserves reading position (does NOT auto-scroll) and upgrades pill to "↓ New messages".
  streamEl.scrollHeight = 1300;
  const viewWith5 = structuredClone(viewWith4);
  viewWith5.channels[0].head_seq = 5;
  viewWith5.channels[0].messages.push({ seq: 5, sender: 'claude', sent_at_ms: 5000, text: 'Fifth message while scrolled up' });
  h.pushLiveView(viewWith5, '"v-5"');
  await h.flush();
  assert.equal(streamEl.scrollTop, 200, 'preserves scrollTop when user has scrolled away');
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.textContent, '↓ New messages');
  assert.equal(jumpBtn.classList.contains('has-new'), true);

  // Clicking "↓ New messages" jumps to the bottom, clears has-new, and hides the pill.
  await jumpBtn.click();
  assert.equal(streamEl.scrollTop, 1300);
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  assert.equal(jumpBtn.hidden, true);

  // Revealing an earlier timeline message unpins the stream from the latest message.
  await h.byId.get('discussion-map').querySelector('[data-focus-key="map-dot:#invoices:1"]').click();
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);

  // Sending a message retries cleanly through "you-billing-v2" -> "you-billing-v2-2" when earlier handles return HTTP 409,
  // and re-pins to the bottom.
  const h2 = createWorkspaceHarness({
    initialView: freshView,
    swarms: ['billing-v2'],
    handle: 'all', // legacy reserved "all" in localStorage must be ignored
    conflictSender: ['you', 'you-billing-v2'],
  });
  await h2.flush();
  assert.equal(h2.window.ChorusUI.currentUserHandle(), 'you');
  const textarea = h2.byId.get('send-text');
  textarea.value = 'Looks good to ship.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h2.flush();
  assert.equal(h2.posted.length, 1);
  assert.equal(h2.posted[0].sender, 'you-billing-v2-2');
  assert.equal(h2.window.ChorusUI.currentUserHandle(), 'you-billing-v2-2');

  // Long (>28-char) workspace names sharing a 28-char prefix produce distinct <=32-char fallback handles,
  // and agent-claimed "you" + "person" never cause effectivePersonHandle to impersonate an agent.
  const makeLongSwarm = async (swarmName) => {
    const lh = createWorkspaceHarness({
      initialView: {
        swarm: swarmName,
        agents: [
          { handle: 'you', model: 'gpt-5.4', channels: ['#ops'], last_seen_unix: 100, watching_on_this_server: true },
          { handle: 'person', model: 'claude-sonnet-4-6', channels: ['#ops'], last_seen_unix: 100, watching_on_this_server: true },
        ],
        channels: [{ name: '#ops', head_seq: 1, positions: [], pin: null, messages: [{ seq: 1, sender: 'you', sent_at_ms: 1000, text: 'Agent named you' }] }],
        inboxes: [],
      },
      swarms: [swarmName],
      hash: `#swarm=${swarmName}`,
    });
    await lh.flush();
    return lh.window.ChorusUI.currentUserHandle();
  };
  const longA = await makeLongSwarm('acme-platform-checkout-service-pr1');
  const longB = await makeLongSwarm('acme-platform-checkout-service-pr2');
  assert.ok(longA.length <= 32 && longB.length <= 32);
  assert.notEqual(longA, 'you');
  assert.notEqual(longA, 'person');
  assert.notEqual(longA, longB);
});

test('smooth scrolling glides on new messages, guards intermediate animation frames, cancels immediately on manual upward input, and re-enables at bottom', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [{ handle: 'codex', model: 'gpt-5.4', channels: ['#passkeys', '#ops'], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [
      {
        name: '#passkeys',
        head_seq: 2,
        positions: [{ handle: 'codex', read_seq: 2, behind: 0, mentioned: false }],
        pin: null,
        messages: [
          { seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'Initial message 1' },
          { seq: 2, sender: 'codex', sent_at_ms: 2000, text: 'Initial message 2' },
        ],
      },
      {
        name: '#ops',
        head_seq: 1,
        positions: [],
        pin: null,
        messages: [{ seq: 1, sender: 'codex', sent_at_ms: 1500, text: 'Ops channel message' }],
      },
    ],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  const streamEl = h.byId.get('message-stream');
  const jumpBtn = h.byId.get('btn-jump-latest');
  // Configure overflowing scroll geometry BEFORE initial flush and channel switches so
  // maxScroll > 1, proving initial load and channel switches pass smooth = false.
  streamEl.scrollHeight = 900;
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 0;
  const scrollCalls = [];
  let pendingScrollResolvers = [];
  streamEl.scrollTo = (opts) => {
    scrollCalls.push(opts);
    if (opts.behavior === 'auto') {
      streamEl.scrollTop = opts.top;
      for (const r of pendingScrollResolvers.splice(0)) r();
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      pendingScrollResolvers.push(resolve);
    });
  };
  await h.flush();

  // 1. Initial load and channel switches jump instantly (scrollTop = scrollHeight, zero smooth scrollTo calls)
  // even when scrollTop starts at 0 with maxScroll = 500.
  assert.equal(scrollCalls.length, 0);
  assert.equal(streamEl.scrollTop, 900);
  streamEl.scrollTop = 0;
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#ops"]').click();
  assert.equal(streamEl.scrollTop, 900);
  streamEl.scrollTop = 0;
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]').click();
  assert.equal(scrollCalls.length, 0, 'switching channels must jump instantly without smooth animation');
  assert.equal(streamEl.scrollTop, 900);

  // Anchor at bottom with scrollable overflow (scrollHeight = 900, clientHeight = 400, scrollTop = 500).
  streamEl.scrollTop = 500;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);

  // 2. Sending a message triggers smooth scroll AND polite waiting-row with 3 animated dots.
  const textarea = h.byId.get('send-text');
  textarea.value = '@codex Ship atomic GETDEL.';
  await textarea.dispatch('input');
  streamEl.scrollHeight = 1150;
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();

  const waitingRow = streamEl.querySelector('.waiting-row');
  assert.ok(waitingRow);
  assert.equal(waitingRow.getAttribute('role'), 'status');
  assert.equal(waitingRow.getAttribute('aria-live'), 'polite');
  assert.equal(waitingRow.querySelectorAll('.waiting-dot').length, 3);
  assert.equal(scrollCalls.length, 1);
  assert.deepEqual({ ...scrollCalls[0] }, { top: 1150, behavior: 'smooth' });

  // 3. Intermediate downward smooth-scroll frames (scrollTop = 560, dist = 190 > 32px) AND an immediate
  // read_seq poll update keep the in-flight smooth glide active (neither snapping scrollTop nor detaching .waiting-row).
  streamEl.scrollTop = 560;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  assert.equal(jumpBtn.hidden, true);

  const readPollView = structuredClone(initialView);
  readPollView.channels[0].head_seq = 100;
  readPollView.channels[0].positions[0].read_seq = 100;
  readPollView.channels[0].messages.push(
    { seq: 100, sender: 'you', human: true, sent_at_ms: 10100, text: '@codex Ship atomic GETDEL.' },
  );
  h.pushLiveView(readPollView, '"v-read-mid-glide"');
  await h.flush();
  assert.equal(streamEl.scrollTop, 560, 'read_seq poll mid-glide must not snap scrollTop to scrollHeight');
  assert.equal(scrollCalls.length, 1, 'read_seq poll with unchanged height keeps existing smooth glide running');
  assert.equal(streamEl.querySelector('.waiting-row'), waitingRow, 'reuses exact .waiting-row DOM node across read_seq poll');
  assert.equal(waitingRow.classList.contains('is-read'), true);

  // 4. Manual upward wheel input mid-animation halts smooth scroll in place immediately, unpins auto-scroll,
  // and reveals "↓ Latest".
  await streamEl.dispatch('wheel', { deltaY: -30 });
  assert.equal(scrollCalls.at(-1)?.behavior, 'auto', 'manual upward wheel halts in-flight smooth scroll immediately');
  assert.equal(streamEl.scrollTop, 560);
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.textContent, '↓ Latest');

  // 5. While unpinned, a new agent reply does NOT scroll the viewport and updates the pill to "↓ New messages".
  streamEl.scrollHeight = 1350;
  const viewAfterReply = structuredClone(readPollView);
  viewAfterReply.channels[0].head_seq = 101;
  viewAfterReply.channels[0].messages.push(
    { seq: 101, sender: 'codex', model: 'gpt-5.4', sent_at_ms: 10200, text: 'Shipped and verified.' },
  );
  const prevCallCount = scrollCalls.length;
  h.pushLiveView(viewAfterReply, '"v-reply"');
  await h.flush();
  assert.equal(scrollCalls.length, prevCallCount, 'must not smooth-scroll when reader manually scrolled up');
  assert.equal(streamEl.scrollTop, 560);
  assert.equal(jumpBtn.textContent, '↓ New messages');

  // 6. Manually scrolling all the way back down (within 32px of bottom: 1350 - 400 = 950) automatically
  // re-enables auto-scroll and hides the pill, so the next agent message glides smoothly again.
  streamEl.scrollTop = 940;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  assert.equal(jumpBtn.hidden, true);

  streamEl.scrollHeight = 1520;
  const viewNext = structuredClone(viewAfterReply);
  viewNext.channels[0].head_seq = 102;
  viewNext.channels[0].messages.push({ seq: 102, sender: 'codex', model: 'gpt-5.4', sent_at_ms: 10300, text: 'Race suite passed.' });
  h.pushLiveView(viewNext, '"v-next"');
  await h.flush();
  assert.deepEqual({ ...scrollCalls.at(-1) }, { top: 1520, behavior: 'smooth' });

  // 6b. Revealing an earlier message mid-glide cancels smoothBottomScroll so trailing scroll frames never
  // re-pin pinnedToBottom, and clicking "↓ Latest" clears .is-selected and smoothly glides back to bottom.
  h.window.ChorusUI.actions.revealMessage('#passkeys', 2);
  streamEl.scrollTop = 945; // tiny downward ease-in frame that previously would have re-pinned if smoothBottomScroll stayed active
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);
  assert.ok(streamEl.querySelector('.message-row.is-selected'));

  streamEl.scrollTop = 300;
  await jumpBtn.click();
  assert.equal(streamEl.querySelector('.message-row.is-selected'), null, 'jumpToLatest clears selectedMessage highlight');
  assert.deepEqual({ ...scrollCalls.at(-1) }, { top: 1520, behavior: 'smooth' });
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  assert.equal(jumpBtn.hidden, true);

  // 7. Reduced motion skips smooth behavior and snaps directly.
  const rm = createWorkspaceHarness({ initialView, reducedMotion: true });
  const rmStream = rm.byId.get('message-stream');
  const rmCalls = [];
  rmStream.scrollTo = (opts) => { rmCalls.push(opts); };
  await rm.flush();
  rmStream.scrollHeight = 900;
  rmStream.clientHeight = 400;
  rmStream.scrollTop = 500;
  const rmNext = structuredClone(initialView);
  rmNext.channels[0].head_seq = 3;
  rmNext.channels[0].messages.push({ seq: 3, sender: 'codex', sent_at_ms: 3000, text: 'Reduced motion message' });
  rm.pushLiveView(rmNext, '"v-rm"');
  await rm.flush();
  assert.equal(rmCalls.length, 0);
  assert.equal(rmStream.scrollTop, 900);
});

test('SVG discussion map renders 120+ turns without truncation, scrolls horizontally with sticky rail and non-overlapping timeline ticks, and honors horizontal scroll unpin/re-pin', async () => {
  const baseMs = Date.UTC(2026, 10, 28, 16, 0, 0);
  const senders = ['raphael', 'codex', 'claude'];
  const messages = Array.from({ length: 120 }, (_, i) => ({
    seq: i + 1,
    sender: i < 4 ? 'early-only' : i >= 116 ? 'late-only' : senders[i % senders.length],
    human: i >= 4 && i < 116 && i % senders.length === 0,
    model: i % senders.length === 1 ? 'gpt-5.4' : (i % senders.length === 2 ? 'claude-sonnet-4-6' : ''),
    sent_at_ms: baseMs + i * 30_000,
    reply_to: i > 0 ? i : undefined,
    text: i === 0
      ? 'Goal: Scale passkey verification | @codex auth/service.go | Verify: go test -race ./...'
      : `Turn ${i + 1} progress update`,
  }));

  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'codex', model: 'gpt-5.4', channels: ['#load-test'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#load-test'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'silent', model: 'gpt-5.4', channels: ['#load-test'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#load-test',
      head_seq: 120,
      positions: [{ handle: 'silent', read_seq: 120, behind: 0, mentioned: false }],
      pin: messages[0],
      messages,
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  const mapEl = h.byId.get('discussion-map');
  mapEl.clientWidth = 1000;
  await h.flush();

  assert.equal(mapEl.hidden, false);
  assert.equal(mapEl.classList.contains('is-scrollable'), true);

  // Sticky left rail keeps participant @handles separate from the horizontally scrolling plot.
  const railEl = mapEl.querySelector('.map-rail');
  const scrollerEl = mapEl.querySelector('.map-scroller');
  assert.ok(railEl && scrollerEl);
  const visibleParticipants = () => railEl.querySelectorAll('.map-lane-actor')
    .filter((row) => row.getAttribute('hidden') === null)
    .map((row) => row.dataset.focusKey.slice('map-lane:'.length)).sort();
  assert.deepEqual(visibleParticipants(), ['claude', 'codex', 'late-only', 'raphael']);
  assert.equal(railEl.querySelector('[data-focus-key="map-lane:silent"]'), null);
  assert.equal(scrollerEl.querySelectorAll('.map-lane-actor').length, 0);

  // All 120 messages render as clickable dots (no 26-message truncation) at >= 28px spacing,
  // using deterministic plotWidth = 1000 - 132 - 3 = 865px on initial mount.
  const dots = scrollerEl.querySelectorAll('.map-dot');
  assert.equal(dots.length, 120);
  const svgW = Number(scrollerEl.dataset.svgWidth);
  const plotW = Number(scrollerEl.dataset.plotWidth);
  const maxLeft = svgW - plotW;
  assert.equal(plotW, 865);
  assert.ok(svgW >= 119 * 28 + 36 && svgW > plotW);
  assert.equal(scrollerEl.scrollLeft, maxLeft, 'auto-pins horizontally to newest right edge on load');
  assert.ok(!mapEl.querySelector('.map-nav'), 'the plot uses the full height of the timeline');
  assert.equal(mapEl.classList.contains('has-earlier'), true);
  assert.equal(mapEl.classList.contains('has-later'), false);

  // Keyboard navigation must reveal the focused dot even when native smooth scroll is available.
  scrollerEl.scrollTo = () => Promise.resolve();
  const tabbableDots = dots.filter((d) => d.getAttribute('tabindex') === '0');
  assert.equal(tabbableDots.length, 1);
  assert.equal(tabbableDots[0].dataset.focusKey, 'map-dot:#load-test:120');
  await tabbableDots[0].dispatch('keydown', { key: 'Home' });
  assert.equal(dots[0].getAttribute('tabindex'), '0');
  assert.equal(dots[119].getAttribute('tabindex'), '-1');
  assert.equal(scrollerEl.scrollLeft, 0, 'Home key scrolls horizontally to reveal turn #1');
  assert.deepEqual(visibleParticipants(), ['claude', 'codex', 'early-only', 'raphael']);
  assert.equal(mapEl.classList.contains('has-earlier'), false);
  assert.equal(mapEl.classList.contains('has-later'), true);
  await dots[0].dispatch('keydown', { key: 'End' });
  assert.equal(dots[119].getAttribute('tabindex'), '0');
  assert.equal(scrollerEl.scrollLeft, maxLeft, 'End key returns horizontally to newest turn');
  assert.deepEqual(visibleParticipants(), ['claude', 'codex', 'late-only', 'raphael']);
  delete scrollerEl.scrollTo;

  const frameEl = mapEl.querySelector('.map-frame');
  scrollerEl.scrollWidth = svgW;
  scrollerEl.clientWidth = plotW;

  // A mouse press stays a click until it moves far enough to pan.
  const mouse = { button: 0, buttons: 1, pointerType: 'mouse', pointerId: 1, clientX: 100, target: dots[119] };
  const move = (clientX, buttons = 1) => h.window.dispatch('pointermove', {
    ...mouse, clientX, buttons, preventDefault() {},
  });
  await scrollerEl.dispatch('pointerdown', mouse);
  await move(102);
  assert.equal(scrollerEl.scrollLeft, maxLeft);
  await h.window.dispatch('pointerup', mouse);
  assert.equal((await scrollerEl.dispatch('click')).defaultPrevented, false);

  await scrollerEl.dispatch('pointerdown', mouse);
  await move(225);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 125);
  assert.equal(scrollerEl.hasPointerCapture(mouse.pointerId), true);
  assert.equal(mapEl.classList.contains('has-earlier'), true);
  assert.equal(mapEl.classList.contains('has-later'), true);
  await h.window.dispatch('pointerup', mouse);
  assert.equal(scrollerEl.hasPointerCapture(mouse.pointerId), false);
  assert.equal((await scrollerEl.dispatch('click', { detail: 0 })).defaultPrevented, false);
  assert.equal((await scrollerEl.dispatch('click')).defaultPrevented, true, 'releasing a drag does not click a dot');
  await move(250);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 125, 'pointer release ends the drag');

  await scrollerEl.dispatch('pointerdown', mouse);
  await move(180);
  await scrollerEl.dispatch('lostpointercapture', mouse);
  await move(240);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 265, 'the pressed mouse can keep dragging after capture is lost');
  await move(300, 2);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 265, 'releasing the left button ends the drag');
  await scrollerEl.dispatch('pointerdown', { ...mouse, pointerType: 'touch' });
  await move(240);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 265, 'touch scrolling stays native');
  assert.equal((await scrollerEl.dispatch('click')).defaultPrevented, false, 'a new tap is independent of the drag');
  await dots[0].dispatch('keydown', { key: 'End' });

  // A mouse wheel pans the timeline over the plot or participant labels.
  const wheel = await frameEl.dispatch('wheel', { target: dots[119], deltaY: -135 });
  assert.equal(wheel.defaultPrevented, true);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 135);
  const labelWheel = await frameEl.dispatch('wheel', { target: railEl, deltaMode: 1, deltaX: -1 });
  assert.equal(labelWheel.defaultPrevented, true);
  assert.equal(scrollerEl.scrollLeft, maxLeft - 135 - 28);
  const horizontalWheel = await frameEl.dispatch('wheel', { target: dots[119], deltaX: -135 });
  assert.equal(horizontalWheel.defaultPrevented, false, 'horizontal panning over the plot stays native');
  const pinch = await frameEl.dispatch('wheel', { target: dots[119], deltaY: -135, ctrlKey: true });
  assert.equal(pinch.defaultPrevented, false, 'preserve pinch to zoom');
  assert.equal(scrollerEl.scrollLeft, maxLeft - 135 - 28);
  await dots[119].dispatch('keydown', { key: 'End' });
  assert.equal(scrollerEl.scrollLeft, maxLeft, 'End reveals the newest dot after panning it offscreen');
  const atEnd = await frameEl.dispatch('wheel', { target: dots[119], deltaY: 135 });
  assert.equal(atEnd.defaultPrevented, false, 'let wheel events through at the scroll boundary');

  scrollerEl.scrollWidth = 0;
  scrollerEl.clientWidth = 0;

  // Timeline ticks render in strictly increasing X order with non-overlapping estimated label bounds.
  const tickLabels = scrollerEl.querySelectorAll('.map-time-label');
  assert.ok(tickLabels.length >= 15, `expected timeline ticks across 120 turns, got ${tickLabels.length}`);
  const tickBounds = tickLabels.map((lbl) => {
    const x = Number(lbl.getAttribute('x'));
    const anchor = lbl.getAttribute('text-anchor');
    const w = Math.ceil(lbl.textContent.length * 6.5) + 8;
    return anchor === 'start'
      ? { left: x, right: x + w }
      : anchor === 'end'
        ? { left: x - w, right: x }
        : { left: x - w / 2, right: x + w / 2 };
  });
  for (let i = 1; i < tickBounds.length; i++) {
    assert.ok(tickBounds[i].left >= tickBounds[i - 1].right + 16, `timeline labels ${i - 1} and ${i} overlap`);
  }

  // New messages must not move the chart while it is held, even near the right edge.
  await scrollerEl.dispatch('pointerdown', mouse);
  await move(108);
  const heldLeft = maxLeft - 8;
  assert.equal(mapEl.classList.contains('has-earlier'), true);
  assert.equal(mapEl.classList.contains('has-later'), true);

  const view121 = structuredClone(initialView);
  view121.channels[0].head_seq = 121;
  view121.channels[0].messages.push({
    seq: 121,
    sender: 'codex',
    model: 'gpt-5.4',
    sent_at_ms: baseMs + 120 * 30_000,
    reply_to: 120,
    text: 'Turn 121 while inspecting left side of timeline',
  });
  h.pushLiveView(view121, '"v-121"');
  await h.flush();
  assert.equal(scrollerEl.scrollLeft, heldLeft, 'new messages leave a held plot in place');
  await h.window.dispatch('pointerup', mouse);
  h.pushLiveView(view121, '"v-121-poll"');
  await h.flush();
  assert.equal(scrollerEl.scrollLeft, heldLeft, 'releasing after a new message uses the current right edge');

  // Clicking jumpToLatest() also re-pins the SVG map back to the newest right edge smoothly.
  const mapScrollCalls = [];
  scrollerEl.scrollTo = (opts) => {
    mapScrollCalls.push(opts);
    scrollerEl.scrollLeft = opts.left;
    return Promise.resolve();
  };
  h.window.ChorusUI.actions.jumpToLatest();
  const maxLeft121 = Number(scrollerEl.dataset.svgWidth) - Number(scrollerEl.dataset.plotWidth);
  assert.deepEqual({ ...mapScrollCalls.at(-1) }, { left: maxLeft121, behavior: 'smooth' });

  const view122 = structuredClone(view121);
  view122.channels[0].head_seq = 122;
  view122.channels[0].messages.push({
    seq: 122,
    sender: 'claude',
    model: 'claude-sonnet-4-6',
    sent_at_ms: baseMs + 121 * 30_000,
    reply_to: 121,
    text: 'Turn 122 after re-pinning right edge',
  });
  h.pushLiveView(view122, '"v-122"');
  await h.flush();
  const maxLeft122 = Number(scrollerEl.dataset.svgWidth) - Number(scrollerEl.dataset.plotWidth);
  assert.deepEqual({ ...mapScrollCalls.at(-1) }, { left: maxLeft122, behavior: 'smooth' });

  // A wider timeline that fits all turns clears both overflow indicators.
  mapEl.clientWidth = 5000;
  h.pushLiveView(view122, '"v-wide"');
  await h.flush();
  assert.equal(mapEl.classList.contains('has-earlier'), false);
  assert.equal(mapEl.classList.contains('has-later'), false);

  // Compact 300px multi-day channel omits colliding end timestamp instead of overlapping labels.
  const compactMultiDay = createWorkspaceHarness({
    initialView: {
      swarm: 'passkey-rollout',
      agents: [{ handle: 'codex', model: 'gpt-5.4', channels: ['#multi'], last_seen_unix: 100, watching_on_this_server: true }],
      channels: [{
        name: '#multi',
        head_seq: 2,
        positions: [],
        pin: null,
        messages: [
          { seq: 1, sender: 'codex', sent_at_ms: Date.UTC(2026, 10, 28, 22, 45, 0), text: 'Evening check' },
          { seq: 2, sender: 'codex', sent_at_ms: Date.UTC(2026, 10, 29, 17, 15, 0), text: 'Morning check' },
        ],
      }],
      inboxes: [],
    },
  });
  const compactMap = compactMultiDay.byId.get('discussion-map');
  compactMap.clientWidth = 300; // availPlotW = max(160, 300 - 96 - 1) = 203px
  await compactMultiDay.flush();
  assert.equal(compactMap.classList.contains('is-scrollable'), false);
  const compactTicks = compactMap.querySelectorAll('.map-time-label');
  assert.equal(compactTicks.length, 1, '203px multi-day axis omits second 16-char date+time label rather than overlapping');
});

test('Plan split pane supports pointer/keyboard resize with bounds, persists width, preserves resizer across polls, and animates exit cleanly', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [{ handle: 'claude', model: 'claude-sonnet-4-6', channels: ['#passkeys', '#general'], last_seen_unix: 100, watching_on_this_server: true }],
    channels: [
      {
        name: '#passkeys',
        head_seq: 2,
        positions: [],
        pin: { seq: 1, sender: 'claude', sent_at_ms: 1000, text: 'Goal: Ship passkeys | @claude auth | Verify: go test ./...' },
        messages: [
          { seq: 1, sender: 'claude', sent_at_ms: 1000, text: 'Goal: Ship passkeys | @claude auth | Verify: go test ./...' },
          { seq: 2, sender: 'claude', sent_at_ms: 1500, text: 'Ready for review' },
        ],
      },
      {
        name: '#general',
        head_seq: 1,
        positions: [],
        messages: [{ seq: 1, sender: 'claude', sent_at_ms: 1200, text: 'Hello team' }],
      },
    ],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  h.window.innerWidth = 1440; // sidebar = 248px, stage floor = 440px -> maxW = 752px, minW = 352px, defaultW = 461px
  await h.flush();

  const planPane = h.byId.get('plan-pane');
  await h.byId.get('btn-toggle-plan').click();
  assert.equal(planPane.hidden, false);

  const resizer = planPane.querySelector('.plan-resizer');
  const surface = planPane.querySelector('.plan-surface');
  assert.ok(resizer, 'expected vertical separator inside #plan-pane');
  assert.ok(surface, 'expected fixed-width .plan-surface wrapper inside #plan-pane');
  assert.equal(resizer.getAttribute('role'), 'separator');
  assert.equal(resizer.getAttribute('aria-orientation'), 'vertical');
  assert.equal(resizer.getAttribute('aria-valuemin'), '352');
  assert.equal(resizer.getAttribute('aria-valuemax'), '752');

  // Pointer drag clamps to [352, 752], sets data-resizing on :root, and persists on pointerup.
  planPane.parentElement.getBoundingClientRect = () => ({ left: 0, right: 1440, width: 1440, top: 0, bottom: 900, height: 900 });
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 7, clientX: 980 });
  assert.equal(planPane.classList.contains('is-resizing'), true);
  assert.equal(h.document.documentElement.dataset.resizing, 'plan');

  // Live ETag poll arriving mid-drag keeps the exact same resizer node mounted.
  const nextView = structuredClone(initialView);
  nextView.channels[0].head_seq = 3;
  nextView.channels[0].messages.push({ seq: 3, sender: 'claude', sent_at_ms: 2000, text: 'Mid-drag update' });
  h.pushLiveView(nextView, '"v2"');
  await h.flush();
  assert.equal(planPane.querySelector('.plan-resizer'), resizer, 'live poll must not replace .plan-resizer mid-drag');

  await resizer.dispatch('pointermove', { pointerId: 7, clientX: 500 }); // 1440 - 500 = 940 -> clamped to 752
  assert.equal(planPane.style['--plan-user-w'], '752px');
  assert.equal(resizer.getAttribute('aria-valuenow'), '752');

  await resizer.dispatch('pointermove', { pointerId: 7, clientX: 920 }); // 1440 - 920 = 520
  await resizer.dispatch('pointerup', { pointerId: 7 });
  assert.equal(planPane.classList.contains('is-resizing'), false);
  assert.equal(h.document.documentElement.dataset.resizing, undefined);
  assert.equal(h.storage.get('chorus_plan_width'), '520');

  // Cancelling mid-drag (closing Plan before pointerup) aborts drag without overwriting localStorage.
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 9, clientX: 920 });
  await resizer.dispatch('pointermove', { pointerId: 9, clientX: 800 }); // uncommitted 640px
  await h.byId.get('btn-toggle-plan').click(); // close mid-drag
  await resizer.dispatch('pointermove', { pointerId: 9, clientX: 1080 }); // must be ignored
  await resizer.dispatch('pointerup', { pointerId: 9 }); // must not persist 360 or 640
  assert.equal(h.storage.get('chorus_plan_width'), '520', 'cancelled drag must preserve saved width');
  assert.equal(planPane.style['--plan-user-w'], '520px', 'cancelled drag reverts uncommitted in-memory width');
  await h.byId.get('btn-toggle-plan').click(); // re-open for pointercancel/touch/keyboard checks

  // Browser-initiated pointercancel and touch pointerup (where pointer capture is already released) must not throw NotFoundError.
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 11, clientX: 920 });
  await resizer.dispatch('pointermove', { pointerId: 11, clientX: 820 }); // uncommitted 620px
  await resizer.dispatch('pointercancel', { pointerId: 11 });
  assert.equal(planPane.style['--plan-user-w'], '520px', 'pointercancel reverts uncommitted width cleanly');
  assert.equal(h.storage.get('chorus_plan_width'), '520');

  await resizer.dispatch('pointerdown', { button: 0, pointerId: 12, clientX: 920 });
  await resizer.dispatch('pointermove', { pointerId: 12, clientX: 900 }); // 540px
  await resizer.dispatch('pointerup', { pointerId: 12, pointerType: 'touch' });
  assert.equal(h.storage.get('chorus_plan_width'), '540', 'touch pointerup persists width even after implicit pointer deactivation');
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 13, clientX: 900, trusted: false }); // synthetic PointerEvent without active pointer entry
  await resizer.dispatch('pointermove', { pointerId: 13, clientX: 840 }); // 600px
  await resizer.dispatch('lostpointercapture', { pointerId: 13 }); // reverts back to 540px
  assert.equal(planPane.style['--plan-user-w'], '540px', 'lostpointercapture reverts uncommitted drag cleanly');
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 14, clientX: 900 });
  await resizer.dispatch('pointermove', { pointerId: 14, clientX: 920 }); // back to 520px
  await resizer.dispatch('pointerup', { pointerId: 14 });
  assert.equal(h.storage.get('chorus_plan_width'), '520');

  // Secondary multi-touch pointerId and mid-drag Escape cancel uncommitted drag without closing Plan.
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 15, clientX: 920 });
  await resizer.dispatch('pointermove', { pointerId: 15, clientX: 860 }); // uncommitted 580px
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 16, clientX: 800 }); // ignored second finger
  await resizer.dispatch('lostpointercapture', { pointerId: 16 }); // ignored non-matching pointer
  assert.equal(planPane.classList.contains('is-resizing'), true, 'secondary pointer must not abort active primary drag');
  const escEv = await resizer.dispatch('keydown', { key: 'Escape' });
  assert.equal(escEv.propagationStopped, true, 'Escape mid-drag stops propagation so Plan stays open');
  assert.equal(planPane.hidden, false);
  assert.equal(planPane.style['--plan-user-w'], '520px', 'Escape mid-drag reverts uncommitted width');
  assert.equal(h.storage.get('chorus_plan_width'), '520');

  // Keyboard resize (ArrowLeft widens, Shift+ArrowRight narrows, End -> min, Home -> max, Enter & dblclick reset, stationary click preserves saved width).
  await resizer.dispatch('keydown', { key: 'ArrowLeft' });
  assert.equal(planPane.style['--plan-user-w'], '544px');
  await resizer.dispatch('keydown', { key: 'Enter' });
  assert.equal(planPane.style['--plan-user-w'], undefined, 'Enter resets Plan width to responsive default');
  assert.equal(h.storage.has('chorus_plan_width'), false);
  await resizer.dispatch('keydown', { key: 'Home' });
  assert.equal(planPane.style['--plan-user-w'], '752px');
  assert.equal(h.storage.get('chorus_plan_width'), '752');

  // Narrowing viewport to 1100px (maxW 442px) and clicking resizer without moving must NOT clobber saved 752px in localStorage.
  h.window.innerWidth = 1100;
  await h.window.dispatch('resize');
  assert.equal(resizer.getAttribute('aria-valuenow'), '442');
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 17, clientX: 658 });
  await resizer.dispatch('pointerup', { pointerId: 17 });
  assert.equal(h.storage.get('chorus_plan_width'), '752', 'stationary click on clamped viewport must not overwrite saved width');
  await resizer.dispatch('keydown', { key: 'ArrowRight' });
  assert.equal(planPane.style['--plan-user-w'], '418px', 'ArrowRight steps from clamped active width without dead keystroke');

  // At 960px desktop split-pane floor (sidebar 218px, stage floor 440px -> maxW = minW = 302px), stage stays >= 440px.
  h.window.innerWidth = 960;
  await h.window.dispatch('resize');
  assert.equal(resizer.getAttribute('aria-valuemin'), '302');
  assert.equal(resizer.getAttribute('aria-valuemax'), '302');
  assert.equal(resizer.getAttribute('aria-valuenow'), '302');

  h.window.innerWidth = 1440;
  await h.window.dispatch('resize');

  // RTL direction inverts pointer drag and ArrowRight/ArrowLeft widening.
  planPane.setAttribute('dir', 'rtl');
  await resizer.dispatch('pointerdown', { button: 0, pointerId: 18, clientX: 500 });
  await resizer.dispatch('pointermove', { pointerId: 18, clientX: 500 }); // 500 - 0 = 500px in RTL
  await resizer.dispatch('pointerup', { pointerId: 18 });
  assert.equal(planPane.style['--plan-user-w'], '500px');
  await resizer.dispatch('keydown', { key: 'ArrowRight' }); // widens in RTL
  assert.equal(planPane.style['--plan-user-w'], '524px');
  planPane.removeAttribute('dir');

  planPane.getBoundingClientRect = () => ({ left: 688, right: 1440, width: 752, top: 0, bottom: 900, height: 900 });
  await resizer.dispatch('dblclick');
  assert.equal(planPane.style['--plan-user-w'], undefined);
  assert.equal(h.storage.has('chorus_plan_width'), false);
  assert.equal(resizer.getAttribute('aria-valuenow'), '547', 'dblclick reset immediately reports responsive default width (1440 * 0.38 = 547)');

  // Timeline toggle collapses and re-expands #discussion-map while persisting preference.
  const mapToggle = h.byId.get('btn-toggle-map');
  assert.equal(mapToggle.hidden, false);
  assert.equal(mapToggle.getAttribute('aria-expanded'), 'true');
  await mapToggle.click();
  assert.equal(h.byId.get('discussion-map').hidden, true);
  assert.equal(mapToggle.getAttribute('aria-expanded'), 'false');
  assert.equal(h.storage.get('chorus_map_collapsed'), '1');
  await mapToggle.click();
  assert.equal(h.byId.get('discussion-map').hidden, false);
  assert.equal(mapToggle.getAttribute('aria-expanded'), 'true');
  assert.equal(h.storage.has('chorus_map_collapsed'), false);

  // cleanPinHeadline strips leading routing @mentions (including hyphenated handles and @mention-only opening lines).
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@codex @fable-2 UNIFIED SPEC LOCKED — moving to parallel implementation'),
    'UNIFIED SPEC LOCKED — moving to parallel implementation'
  );
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@codex @fable-2\nUNIFIED SPEC LOCKED — moving to parallel implementation'),
    'UNIFIED SPEC LOCKED — moving to parallel implementation'
  );
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@codex @fable-2\n\n# Unified Studio UX Plan\nDetails here'),
    'Unified Studio UX Plan'
  );
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@codex, @fable-2:\nGoal: Ship unified Studio UX | @codex ui/ | Verify: make test'),
    'Ship unified Studio UX'
  );
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@all:\nShip unified Studio UX'),
    'Ship unified Studio UX'
  );
  assert.equal(
    h.window.ChorusStream.cleanPinHeadline('@codex @fable-2'),
    'Channel plan'
  );

  // Discrete exit keeps .plan-surface content mounted until animations finish, and cancels if re-opened mid-close.
  let resolveAnim;
  planPane.getAnimations = () => [{ finished: new Promise((r) => { resolveAnim = r; }) }];
  await h.byId.get('btn-toggle-plan').click(); // close
  assert.equal(planPane.hidden, false, 'stays visible while exit animation runs');
  assert.equal(planPane.getAttribute('data-closing'), '');
  assert.ok(surface.querySelector('.plan-header'), 'keeps Channel Plan content mounted during slide-out');

  // Re-opening mid-animation cancels pending hide.
  await h.byId.get('btn-toggle-plan').click(); // re-open
  assert.equal(planPane.hidden, false);
  assert.equal(planPane.getAttribute('data-closing'), null);
  resolveAnim();
  await h.flush();
  assert.equal(planPane.hidden, false, 'stale close promise must not hide re-opened pane');

  // Switching to an unpinned channel (#general) keeps .plan-surface mounted during slide-out, then clears it once hidden.
  planPane.getAnimations = () => [{ finished: new Promise((r) => { resolveAnim = r; }) }];
  const generalNav = [...h.byId.get('primary-nav').querySelectorAll('button')].find((b) => b.dataset.navKey === 'channel:#general');
  await generalNav.click();
  assert.equal(planPane.hidden, false, 'slides closed smoothly when switching to unpinned channel');
  assert.equal(planPane.getAttribute('data-closing'), '');
  assert.ok(surface.querySelector('.plan-header'), 'does not wipe .plan-surface to blank shell on frame 0');
  resolveAnim();
  await h.flush();
  assert.equal(planPane.hidden, true);
  assert.equal(planPane.getAttribute('data-closing'), null);
  assert.equal(surface.querySelector('.plan-header'), null, 'clears stale pin content once unpinned exit completes');

  // Ultrawide saved widths (> 1800px) and 960px split-floor widths (302px) restore cleanly while sub-minimum (<= 300px) values are ignored.
  const ultra = createWorkspaceHarness({ initialView, initialStorage: [['chorus_plan_width', '1872']] });
  ultra.window.innerWidth = 2560; // maxW = 2560 - 248 - 440 = 1872, defaultW = 900
  await ultra.flush();
  await ultra.byId.get('btn-toggle-plan').click(); // pointer click (detail=1) focuses #plan-pane container, not Close button
  assert.equal(ultra.document.activeElement, ultra.byId.get('plan-pane'));
  assert.equal(ultra.byId.get('plan-pane').style['--plan-user-w'], '1872px');

  const splitFloor = createWorkspaceHarness({ initialView, initialStorage: [['chorus_plan_width', '302']] });
  splitFloor.window.innerWidth = 960;
  await splitFloor.flush();
  await splitFloor.byId.get('btn-toggle-plan').dispatch('click', { detail: 0 }); // keyboard activation focuses Close button
  assert.equal(splitFloor.document.activeElement, splitFloor.byId.get('plan-pane').querySelector('.plan-close-btn'));
  assert.equal(splitFloor.byId.get('plan-pane').style['--plan-user-w'], '302px');

  const subMin = createWorkspaceHarness({ initialView, initialStorage: [['chorus_plan_width', '300']] });
  subMin.window.innerWidth = 1440;
  await subMin.flush();
  await subMin.byId.get('btn-toggle-plan').click();
  assert.equal(subMin.byId.get('plan-pane').style['--plan-user-w'], undefined);
  assert.equal(subMin.byId.get('plan-pane').querySelector('.plan-resizer').getAttribute('aria-valuenow'), '547');
});

test('Timeline and Plan toggles execute in O(1) without rebuilding stream rows, sidebar, or cached SVG/Plan DOM on 240-message channels', async () => {
  const mdBody = [
    '### Investigation on `views_page_test.go:789`',
    '@codex @fable-2 Verified both races under `go test -race ./...`:',
    '- Checked `f1dadf6f`, `c3c8c8d3`, and `6d1e0a47` in `ui/checkpoint/src/app.tsx`.',
    '```go',
    'if openBuild != activeChangeID { loadBuildAndVerifications(activeChangeID) }',
    '```',
  ].join('\n');
  const pinText = 'Goal: Ship unified Studio UX | @codex internal/controlplane | @fable-2 ui/checkpoint | Verify: go test -race ./...';
  const messages = Array.from({ length: 240 }, (_, i) => ({
    seq: i + 1,
    sender: ['raphael', 'agy', 'codex', 'fable-2'][i % 4],
    model: ['human', 'gemini-3.1-pro', 'gpt-5.4', 'claude-opus-4-6'][i % 4],
    human: i % 4 === 0,
    sent_at_ms: 1764360000000 + i * 30_000,
    reply_to: i > 0 ? i : 0,
    text: i === 9 ? pinText : mdBody,
  }));

  const initialView = {
    swarm: 'checkout',
    agents: [
      { handle: 'codex', role: 'Backend', model: 'gpt-5.4', channels: ['#checkout'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'fable-2', role: 'Reviewer', model: 'claude-opus-4-6', channels: ['#checkout'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#checkout',
      head_seq: 240,
      positions: [
        { handle: 'codex', read_seq: 240 },
        { handle: 'fable-2', read_seq: 240 },
      ],
      pin: { seq: 10, sender: 'agy', model: 'gemini-3.1-pro', sent_at_ms: 1764360270000, text: pinText },
      messages,
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView, swarms: ['checkout'] });
  h.window.innerWidth = 2560;
  const mapEl = h.byId.get('discussion-map');
  mapEl.clientWidth = 1040;
  await h.flush();

  const streamEl = h.byId.get('message-stream');
  const detailsEl = h.byId.get('agent-details');
  const navBtnBefore = h.byId.get('primary-nav').querySelector('button');
  const rowsBefore = streamEl.querySelectorAll('article.message-row');
  assert.equal(rowsBefore.length, 240);
  const planEventBtn = streamEl.querySelector('.plan-event-btn');
  assert.equal(planEventBtn.textContent, 'Show plan');
  const mapSvgBefore = mapEl.querySelector('.map-svg');
  const mapScroller = mapEl.querySelector('.map-scroller');
  assert.ok(mapSvgBefore && mapScroller, 'expected initial .map-svg and .map-scroller inside #discussion-map');

  // 1. Opening, closing, and re-opening Plan preserves all 240 message-row DOM nodes, sidebar nav, and cached Plan DOM.
  await h.byId.get('btn-toggle-plan').click(); // first open
  assert.equal(planEventBtn.textContent, 'Hide plan');
  const planHeaderFirst = h.byId.get('plan-pane').querySelector('.plan-header');
  assert.ok(planHeaderFirst);
  assert.ok(h.byId.get('primary-nav').querySelector('button') === navBtnBefore, 'Plan toggle must not rebuild sidebar');
  assert.ok(streamEl.querySelectorAll('article.message-row')[0] === rowsBefore[0], 'Plan toggle must not recreate message rows');
  assert.ok(streamEl.querySelectorAll('article.message-row')[239] === rowsBefore[239]);

  // Opening #agent-details from inside #plan-pane and closing Plan via keyboard dismisses #agent-details cleanly.
  const planMentionBtn = h.byId.get('plan-pane').querySelector('[data-inspect-handle="codex"]');
  assert.ok(planMentionBtn, 'expected @codex mention trigger inside #plan-pane');
  await planMentionBtn.click();
  assert.equal(detailsEl.hidden, false);
  await h.byId.get('plan-pane').querySelector('.plan-close-btn').dispatch('click', { detail: 0 });
  assert.equal(detailsEl.hidden, true, 'closing Plan must dismiss #agent-details anchored inside #plan-pane');
  assert.ok(h.document.activeElement === h.byId.get('btn-toggle-plan'));
  assert.equal(planEventBtn.textContent, 'Show plan');

  // Keyboard activation on inline .plan-event-btn (detail=0) and pinned map dot (Enter) routes focus to .plan-close-btn.
  await planEventBtn.dispatch('click', { detail: 0 });
  assert.equal(planEventBtn.textContent, 'Hide plan');
  assert.ok(h.byId.get('plan-pane').querySelector('.plan-header') === planHeaderFirst, 'cached Plan re-open must reuse rendered surface DOM');
  assert.ok(h.document.activeElement === h.byId.get('plan-pane').querySelector('.plan-close-btn'));
  await h.byId.get('btn-toggle-plan').click(); // close via pointer

  const pinnedDot = mapEl.querySelector('[data-focus-key="map-dot:#checkout:10"]');
  assert.ok(pinnedDot);
  await pinnedDot.dispatch('keydown', { key: 'Enter' });
  assert.ok(h.document.activeElement === h.byId.get('plan-pane').querySelector('.plan-close-btn'));
  await h.byId.get('btn-toggle-plan').click(); // close

  // On desktop resize, an open #agent-details popover anchored in #message-stream repositions cleanly.
  const msgSenderBtn = rowsBefore[2].querySelector('.message-sender-btn');
  let senderLeft = 900;
  msgSenderBtn.getBoundingClientRect = () => ({ top: 240, bottom: 264, left: senderLeft, right: senderLeft + 80, width: 80, height: 24 });
  await msgSenderBtn.click();
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.style.left, '900px');
  senderLeft = 520;
  await h.window.dispatch('resize');
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.style.left, '520px', 'resize repositions #agent-details beside shifted #message-stream trigger');
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(detailsEl.hidden, true);

  // On < 960px sheet viewports, opening modal Plan sheet dismisses #agent-details anchored in inert #sidebar.
  h.window.innerWidth = 820;
  await h.window.dispatch('resize');
  await h.byId.get('team-list').querySelector('.team-row-btn').click();
  assert.equal(detailsEl.hidden, false);
  await h.byId.get('btn-toggle-plan').dispatch('click', { detail: 0 });
  assert.equal(detailsEl.hidden, true, 'modal Plan sheet must dismiss #agent-details anchored behind inert backdrop');
  await h.byId.get('btn-toggle-plan').click();
  h.window.innerWidth = 2560;
  await h.window.dispatch('resize');

  // 2. Timeline collapse supports discrete [data-closing] exit animation, mid-close cancellation, popover dismissal, and horizontal scrollLeft + SVG reuse.
  await mapEl.querySelector('[data-focus-key="map-lane:codex"]').click();
  assert.equal(detailsEl.hidden, false);
  mapScroller.scrollLeft = 420;
  await mapScroller.dispatch('scroll');

  let resolveMapAnim;
  mapEl.getAnimations = () => [{ finished: new Promise((r) => { resolveMapAnim = r; }) }];
  await h.byId.get('btn-toggle-map').click(); // start collapse
  assert.equal(detailsEl.hidden, true, 'collapsing Timeline must dismiss #agent-details anchored inside #discussion-map');
  assert.equal(mapEl.hidden, false, 'stays visible while collapse animation runs');
  assert.equal(mapEl.getAttribute('data-closing'), '');
  assert.equal(mapEl.inert, true);

  await h.byId.get('btn-toggle-map').click(); // re-expand mid-collapse
  assert.equal(mapEl.hidden, false);
  assert.equal(mapEl.getAttribute('data-closing'), null);
  assert.equal(mapEl.inert, false);
  resolveMapAnim();
  await h.flush();
  assert.equal(mapEl.hidden, false, 'cancelled collapse promise must not hide re-expanded timeline');
  assert.equal(mapScroller.scrollLeft, 420, 'preserves manual horizontal scrollLeft across Timeline collapse/expand');

  const mapSvgSteady = mapEl.querySelector('.map-svg');
  assert.ok(mapSvgSteady);
  mapEl.getAnimations = () => [];
  await h.byId.get('btn-toggle-map').click(); // synchronous collapse
  assert.equal(mapEl.hidden, true);
  mapScroller.scrollLeft = 0; // simulate browser resetting scrollLeft while display: none
  await h.byId.get('btn-toggle-map').click(); // cached expand
  assert.equal(mapEl.hidden, false);
  assert.ok(mapEl.querySelector('.map-svg') === mapSvgSteady, 'Timeline collapse+expand must keep exact .map-svg node');
  assert.equal(mapScroller.scrollLeft, 420, 'restores saved horizontal scrollLeft after display: none reset');
  assert.ok(streamEl.querySelectorAll('article.message-row')[239] === rowsBefore[239], 'Timeline toggle must not recreate message rows');

  // 3. Appending turn #241 via live ETag poll keeps all 240 existing message-row nodes mounted in place.
  const view241 = structuredClone(initialView);
  view241.channels[0].head_seq = 241;
  view241.channels[0].messages.push({
    seq: 241,
    sender: 'codex',
    model: 'gpt-5.4',
    human: false,
    sent_at_ms: 1764360000000 + 240 * 30_000,
    reply_to: 240,
    text: 'Appended turn #241',
  });
  h.pushLiveView(view241, '"v-241"');
  await h.flush();
  const rowsAfter241 = streamEl.querySelectorAll('article.message-row');
  assert.equal(rowsAfter241.length, 241);
  assert.ok(rowsAfter241[0] === rowsBefore[0], 'live append must preserve existing row #1 node');
  assert.ok(rowsAfter241[239] === rowsBefore[239], 'live append must preserve existing row #240 node');
});

test('a member that expired or left shows as one quiet line in the stream and stays out of the discussion map', async () => {
  const lastSeenUnix = Math.floor(Date.now() / 1000) - 8 * 60;
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'lead', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: lastSeenUnix + 480, watching_on_this_server: true },
      { handle: 'qa', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: lastSeenUnix + 480, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 5,
      positions: [],
      messages: [
        { seq: 1, sender: 'lead', sent_at_ms: 1000, text: 'Who owns the store?' },
        { seq: 2, sender: 'api', model: 'gpt-5.4', sent_at_ms: 2000, text: 'I do.' },
        { seq: 3, sender: 'api', model: 'gpt-5.4', sent_at_ms: 3000, text: 'api expired', gone: 'expired', last_seen_unix: lastSeenUnix },
        { seq: 4, sender: 'db', model: 'gpt-5.4', sent_at_ms: 4000, text: 'db left #passkeys', gone: 'left', last_seen_unix: lastSeenUnix },
        { seq: 5, sender: 'qa', sent_at_ms: 5000, reply_to: 3, text: 'I can take the store.' },
      ],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  const rows = h.byId.get('message-stream').querySelectorAll('article.message-row');
  assert.equal(rows.length, 5);
  assert.ok(rows[0].querySelector('.agent-avatar'), 'an ordinary message row has an avatar');
  assert.equal(rows[2].classList.contains('is-departure-event'), true);
  assert.equal(rows[2].querySelector('.plan-event-author')?.textContent, '@api');
  assert.equal(rows[2].querySelector('.plan-event-summary')?.textContent, 'expired · last seen 8m ago');
  assert.equal(rows[3].querySelector('.plan-event-author')?.textContent, '@db');
  assert.equal(rows[3].querySelector('.plan-event-summary')?.textContent, 'left #passkeys');
  for (const row of [rows[2], rows[3]]) {
    assert.equal(row.querySelector('.agent-avatar'), null, 'the member did not write the line');
    assert.equal(row.querySelector('.message-actions'), null, 'there is nobody to reply to');
  }

  // A reply to the line quotes what happened, without repeating the handle.
  assert.equal(rows[4].querySelector('.parent-quote-sender')?.textContent, '@api');
  assert.equal(rows[4].querySelector('.message-parent-excerpt')?.textContent, 'expired · last seen 8m ago');

  // The map draws the three messages people and agents wrote, and no lane for
  // @db, whose only trace in the channel is the line about its leaving.
  const mapEl = h.byId.get('discussion-map');
  assert.equal(mapEl.querySelectorAll('.map-dot').length, 3);
  assert.equal(mapEl.querySelector('[data-focus-key="map-dot:#passkeys:3"]'), null);
  assert.equal(mapEl.querySelectorAll('.map-lane-actor').length, 3);
});

test('handles that differ only by case are different people everywhere the dashboard decides who someone is', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'Sam', model: 'human', role: 'release manager', channels: ['#notes'], last_seen_unix: 100 },
      { handle: 'sam', model: 'human', channels: ['#notes'], last_seen_unix: 90 },
      { handle: 'Codex', model: 'gpt-5.4', channels: ['#notes'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'codex', model: 'gpt-5.4', role: 'reviewer', channels: ['#notes'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#notes', head_seq: 1, pin: null,
      positions: ['Codex', 'Sam', 'codex', 'sam'].map((handle) => ({ handle, read_seq: 1, behind: 0, mentioned: false })),
      messages: [{ seq: 1, sender: 'Sam', human: true, sent_at_ms: 1000, text: 'The release notes are ready for review.' }],
    }],
    inboxes: [{ recipient: 'codex', head_seq: 1, read_seq: 1, messages: [
      { seq: 1, sender: 'Sam', human: true, sent_at_ms: 2000, text: 'Ship the notes once sam approves.' },
    ] }],
  };
  const h = createWorkspaceHarness({ initialView: structuredClone(initialView), handle: 'sam' });
  await h.flush();
  const streamEl = h.byId.get('message-stream');
  const waiting = () => streamEl.querySelector('.waiting-row');
  const textarea = h.byId.get('send-text');
  const send = async (text) => {
    textarea.value = text;
    await textarea.dispatch('input');
    await textarea.dispatch('keydown', { key: 'Enter' });
    await h.flush();
  };

  // The roster lists Sam, another person, whose details offer a direct message.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:Sam"]').click();
  assert.ok(h.byId.get('agent-details').querySelector('[data-focus-key="dm:Sam"]'));

  // Sam's conversation with codex is not sam's: it is read-only.
  await h.byId.get('dm-nav').querySelector('[data-nav-key="dm:Sam↔codex"]').click();
  await h.flush();
  assert.match(nodeText(h.byId.get('dm-nav').querySelector('[data-nav-key="dm:Sam↔codex"]')), /@Sam ↔ @codex/);
  assert.equal(h.byId.get('active-subtitle').textContent, 'You are not in this conversation');
  assert.equal(h.byId.get('composer-row').hidden, true);

  // sam's direct conversation with Sam names Sam's role.
  await h.window.ChorusUI.actions.composeDM('Sam');
  await h.flush();
  assert.equal(h.byId.get('active-subtitle').textContent, 'release manager');

  // A reply to Sam's post waits for Sam.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]').click();
  await h.flush();
  await streamEl.querySelector('[data-focus-key="reply:#notes:1"]').click();
  await send('Approved.');
  assert.equal(h.posted.at(-1).reply_to, 1);
  assert.match(waiting()?.textContent || '', /Waiting for @Sam/);

  // A direct message to Codex waits for Codex: codex is another agent.
  await h.window.ChorusUI.actions.composeDM('Codex');
  await send('Can you rebase?');
  assert.equal(h.posted.at(-1).to, '@Codex');
  const other = structuredClone(h.window.ChorusUI.state.view);
  other.inboxes.push({ recipient: 'sam', head_seq: 1, read_seq: 0, messages: [
    { seq: 1, sender: 'codex', sent_at_ms: 60000, text: 'Not mine.' },
  ] });
  h.pushLiveView(other, '"codex-replied"');
  await h.flush();
  assert.match(waiting()?.textContent || '', /Waiting for @Codex/);
  const replied = structuredClone(other);
  replied.inboxes.find((ib) => ib.recipient === 'sam').messages.push({ seq: 2, sender: 'Codex', sent_at_ms: 61000, text: 'Rebased.' });
  h.pushLiveView(replied, '"Codex-replied"');
  await h.flush();
  assert.equal(waiting(), null);
  h.window.ChorusUI.state.pollAbort?.abort();

  // Two people, Sam and sam, are in the swarm, so a browser that uses alex
  // elsewhere keeps alex instead of taking over one of them.
  const visitor = createWorkspaceHarness({ initialView: structuredClone(initialView), handle: 'alex' });
  await visitor.flush();
  await visitor.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]').click();
  visitor.byId.get('send-text').value = 'Hello from alex.';
  await visitor.byId.get('send-text').dispatch('input');
  await visitor.byId.get('send-text').dispatch('keydown', { key: 'Enter' });
  await visitor.flush();
  assert.equal(visitor.posted.at(-1).sender, 'alex');
  visitor.window.ChorusUI.state.pollAbort?.abort();

  // A browser that uses sam elsewhere, in a swarm whose only person is Sam,
  // continues as Sam, as it would for any other single person there.
  const onlySam = structuredClone(initialView);
  onlySam.agents = onlySam.agents.filter((a) => a.handle !== 'sam');
  onlySam.channels[0].positions = onlySam.channels[0].positions.filter((p) => p.handle !== 'sam');
  const returning = createWorkspaceHarness({ initialView: onlySam, handle: 'sam' });
  await returning.flush();
  await returning.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]').click();
  returning.byId.get('send-text').value = 'Back again.';
  await returning.byId.get('send-text').dispatch('input');
  await returning.byId.get('send-text').dispatch('keydown', { key: 'Enter' });
  await returning.flush();
  assert.equal(returning.posted.at(-1).sender, 'Sam');
  returning.window.ChorusUI.state.pollAbort?.abort();
});

test('waiting for an answer continues past the line about another member leaving and ends on a real reply', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'codex', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'ops', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 1,
      positions: [
        { handle: 'codex', read_seq: 1, behind: 0, mentioned: false },
        { handle: 'ops', read_seq: 1, behind: 0, mentioned: false },
      ],
      pin: null,
      messages: [{ seq: 1, sender: 'codex', sent_at_ms: 1000, text: '@you Ready for instructions?' }],
    }],
    inboxes: [],
  };

  const h = createWorkspaceHarness({ initialView });
  await h.flush();
  const textarea = h.byId.get('send-text');
  textarea.value = '@codex keep the existing session cookie.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  const streamEl = h.byId.get('message-stream');
  assert.match(streamEl.querySelector('.waiting-row')?.textContent || '', /Waiting for @codex/);

  // @ops leaves the channel before @codex answers: the person is still waiting.
  const leftView = structuredClone(initialView);
  const sentSeq = leftView.channels[0].messages.at(-1).seq;
  leftView.channels[0].messages.push({
    seq: sentSeq + 1, sender: 'ops', model: 'gpt-5.4', sent_at_ms: Date.now(),
    text: 'ops left #passkeys', gone: 'left', last_seen_unix: Math.floor(Date.now() / 1000),
  });
  h.pushLiveView(leftView, '"v-left"');
  await h.flush();
  assert.equal(streamEl.querySelector('.is-departure-event .plan-event-summary')?.textContent, 'left #passkeys');
  assert.match(streamEl.querySelector('.waiting-row')?.textContent || '', /Waiting for @codex/);

  const repliedView = structuredClone(leftView);
  repliedView.channels[0].messages.push({ seq: sentSeq + 2, sender: 'codex', sent_at_ms: Date.now(), text: 'Keeping it.' });
  h.pushLiveView(repliedView, '"v-replied"');
  await h.flush();
  assert.equal(streamEl.querySelector('.waiting-row'), null);
});

test('the roster keeps unread mentions visible and folds other departed agents', async () => {
  const now = Date.now();
  const nowUnix = Math.floor(now / 1000);
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      {
        handle: 'api', role: 'API Engineer', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: nowUnix - 180,
        watching_on_this_server: false, unread_mentions: 1, oldest_unread_mention_ms: now - 14 * 60000,
        wake_problem: 'no_wake_route',
      },
      {
        handle: 'db', role: 'Database Specialist', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: nowUnix,
        watching_on_this_server: true, unread_mentions: 3, oldest_unread_mention_ms: now - 2 * 3600000,
        wake_problem: 'signalled_not_reading',
      },
      {
        handle: 'lead', role: 'Tech Lead', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: nowUnix,
        watching_on_this_server: true, unread_mentions: 0,
      },
    ],
    // The server sorts by handle; the roster puts the most recent departure first.
    departed: [
      {
        handle: 'aux', gone: 'expired', last_seen_unix: nowUnix - 8 * 3600, role: 'QA Engineer', model: 'gpt-5.4',
        unread_mentions: 6, oldest_unread_mention_ms: now - 7 * 3600000,
      },
      { handle: 'ops', gone: 'left', last_seen_unix: nowUnix - 22 * 60, unread_mentions: 0 },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 1,
      positions: [],
      messages: [{ seq: 1, sender: 'lead', sent_at_ms: 1000, text: 'Who owns the store?' }],
    }],
    inboxes: [],
  };

  let elapsed = 0;
  const h = createWorkspaceHarness({ initialView, now: () => now + elapsed });
  await h.flush();

  const team = h.byId.get('team-list');
  const teamRows = () => [...team.querySelectorAll('.team-item')];
  const handles = () => teamRows().map((row) => row.querySelector('.team-handle').textContent);
  const toggle = () => team.querySelector('[aria-controls="team-departed"]');
  const rows = teamRows();
  const lines = (row) => [...row.querySelectorAll('.team-role')].map((node) => node.textContent);
  const status = (row) => row.querySelector('.team-status').getAttribute('title');
  assert.deepEqual(handles(), ['@api', '@db', '@lead', '@aux']);
  assert.deepEqual(rows.map((row) => row.classList.contains('is-departed')), [false, false, false, true]);
  // The wake diagnosis stays visible beside the unread count's own line.
  assert.deepEqual(lines(rows[0]), ['1 unread mention · 14m', 'no Chorus watch running']);
  assert.deepEqual(lines(rows[1]), ['3 unread mentions · 2h', 'notified, messages unread']);
  assert.equal(rows[1].querySelector('.team-role').getAttribute('title'), '3 unread mentions · oldest 2h ago');
  assert.deepEqual(lines(rows[2]), ['Tech Lead']);
  assert.deepEqual(lines(rows[3]), ['expired · last seen 8h ago', '6 unread mentions · 7h']);
  assert.equal(status(rows[0]), 'Present · registered · no Chorus watch running');
  assert.equal(status(rows[1]), 'Present · listening for messages · notified, messages unread');
  assert.equal(status(rows[3]), 'Not present (expired)');
  assert.equal(toggle().textContent, '1 gone');
  assert.equal(toggle().getAttribute('aria-expanded'), 'false');
  assert.equal(team.querySelector('#team-departed').hidden, true);

  toggle().focus();
  await toggle().click();
  assert.equal(toggle().getAttribute('aria-expanded'), 'true');
  assert.equal(h.document.activeElement, toggle());
  assert.equal(team.querySelector('#team-departed').hidden, false);
  assert.deepEqual(handles(), ['@api', '@db', '@lead', '@aux', '@ops']);
  assert.deepEqual(lines(teamRows()[4]), ['left · last seen 22m ago']);

  // The card of a present agent that is not listening says what present
  // means, and what the agent has not read.
  const details = h.byId.get('agent-details');
  const facts = () => {
    const terms = [...details.querySelectorAll('dt')].map((node) => node.textContent);
    const values = [...details.querySelectorAll('dd')].map((node) => node.textContent);
    return Object.fromEntries(terms.map((term, i) => [term, values[i]]));
  };
  await h.byId.get('team-list').querySelector('[data-focus-key="team:api"]').click();
  assert.equal(facts().Status, 'Present · registered · last seen 3m ago · no Chorus watch running');
  assert.equal(facts()['Not read'], '1 unread mention · 14m ago');
  assert.equal(details.querySelector('.agent-wake-help code')?.textContent, 'chorus watch api -wait 24h');
  await h.byId.get('team-list').querySelector('[data-focus-key="team:db"]').click();
  assert.equal(facts().Status, 'Present · listening for messages · notified, messages unread');
  assert.equal(details.querySelector('.agent-wake-help'), null);
  await h.byId.get('team-list').querySelector('[data-focus-key="team:lead"]').click();
  assert.equal(facts().Status, 'Present · listening for messages');
  assert.equal('Not read' in facts(), false);

  // The card of a departed agent keeps its role and model.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:aux"]').click();
  assert.equal(facts().Status, 'Not present (expired) · last seen 8h ago');
  assert.equal(facts()['Not read'], '6 unread mentions · oldest 7h ago');
  assert.equal(facts().Model, 'gpt-5.4');
  assert.equal(details.querySelector('.agent-role')?.textContent, 'QA Engineer');
  await h.byId.get('team-list').querySelector('[data-focus-key="team:ops"]').click();
  assert.equal(facts().Status, 'Not present (left) · last seen 22m ago');

  // A quiet swarm sends nothing new, and the ages still move on: each poll
  // that ends unchanged redraws them.
  elapsed = 60000;
  h.answerUnchanged();
  await h.flush();
  assert.deepEqual(lines(teamRows()[0]), ['1 unread mention · 15m', 'no Chorus watch running']);
  assert.deepEqual(lines(teamRows()[4]), ['left · last seen 23m ago']);
  assert.equal(facts().Status, 'Not present (left) · last seen 23m ago', 'the open card follows');
  assert.equal(toggle().getAttribute('aria-expanded'), 'true', 'a poll preserves the disclosure');

  toggle().focus();
  await toggle().click();
  assert.equal(toggle().getAttribute('aria-expanded'), 'false');
  assert.equal(h.document.activeElement, toggle());
  assert.deepEqual(handles(), ['@api', '@db', '@lead', '@aux']);

  const noUnread = structuredClone(initialView);
  noUnread.departed[0].unread_mentions = 0;
  delete noUnread.departed[0].oldest_unread_mention_ms;
  h.pushLiveView(noUnread, '"no-unread"');
  await h.flush();
  assert.equal(toggle().textContent, '2 gone');
  assert.equal(h.document.activeElement, toggle(), 'a poll preserves focus on the disclosure');
  assert.deepEqual(handles(), ['@api', '@db', '@lead']);

  h.pushLiveView({ ...noUnread, departed: [] }, '"no-departures"');
  await h.flush();
  assert.equal(toggle(), null);
});

test('a channel whose history holds stored messages that could not be decoded says so in one quiet line above the oldest message', async () => {
  const viewWith = (undecoded, headSeq) => ({
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'lead', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: headSeq,
      positions: [],
      undecoded,
      messages: [
        { seq: 1, sender: 'lead', sent_at_ms: 1000, text: 'Who owns the store?' },
        { seq: 2, sender: 'api', sent_at_ms: 2000, text: 'I do.' },
        { seq: 3, sender: 'lead', sent_at_ms: 3000, text: 'Thanks.' },
      ].slice(0, headSeq),
    }],
    inboxes: [{
      recipient: 'lead',
      head_seq: 1,
      read_seq: 0,
      behind: 1,
      messages: [{ seq: 1, sender: 'api', sent_at_ms: 1500, text: 'Ping.' }],
    }],
  });

  const h = createWorkspaceHarness({ initialView: viewWith(1, 2) });
  await h.flush();
  const streamEl = h.byId.get('message-stream');

  // The line belongs to the channel: a direct conversation does not show it.
  h.window.ChorusUI.actions.selectTarget({ kind: 'dm', pairKey: 'api↔lead', a: 'api', b: 'lead' });
  await h.flush();
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 1);
  assert.equal(streamEl.querySelector('.stream-note'), null);
  h.window.ChorusUI.actions.selectTarget({ kind: 'channel', name: '#passkeys' });
  await h.flush();

  const note = streamEl.children[0];
  assert.equal(note.className, 'stream-note');
  assert.equal(note.textContent, '1 message could not be shown');
  assert.equal(note.title, 'Chorus skipped 1 stored entry it could not decode; the rest of the conversation is unaffected.');
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 2, 'every message that could be decoded is still shown');

  // A new message keeps the same line in place; only the number changing rebuilds it.
  h.pushLiveView(viewWith(1, 3), '"one-more-message"');
  await h.flush();
  assert.equal(streamEl.children[0], note);
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 3);

  h.pushLiveView(viewWith(3, 3), '"three-undecoded"');
  await h.flush();
  assert.equal(streamEl.children[0].textContent, '3 messages could not be shown');
  assert.equal(streamEl.children[0].title, 'Chorus skipped 3 stored entries it could not decode; the rest of the conversation is unaffected.');

  // Once the entries have aged out of the history the line is gone.
  h.pushLiveView(viewWith(0, 3), '"none-undecoded"');
  await h.flush();
  assert.equal(streamEl.querySelector('.stream-note'), null);
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 3);

  // A channel in which no stored entry could be decoded has no message to
  // show: the line stands above the empty conversation and the person can
  // still write there.
  h.pushLiveView(viewWith(3, 0), '"nothing-decoded"');
  await h.flush();
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 0);
  assert.equal(streamEl.children[0].className, 'stream-note');
  assert.equal(streamEl.children[0].textContent, '3 messages could not be shown');
  assert.equal(h.byId.get('composer-dock').hidden, false);
  assert.equal(h.byId.get('send-target').value, '#passkeys');
});

test('the timeline tells long names apart, follows the messages on screen, and its toggles match', async () => {
  // Two generated handles of the longest allowed length that differ only in
  // their middle, and for each a twin that differs only at the end.
  const midA = 'worker-2f4c1a0e9b3d-5d6e7f8a9b0c';
  const midB = `${midA.slice(0, 15)}x${midA.slice(16)}`;
  const endC = `${midA.slice(0, 31)}d`;
  const endD = `${midB.slice(0, 31)}d`;
  const named = [midA, midB, endC, endD];
  const senders = [...named, 'dana'];
  const baseMs = Date.UTC(2026, 10, 28, 16, 0, 0);
  const messages = Array.from({ length: 60 }, (_, i) => ({
    seq: i + 1,
    sender: senders[i % senders.length],
    human: senders[i % senders.length] === 'dana',
    sent_at_ms: baseMs + i * 30_000,
    text: i === 0 ? 'Goal: Ship the parser | @codex parser.go | Verify: go test ./...' : `Turn ${i + 1}`,
  }));
  const initialView = {
    swarm: 'passkey-rollout',
    agents: named.map((handle) => ({
      handle, model: 'gpt-5.4', channels: ['#build'], last_seen_unix: 100, watching_on_this_server: true,
    })),
    channels: [{ name: '#build', head_seq: 60, positions: [], pin: null, messages }],
    inboxes: [],
  };
  const openAt = async (width) => {
    const harness = createWorkspaceHarness({ initialView, hash: '#target=%23build' });
    harness.byId.get('discussion-map').clientWidth = width;
    await harness.flush();
    return harness;
  };
  const laneLabels = (mapEl) => new Map(mapEl.querySelectorAll('.map-lane-actor').map((actor) => [
    actor.querySelector('title').textContent,
    actor.querySelector('.map-lane-label').textContent,
  ]));

  // The participant column grows past its old 132px to fit, and a name that
  // still does not fit loses characters, keeping the ones that tell it apart:
  // from its middle on a wide timeline, or, on a narrow one where both ends
  // are shared, everything but a middle part no other name has. The full
  // name stays in the row's tooltip.
  for (const width of [1000, 390]) {
    const lanes = laneLabels((await openAt(width)).byId.get('discussion-map'));
    const shown = named.map((handle) => lanes.get(`@${handle}`));
    assert.equal(new Set(shown).size, 4, `labels must differ at ${width}px: ${shown.join(' | ')}`);
    for (const label of shown) {
      assert.ok(label.includes('…') && label.length < midA.length, label);
    }
    assert.equal(lanes.get('@dana'), '@dana');
  }
  const h = await openAt(1000);
  const mapEl = h.byId.get('discussion-map');
  assert.ok(Number(mapEl.querySelector('.map-rail svg').getAttribute('width')) > 132);

  // Scrolled back in the stream, the timeline marks the messages on screen
  // (#21 to #30 here) and scrolls to keep them in view. It scrolls only when
  // those messages change, so a live update leaves a timeline the reader
  // moved alone. Back at the newest message the marks fade away and the
  // timeline returns to its newest end.
  const streamEl = h.byId.get('message-stream');
  const rows = streamEl.querySelectorAll('article.message-row');
  streamEl.getBoundingClientRect = () => ({ top: 0, bottom: 400, left: 0, right: 800, width: 800, height: 400 });
  rows.forEach((row, i) => {
    row.getBoundingClientRect = () => ({ top: (i - 20) * 40, bottom: (i - 19) * 40, left: 0, right: 800, width: 800, height: 40 });
  });
  const scroller = mapEl.querySelector('.map-scroller');
  const plotW = Number(scroller.dataset.plotWidth);
  const startLeft = scroller.scrollLeft;
  const follow = (pinnedToBottom) => h.window.ChorusStream.syncMapToStream({ discussionMapEl: mapEl, streamEl }, {
    selectedTarget: { kind: 'channel', name: '#build' }, pinnedToBottom, mapCollapsed: false,
  });
  const band = mapEl.querySelector('.map-view-band');
  const ring = mapEl.querySelector('.map-view-ring');

  follow(false);
  assert.ok(band.classList.contains('is-shown') && ring.classList.contains('is-shown'));
  const bandX = Number(band.getAttribute('x'));
  const bandW = Number(band.getAttribute('width'));
  assert.ok(scroller.scrollLeft < startLeft, 'the timeline scrolls back to the messages on screen');
  assert.ok(bandX >= scroller.scrollLeft && bandX + bandW <= scroller.scrollLeft + plotW);
  assert.ok(bandW > 9 * 28 && bandW < 11 * 28, `the band covers ten messages, not ${bandW}px`);

  scroller.scrollLeft = 40;
  follow(false);
  assert.equal(scroller.scrollLeft, 40, 'a live update leaves the timeline where the reader put it');

  follow(true);
  assert.ok(!band.classList.contains('is-shown') && !ring.classList.contains('is-shown'));
  assert.equal(scroller.scrollLeft, startLeft, 'back at the newest message, the timeline shows its newest end');
  scroller.scrollLeft = 40;
  follow(true);
  assert.equal(scroller.scrollLeft, 40, 'staying at the newest message leaves the timeline alone');

  // Both toggles state whether their pane is open the same way, and Plan
  // appears only once the channel has a plan.
  const mapBtn = h.byId.get('btn-toggle-map');
  const planBtn = h.byId.get('btn-toggle-plan');
  assert.equal(mapBtn.getAttribute('aria-expanded'), 'true');
  assert.equal(mapBtn.title, 'Hide timeline');
  await mapBtn.click();
  assert.equal(mapBtn.getAttribute('aria-expanded'), 'false');
  assert.equal(mapBtn.title, 'Show timeline');
  assert.equal(planBtn.hidden, true);
  h.pushLiveView({ ...initialView, channels: [{ ...initialView.channels[0], pin: messages[0] }] });
  await h.flush();
  assert.equal(planBtn.hidden, false);
  assert.equal(planBtn.getAttribute('aria-expanded'), 'false');
  assert.equal(planBtn.title, 'Show plan');
  await planBtn.click();
  assert.equal(planBtn.getAttribute('aria-expanded'), 'true');
  assert.equal(planBtn.title, 'Hide plan');
});
