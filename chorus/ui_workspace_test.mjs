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
const catchUpSource = await readFile(new URL('./ui/catch-up.js', import.meta.url), 'utf8');
const appSource = await readFile(new URL('./ui/app.js', import.meta.url), 'utf8');
const agentLaunchSource = await readFile(new URL('./ui/agent-launch.js', import.meta.url), 'utf8');
const workspaceHTML = await readFile(new URL('./ui/index.html', import.meta.url), 'utf8');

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

// unseenCounter supplies a private conversation count and its exact entries.
function unseenCounter(source, oldest, count, peer) {
  const position = { source, generation: `generation-${source}` };
  if (peer) position.peer = peer;
  const unseen = Array.from({ length: count }, (_, i) => {
    const seq = oldest + i;
    return { seq, anchor: `${1000 * seq}-0` };
  });
  return { position, oldest_seq: oldest, count, unseen };
}

// createWorkspaceHarness boots marked.umd.js, stream.js, and app.js inside an
// isolated vm context with deterministic fetch/long-poll control.
function createWorkspaceHarness({ initialView, swarms = ['passkey-rollout'], viewsBySwarm = null, handle = '', hash = '', conflictSender = '', reducedMotion = false, initialStorage = [], draftStorage = new Map(), now = null, paintFrames = false, agentLaunchFetch, departureFetch } = {}) {
  let currentView = initialView;
  let currentEtag = '"v1"';
  const posted = [];
  // forgetRequests lists the body of each forget request, and confirmations
  // the questions the page asked before sending one. forgetReply decides the
  // server's answer, and confirmAnswer the person's.
  const forgetRequests = [];
  const confirmations = [];
  let forgetReply = (handles) => ({ ok: true, status: 200, async json() { return { forgotten: handles }; } });
  let confirmAnswer = true;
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
        relatedTarget: init.relatedTarget ?? null,
        clientX: Number(init.clientX) || 0,
        clientY: Number(init.clientY) || 0,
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
      await this[`on${type}`]?.(ev);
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
        if (typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean' || item === null || item === undefined) {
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
    dispatchSync(type, init = {}) {
      let stopped = false;
      const ev = {
        type,
        target: init.target || this,
        currentTarget: this,
        relatedTarget: init.relatedTarget ?? null,
        stopPropagation() { stopped = true; },
      };
      let cur = this;
      while (cur && !stopped) {
        ev.currentTarget = cur;
        for (const cb of [...(cur._listeners?.get(type) || [])]) cb(ev);
        cur = init.bubbles ? cur.parentElement : null;
      }
      if (init.bubbles && !stopped) {
        for (const cb of [...(documentListeners.get(type) || [])]) cb(ev);
      }
    }
    focus() {
      const prev = document.activeElement;
      if (prev === this) return;
      document.activeElement = this;
      if (prev && typeof prev.dispatchSync === 'function') {
        prev.dispatchSync('focusout', { target: prev, relatedTarget: this, bubbles: true });
      }
      this.dispatchSync('focusin', { target: this, relatedTarget: prev, bubbles: true });
    }
    blur() {
      if (document.activeElement !== this) return;
      document.activeElement = null;
      this.dispatchSync('focusout', { target: this, relatedTarget: null, bubbles: true });
    }
    select() {}
    showModal() { this.open = true; }
    show() { this.open = true; }
    close() { this.open = false; }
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
    makeId('button', 'nav-conversations', { hidden: true }),
    makeId('div', 'channel-section', { hidden: true }),
    makeId('nav', 'primary-nav'),
    dmSection,
    makeId('h2', 'team-heading'),
    makeId('button', 'btn-forget-inactive', { hidden: true }),
    makeId('p', 'team-forget-status', { hidden: true }),
    makeId('ul', 'team-list'),
    makeId('button', 'theme-toggle'),
  );
  const stageColumn = makeId('div', 'stage-column');
  const composerDock = makeId('footer', 'composer-dock');
  const composerCard = makeId('div', 'composer-card');
  const composerForm = makeId('form', 'composer-form');
  const links = makeId('div', 'question-links', { hidden: true });
  links.append(makeId('button', 'question-link'), makeId('nav', 'question-list', { hidden: true }));
  const catchUp = makeId('div', 'catch-up-action', { hidden: true });
  const catchUpPanel = makeId('section', 'catch-up-panel', { hidden: true });
  catchUpPanel.append(makeId('div', 'catch-up-options'), makeId('p', 'catch-up-feedback'));
  catchUp.append(makeId('button', 'btn-catch-up'), catchUpPanel, makeId('span', 'catch-up-sent'));
  stageColumn.append(catchUp);
  stageColumn.append(links);
  composerDock.append(composerCard);
  stageColumn.append(
    makeId('button', 'btn-open-sidebar'),
    makeId('span', 'mobile-attention-dot', { hidden: true }),
    makeId('span', 'conversation-kind', { hidden: true }),
    makeId('button', 'open-conversations', { hidden: true }),
    makeId('section', 'conversations', { hidden: true }),
    makeId('div', 'conversation-filters', { hidden: true }),
    makeId('div', 'filter-anchor', { hidden: true }),
    makeId('div', 'filter-chip', { hidden: true }),
    makeId('div', 'search-chip', { hidden: true }),
    makeId('div', 'conversation-list'),
    makeId('h1', 'active-title'),
    makeId('span', 'active-subtitle'),
    makeId('div', 'member-filter', { hidden: true }),
    makeId('button', 'btn-toggle-map', { hidden: true }),
    makeId('button', 'btn-toggle-plan', { hidden: true }),
    makeId('section', 'discussion-map', { hidden: true }),
    makeId('div', 'message-stream'),
    makeId('button', 'btn-jump-latest', { hidden: true }),
    makeId('div', 'send-failures'),
    composerDock,
  );
  byId.get('filter-anchor').append(makeId('button', 'filter-button'), makeId('div', 'filter-menu', { hidden: true }));
  if (agentLaunchFetch) {
    assert.match(workspaceHTML, /<button\b[^>]*\bid="add-channel-agent"[^>]*\bhidden\b/);
    stageColumn.append(makeId('button', 'add-channel-agent', { hidden: true }));
  }
  const sendtoPopover = makeId('div', 'sendto-popover', { hidden: true });
  sendtoPopover.append(
    makeId('input', 'sendto-filter'),
    makeId('ul', 'sendto-list'),
  );
  const composerSendto = makeId('div', 'composer-sendto', { hidden: true });
  composerSendto.append(
    makeId('button', 'btn-sendto-trigger'),
    makeId('button', 'btn-sendto-clear', { hidden: true }),
    sendtoPopover,
  );
  composerCard.append(composerSendto, composerForm);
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
    body: root,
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
  const mediaQueries = new Set();
  const window = {
    confirm(question) {
      confirmations.push(question);
      return confirmAnswer;
    },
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
      if (type === 'resize') {
        for (const mq of mediaQueries) {
          const next = mq.eval();
          if (next !== mq.matches) {
            mq.matches = next;
            for (const fn of mq.listeners) await fn({ matches: next });
          }
        }
      }
      for (const cb of windowListeners.get(type) || []) {
        await cb(ev);
      }
    },
    matchMedia(query = '') {
      const q = String(query);
      const evalQuery = () => (q.includes('prefers-reduced-motion')
        ? Boolean(reducedMotion)
        : q.includes('max-width: 767px')
          ? window.innerWidth <= 767
          : q.includes('dark'));
      const mq = {
        matches: evalQuery(),
        eval: evalQuery,
        listeners: [],
        addEventListener(type, fn) {
          if (type === 'change') mq.listeners.push(fn);
        },
      };
      mediaQueries.add(mq);
      return mq;
    },
  };

  let pendingLongPolls = [];
  // heldPost, while set, makes the POST of a message wait until the test
  // releases it, so a test can act while a send is still under way.
  let heldPost = null;
  // heldView, while set, makes every view request wait the same way, so a
  // test can act between a send and the view that shows it.
  let heldView = null;
  // failingViews, while set, makes every view request fail the way an
  // unreachable server does.
  let failingViews = false;
  let heldAcknowledgement = null;
  let rejectAcknowledgement = false;
  const unchangedView = { ok: false, status: 304, headers: { get: () => null } };

  // viewReply exposes a private payload only when it matches the request's
  // viewer, using a fresh response snapshot as fetch would.
  function viewReply(headers, url = '') {
    const match = /\/swarms\/([^/?]+)\/view/.exec(url);
    const requestedSwarm = match ? decodeURIComponent(match[1]) : '';
    const sourceView = (requestedSwarm && viewsBySwarm?.[requestedSwarm]) || currentView;
    const view = structuredClone(sourceView);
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
    for (const { resolve, headers, url } of pendingLongPolls.splice(0)) {
      resolve(viewReply(headers, url));
    }
  }

  async function fetch(url, opts = {}) {
    if (agentLaunchFetch && /\/(?:herdr-teams|agent-chooser)$/.test(url)) {
      return agentLaunchFetch(url, opts);
    }
    if (departureFetch && /\/departures(?:\/|$)/.test(url)) {
      return departureFetch(url, opts);
    }
    if (url === '/swarms') {
      return { ok: true, status: 200, headers: new Map(), async json() { return { swarms }; } };
    }
    if (url.endsWith('/seen') && opts.method === 'POST') {
      const viewer = opts.headers["Chorus-Viewer"];
      const { conversations } = JSON.parse(opts.body);
      acknowledged.push({ viewer, conversations });
      if (heldAcknowledgement) await heldAcknowledgement;
      if (rejectAcknowledgement) {
        rejectAcknowledgement = false;
        return { ok: false, status: 500 };
      }
      if (currentView.attention?.viewer === viewer) {
        const before = currentView.attention.conversations;
        let dropped = 0;
        const after = before.flatMap((current) => {
          const group = conversations.find(({ source, peer, generation }) =>
            source === current.position.source && peer === current.position.peer && generation === current.position.generation);
          if (!group) return [current];
          const unseen = current.unseen.filter(({ seq, anchor }) =>
            !group.messages.some((item) => item.seq === seq && item.anchor === anchor));
          dropped += current.unseen.length - unseen.length;
          return unseen.length ? [{ ...current, unseen, oldest_seq: unseen[0].seq, count: unseen.length }] : [];
        });
        if (dropped > 0) {
          currentView.attention.conversations = after;
          currentEtag = `"seen-${acknowledged.length}"`;
          deliverViewUpdate();
        }
      }
      return { ok: true, status: 204 };
    }
    if (url.endsWith('/forget') && opts.method === 'POST') {
      const { handles } = JSON.parse(opts.body);
      forgetRequests.push({ url, handles });
      return forgetReply(handles);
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
      const msg = {
        seq, sender: body.sender, human: true, sent_at_ms: serverSentAtMs, text: body.text,
        reply_position: body.reply_position, reply_to: body.reply_to,
      };
      if (body.to.startsWith('#')) {
        const ch = currentView.channels.find((c) => c.name === body.to);
        if (ch) {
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
        ib.messages.push(msg);
      }
      currentEtag = `"v${1 + posted.length}"`;
      return {
        ok: true,
        status: 200,
        headers: new Map(),
        async json() { return { target: body.to, message: msg }; },
      };
    }
    viewRequests.push(url);
    if (heldView) await heldView;
    if (failingViews) return { ok: false, status: 503, headers: { get: () => null }, async json() { return {}; } };
    if (opts.headers["If-None-Match"] !== currentEtag) return viewReply(opts.headers, url);
    if (url.endsWith('/view?wait=0')) return unchangedView;
    // Hold long-polls until explicitly settled or aborted so tests stay deterministic.
    return new Promise((resolve, reject) => {
      if (opts.signal?.aborted) {
        reject(new DOMException('Aborted', 'AbortError'));
        return;
      }
      opts.signal?.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
      pendingLongPolls.push({ resolve, headers: opts.headers, url });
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
      getPropertyValue: (name) => name === '--stream-fade-height' ? '18px' : '',
    }),
    history: {
      replaceState(_, __, nextHash) { location.hash = nextHash; },
    },
    localStorage: {
      getItem: (k) => (storage.has(k) ? storage.get(k) : null),
      setItem: (k, v) => storage.set(k, String(v)),
      removeItem: (k) => storage.delete(k),
    },
    sessionStorage: {
      getItem: (k) => draftStorage.get(k) ?? null,
      setItem: (k, v) => draftStorage.set(k, String(v)),
      removeItem: (k) => draftStorage.delete(k),
    },
    navigator: { clipboard: { async writeText() {} } },
    fetch,
    setTimeout: (fn, ms) => setTimeout(fn, ms).unref(),
    clearTimeout,
  };
  const frames = [];
  let nextFrame = 0;
  if (paintFrames) {
    context.requestAnimationFrame = (run) => {
      frames.push(run);
      return ++nextFrame;
    };
  }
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
  vm.runInNewContext(catchUpSource, context);
  if (agentLaunchFetch) vm.runInNewContext(agentLaunchSource, context);
  vm.runInNewContext(appSource, context);

  const flush = async () => {
    await new Promise((resolve) => setTimeout(resolve, 15));
    for (let i = 0; i < 12 && frames.length; i++) {
      for (const run of frames.splice(0)) run(Date.now());
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.equal(frames.length, 0, 'the visibility check settles without a recurring frame loop');
  };

  return {
    window,
    document,
    byId,
    posted,
    forgetRequests,
    confirmations,
    // answerForget replaces the server's answer to the next forget requests.
    answerForget(reply) { forgetReply = reply; },
    // answerConfirm sets what the person answers when the page asks.
    answerConfirm(answer) { confirmAnswer = answer; },
    acknowledged,
    viewRequests,
    scrolledIntoView,
    storage,
    flush,
    // holdPosts makes every message POST wait until the returned function is
    // called.
    holdPosts() {
      let release;
      heldPost = new Promise((resolve, reject) => {
        release = (error) => error ? reject(error) : resolve();
      });
      return (error) => { heldPost = null; release(error); };
    },
    // holdViews makes every view request wait until the returned function is
    // called.
    holdViews() {
      let release;
      heldView = new Promise((resolve) => { release = resolve; });
      return () => { heldView = null; release(); };
    },
    // failViews makes every view request fail until the returned function is
    // called.
    failViews() {
      failingViews = true;
      return () => { failingViews = false; };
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
        composedPath: () => init.path || [init.target || root],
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

test('Catch me up sends only an explicit channel request and keeps drafts through a change of lead or view', async () => {
  const channel = (name, handles, pin) => ({
    name, pin, head_seq: pin?.seq ?? 0, undecoded: 0,
    positions: handles.map(handle => ({ handle, read_seq: 0, behind: 0, mentioned: false })),
    messages: [],
  });
  const agent = (handle, channels, watching_on_this_server = true) => ({
    handle, channels, watching_on_this_server, model: 'fixture', last_seen_unix: 100,
  });
  const shipping = channel('#shipping', ['nora', 'eli'], { seq: 1, sender: 'eli', lead: 'nora', text: 'Lead: @nora | Ship orders.' });
  const support = channel('#support', ['mira', 'eli', 'Eli', 'all']);
  const view = {
    swarm: 'deliveries',
    channels: [shipping, support],
    agents: [agent('nora', ['#shipping']), agent('eli', ['#shipping', '#support']),
      agent('mira', ['#support'], false), agent('all', ['#support'])],
    inboxes: [{ recipient: 'eli', head_seq: 1, read_seq: 1,
      messages: [{ seq: 1, sender: 'nora', sent_at_ms: 1000, text: 'A team conversation.' }] }],
  };
  const page = createWorkspaceHarness({ initialView: view, swarms: ['deliveries'], handle: 'sam',
    hash: '#swarm=deliveries&target=conversations' });
  await page.flush();
  const { actions, state } = page.window.ChorusUI;
  const trigger = page.byId.get('btn-catch-up');
  const panel = page.byId.get('catch-up-panel');
  const options = page.byId.get('catch-up-options');
  const message = page.byId.get('send-text');
  const buttons = () => options.querySelectorAll('button');
  const select = (label) => buttons().find(button => button.textContent.startsWith(label));

  assert.equal(state.selectedTarget.kind, 'conversations', 'the explicit link opens All conversations');
  assert.equal(page.byId.get('catch-up-action').hidden, false);
  await trigger.dispatch('click');
  assert.equal(panel.hidden, false);
  assert.deepEqual(buttons().map(button => button.textContent), ['#shipping', '#support']);
  const supportChoice = select('#support');
  await supportChoice.dispatch('click');
  await page.dispatchDocument('click', { target: supportChoice,
    path: [supportChoice, options, panel, page.byId.get('catch-up-action')] });
  assert.equal(panel.hidden, false, 'the channel choice stays open after the old button leaves the DOM');
  assert.match(options.textContent, /Choose who to ask in #support/);
  assert.match(options.textContent, /Replies may be delayed\./, 'a status every choice shares is said once');
  assert.deepEqual(buttons().map(button => button.textContent), ['Ask @mira', 'Change channel']);
  await trigger.dispatch('click');
  assert.equal(panel.hidden, true);
  assert.equal(page.posted.length, 0, 'opening and closing only draws the choices');

  actions.selectTarget({ kind: 'channel', name: '#shipping' });
  message.value = 'A draft about shipping.';
  await message.dispatch('input');
  await trigger.dispatch('click');
  assert.deepEqual(buttons().map(button => button.textContent), ['Ask @nora'], 'the pin author is not inferred to be the lead');
  const oldAsk = select('Ask @nora');
  page.pushLiveView({ ...view, channels: [
    { ...shipping, pin: { seq: 2, sender: 'eli', lead: 'eli', text: 'Lead: @eli\n\nShip orders.' } }, support,
  ] });
  await page.flush();
  assert.equal(page.document.activeElement, oldAsk, 'a poll does not replace the button under the reader');
  await oldAsk.dispatch('click');
  assert.equal(page.posted.length, 0, 'asking against an old suggestion cannot post or silently redirect');
  assert.match(page.byId.get('catch-up-feedback').textContent, /recipient changed/);

  const release = page.holdPosts();
  const ask = select('Ask @eli');
  const request = ask.dispatch('click');
  assert.equal(ask.disabled, true);
  // The second click starts while the first post is held, so a missing guard
  // posts twice instead of waiting behind the held request.
  const repeat = ask.dispatch('click');
  actions.selectTarget({ kind: 'channel', name: '#support' });
  message.value = 'Leave this support draft here.';
  await message.dispatch('input');
  release();
  await Promise.all([request, repeat]);
  await page.flush();
  assert.equal(page.posted.length, 1);
  assert.equal(page.posted[0].kind, 'human');
  assert.equal(page.posted[0].to, '#shipping');
  assert.match(page.posted[0].text, /^@eli Catch me up in plain English, assuming no context\./);
  assert.match(page.posted[0].text, /Reply here\.$/);
  assert.equal(page.posted[0].reply_to, undefined);
  assert.equal(state.selectedTarget.name, '#support');
  assert.equal(message.value, 'Leave this support draft here.');
  actions.selectTarget({ kind: 'channel', name: '#shipping' });
  assert.equal(message.value, 'A draft about shipping.');

  // A request that fails after its panel closed is still reported, with a way
  // back to the channel it was meant for.
  await trigger.dispatch('click');
  const failPost = page.holdPosts();
  const failing = select('Ask @eli').dispatch('click');
  actions.selectTarget({ kind: 'channel', name: '#support' });
  failPost(new Error('Temporary failure'));
  await failing;
  await page.flush();
  assert.equal(page.posted.length, 1, 'the failed request was not stored');
  const failures = page.byId.get('send-failures').querySelectorAll('button');
  assert.deepEqual(failures.map(button => button.textContent),
    ['Couldn’t confirm your request to @eli in #shipping. Open conversation']);
  await failures[0].dispatch('click');
  assert.equal(state.selectedTarget.name, '#shipping');
  assert.equal(page.byId.get('send-failures').children.length, 0, 'opening the channel clears its entry');
});

test('Add agent opens a chooser for the channel being read and never posts to chat', async () => {
  const channel = name => ({
    name, head_seq: 1, positions: [],
    messages: [{ seq: 1, sender: 'builder', text: 'Ready.', sent_at_ms: 1000 }],
  });
  const opened = [];
  const reads = [];
  const h = createWorkspaceHarness({
    hash: '#swarm=work&target=%23reports',
    swarms: ['work'],
    initialView: {
      swarm: 'work', agents: [], inboxes: [], agent_launch_available: true,
      channels: [channel('#reports'), channel('#notes')],
    },
    agentLaunchFetch: async (url, opts) => {
      if (opts.method === 'POST') {
        opened.push([url, JSON.parse(opts.body)]);
        return { ok: true, status: 204 };
      }
      reads.push(url);
      if (reads.length === 1) return { ok: false, status: 503 };
      return { ok: true, status: 200, json: async () => ({
        generation: '7',
        teams: [
          { id: 'one', space: 'First checkout', folder: '/example/one' },
          { id: 'two', space: 'Second checkout', folder: '/example/two' },
        ],
      }) };
    },
  });
  await h.flush();
  const button = h.byId.get('add-channel-agent');
  assert.equal(button.hidden, false);
  assert.deepEqual(reads, [], 'reading the channel does not contact Herdr');
  await button.click();
  await h.flush();
  const dialog = h.document.body.querySelector('.agent-launch-dialog');
  assert.match(nodeText(dialog), /Could not check local Herdr teams/);
  assert.equal(button.hidden, false);
  assert.equal(button.disabled, false);
  assert.deepEqual(opened, []);
  const retry = dialog.querySelector('.agent-launch-retry');
  assert.equal(retry.hidden, false);
  assert.equal(retry.disabled, false);
  await retry.click();
  await h.flush();
  assert.deepEqual(reads, Array(2).fill('/swarms/work/channels/reports/herdr-teams'));
  assert.equal(dialog.open, true);
  assert.match(nodeText(dialog), /Add agent to #reports/);
  assert.equal(opened.length, 0, 'opening the team picker does not start a chooser');
  await dialog.querySelectorAll('.agent-launch-target')[1].click();
  assert.deepEqual(opened, [['/swarms/work/channels/reports/agent-chooser', { team: 'two', generation: '7' }]]);
  assert.match(nodeText(dialog), /after it joins the channel/);
  assert.equal(dialog.classList.contains('agent-launch-notice'), true, 'the notice leaves the conversation usable');
  h.window.ChorusUI.actions.revealMessage('#notes', 1);
  await h.flush();
  assert.equal(dialog.open, false);
  assert.equal(button.hidden, false);
  assert.equal(reads.length, 2, 'navigating to another channel does not contact Herdr');
  h.pushLiveView({ swarm: 'work', agents: [], inboxes: [], channels: [channel('#notes')] });
  await h.flush();
  assert.equal(button.hidden, true, 'an unsupported dashboard never offers the action');
  assert.deepEqual(h.posted, []);
});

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
  await h.byId.get('member-filter').querySelector('.member-filter-details').click();
  assert.equal(card.querySelector('[data-focus-key="terminal:db"]'), null);
  await team.querySelector('[data-focus-key="team:api"]').click();
  await h.byId.get('member-filter').querySelector('.member-filter-details').click();
  await card.querySelector('[data-focus-key="terminal:api"]').click();
  assert.equal(card.hidden, true);
  assert.equal(pane.hidden, false);
  assert.equal(h.document.activeElement, pane);
  assert.equal(pane.querySelector('h2').textContent, '@api terminal');
  await team.querySelector('[data-focus-key="team:qa"]').click();
  await h.byId.get('member-filter').querySelector('.member-filter-details').click();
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
    attention: { viewer: 'raphael', conversations: [unseenCounter('#passkeys', 3, 1)] },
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
  // folding the goal headline directly into #active-subtitle with zero separate #goal-bar. The title names
  // the channel, and a channel view has no filter strip: the sidebar already says where the reader is.
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#passkeys');
  assert.equal(h.byId.get('active-title').textContent, '#passkeys');
  assert.equal(h.byId.get('active-title').getAttribute('aria-label'), null);
  assert.equal(h.byId.get('conversation-kind').textContent, 'Channel');
  assert.equal(h.byId.get('conversation-filters').hidden, true);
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
    attention: { viewer: 'sam', conversations: [unseenCounter(name, 4, 4)] },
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

  assert.equal(h.document.title, '(4) reply-addressing · Chorus');
  const streamEl = h.byId.get('message-stream');
  const rows = streamEl.querySelectorAll('article.is-unanswered');
  assert.equal(rows.length, 3);
  assert.match(rows[0].textContent, /Can you approve the change/);
  assert.match(rows[1].textContent, /confirm the result/);
  assert.match(rows[2].textContent, /check the report/);

  // The stream uses the controller's supplied reply cues when rendering a view.
  const { state, actions } = h.window.ChorusUI;
  const noAttention = { unansweredKeys: new Set(), waitingKeys: new Set() };
  h.window.ChorusStream.render({ streamEl, attention: noAttention }, state, actions);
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
  const cardSlot = h.byId.get('composer-card');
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
  assert.equal(cardSlot.classList.contains('has-more-questions'), true);
  assert.equal(h.byId.get('question-dock-status').textContent, '@codex asks you: Should we cut the release now?');
  assert.notEqual(h.document.activeElement, textarea);

  // A view update that changes nothing about the question keeps its card.
  const card = bar.querySelector('.question-dock-text');
  const divider = bar.querySelector('.question-divider');
  await divider.dispatch('keydown', { key: 'ArrowUp' });
  assert.equal(card.style.maxBlockSize, '37dvh');
  await divider.dispatch('pointerdown', { pointerId: 1, button: 0, clientY: 500 });
  await divider.dispatch('pointermove', { pointerId: 1, clientY: 250 });
  await divider.dispatch('pointerup', { pointerId: 1 });
  assert.equal(card.style.maxBlockSize, '60dvh');
  h.pushLiveView(view([...structuredClone(asked), { seq: 3, sender: 'claude', sent_at_ms: 2500, text: 'Tests are running.' }]), '"progress"');
  await h.flush();
  assert.equal(bar.querySelector('.question-dock-text'), card);

  // "Not now" puts the question away and leaves only the next one highlighted.
  await bar.querySelector('.question-later-btn').click();
  assert.equal(dockedText(), 'Which region goes first?');
  assert.equal(bar.querySelector('.question-dock-text').style.maxBlockSize, '60dvh');
  await bar.querySelector('.question-divider').dispatch('dblclick');
  assert.equal(bar.querySelector('.question-dock-text').style.maxBlockSize, '32dvh');
  assert.equal(cardSlot.classList.contains('has-more-questions'), false);
  const waitingRows = () => h.byId.get('message-stream').querySelectorAll('article.is-unanswered').length;
  assert.equal(waitingRows(), 1);

  // Send answers the docked question with a reply to it, and nothing docks
  // again: codex's question was put away. A refused send keeps the question
  // docked; once the server accepts the answer, even before the next view
  // arrives, the accepted question stays out of the header chooser and
  // marked-conversation recall while the deferred question remains reachable.
  const opsRow = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#ops"]');
  const qLinks = h.byId.get('question-links');
  const qLink = h.byId.get('question-link');
  assert.equal(qLinks.hidden, false);
  assert.equal(qLink.getAttribute('aria-label'), 'Saved for later');

  const failSend = h.holdPosts();
  textarea.value = 'EU first.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  assert.equal(dockedText(), 'Which region goes first?', 'pending send does not drop the question before acceptance');
  failSend(new Error('Temporary failure'));
  await h.flush();
  assert.equal(h.posted.length, 0);
  assert.equal(dockedText(), 'Which region goes first?', 'refused send keeps the question and draft intact');
  assert.equal(textarea.value, 'EU first.');
  assert.equal(qLink.getAttribute('aria-label'), 'Saved for later');

  const streamEl = h.byId.get('message-stream');
  const mapAttentionHalos = () => h.byId.get('discussion-map').querySelectorAll('.is-attention').length;
  streamEl.scrollHeight = 1600;
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 1200;
  h.window.ChorusUI.state.pinnedToBottom = true;
  assert.equal(mapAttentionHalos(), 1);

  const releaseViews = h.holdViews();
  const releaseAcceptedPost = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  streamEl.scrollTop = 240;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  releaseAcceptedPost();
  await h.flush();
  assert.equal(h.posted.length, 1);
  assert.equal(bar.hidden, true);
  assert.equal(qLinks.hidden, false);
  assert.equal(qLink.getAttribute('aria-label'), 'Saved for later', 'accepted answer must not reappear in header chooser while views are held');
  assert.equal(Boolean(opsRow().querySelector('.question-pill')), false);
  assert.equal(waitingRows(), 0, 'accepted answer clears the question highlight while the post-send view is held');
  assert.equal(mapAttentionHalos(), 0, 'accepted answer clears the timeline halo while the post-send view is held');
  assert.equal(streamEl.scrollTop, 240, 'accepted-send refresh preserves reader scroll position moved during POST');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);

  releaseViews();
  await h.flush();
  assert.deepEqual(h.posted.map(({ to, text, reply_to }) => ({ to, text, reply_to })), [{ to: '#ops', text: 'EU first.', reply_to: 2 }]);
  assert.equal(streamEl.scrollTop, 240, 'replacement post-send view keeps reader scroll position');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(h.window.ChorusUI.state.acceptedAnswers.length, 0);
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message #ops…');
  assert.equal(waitingRows(), 0);
  assert.equal(qLink.getAttribute('aria-label'), 'Saved for later');

  await opsRow().click();
  assert.equal(bar.hidden, true, 'ordinary conversation navigation leaves the question deferred');
  await qLink.click();
  assert.equal(dockedText(), 'Should we cut the release now?');
  await bar.querySelector('.question-later-btn').click();
  assert.equal(bar.hidden, true);

  // A question that arrives while the person types waits, and docks as soon
  // as the box is emptied.
  const later = structuredClone(h.window.ChorusUI.state.view.channels[0].messages);
  later.push({ seq: 95, sender: 'codex', sent_at_ms: 9000, text: '@dana Can I tag it?' });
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

  // If a newer channel question arrives at the same millisecond with a higher
  // sequence number before a delayed mention-answer POST returns, the older
  // questions from @codex clear while the higher-seq question stays navigable.
  const holdChanViews = h.holdViews();
  const releaseChanPost = h.holdPosts();
  textarea.value = '@codex Tag away.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  const sameMs = structuredClone(later);
  sameMs.push({ seq: 105, sender: 'codex', sent_at_ms: 10200, text: '@dana Update the changelog too?' });
  h.pushLiveView(view(sameMs), '"same-ms-higher-seq"');
  await h.flush();
  releaseChanPost();
  await h.flush();
  assert.equal(dockedText(), 'Update the changelog too?');
  assert.equal(opsRow().querySelector('.question-pill')?.textContent, '?');
  holdChanViews();

  // A channel removed and created again numbers its messages from 1 again:
  // its new first question docks although codex's old #ops:1 was put away,
  // and any prior accepted-answer overlay for the retired stream is dropped.
  h.pushLiveView(view([{ seq: 1, sender: 'claude', sent_at_ms: 30000, text: '@dana Is the new channel ready?' }]), '"recreated"');
  await h.flush();
  assert.equal(h.window.ChorusUI.state.acceptedAnswers.length, 0);
  assert.equal(dockedText(), 'Is the new channel ready?');
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('a delayed direct answer addresses only the selected question', async () => {
  const position = { generation: 'incoming', anchor: '1000-0' };
  const question = { seq: 4, sender: 'codex', sent_at_ms: 1000, position, text: 'Should I merge?' };
  const h = createWorkspaceHarness({
    handle: 'dana',
    swarms: ['release'],
    initialView: {
      swarm: 'release',
      agents: ['codex', 'Codex'].map((handle) => ({ handle, model: 'test', channels: [], last_seen_unix: 100, watching_on_this_server: true })),
      channels: [
        {
          name: '#ops', head_seq: 1, positions: [],
          pin: { seq: 1, sender: 'codex', lead: 'codex', text: 'Lead: @codex | Coordinate the release.' },
          messages: [{ seq: 1, sender: 'codex', sent_at_ms: 500, text: 'Lead: @codex | Coordinate the release.' }],
        },
        {
          name: '#work', head_seq: 1, positions: [],
          messages: [{ seq: 1, sender: 'Codex', sent_at_ms: 750, text: 'The draft is ready.' }],
        },
      ],
      inboxes: [{
        recipient: 'dana',
        head_seq: 4,
        read_seq: 0,
        messages: [question],
      }],
    },
  });
  await h.flush();
  const bar = h.byId.get('composer-context-bar');
  const textarea = h.byId.get('send-text');
  assert.equal(h.window.ChorusUI.state.selectedTarget.name, '#ops', 'the bare URL opens the channel with a plan');
  assert.equal(h.byId.get('question-link').getAttribute('aria-label'), 'Question from @codex · DM');
  assert.equal(h.byId.get('send-target').value, '#ops', 'an unanswered direct question keeps the channel open');
  await h.byId.get('nav-conversations').click();
  await h.flush();
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'conversations');
  assert.equal(h.byId.get('nav-conversations').getAttribute('aria-current'), 'page');
  assert.equal(h.byId.get('composer-dock').hidden, false);
  assert.equal(bar.hidden, true, 'questions never auto-dock an implicit recipient in All conversations');
  assert.equal(textarea.disabled, true);
  assert.deepEqual(h.acknowledged, []);
  await h.byId.get('question-link').click();
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'dm');
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');
  assert.equal(textarea.placeholder, 'Answer @codex…');

  // Opening a message in another conversation leaves the question behind, so
  // Send never answers in a conversation that is not on screen.
  await h.window.ChorusUI.actions.revealMessage('#ops', 1);
  await h.flush();
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message #ops…');
  const link = h.byId.get('question-link');
  assert.equal(h.byId.get('question-links').hidden, false);
  assert.equal(link.getAttribute('aria-label'), 'Question from @codex · DM');
  assert.equal(h.byId.get('send-target').value, '#ops');
  await link.click();
  await h.flush();
  assert.equal(h.byId.get('question-links').hidden, true);
  assert.equal(h.byId.get('send-target').value, '@codex');
  assert.equal(h.byId.get('active-title').textContent, '@codex');
  assert.equal(h.byId.get('active-title').getAttribute('aria-label'), null);
  assert.equal(h.byId.get('conversation-kind').textContent, 'Direct message');
  assert.equal(h.posted.length, 0);
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');

  // Codex, whose handle differs only by case, is someone else: its
  // conversation offers none of codex's questions and sends to Codex.
  await h.window.ChorusUI.actions.composeDM('Codex');
  await h.flush();
  assert.equal(bar.hidden, true);
  assert.equal(textarea.placeholder, 'Message @Codex…');
  await h.window.ChorusUI.actions.composeDM('codex');
  await h.flush();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');

  // Reply on the row brings back a question set aside with "Not now".
  await bar.querySelector('.question-later-btn').click();
  assert.equal(bar.hidden, true);
  await h.byId.get('message-stream').querySelector('[data-focus-key="reply:@dana:4"]').click();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Should I merge?');
  assert.equal(textarea.placeholder, 'Answer @codex…');

  // The answer goes to codex's inbox, whose numbers differ from dana's. It
  // names the exact original, so intervening questions stay unanswered.
  const holdDMViews = h.holdViews();
  const releaseDMPost = h.holdPosts();
  const answer = '  Yes, merge it.\n';
  textarea.value = answer;
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  h.pushLiveView({
    ...structuredClone(h.window.ChorusUI.state.view),
    inboxes: [{
      recipient: 'dana',
      head_seq: 6,
      read_seq: 6,
      messages: [
        question,
        { seq: 5, sender: 'codex', sent_at_ms: 10100, text: 'Include the equal-millisecond check?' },
        { seq: 6, sender: 'codex', sent_at_ms: 10200, text: 'Should I tag the release next?' },
      ],
    }],
  }, '"dm-newer-while-post-delayed"');
  await h.flush();
  await h.window.ChorusUI.actions.revealMessage('#ops', 1);
  await h.flush();
  releaseDMPost();
  await h.flush();
  assert.deepEqual(h.posted.map(({ to, text, reply_to, reply_position }) => ({ to, text, reply_to, reply_position })), [
    { to: '@codex', text: answer, reply_to: undefined, reply_position: position },
  ]);
  assert.equal(h.byId.get('question-links').hidden, false, 'newer same-peer DM question must stay in header chooser');
  assert.equal(link.getAttribute('aria-label'), '2 questions');
  const codexDMNav = () => h.byId.get('dm-nav').querySelector('[data-nav-key="dm:codex↔dana"]');
  assert.equal(codexDMNav().querySelector('.question-pill')?.textContent, '?');
  await codexDMNav().click();
  assert.equal(bar.querySelector('.question-dock-text')?.textContent, 'Include the equal-millisecond check?');

  // The first non-aborted 200 view installed after the restarted poll loop
  // begins retires the temporary accepted-answer facts.
  holdDMViews();
  await h.flush();
  assert.equal(h.window.ChorusUI.state.acceptedAnswers.length, 0);
  const reloaded = structuredClone(h.window.ChorusUI.state.view);
  reloaded.inboxes.find(ib => ib.recipient === 'codex').messages.push({
    seq: 101, sender: 'dana', sent_at_ms: 10300, text: 'Catch me up on progress.', standalone: true,
  });
  const reopened = h.window.ChorusStream.computeAttention(reloaded, 'dana');
  assert.deepEqual([...reopened.unansweredKeys].sort(), ['@dana:5', '@dana:6']);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('deferred questions stay quiet and reopen from Later or the original message', async () => {
  const initialView = {
    swarm: 'release',
    agents: [{ handle: 'bot', model: 'test', channels: ['#ops'], watching_on_this_server: true }],
    channels: [{
      name: '#ops', head_seq: 1, positions: [], pin: null,
      messages: [{ seq: 1, sender: 'bot', sent_at_ms: 1000, text: '@all Release on Friday?' }],
    }],
    inboxes: [{
      recipient: 'dana', head_seq: 1, read_seq: 1,
      messages: [{ seq: 1, sender: 'bot', sent_at_ms: 2000, text: 'Should I prepare the notes?' }],
    }],
  };
  const draftStorage = new Map();
  const options = { initialView, handle: 'dana', swarms: ['release'], draftStorage, hash: '#swarm=release&target=%23ops' };
  const h = createWorkspaceHarness(options);
  const pill = (page, id) => Boolean(page.byId.get(id).querySelector('.question-pill'));
  const header = (page) => page.byId.get('question-link');
  const bar = (page) => page.byId.get('composer-context-bar');
  await h.flush();
  assert.ok(pill(h, 'primary-nav'));
  assert.ok(pill(h, 'dm-nav'));

  await bar(h).querySelector('.question-later-btn').click();
  assert.equal(pill(h, 'primary-nav'), false, 'Not now clears the channel alert before another view arrives');
  assert.ok(pill(h, 'dm-nav'), 'a different question still needs attention');
  assert.equal(header(h).querySelector('.question-count-num').textContent, '1');
  await header(h).click();
  const mixed = h.byId.get('question-list');
  assert.match(mixed.textContent, /Saved for later/);
  await mixed.querySelector('[data-focus-key^="@dana:1:"]').click();
  await h.byId.get('send-text').dispatch('keydown', { key: 'Escape' });
  assert.equal(pill(h, 'dm-nav'), false, 'Escape defers the DM as well');
  assert.equal(h.byId.get('mobile-attention-dot').hidden, true);
  assert.equal(header(h).getAttribute('aria-label'), 'Saved for later');
  assert.equal(h.posted.length, 0);

  // If this view has no available person handle, it has no answer status to
  // reconcile with the saved deferrals. Restore the original person to check.
  const noPerson = structuredClone(initialView);
  const takenHandles = ['dana', 'you', 'person', 'you-release', ...Array.from({ length: 8 }, (_, i) => `you-release-${i + 2}`)];
  noPerson.agents.push(...takenHandles.map((handle) => ({ handle, model: 'test', channels: ['#ops'] })));
  h.pushLiveView(noPerson, '"no-person"');
  await h.flush();
  h.pushLiveView(initialView, '"person-restored"');
  await h.flush();
  assert.equal(header(h).getAttribute('aria-label'), 'Saved for later', 'an unresolved viewer cannot clear saved questions');
  h.window.ChorusUI.state.pollAbort?.abort();

  const reopened = createWorkspaceHarness(options);
  await reopened.flush();
  assert.equal(bar(reopened).hidden, true, 'a deferred question stays out of the composer on reload');
  assert.equal(pill(reopened, 'primary-nav'), false);
  assert.equal(pill(reopened, 'dm-nav'), false);

  const otherPerson = createWorkspaceHarness({ ...options, handle: 'other' });
  await otherPerson.flush();
  assert.ok(pill(otherPerson, 'primary-nav'), 'the same message still asks another person');
  otherPerson.window.ChorusUI.state.pollAbort?.abort();

  await reopened.byId.get('message-stream').querySelector('[data-focus-key="reply:#ops:1"]').click();
  assert.match(bar(reopened).textContent, /Release on Friday\?/);
  assert.equal(reopened.posted.length, 0);
  reopened.window.ChorusUI.state.pollAbort?.abort();
});

test('channel and direct-message drafts keep their own text and reply across navigation and tab reload', async () => {
  const initialView = {
    swarm: 'release',
    agents: [{ handle: 'bot', model: 'test', channels: ['#ops'], watching_on_this_server: true }],
    channels: [{
      name: '#ops', head_seq: 1, positions: [], pin: null,
      messages: [{ seq: 1, sender: 'bot', sent_at_ms: 1000, text: 'The release is ready.' }],
    }],
    inboxes: [{
      recipient: 'dana', head_seq: 1, read_seq: 0,
      messages: [{ seq: 1, sender: 'bot', sent_at_ms: 2000, text: 'Should I merge?' }],
    }],
  };
  const draftStorage = new Map();
  const options = { initialView, handle: 'dana', swarms: ['release', 'staging'], draftStorage };
  const h = createWorkspaceHarness({ ...options, hash: '#swarm=release&target=%23ops' });
  await h.flush();
  const { actions } = h.window.ChorusUI;
  const textarea = h.byId.get('send-text');
  const destination = () => h.byId.get('send-target').value;
  const setDraft = async (text) => {
    textarea.value = text;
    await textarea.dispatch('input');
  };
  await h.byId.get('message-stream').querySelector('[data-focus-key="reply:#ops:1"]').click();
  await setDraft('Thanks for preparing the release.\n\nI have one more check.');

  actions.revealMessage('@dana', 1);
  assert.equal(destination(), '@bot');
  assert.equal(textarea.value, '');
  assert.equal(textarea.placeholder, 'Answer @bot…');
  await setDraft('Please hold the merge.');
  actions.revealMessage('#ops', 1);
  assert.equal(destination(), '#ops');
  assert.match(h.byId.get('composer-context-bar').textContent, /Replying to/);
  assert.equal(textarea.value, 'Thanks for preparing the release.\n\nI have one more check.');

  const liveView = structuredClone(initialView);
  liveView.channels[0].messages.push({ seq: 2, sender: 'bot', sent_at_ms: 3000, text: 'I ran one more check.' });
  h.pushLiveView(liveView, '"progress"');
  await h.flush();
  assert.match(h.byId.get('composer-context-bar').textContent, /Replying to/);
  assert.equal(textarea.value, 'Thanks for preparing the release.\n\nI have one more check.');

  const switchWorkspace = async (view) => {
    h.pushLiveView(view, `"${view.swarm}"`);
    const picker = h.byId.get('swarm-select');
    picker.value = view.swarm;
    await picker.dispatch('change');
    await h.flush();
  };
  await switchWorkspace({ ...structuredClone(initialView), swarm: 'staging' });
  actions.revealMessage('#ops', 1);
  assert.equal(destination(), '#ops');
  assert.equal(textarea.value, '');
  assert.equal(h.byId.get('composer-context-bar').hidden, true);
  await setDraft('Only staging has this note.');
  await switchWorkspace(liveView);
  actions.composeDM('bot');
  assert.equal(destination(), '@bot');
  assert.equal(textarea.placeholder, 'Answer @bot…');
  assert.equal(textarea.value, 'Please hold the merge.');

  await h.window.dispatch('pagehide');
  h.window.ChorusUI.state.pollAbort?.abort();
  const reloaded = createWorkspaceHarness({ ...options, initialView: liveView, hash: h.window.location.hash });
  await reloaded.flush();
  const restored = reloaded.byId.get('send-text');
  assert.equal(restored.value, 'Please hold the merge.');
  assert.equal(restored.placeholder, 'Answer @bot…');
  reloaded.window.ChorusUI.actions.revealMessage('#ops', 1);
  assert.equal(restored.value, 'Thanks for preparing the release.\n\nI have one more check.');
  await restored.dispatch('keydown', { key: 'Enter' });
  await reloaded.flush();
  assert.deepEqual(reloaded.posted.map(({ to, reply_to }) => ({ to, reply_to })), [{ to: '#ops', reply_to: 1 }]);

  await reloaded.byId.get('message-stream').querySelector('[data-focus-key="reply:#ops:1"]').click();
  restored.value = 'Here is my follow-up.';
  await restored.dispatch('input');
  const recreated = structuredClone(initialView);
  recreated.channels[0].messages[0].sent_at_ms = 4000;
  recreated.channels[0].messages[0].text = 'The replacement channel is ready.';
  reloaded.pushLiveView(recreated, '"recreated"');
  await reloaded.flush();
  assert.equal(restored.value, 'Here is my follow-up.');
  assert.equal(reloaded.byId.get('composer-context-bar').hidden, true, 'the replacement message is not the reply parent');
  reloaded.window.ChorusUI.state.pollAbort?.abort();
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
        unseenCounter('#benchmarks', 1, 1),
        unseenCounter('#passkeys', 2, 3),
        unseenCounter('@raphael', 1, 1, 'codex'),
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
  const questions = h.byId.get('question-list');
  assert.equal(h.byId.get('question-link').getAttribute('aria-label'), '4 questions');
  await h.byId.get('question-link').click();
  assert.equal(questions.hidden, false);
  assert.equal(questions.querySelectorAll('button').length, 4);
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(questions.hidden, true);
  assert.equal(state.selectedTarget.name, '#notes');
  assert.equal(h.posted.length, 0);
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

  assert.deepEqual(h.acknowledged, [], 'revealing a row does not acknowledge offscreen history');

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
  assert.equal(textarea.value, '', 'the unfinished send is visible only in #notes');
  // In a browser a message above the last screen holds the stream there. The
  // test page has no height, so the test gives the stream one and sets what
  // the page would.
  streamEl.scrollHeight = 2000;
  streamEl.clientHeight = 400;
  streamEl.scrollTop = 100;
  state.pinnedToBottom = false;
  await streamEl.querySelector('[data-focus-key="reply:#benchmarks:1"]').click();
  const reply = state.replyTo;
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
  await channelRow('#notes').click();
  assert.equal(textarea.value, '', 'returning to #notes shows that its submitted draft was cleared');
  await channelRow('#benchmarks').click();
  assert.equal(textarea.value, 'the p95 is');

  // The same holds when the conversation opened since has no highlighted
  // message: the person scrolled up there, and the late answer leaves them
  // where they are.
  h.window.ChorusUI.actions.clearReply();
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
  assert.equal(textarea.value, '', 'the destination has no draft of its own');

  // Text typed since the send stays even when it equals what was sent.
  textarea.value = 'Thanks, proceed.';
  await textarea.dispatch('input');
  const releaseSame = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  textarea.value = '';
  await textarea.dispatch('input');
  textarea.value = 'Thanks, proceed.';
  await textarea.dispatch('input');
  await channelRow('#benchmarks').click();
  assert.equal(textarea.value, '');
  releaseSame();
  await h.flush();
  assert.equal(h.posted.length, 4);
  assert.equal(h.posted[3].to, '#notes');
  assert.equal(textarea.value, '');
  await channelRow('#notes').click();
  assert.equal(textarea.value, 'Thanks, proceed.');
  textarea.value = '';
  await textarea.dispatch('input');

  // The mention picker completes a name without an edit event. While still in
  // the sending conversation, what it put in the box since the send stays too.
  textarea.value = '@cod';
  await textarea.dispatch('input');
  const releasePicked = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  textarea.value = '@codex ';
  releasePicked();
  await h.flush();
  assert.equal(h.posted.length, 5);
  assert.equal(h.posted[4].text, '@cod');
  assert.equal(textarea.value, '@codex ');
  textarea.value = '';
  await textarea.dispatch('input');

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

  // A failed send follows its draft, even across a switch to the overview.
  textarea.value = 'hold the release';
  await textarea.dispatch('input');
  const failSend = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.byId.get('open-conversations').click();
  failSend(new Error('Connection lost'));
  await h.flush();
  const failures = h.byId.get('send-failures');
  assert.match(failures.textContent, /#notes/);
  assert.equal(state.selectedTarget.kind, 'conversations');
  await failures.querySelector('button').click();
  assert.equal(state.selectedTarget.name, '#notes');
  assert.equal(textarea.value, 'hold the release');
  assert.equal(h.byId.get('composer-feedback').textContent, 'Connection lost');
  assert.equal(failures.textContent, '');
  await channelRow('#benchmarks').click();
  assert.equal(h.byId.get('composer-feedback').hidden, true);
  await channelRow('#notes').click();
  assert.equal(h.byId.get('composer-feedback').textContent, 'Connection lost');
  assert.equal(h.posted.length, 6);

  // Sending from a dedicated DM, then switching to All and explicitly picking
  // that same DM while the POST is in flight, must keep the reader in All when
  // the POST completes instead of navigating back to the dedicated DM view.
  h.window.ChorusUI.actions.composeDM('claude');
  textarea.value = 'checking claude status';
  await textarea.dispatch('input');
  const releaseCrossViewDM = h.holdPosts();
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  await h.byId.get('open-conversations').click();
  assert.equal(state.selectedTarget.kind, 'conversations');
  await h.byId.get('btn-sendto-trigger').click();
  await h.byId.get('sendto-list').querySelector('[data-sendto-target="@claude"]').click();
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(h.byId.get('send-target').value, '@claude');
  releaseCrossViewDM();
  await h.flush();
  assert.equal(h.posted.length, 7);
  assert.equal(state.selectedTarget.kind, 'conversations', 'completed DM send never pulls reader out of All');
  assert.equal(textarea.value, '', 'completed DM send clears its shared draft once confirmed');

  acceptAcknowledgements();
  await h.flush();
});

test('only full focused rows clear exact unseen counts after server acceptance', async () => {
  const channel = '#notes';
  const initialView = {
    swarm: 'passkey-rollout',
    attention: { viewer: 'sam', conversations: [unseenCounter(channel, 1, 3)] },
    agents: [],
    channels: [{
      name: channel, head_seq: 3, positions: [], pin: null,
      messages: [
        { seq: 1, sender: 'api', sent_at_ms: 1000, text: '@sam the change is ready.' },
        { seq: 2, sender: 'qa', sent_at_ms: 2000, text: '@sam could you review it? ' + 'A long diagnostic. '.repeat(140) },
        { seq: 3, sender: 'api', sent_at_ms: 3000, text: '@sam one more update.' },
      ],
    }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView, handle: 'sam', paintFrames: true, reducedMotion: true });
  const sidebarRow = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#notes"]');
  const pill = () => sidebarRow().querySelector('.attention-pill');
  await h.flush();
  const stream = h.byId.get('message-stream');
  const question = () => stream.querySelector('.message-row.is-unanswered');
  const box = (top, bottom, left = 0, right = 800) => ({ top, bottom, left, right, width: right - left, height: bottom - top });
  Object.assign(stream, { clientWidth: 800, clientHeight: 80, clientTop: 0, clientLeft: 0 });
  stream.getBoundingClientRect = () => box(30, 110);
  let rowOffset = -60;
  for (const row of stream.querySelectorAll('.message-row')) {
    const seq = Number(row.dataset.messageKey.split(':')[1]);
    row.getBoundingClientRect = () => box(rowOffset + seq * 40, rowOffset + seq * 40 + 36);
  }
  assert.equal(pill().textContent, '3');
  assert.deepEqual(h.acknowledged, [], 'the unfocused document changes nothing');

  h.document.hasFocus = () => true;
  const covering = h.byId.get('agent-details');
  covering.hidden = false;
  covering.getBoundingClientRect = () => box(40, 115, 300, 600);
  await h.window.dispatch('focus');
  await h.flush();
  assert.deepEqual(h.acknowledged, [], 'covered and clipped rows do not count');

  covering.hidden = true;
  h.rejectNextAcknowledgement();
  await stream.dispatch('scroll');
  await h.flush();
  assert.equal(h.acknowledged.length, 1);
  assert.equal(h.acknowledged[0].conversations[0].messages[0].seq, 3);
  assert.equal(pill().textContent, '3', 'a failed write leaves the saved count');

  const accept = h.holdAcknowledgements();
  await stream.dispatch('scroll');
  await h.flush();
  assert.equal(pill().textContent, '3', 'an in-flight write leaves the saved count');
  assert.deepEqual(h.acknowledged.at(-1).conversations[0].messages.map((ref) => ref.seq), [3]);
  const composer = h.byId.get('send-text');
  composer.focus();
  accept();
  await h.flush();
  assert.equal(pill().textContent, '2');
  assert.equal(h.document.title, '(2) passkey-rollout · Chorus');
  assert.equal(h.document.activeElement, composer);
  assert.ok(question(), 'seeing a message does not answer the question');

  const otherBrowser = createWorkspaceHarness({ initialView, handle: 'sam' });
  await otherBrowser.flush();
  assert.equal(otherBrowser.byId.get('primary-nav').querySelector('.attention-pill').textContent, '2');
  rowOffset = 12;
  await stream.dispatch('scroll');
  await h.flush();
  assert.equal(pill().textContent, '1');
  assert.deepEqual(h.acknowledged.at(-1).conversations[0].messages.map((ref) => ref.seq), [1]);

  // A long row cannot be acknowledged while collapsed. After opening it,
  // jumping from its start to its end still leaves the unseen gap.
  let tallTop = 48;
  const tall = question();
  for (const row of stream.querySelectorAll('.message-row')) {
    if (row === tall) row.getBoundingClientRect = () => box(tallTop, tallTop + 200);
    else if (row.dataset.messageKey.endsWith(':1')) row.getBoundingClientRect = () => box(-240, -200);
    else row.getBoundingClientRect = () => box(350, 390);
  }
  const scrollTall = async (top) => {
    tallTop = top;
    stream.scrollTop = 10;
    await stream.dispatch('scroll');
    await h.flush();
  };
  await scrollTall(48);
  assert.equal(pill().textContent, '1');
  await tall.querySelector('.clamp-toggle-btn').click();
  await scrollTall(48);
  await scrollTall(-80);
  await scrollTall(-90);
  assert.equal(pill().textContent, '1', 'seeing the start and end leaves a gap in the middle');
  await scrollTall(-14);
  await scrollTall(-48);
  assert.equal(pill(), null, 'the whole expanded row has now been visible');
  assert.deepEqual(h.acknowledged.at(-1).conversations[0].messages.map((ref) => ref.seq), [2]);
  assert.ok(question(), 'the seen long question still waits for an answer');
});

test('All with a member filter, a channel, and a DM acknowledge only the rows each shows', async () => {
  const message = (seq, sender) => ({ seq, sender, sent_at_ms: 1000 * seq, text: '@sam an update' });
  const h = createWorkspaceHarness({
    handle: 'sam', paintFrames: true, reducedMotion: true,
    hash: '#swarm=passkey-rollout&target=conversations',
    initialView: {
      swarm: 'passkey-rollout',
      attention: { viewer: 'sam', conversations: [
        unseenCounter('#notes', 1, 2),
        unseenCounter('@sam', 1, 1, 'api'),
        unseenCounter('@sam', 2, 1, 'qa'),
      ] },
      agents: [{ handle: 'api', channels: ['#notes'] }, { handle: 'qa', channels: ['#notes'] }],
      channels: [{ name: '#notes', head_seq: 2, messages: [message(1, 'qa'), message(2, 'api')] }],
      inboxes: [{ recipient: 'sam', head_seq: 2, messages: [message(1, 'api'), message(2, 'qa')] }],
    },
  });
  await h.flush();
  const { actions, state } = h.window.ChorusUI;
  const stream = h.byId.get('message-stream');
  const box = (top, bottom) => ({ top, bottom, left: 0, right: 800, width: 800, height: bottom - top });
  Object.assign(stream, { clientWidth: 800, clientHeight: 400, clientTop: 0, clientLeft: 0 });
  stream.getBoundingClientRect = () => box(0, 400);
  const readVisible = async () => {
    stream.querySelectorAll('.message-row').forEach((row, i) => {
      row.getBoundingClientRect = () => box(30 + i * 40, 66 + i * 40);
    });
    await stream.dispatch('scroll');
    await h.flush();
  };

  assert.equal(state.selectedTarget.kind, 'conversations');
  actions.selectMember('api');
  h.document.hasFocus = () => true;
  await readVisible();
  const firstBatch = h.acknowledged[0].conversations;
  assert.deepEqual(firstBatch.map(({ source, peer, messages }) => [source, peer, messages.map((ref) => ref.seq)]),
    [['@sam', 'api', [1]], ['#notes', undefined, [2]]]);
  assert.equal(h.document.title, '(2) passkey-rollout · Chorus');

  h.document.hasFocus = () => false;
  actions.selectMember('api');
  actions.selectTarget({ kind: 'channel', name: '#notes' });
  h.document.hasFocus = () => true;
  await readVisible();
  assert.deepEqual(h.acknowledged.at(-1).conversations.map(({ source, messages }) => [source, messages[0].seq]), [['#notes', 1]]);
  assert.equal(h.document.title, '(1) passkey-rollout · Chorus');

  h.document.hasFocus = () => false;
  actions.selectTarget({ kind: 'dm', a: 'qa', b: 'sam', pairKey: 'qa↔sam' });
  h.document.hasFocus = () => true;
  await readVisible();
  assert.deepEqual(h.acknowledged.at(-1).conversations.map(({ source, peer, messages }) => [source, peer, messages[0].seq]),
    [['@sam', 'qa', 2]]);
  assert.equal(h.document.title, 'passkey-rollout · Chorus');
});

test('a row rendered for another handle opens the conversation without acknowledging it', async () => {
  const h = createWorkspaceHarness({
    handle: 'sam',
    hash: '#swarm=passkey-rollout&target=%23notes',
    initialView: {
      swarm: 'passkey-rollout',
      attention: { viewer: 'sam', conversations: [unseenCounter('#release', 1, 1)] },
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

test('a successful send does not acknowledge offscreen history', async () => {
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
  withMention.attention.conversations = [unseenCounter('#notes', 2, 1)];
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
  withNewerMessage.attention.conversations = [unseenCounter('#notes', 2, 2)];
  h.pushLiveView(withNewerMessage, '"newer-mention"');
  await h.flush();
  finishSend();
  await h.flush();
  assert.deepEqual(h.acknowledged, []);
  assert.equal(row().querySelector('.attention-pill').textContent, '2');
});

test('sending in a DM uses the peer spelling when the handles differ only by case', async () => {
  const counter = unseenCounter('@sam', 1, 1, 'Sam');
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
  assert.deepEqual(h.acknowledged, []);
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

  const refreshedRow = h.byId.get('message-stream').querySelectorAll('article.message-row')[1];
  assert.equal(refreshedRow.querySelector('.message-body').classList.contains('is-clamped'), false);
  assert.equal(refreshedRow, rows[1], 'the expanded row is kept, not rebuilt, by the next live update');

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
    attention: { viewer: 'raphael', conversations: [unseenCounter('#passkeys', 3, 2)] },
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

  // Another agent can create a different channel before the first post.
  // Keep the initial draft addressed to its original channel, even on return.
  const firstDraft = emptyH.byId.get('send-text');
  firstDraft.value = 'Start a release plan';
  await firstDraft.dispatch('input');
  emptyH.pushLiveView({
    swarm: 'fresh-project', agents: [], inboxes: [],
    channels: [{ name: '#other', messages: [], head_seq: 0, pin: null, positions: [] }],
  }, '"v-other"');
  await emptyH.flush();
  assert.equal(emptyH.byId.get('send-target').value, '#fresh-project');
  assert.equal(firstDraft.value, 'Start a release plan');
  const openChannel = (name) => emptyH.byId.get('primary-nav').querySelector(`[data-nav-key="channel:${name}"]`).click();
  await openChannel('#other');
  assert.equal(firstDraft.value, '');
  await openChannel('#fresh-project');
  assert.equal(firstDraft.value, 'Start a release plan');
  assert.deepEqual(emptyH.posted, []);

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

test('a first post keeps its new channel after the box is cleared, until the person opens another conversation', async () => {
  const codex = { handle: 'codex', model: 'gpt-5.4', channels: [], last_seen_unix: 100, watching_on_this_server: true };
  const dm = {
    recipient: 'dana', head_seq: 1, read_seq: 0,
    messages: [{ seq: 1, sender: 'codex', sent_at_ms: 1000, text: 'The test run passed.' }],
  };
  const start = async () => {
    const h = createWorkspaceHarness({
      initialView: { swarm: 'fresh-project', agents: [codex], channels: [], inboxes: [] },
      swarms: ['fresh-project'], handle: 'dana', hash: '#swarm=fresh-project',
    });
    await h.flush();
    assert.equal(h.byId.get('send-target').value, '#fresh-project');
    return h;
  };
  const arriveDM = async (h) => {
    h.pushLiveView({ swarm: 'fresh-project', agents: [codex], channels: [], inboxes: [dm] }, '"v-dm"');
    await h.flush();
  };
  const firstPostEntry = (h) => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#fresh-project"]');

  // Typing and clearing with no view update in between still chose the channel.
  const h = await start();
  const box = h.byId.get('send-text');
  box.value = 'Start a release plan';
  await box.dispatch('input');
  assert.equal(firstPostEntry(h).textContent.includes('Draft'), true, 'non-empty box marks uncreated channel as draft');
  box.value = '';
  await box.dispatch('input');
  assert.equal(firstPostEntry(h).textContent.includes('Draft'), false, 'clearing the box removes Draft before any poll');
  await arriveDM(h);
  assert.equal(h.byId.get('send-target').value, '#fresh-project');
  assert.equal(firstPostEntry(h).textContent.includes('Draft'), false, 'an empty box is not a draft');
  box.value = 'Revised release plan';
  await box.dispatch('input');
  assert.equal(firstPostEntry(h).textContent.includes('Draft'), true, 'typing again restores Draft immediately');
  box.value = '';
  await box.dispatch('input');
  assert.equal(firstPostEntry(h).textContent.includes('Draft'), false);

  // Opening the direct message is the person's choice; the empty channel goes.
  await h.byId.get('dm-nav').querySelector('[data-nav-key="dm:codex↔dana"]').click();
  assert.equal(h.byId.get('send-target').value, '@codex');
  assert.equal(firstPostEntry(h), null);
  assert.deepEqual(h.posted, []);

  // A workspace where nothing was typed still opens the arriving message.
  const untouched = await start();
  await arriveDM(untouched);
  assert.equal(untouched.byId.get('send-target').value, '@codex');
  assert.equal(firstPostEntry(untouched), null);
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

  const h = createWorkspaceHarness({ initialView, handle: 'raphael',
    hash: '#swarm=passkey-rollout&target=conversations' });
  await h.flush();

  // 1. Open @alice's DM from its source badge in All conversations. A reply goes to @alice.
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'conversations');
  await h.byId.get('message-stream').querySelector('[data-nav-key="dm:alice↔raphael"]').click();
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'dm');
  assert.equal(h.window.ChorusUI.state.selectedTarget.pairKey, 'alice↔raphael');
  const dmRow = h.byId.get('message-stream').querySelector('article.message-row');
  const replyAliceBtn = dmRow.querySelector('[data-focus-key="reply:@raphael:1"]');
  await replyAliceBtn.click();
  assert.equal(h.byId.get('send-target').value, '@alice');

  // 2. The member filter opens profile details with Direct message and supports light-dismiss.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:codex"]').click();
  await h.byId.get('member-filter').querySelector('.member-filter-details').click();
  assert.equal(h.byId.get('agent-details').hidden, false);
  assert.ok(h.byId.get('agent-details').querySelector('[data-focus-key="dm:codex"]'));
  assert.equal(h.byId.get('agent-details').querySelector('[data-focus-key^="filter-agent:"]'), null);
  await h.dispatchDocument('pointerdown', { target: h.byId.get('active-title') });
  assert.equal(h.byId.get('agent-details').hidden, true);
  await h.byId.get('member-filter').querySelector('.member-filter-clear').click();

  // 3. Tucked search box stays hidden until "/", filters @codex, closes detached message popovers when their
  // anchor row is filtered out, and restores focus to #btn-toggle-search on Escape.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]').click();
  const row2SenderBtn = h.byId.get('message-stream').querySelectorAll('article.message-row')[1].querySelector('.message-sender-btn');
  h.window.ChorusUI.actions.inspectAgent('claude', row2SenderBtn);
  assert.equal(h.byId.get('agent-details').hidden, false);

  assert.equal(h.byId.get('btn-toggle-search').hidden, false);
  assert.equal(h.byId.get('sidebar-search').hidden, true);

  await h.dispatchDocument('keydown', { key: '/' });
  assert.equal(h.byId.get('sidebar-search').hidden, false);
  assert.equal(h.byId.get('btn-toggle-search').getAttribute('aria-expanded'), 'true');
  const searchInput = h.byId.get('search-input');
  assert.equal(h.document.activeElement, searchInput);
  // Synthetic CDP/automation char event inserting "/" before keyup is swallowed cleanly.
  searchInput.value = '/';
  await searchInput.dispatch('input');
  assert.equal(searchInput.value, '');
  await h.dispatchDocument('keyup', { key: '/' });
  await h.flush();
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
  assert.equal(h.byId.get('dm-nav').querySelector('[data-nav-key="dm:claude↔codex"]'), null);
  await h.byId.get('dm-nav').querySelector('.dm-disclosure').click();
  await h.byId.get('dm-nav').querySelector('[data-nav-key="dm:claude↔codex"]').click();
  assert.equal(h.byId.get('composer-row').hidden, true);
  assert.equal(h.byId.get('composer-readonly-hint').hidden, false);
  assert.match(h.byId.get('composer-readonly-hint').textContent, /Choose Message on one of their messages to write to its sender/);
  assert.equal(h.byId.get('composer-context-bar').hidden, true);

  const peerDmRow = h.byId.get('message-stream').querySelector('article.message-row');
  const peerDmAction = peerDmRow.querySelector('[data-focus-key="reply:@claude:1"]');
  assert.equal(peerDmAction.textContent.trim(), 'Message sender');
  assert.equal(peerDmAction.getAttribute('aria-label'), 'Message @codex');
  await peerDmAction.click();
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
  // so the stream stays pinned and re-anchors to the bottom without showing the jump button.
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

  // User scrolls away from the bottom (scrollTop = 200, distance = 500 > 32px): the jump button appears.
  streamEl.scrollTop = 200;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.getAttribute('aria-label'), 'Jump to the latest message');
  assert.equal(jumpBtn.classList.contains('has-new'), false);

  // Incoming message #5 while scrolled away preserves reading position (does NOT auto-scroll) and fills the button for new messages.
  streamEl.scrollHeight = 1300;
  const viewWith5 = structuredClone(viewWith4);
  viewWith5.channels[0].head_seq = 5;
  viewWith5.channels[0].messages.push({ seq: 5, sender: 'claude', sent_at_ms: 5000, text: 'Fifth message while scrolled up' });
  h.pushLiveView(viewWith5, '"v-5"');
  await h.flush();
  assert.equal(streamEl.scrollTop, 200, 'preserves scrollTop when user has scrolled away');
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.getAttribute('aria-label'), 'Jump to new messages');
  assert.equal(jumpBtn.classList.contains('has-new'), true);

  // Clicking the filled jump button jumps to the bottom, clears has-new, and hides the pill.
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

test('the person chooser excludes inactive agent names until they are released', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [],
    departed: [
      { handle: 'Sam', gone: 'expired', last_seen_unix: 100, unread_mentions: 0 },
      { handle: 'You', gone: 'expired', last_seen_unix: 100, unread_mentions: 0 },
      { handle: 'person', gone: 'left', last_seen_unix: 100, unread_mentions: 0 },
    ],
    channels: [{
      name: '#passkeys', head_seq: 1, positions: [],
      messages: [{ seq: 1, sender: 'Sam', human: true, sent_at_ms: 1000, text: 'I approved the previous version.' }],
    }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({
    initialView,
    handle: 'Sam',
    initialStorage: [['chorus_handle:passkey-rollout', 'sam']],
  });
  await h.flush();
  const { currentUserHandle } = h.window.ChorusUI;
  assert.equal(currentUserHandle(), 'person', 'skips the saved variants and the reserved default');

  const released = structuredClone(initialView);
  released.departed[0].gone = 'left';
  h.pushLiveView(released, '"name-released"');
  await h.flush();
  assert.equal(currentUserHandle(), 'sam', 'explicit leave releases the saved name');

  h.pushLiveView(initialView, '"name-reserved"');
  await h.flush();
  const textarea = h.byId.get('send-text');
  textarea.value = 'The next version is ready.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.deepEqual(h.posted.map((message) => message.sender), ['person']);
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
  // and reveals the jump button.
  await streamEl.dispatch('wheel', { deltaY: -30 });
  assert.equal(scrollCalls.at(-1)?.behavior, 'auto', 'manual upward wheel halts in-flight smooth scroll immediately');
  assert.equal(streamEl.scrollTop, 560);
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  assert.equal(jumpBtn.hidden, false);
  assert.equal(jumpBtn.getAttribute('aria-label'), 'Jump to the latest message');

  // 5. While unpinned, a new agent reply does NOT scroll the viewport and fills the button for new messages.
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
  assert.equal(jumpBtn.getAttribute('aria-label'), 'Jump to new messages');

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
  // re-pin pinnedToBottom, and clicking the jump button clears .is-selected and smoothly glides back to bottom.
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

  // One scroller holds the sticky participant rail, the plot and the sticky time axis,
  // so the labels and the axis move with the lanes without waiting for scroll events.
  const railEl = mapEl.querySelector('.map-rail');
  const scrollerEl = mapEl.querySelector('.map-scroller');
  const plotEl = mapEl.querySelector('.map-plot');
  const axisEl = mapEl.querySelector('.map-axis');
  assert.ok(railEl && scrollerEl && plotEl && axisEl);
  assert.deepEqual([railEl, plotEl, axisEl].map((el) => el.parentElement), [scrollerEl, scrollerEl, scrollerEl]);
  const visibleParticipants = () => railEl.querySelectorAll('.map-lane-actor')
    .filter((row) => row.getAttribute('hidden') === null)
    .map((row) => row.dataset.focusKey.slice('map-lane:'.length)).sort();
  assert.deepEqual(visibleParticipants(), ['claude', 'codex', 'late-only', 'raphael']);
  assert.equal(railEl.querySelector('[data-focus-key="map-lane:silent"]'), null);
  assert.equal(plotEl.querySelectorAll('.map-lane-actor').length, 0);
  assert.equal(plotEl.querySelectorAll('.map-time-label').length, 0, 'the time axis is drawn apart from the lanes');
  assert.ok(axisEl.querySelectorAll('.map-time-label').length > 0);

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

  // Once the lanes overflow the capped height, a vertical wheel scrolls them natively
  // and the keyboard brings a focused dot's lane above the time axis.
  scrollerEl.scrollHeight = 400;
  scrollerEl.clientHeight = 120;
  axisEl.offsetHeight = 19;
  const laneWheel = await frameEl.dispatch('wheel', { target: dots[119], deltaY: -135 });
  assert.equal(laneWheel.defaultPrevented, false, 'a vertical wheel scrolls overflowing lanes');
  assert.equal(scrollerEl.scrollLeft, maxLeft, 'and leaves the time position alone');
  scrollerEl.scrollTop = 300;
  await dots[119].dispatch('keydown', { key: 'ArrowLeft' });
  const laneY = Number(dots[118].getAttribute('transform').match(/translate\(0 ([\d.]+)\)/)[1]);
  assert.ok(scrollerEl.scrollTop <= laneY - 12 && laneY + 12 <= scrollerEl.scrollTop + 120 - 19,
    `the focused dot's lane (y ${laneY}) shows above the axis (scrollTop ${scrollerEl.scrollTop})`);
  await dots[118].dispatch('keydown', { key: 'End' });
  scrollerEl.scrollHeight = 0;
  scrollerEl.clientHeight = 0;
  scrollerEl.scrollTop = 0;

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

test('Plan split pane supports pointer/keyboard resize with bounds, persists width, preserves resizer across polls, and closes at once', async () => {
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
  assert.equal(h.storage.get('chorus_map_collapsed'), '0', 'explicitly opening the timeline overrides the phone default');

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

  // Closing frees the pane at once, even while its entry animation still runs, and keeps the
  // rendered plan for the next open, which shows the same nodes at once.
  planPane.getAnimations = () => [{ finished: new Promise(() => {}) }];
  const planHeader = surface.querySelector('.plan-header');
  assert.ok(planHeader);
  await h.byId.get('btn-toggle-plan').click(); // close
  assert.equal(planPane.hidden, true, 'closing does not wait for animations');
  assert.ok(surface.querySelector('.plan-header') === planHeader, 'keeps the plan while the channel has one');
  await h.byId.get('btn-toggle-plan').click(); // re-open
  assert.equal(planPane.hidden, false);
  assert.ok(surface.querySelector('.plan-header') === planHeader, 're-opening reuses the rendered plan');

  // Switching to a channel without a plan (#general) hides the pane and drops its plan at once.
  const generalNav = [...h.byId.get('primary-nav').querySelectorAll('button')].find((b) => b.dataset.navKey === 'channel:#general');
  await generalNav.click();
  assert.equal(planPane.hidden, true);
  assert.equal(surface.querySelector('.plan-header'), null, 'clears the plan of a channel that has none');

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
  h.window.ChorusUI.actions.inspectAgent(msgSenderBtn.textContent, msgSenderBtn);
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.style.left, '900px');
  senderLeft = 520;
  await h.window.dispatch('resize');
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.style.left, '520px', 'resize repositions #agent-details beside shifted #message-stream trigger');
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(detailsEl.hidden, true);

  // Hovering a sender near the bottom of #message-stream flips #agent-details above the trigger so it never blocks clicking the sender.
  msgSenderBtn.getBoundingClientRect = () => ({ top: 720, bottom: 744, left: 520, right: 600, width: 80, height: 24 });
  detailsEl.getBoundingClientRect = () => ({ top: 0, bottom: 200, left: 0, right: 340, width: 340, height: 200 });
  await msgSenderBtn.dispatch('pointerenter', { pointerType: 'mouse' });
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.style.top, '514px', 'bottom-edge sender preview flips above trigger instead of covering it');
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(detailsEl.hidden, true);

  // On < 960px sheet viewports, opening modal Plan sheet dismisses #agent-details anchored in inert #sidebar.
  h.window.innerWidth = 820;
  await h.window.dispatch('resize');
  const teamAnchor = h.byId.get('team-list').querySelector('.team-row-btn');
  h.window.ChorusUI.actions.inspectAgent(teamAnchor.querySelector('.team-handle').textContent, teamAnchor);
  assert.equal(detailsEl.hidden, false);
  await h.byId.get('btn-toggle-plan').dispatch('click', { detail: 0 });
  assert.equal(detailsEl.hidden, true, 'modal Plan sheet must dismiss #agent-details anchored behind inert backdrop');
  await h.byId.get('btn-toggle-plan').click();
  h.window.innerWidth = 2560;
  await h.window.dispatch('resize');

  // 2. Closing the Timeline frees its space at once, even while its entry animation still runs,
  // and dismisses #agent-details anchored inside it. A reader scrolled back in the stream keeps
  // the same message at the bottom of the view while the stream grows and shrinks, and opening
  // the Timeline again restores its horizontal position.
  const laneAnchor = mapEl.querySelector('[data-focus-key="map-lane:codex"]');
  h.window.ChorusUI.actions.inspectAgent('codex', laneAnchor);
  assert.equal(detailsEl.hidden, false);
  mapScroller.scrollLeft = 420;
  await mapScroller.dispatch('scroll');

  mapEl.getAnimations = () => [{ finished: new Promise(() => {}) }];
  streamEl.scrollHeight = 9000;
  Object.defineProperty(streamEl, 'clientHeight', { configurable: true, get: () => (mapEl.hidden ? 600 : 400) });
  streamEl.scrollTop = 8600;
  await streamEl.dispatch('scroll');
  streamEl.scrollTop = 5000;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);

  await h.byId.get('btn-toggle-map').click(); // collapse
  assert.equal(detailsEl.hidden, true, 'collapsing Timeline must dismiss #agent-details anchored inside #discussion-map');
  assert.equal(mapEl.hidden, true, 'closing does not wait for animations');
  assert.equal(mapEl.inert, true);
  assert.equal(streamEl.scrollTop + streamEl.clientHeight, 5400, 'the bottom of the view stays on the same message');

  await h.byId.get('btn-toggle-map').click(); // expand
  assert.equal(mapEl.hidden, false);
  assert.equal(mapEl.inert, false);
  assert.equal(streamEl.scrollTop + streamEl.clientHeight, 5400, 'and stays there when the Timeline opens');
  assert.equal(mapScroller.scrollLeft, 420, 'preserves manual horizontal scrollLeft across Timeline collapse/expand');
  delete streamEl.clientHeight;
  streamEl.scrollHeight = 0;
  streamEl.scrollTop = 0;

  const mapSvgSteady = mapEl.querySelector('.map-svg');
  assert.ok(mapSvgSteady);
  mapEl.getAnimations = () => [];
  mapScroller.scrollTop = 60; // the reader scrolled the lanes down
  await h.byId.get('btn-toggle-map').click(); // synchronous collapse
  assert.equal(mapEl.hidden, true);
  mapScroller.scrollLeft = 0; // simulate browser resetting scrollLeft while display: none
  mapScroller.scrollTop = 0;
  await h.byId.get('btn-toggle-map').click(); // cached expand
  assert.equal(mapEl.hidden, false);
  assert.equal(mapScroller.scrollTop, 60, 'restores the lanes\' vertical position after display: none reset');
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

test('a member that went inactive or left shows as one historical line outside the discussion map', async () => {
  const now = Date.now();
  const lastSeenUnix = Math.floor(now / 1000) - 8 * 60;
  const inactiveAt = now - 2 * 60_000;
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [
      { handle: 'lead', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: lastSeenUnix + 480, watching_on_this_server: true },
      { handle: 'qa', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: lastSeenUnix + 480, watching_on_this_server: true },
      { handle: 'api', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: lastSeenUnix + 480, watching_on_this_server: true },
    ],
    channels: [{
      name: '#passkeys',
      head_seq: 5,
      positions: [],
      messages: [
        { seq: 1, sender: 'lead', sent_at_ms: inactiveAt - 2000, text: 'Who owns the store?' },
        { seq: 2, sender: 'api', model: 'gpt-5.4', sent_at_ms: inactiveAt - 1000, text: 'I do.' },
        { seq: 3, sender: 'api', model: 'gpt-5.4', sent_at_ms: inactiveAt, text: 'api expired', gone: 'expired', last_seen_unix: lastSeenUnix },
        { seq: 4, sender: 'db', model: 'gpt-5.4', sent_at_ms: inactiveAt + 1000, text: 'db left #passkeys', gone: 'left', last_seen_unix: lastSeenUnix },
        { seq: 5, sender: 'qa', sent_at_ms: inactiveAt + 2000, reply_to: 3, text: 'I can take the store.' },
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
  assert.equal(rows[2].querySelector('.plan-event-summary')?.textContent, 'Went inactive');
  assert.equal(rows[2].querySelector('time')?.dateTime, new Date(inactiveAt).toISOString());
  const currentStatus = h.byId.get('team-list').querySelector('[data-focus-key="team:api"] .team-status');
  assert.equal(currentStatus?.getAttribute('title'), 'Present · listening for messages');
  assert.equal(rows[3].querySelector('.plan-event-author')?.textContent, '@db');
  assert.equal(rows[3].querySelector('.plan-event-summary')?.textContent, 'left #passkeys');
  for (const row of [rows[2], rows[3]]) {
    assert.equal(row.querySelector('.agent-avatar'), null, 'the member did not write the line');
    assert.equal(row.querySelector('.message-actions'), null, 'there is nobody to reply to');
  }

  // A reply to the line quotes what happened, without repeating the handle.
  assert.equal(rows[4].querySelector('.parent-quote-sender')?.textContent, '@api');
  assert.equal(rows[4].querySelector('.message-parent-excerpt')?.textContent, 'Went inactive');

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
  await h.byId.get('member-filter').querySelector('.member-filter-details').click();
  assert.ok(h.byId.get('agent-details').querySelector('[data-focus-key="dm:Sam"]'));
  await h.byId.get('member-filter').querySelector('.member-filter-clear').click();

  // Sam's conversation with codex is not sam's: it is read-only.
  await h.byId.get('dm-nav').querySelector('.dm-disclosure').click();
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

  // The person asks @ops to leave, and another person withdraws that: a line
  // that records an action is no answer, so the person is still waiting.
  const actionsView = structuredClone(initialView);
  const sent = actionsView.channels[0].messages.at(-1);
  const sentSeq = sent.seq;
  actionsView.channels[0].messages.push(
    { seq: sentSeq + 1, sender: sent.sender, human: true, sent_at_ms: Date.now(),
      text: 'asked @ops to hand off its work and leave #passkeys',
      departure: { request_id: 'q1', handle: 'ops', state: 'requested' } },
    { seq: sentSeq + 2, sender: 'riley', human: true, sent_at_ms: Date.now(),
      text: 'withdrew the request for @ops to leave #passkeys',
      departure: { request_id: 'q1', handle: 'ops', state: 'withdrawn' } });
  h.pushLiveView(actionsView, '"v-actions"');
  await h.flush();
  assert.match(streamEl.querySelector('.waiting-row')?.textContent || '', /Waiting for @codex/,
    'asking an agent to leave, or withdrawing that, does not answer');

  // @ops leaves the channel before @codex answers: the person is still waiting.
  const leftView = structuredClone(actionsView);
  leftView.channels[0].messages.push({
    seq: sentSeq + 3, sender: 'ops', model: 'gpt-5.4', sent_at_ms: Date.now(),
    text: 'ops left #passkeys', gone: 'left', last_seen_unix: Math.floor(Date.now() / 1000),
  });
  h.pushLiveView(leftView, '"v-left"');
  await h.flush();
  assert.equal(streamEl.querySelector('.is-departure-event .plan-event-summary')?.textContent, 'left #passkeys');
  assert.match(streamEl.querySelector('.waiting-row')?.textContent || '', /Waiting for @codex/);

  const repliedView = structuredClone(leftView);
  repliedView.channels[0].messages.push({ seq: sentSeq + 4, sender: 'codex', sent_at_ms: Date.now(), text: 'Keeping it.' });
  h.pushLiveView(repliedView, '"v-replied"');
  await h.flush();
  assert.equal(streamEl.querySelector('.waiting-row'), null);
});

test('the waiting row credits only addressed channel readers', async (t) => {
  const cases = [
    {
      name: 'a missing named position cannot be replaced by another reader',
      text: '@lead can you take a look?',
      positions: { ops: 100 },
      label: 'Waiting for @lead…',
    },
    {
      name: 'an idle recipient’s saved position still supplies evidence',
      text: '@LEAD can you take a look?',
      positions: { lead: 100 },
      label: '@lead read your message · waiting for reply…',
      read: true,
    },
    {
      name: 'only the named reader gets credit when another recipient is missing',
      text: '@lead and @ops can you take a look?',
      positions: { ops: 100 },
      label: '@ops read your message · waiting for reply…',
      read: true,
    },
    {
      name: 'several readers are counted without claiming the others read',
      text: '@lead @ops @db can you take a look?',
      positions: { lead: 100, ops: 100, db: 99 },
      label: '2 recipients read your message · waiting for reply…',
      read: true,
    },
    {
      name: 'a trimmed parent still identifies the exact reply recipient',
      text: 'Please take a look.',
      reply: true,
      trimmedAuthor: 'Lead',
      positions: { lead: 100, ops: 100 },
      label: 'Waiting for @Lead…',
    },
    {
      name: 'a reply can have both an author and a named recipient',
      text: '@ops please take a look too.',
      reply: true,
      trimmedAuthor: 'Lead',
      positions: { Lead: 100, ops: 99, db: 100 },
      label: '@Lead read your message · waiting for reply…',
      read: true,
    },
    {
      name: 'a reply with an unknown author stays waiting',
      text: 'Please take a look.',
      reply: true,
      trimmedAuthor: '',
      positions: { ops: 100 },
      label: 'Waiting for a reply…',
    },
    {
      name: 'the addressed member leaving does not credit someone else',
      text: '@Lead can you take a look?',
      positions: { Lead: 99, ops: 100 },
      leaving: 'Lead',
      label: 'Waiting for @Lead…',
    },
    {
      name: 'a plain channel post can be read by any other member',
      text: 'Can someone take a look?',
      positions: { ops: 100 },
      label: 'Someone read your message · waiting for reply…',
      read: true,
    },
    {
      name: 'an @all post can be read by any other member',
      text: '@all can someone take a look?',
      positions: { ops: 100 },
      label: 'Someone read your message · waiting for reply…',
      read: true,
    },
  ];

  for (const scenario of cases) {
    await t.test(scenario.name, async () => {
      const initialView = {
        swarm: 'passkey-rollout',
        agents: [{ handle: 'ops', model: 'gpt-5.4', channels: ['#passkeys'], last_seen_unix: 100 }],
        channels: [{
          name: '#passkeys',
          head_seq: 1,
          positions: [{ handle: 'ops', read_seq: 1, behind: 0, mentioned: false }],
          messages: [{ seq: 1, sender: 'Lead', sent_at_ms: 1000, text: 'The tests are ready.' }],
        }],
        inboxes: [],
      };
      const h = createWorkspaceHarness({ initialView });
      await h.flush();
      const stream = h.byId.get('message-stream');
      if (scenario.reply) await stream.querySelector('[data-focus-key="reply:#passkeys:1"]').click();
      const textarea = h.byId.get('send-text');
      textarea.value = scenario.text;
      await textarea.dispatch('input');
      await textarea.dispatch('keydown', { key: 'Enter' });
      await h.flush();

      const liveView = structuredClone(h.window.ChorusUI.state.view);
      const channel = liveView.channels[0];
      const sent = channel.messages.at(-1);
      assert.equal(sent.seq, 100);
      channel.head_seq = sent.seq;
      channel.positions = Object.entries(scenario.positions).map(([handle, read_seq]) => ({
        handle, read_seq, behind: sent.seq - read_seq, mentioned: false,
      }));
      if (scenario.reply) {
        assert.equal(sent.reply_to, 1);
        channel.messages.shift();
        if (scenario.trimmedAuthor) sent.reply_to_sender = scenario.trimmedAuthor;
      }
      if (scenario.leaving) {
        h.pushLiveView(liveView, '"before-leave"');
        await h.flush();
        assert.equal(stream.querySelector('.waiting-label')?.textContent, 'Waiting for @Lead…');
        channel.positions = channel.positions.filter((p) => p.handle !== scenario.leaving);
        channel.head_seq++;
        channel.messages.push({
          seq: channel.head_seq, sender: scenario.leaving, sent_at_ms: sent.sent_at_ms + 100,
          text: `${scenario.leaving} left #passkeys`, gone: 'left', last_seen_unix: 100,
        });
      }
      h.pushLiveView(liveView, '"recipient-positions"');
      await h.flush();
      const row = stream.querySelector('.waiting-row');
      assert.equal(row?.textContent, scenario.label);
      assert.equal(row.classList.contains('is-read'), Boolean(scenario.read));
      h.window.ChorusUI.state.pollAbort?.abort();
    });
  }
});

test('the roster distinguishes inactive agents from former members across live updates', async () => {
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
        handle: 'db', role: 'Database Specialist', model: 'Muse Ember 1.1', channels: ['#passkeys'], last_seen_unix: nowUnix,
        watching_on_this_server: true, unread_mentions: 3, oldest_unread_mention_ms: now - 2 * 3600000,
        wake_problem: 'signalled_not_reading',
      },
      {
        handle: 'lead', role: 'Tech Lead', model: 'claude-sonnet-4-6', channels: ['#passkeys'], last_seen_unix: nowUnix,
        watching_on_this_server: true, unread_mentions: 0,
      },
    ],
    // The view records inactive agents and former members in the same list.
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
  const mark = rows[1].querySelector('.team-avatar').querySelector('img');
  assert.equal(mark?.className, 'agent-brand-logo provider-muse');
  assert.equal(mark.src, '/ui/brands/muse.svg');
  const { resolveIdentity } = h.window.ChorusUI;
  assert.equal(resolveIdentity('worker', 'Muse').provider, 'muse');
  assert.equal(resolveIdentity('ember', 'unrelated').provider, null);
  assert.equal(resolveIdentity('ember', 'human').provider, 'human');
  assert.deepEqual(rows.map((row) => row.classList.contains('is-departed')), [false, false, false, false]);
  // The wake diagnosis stays visible beside the unread count's own line.
  assert.deepEqual(lines(rows[0]), ['1 unread mention · 14m', 'no Chorus watch running']);
  assert.deepEqual(lines(rows[1]), ['3 unread mentions · 2h', 'notified, messages unread']);
  assert.equal(rows[1].querySelector('.team-role').getAttribute('title'), '3 unread mentions · oldest 2h ago');
  assert.deepEqual(lines(rows[2]), ['Tech Lead']);
  assert.deepEqual(lines(rows[3]), ['Inactive · last seen 8h ago', '6 unread mentions · 7h']);
  assert.equal(status(rows[0]), 'Present · registered · no Chorus watch running');
  assert.equal(status(rows[1]), 'Present · listening for messages · notified, messages unread');
  assert.equal(status(rows[3]), 'Inactive · last seen 8h ago');
  assert.equal(toggle().textContent, '1 former member');
  assert.equal(toggle().getAttribute('aria-expanded'), 'false');
  assert.equal(team.querySelector('#team-departed').hidden, true);

  toggle().focus();
  await toggle().click();
  assert.equal(toggle().getAttribute('aria-expanded'), 'true');
  assert.equal(h.document.activeElement, toggle());
  assert.equal(team.querySelector('#team-departed').hidden, false);
  assert.deepEqual(handles(), ['@api', '@db', '@lead', '@aux', '@ops']);
  assert.deepEqual(lines(teamRows()[4]), ['Left 22m ago']);
  assert.equal(teamRows()[4].classList.contains('is-departed'), true);

  // The card of a present agent that is not listening says what present
  // means, and what the agent has not read.
  const details = h.byId.get('agent-details');
  const facts = () => {
    const terms = [...details.querySelectorAll('dt')].map((node) => node.textContent);
    const values = [...details.querySelectorAll('dd')].map((node) => node.textContent);
    return Object.fromEntries(terms.map((term, i) => [term, values[i]]));
  };
  h.window.ChorusUI.actions.inspectAgent('api',
    h.byId.get('team-list').querySelector('[data-focus-key="team:api"]'));
  assert.equal(facts().Status, 'Present · registered · last seen 3m ago · no Chorus watch running');
  assert.equal(facts()['Not read'], '1 unread mention · 14m ago');
  assert.equal(details.querySelector('.agent-wake-help code')?.textContent, 'chorus watch api');
  h.window.ChorusUI.actions.inspectAgent('db',
    h.byId.get('team-list').querySelector('[data-focus-key="team:db"]'));
  assert.equal(facts().Status, 'Present · listening for messages · notified, messages unread');
  assert.equal(details.querySelector('.agent-wake-help'), null);
  h.window.ChorusUI.actions.inspectAgent('lead',
    h.byId.get('team-list').querySelector('[data-focus-key="team:lead"]'));
  assert.equal(facts().Status, 'Present · listening for messages');
  assert.equal('Not read' in facts(), false);

  // An inactive agent keeps its identity and unread state in the profile.
  h.window.ChorusUI.actions.inspectAgent('aux',
    h.byId.get('team-list').querySelector('[data-focus-key="team:aux"]'));
  assert.equal(facts().Status, 'Inactive · last seen 8h ago');
  assert.equal(facts()['Not read'], '6 unread mentions · oldest 7h ago');
  assert.equal(facts().Model, 'gpt-5.4');
  assert.equal(details.querySelector('.agent-role')?.textContent, 'QA Engineer');
  h.window.ChorusUI.actions.inspectAgent('ops',
    h.byId.get('team-list').querySelector('[data-focus-key="team:ops"]'));
  assert.equal(facts().Status, 'Left 22m ago');

  // A quiet swarm sends nothing new, and the ages still move on: each poll
  // that ends unchanged redraws them.
  elapsed = 60000;
  h.answerUnchanged();
  await h.flush();
  assert.deepEqual(lines(teamRows()[0]), ['1 unread mention · 15m', 'no Chorus watch running']);
  assert.deepEqual(lines(teamRows()[4]), ['Left 23m ago']);
  assert.equal(facts().Status, 'Left 23m ago', 'the open card follows');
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
  assert.equal(toggle().textContent, '1 former member');
  assert.equal(h.document.activeElement, toggle(), 'a poll preserves focus on the disclosure');
  assert.deepEqual(handles(), ['@api', '@db', '@lead', '@aux']);
  assert.deepEqual(lines(teamRows()[3]), ['Inactive · last seen 8h ago']);

  h.window.ChorusUI.actions.inspectAgent('aux', team.querySelector('[data-focus-key="team:aux"]'));
  const resumed = {
    ...noUnread,
    agents: [...noUnread.agents, {
      handle: 'aux', role: 'QA Engineer', model: 'gpt-5.4', channels: ['#passkeys'],
      last_seen_unix: nowUnix + 60, watching_on_this_server: true, unread_mentions: 0,
    }],
    departed: [noUnread.departed[1]],
  };
  h.pushLiveView(resumed, '"resumed"');
  await h.flush();
  assert.equal(handles().filter((handle) => handle === '@aux').length, 1);
  assert.equal(facts().Status, 'Present · listening for messages');

  h.pushLiveView({ ...resumed, departed: [] }, '"no-departures"');
  await h.flush();
  assert.equal(toggle(), null);
});

test('a retained quiet channel returned by the server opens with the plan and its inactive member', async () => {
  const announcement = { seq: 1, sender: 'lead', sent_at_ms: 1000, text: 'Keep the login contract stable.' };
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [],
    departed: [{ handle: 'lead', gone: 'expired', last_seen_unix: 100, unread_mentions: 0 }],
    channels: [{
      name: '#passkeys', head_seq: 1, pin: announcement, messages: [announcement],
      positions: [{ handle: 'lead', read_seq: 1, behind: 0, mentioned: false }],
    }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  const team = h.byId.get('team-list');
  assert.match(team.querySelector('.team-role')?.textContent || '', /^Inactive · last seen /);
  assert.equal(team.querySelector('.team-departed-toggle'), null);
  assert.ok(h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#passkeys"]'));
  assert.match(h.byId.get('active-subtitle').textContent, /Keep the login contract stable/);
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

test('the conversations timeline filters exact message sources and opens the selected turn without acknowledging it', async () => {
  const message = (seq, sender, sent_at_ms, text, fields = {}) => ({ seq, sender, sent_at_ms, text, ...fields });
  const initialView = {
    swarm: 'release',
    attention: { viewer: 'dana', conversations: [unseenCounter('@dana', 1, 1, 'bot')] },
    agents: [
      ...['bot', 'editor'].map((handle) => ({ handle, model: 'test', channels: ['#ops', '#news'] })),
      { handle: 'Dana', model: 'human', channels: [] },
    ],
    channels: [
      { name: '#ops', head_seq: 8, positions: [], pin: null, messages: [
        message(1, 'bot', 1000, 'Test the merge.'),
        message(2, 'editor', 4000, 'The tests are green.', { reply_to: 1 }),
        message(3, 'bot', 6000, '', { gone: 'left' }),
        message(4, 'editor', 7000, '@bot @Dana check the handoff.'),
        message(5, 'bot', 8000, 'Handoff received.'),
        message(6, 'editor', 9000, '@bot filtered handoff'),
        message(7, 'Dana', 10000, 'An intervening note'),
        message(8, 'bot', 11000, 'Another filtered handoff'),
      ] },
      { name: '#news', head_seq: 5, positions: [], pin: null, messages: [
        message(2, 'bot', 2000, 'An earlier post was trimmed.', { reply_to: 1 }),
        message(3, 'Dana', 7500, '@bot this is a different channel.'),
        message(5, 'bot', 8400, 'A missing entry separates these turns.'),
      ] },
    ],
    inboxes: [
      { recipient: 'dana', head_seq: 1, read_seq: 0, messages: [message(1, 'bot', 1500, 'Approve the merge?')] },
      { recipient: 'bot', head_seq: 1, read_seq: 0, messages: [message(1, 'dana', 3000, 'Wait for verification.', { human: true })] },
      { recipient: 'editor', head_seq: 2, read_seq: 0, messages: [message(2, 'Dana', 2500, 'Check the guide.', { human: true, reply_to: 1 })] },
    ],
  };
  const h = createWorkspaceHarness({ initialView, swarms: ['release'], handle: 'dana', hash: '#swarm=release&target=%23ops' });
  await h.flush();
  const map = h.byId.get('discussion-map');
  const toggle = h.byId.get('btn-toggle-map');
  const openOverview = () => h.byId.get('open-conversations').click();
  const filter = (group) => h.byId.get('conversation-filters').querySelector(`[data-filter="${group}"]`).click();
  const dots = () => map.querySelectorAll('.map-dot').map((node) => node.dataset.focusKey.slice('map-dot:'.length));
  const dot = (key) => map.querySelector(`[data-focus-key="map-dot:${key}"]`);
  const arcs = () => map.querySelectorAll('.map-arc').length;
  const mentionArcs = () => map.querySelectorAll('.map-arc[stroke-dasharray]');
  const deliveries = () => map.querySelectorAll('.map-dm-delivery');
  const lane = (handle) => map.querySelector(`[data-focus-key="map-lane:${handle}"]`);
  const search = h.byId.get('search-input');
  const group = h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]');

  assert.equal(arcs(), 2, 'the dedicated channel plots its reply and addressed handoff');
  assert.equal(deliveries().length, 0);
  await openOverview();
  assert.deepEqual(dots(), ['#ops:1', '@dana:1', '#news:2', '@editor:2', '@bot:1', '#ops:2',
    '#ops:4', '#news:3', '#ops:5', '#news:5', '#ops:6', '#ops:7', '#ops:8']);
  assert.equal(arcs(), 2, 'All plots the reply and the same-channel mention, without cross-source links');
  assert.equal(deliveries().length, 3, 'each plotted DM has one delivery arrow and one sender dot');
  assert.equal(mentionArcs().length, 1);
  const originX = Number(mentionArcs()[0].getAttribute('d').match(/^M([\d.]+) /)[1]);
  const dotX = Number(dot('#ops:4').querySelector('.map-dot-core').getAttribute('cx'));
  assert.ok(Math.abs(originX - dotX) < 0.1, 'the handoff starts in #ops, even when another channel speaks between the turns');
  assert.match(dot('#ops:2').getAttribute('aria-label'), /Solid line: reply to @bot\./);
  assert.match(dot('#ops:5').getAttribute('aria-label'), /Dashed line: @editor mentioned @bot/);
  assert.match(dot('#ops:5').querySelector('title').textContent, /Dashed line: @editor mentioned @bot/);
  await dot('#ops:5').dispatch('focus');
  const hint = map.querySelector('.map-connection-hint');
  assert.equal(hint.hidden, false);
  assert.match(hint.textContent, /Dashed line: @editor mentioned @bot/);
  await dot('#ops:2').dispatch('focus');
  assert.equal(hint.hidden, false);
  assert.match(hint.textContent, /Solid line: reply to @bot\./);
  await dot('#ops:2').dispatch('keydown', { key: 'Escape' });
  assert.equal(hint.hidden, true);
  assert.match(dot('@editor:2').getAttribute('aria-label'), /Arrow: @Dana sent a direct message to @editor\./);
  assert.match(dot('@editor:2').querySelector('title').textContent, /Arrow: @Dana sent a direct message to @editor\./);
  await dot('@editor:2').dispatch('focus');
  assert.match(hint.textContent, /Arrow: @Dana sent a direct message to @editor\./);
  assert.ok(map.querySelector('[data-focus-key="map-lane:dana"]'));
  assert.ok(map.querySelector('[data-focus-key="map-lane:Dana"]'));

  await group.click();
  assert.equal(arcs(), 2, 'grouped Overview uses the same channel relationships');
  assert.equal(mentionArcs().length, 1);
  assert.equal(deliveries().length, 3);
  await group.click();
  search.value = 'filtered handoff';
  await search.dispatch('input');
  assert.deepEqual(dots(), ['#ops:6', '#ops:8']);
  assert.equal(arcs(), 0, 'filtering an intervening message cannot create a handoff');
  search.value = '';
  await search.dispatch('input');

  await filter('channels');
  assert.deepEqual(dots(), ['#ops:1', '#news:2', '#ops:2', '#ops:4', '#news:3',
    '#ops:5', '#news:5', '#ops:6', '#ops:7', '#ops:8']);
  assert.equal(deliveries().length, 0);
  await filter('team');
  assert.deepEqual(dots(), ['@editor:2']);
  assert.equal(map.hidden, false);
  assert.equal(toggle.hidden, false);
  assert.equal(arcs(), 0);
  assert.equal(deliveries().length, 1);
  assert.equal(lane('editor').getAttribute('hidden'), null, 'the recipient has a visible row without a sender dot');
  const yOf = (node) => Number(node.getAttribute('transform').match(/translate\(0 ([\d.]+)\)/)[1]);
  const [x, senderY, recipientY] = deliveries()[0].getAttribute('d').match(/^M([\d.]+) ([\d.]+) V([\d.]+)/).slice(1).map(Number);
  assert.equal(x, Number(dot('@editor:2').querySelector('.map-dot-core').getAttribute('cx')));
  assert.equal(senderY, yOf(lane('Dana')));
  assert.equal(recipientY, yOf(lane('editor')));
  await toggle.click();
  await filter('mine');
  assert.equal(map.hidden, true, 'changing filter respects a collapsed timeline');
  await toggle.click();
  assert.deepEqual(dots(), ['@dana:1', '@bot:1']);
  assert.equal(deliveries().length, 2);

  search.value = 'merge';
  await search.dispatch('input');
  assert.deepEqual(dots(), ['@dana:1']);
  assert.equal(deliveries().length, 1);
  search.value = 'missing';
  await search.dispatch('input');
  assert.equal(map.hidden, true);
  assert.equal(toggle.hidden, true);
  search.value = '';
  await search.dispatch('input');

  dot('@bot:1').focus();
  await dot('@bot:1').dispatch('keydown', { key: 'ArrowLeft' });
  assert.equal(h.document.activeElement, dot('@dana:1'));
  await dot('@dana:1').dispatch('keydown', { key: 'Enter' });
  const { state } = h.window.ChorusUI;
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(state.selectedMessage.target, '@dana');
  assert.equal(state.selectedMessage.seq, 1);
  assert.equal(h.byId.get('message-stream').querySelector('.message-row.is-selected').dataset.messageKey, '@dana:1');
  assert.deepEqual(dots(), ['@dana:1', '@bot:1']);
  await dot('@bot:1').click();
  assert.equal(state.selectedMessage.target, '@bot');
  assert.equal(state.selectedMessage.seq, 1);
  assert.equal(h.byId.get('message-stream').querySelector('.message-row.is-selected').dataset.messageKey, '@bot:1');
  assert.deepEqual(h.acknowledged, []);
  assert.deepEqual(h.posted, []);
  await h.byId.get('message-stream').querySelector('[data-focus-key="source:@bot:1"]').click();
  assert.equal(state.selectedTarget.pairKey, 'bot↔dana');
  assert.equal(deliveries().length, 2, 'delivery also applies to the dedicated DM timeline');
  state.pollAbort?.abort();
});

test('a visible channel reply keeps its connection when the original message scrolls out of Overview', async () => {
  const original = { seq: 1, sender: 'original-author', sent_at_ms: 1000, text: 'Check the plan.' };
  const reply = { seq: 2, sender: 'reader', sent_at_ms: 91000, text: 'The plan works.', reply_to: 1 };
  const traffic = Array.from({ length: 88 }, (_, i) => ({
    seq: i + 1, sender: i % 2 ? 'editor' : 'builder', sent_at_ms: 2000 + i * 1000, text: `Progress ${i + 1}`,
  }));
  const initialView = {
    swarm: 'review', agents: [], inboxes: [], channels: [
      { name: '#plan', head_seq: 2, pin: null, positions: [], messages: [original, reply] },
      { name: '#updates', head_seq: 88, pin: null, positions: [], messages: traffic },
    ],
  };
  const h = createWorkspaceHarness({ initialView, swarms: ['review'], hash: '#swarm=review&target=conversations' });
  const map = h.byId.get('discussion-map');
  map.clientWidth = 1000;
  await h.flush();
  const group = h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]');
  const scroller = map.querySelector('.map-scroller');
  const arc = () => map.querySelector('.map-arc');
  const dot = (seq) => map.querySelector(`[data-focus-key="map-dot:#plan:${seq}"]`);
  const originalLane = () => map.querySelector('[data-focus-key="map-lane:original-author"]');
  const hint = map.querySelector('.map-connection-hint');
  const selectTime = async (left) => {
    scroller.scrollLeft = left;
    await scroller.dispatch('scroll');
  };
  const assertContinuation = async () => {
    assert.equal(originalLane().getAttribute('hidden'), '');
    assert.equal(dot(2).getAttribute('hidden'), null);
    assert.equal(arc().getAttribute('hidden'), null, 'the retained reply keeps a visible connection');
    const x = Number(dot(2).querySelector('.map-dot-core').getAttribute('cx'));
    const y = Number(dot(2).getAttribute('transform').match(/translate\(0 ([\d.]+)\)/)[1]);
    assert.ok(arc().getAttribute('d').endsWith(` ${x} ${y}`), 'the line ends at the reply dot');
    assert.match(dot(2).getAttribute('aria-label'), /reply to @original-author\. The original message is outside the time window\./);
    assert.match(dot(2).querySelector('title').textContent, /outside the time window/);
    await dot(2).dispatch('focus');
    assert.match(hint.textContent, /outside the time window/);
  };
  for (const grouped of [false, true]) {
    if (grouped) await group.click();
    const latestLeft = Number(scroller.dataset.svgWidth) - Number(scroller.dataset.plotWidth);
    await selectTime(latestLeft);
    await assertContinuation();
    await selectTime(0);
    assert.equal(dot(2).getAttribute('hidden'), '');
    assert.equal(arc().getAttribute('hidden'), '', 'the continuation disappears with its reply');
    await selectTime(latestLeft);
    await assertContinuation();
  }

  map.clientWidth = 3500;
  h.pushLiveView(initialView, '"wide-reply-map"');
  await h.flush();
  assert.equal(originalLane().getAttribute('hidden'), null);
  assert.equal(arc().getAttribute('hidden'), null);
  assert.match(arc().getAttribute('d'), /^M18 [\d.]+ C/, 'the full curve starts at the original dot');
  assert.match(dot(2).getAttribute('aria-label'), /reply to @original-author\.$/);
  await dot(2).dispatch('focus');
  assert.match(hint.textContent, /reply to @original-author\.$/);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('member controls share one exact sender filter across the stream, timeline, and conversation previews', async () => {
  const initialView = {
    swarm: 'release',
    agents: ['bot', 'Bot', 'quiet'].map((handle) => ({ handle, model: 'test', channels: ['#ops', '#news'] })),
    channels: [
      { name: '#ops', head_seq: 3, positions: [], messages: [
        { seq: 1, sender: 'bot', sent_at_ms: 1000, text: 'Testing the merge.' },
        { seq: 2, sender: 'Bot', sent_at_ms: 2000, text: 'The review has started.' },
        { seq: 3, sender: 'bot', sent_at_ms: 3000, text: '', gone: 'left' },
      ] },
      { name: '#news', head_seq: 1, positions: [], messages: [
        { seq: 1, sender: 'Bot', sent_at_ms: 3000, text: 'Release notes are ready.' },
      ] },
    ],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView, swarms: ['release'], handle: 'dana', hash: '#swarm=release&target=%23ops' });
  await h.flush();
  const team = (handle) => h.byId.get('team-list').querySelector(`[data-focus-key="team:${handle}"]`);
  const map = h.byId.get('discussion-map');
  const stream = h.byId.get('message-stream');
  const chip = h.byId.get('member-filter');
  const details = h.byId.get('agent-details');
  const draft = h.byId.get('send-text');
  const rows = () => stream.querySelectorAll('article.message-row').map((row) => row.dataset.messageKey);
  const dots = () => map.querySelectorAll('.map-dot').map((dot) => dot.dataset.focusKey);
  const clear = () => chip.querySelector('.member-filter-clear').click();

  draft.value = 'An unsent reply';
  await draft.dispatch('input');
  const recipient = h.byId.get('send-target').value;
  await team('bot').dispatch('pointerenter', { pointerType: 'mouse' });
  assert.equal(details.getAttribute('role'), 'tooltip');
  assert.match(details.textContent, /@bot/);
  assert.equal(details.querySelector('button'), null);
  assert.notEqual(h.document.activeElement, details);
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(details.hidden, true);

  await team('bot').click();
  assert.deepEqual(rows(), ['#ops:1']);
  assert.deepEqual(dots(), ['map-dot:#ops:1']);
  assert.equal(team('bot').getAttribute('aria-pressed'), 'true');
  assert.match(chip.textContent, /Messages from @bot/);
  await chip.querySelector('.member-filter-details').click();
  assert.equal(details.getAttribute('role'), 'dialog');
  assert.ok(details.querySelector('[data-focus-key="dm:bot"]'));
  await h.dispatchDocument('keydown', { key: 'Escape' });

  await team('bot').click();
  assert.equal(chip.hidden, true);
  assert.deepEqual(rows(), ['#ops:1', '#ops:2', '#ops:3']);
  await map.querySelector('[data-focus-key="map-lane:Bot"]').dispatch('keydown', { key: 'Enter' });
  assert.deepEqual(rows(), ['#ops:2']);
  assert.deepEqual(dots(), ['map-dot:#ops:2']);

  await team('quiet').click();
  assert.match(stream.textContent, /No matching messages from @quiet/);
  assert.equal(map.hidden, true);
  await clear();
  assert.equal(draft.value, 'An unsent reply');
  assert.equal(h.byId.get('send-target').value, recipient);

  await h.byId.get('open-conversations').click();
  await team('bot').click();
  assert.deepEqual(rows(), ['#ops:1']);
  assert.deepEqual(dots(), ['map-dot:#ops:1']);
  await h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]').click();
  const previews = h.byId.get('conversation-list').querySelectorAll('.conversation-preview');
  assert.deepEqual(previews.map((preview) => preview.textContent), ['@bot: Testing the merge.']);
  assert.deepEqual(dots(), ['map-dot:#ops:1']);
  assert.deepEqual(h.acknowledged, []);
  assert.deepEqual(h.posted, []);
  h.window.ChorusUI.state.pollAbort?.abort();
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

test('a timeline lane that comes or goes keeps a reader scrolled back on the same messages, and leaves a reader following the newest message alone', async () => {
  // Four agents talk throughout; a fifth sender appears only in the newest
  // messages, so its lane shows only while the timeline's window reaches them.
  const senders = ['alder', 'catalog', 'editor', 'finch'];
  const baseMs = Date.UTC(2026, 11, 15, 16, 0, 0);
  const messages = Array.from({ length: 60 }, (_, i) => ({
    seq: i + 1,
    sender: i >= 56 ? 'newlane' : senders[i % senders.length],
    sent_at_ms: baseMs + i * 30_000,
    text: `Turn ${i + 1}`,
  }));
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [...senders, 'newlane'].map((handle) => ({
      handle, model: 'gpt-5.4', channels: ['#build'], last_seen_unix: 100, watching_on_this_server: true,
    })),
    channels: [{ name: '#build', head_seq: 60, positions: [], pin: null, messages }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView, hash: '#target=%23build' });
  const mapEl = h.byId.get('discussion-map');
  mapEl.clientWidth = 1000;
  await h.flush();
  const scroller = mapEl.querySelector('.map-scroller');
  const newestEnd = scroller.scrollLeft;
  assert.ok(newestEnd > 0, 'the timeline overflows and opens at its newest end');

  // As in the page, the timeline sits above the stream in one column: each
  // pixel the lanes gain is a pixel the stream loses at its top edge.
  const streamEl = h.byId.get('message-stream');
  const lanesHeight = () => Number(mapEl.querySelector('.map-rail svg').getAttribute('height'));
  const assertWholeRows = () => {
    const actors = mapEl.querySelectorAll('.map-lane-actor').filter((actor) => !actor.hidden);
    const targets = mapEl.querySelectorAll('.map-row-targets span');
    const pitch = Number(scroller.dataset.laneHeight);
    assert.deepEqual(targets.map((target) => target.dataset.handle),
      actors.map((actor) => actor.dataset.focusKey.slice('map-lane:'.length)));
    assert.equal(lanesHeight(), targets.length * pitch, 'lane SVG has a whole number of rows');
    assert.equal(Number(mapEl.querySelector('.map-svg').getAttribute('height')), lanesHeight());
  };
  assertWholeRows();
  Object.defineProperty(streamEl, 'clientHeight', { configurable: true, get: () => 700 - lanesHeight() });
  streamEl.scrollHeight = 3000;
  // Where the stream's content starts on screen, give or take a constant.
  const contentTop = () => lanesHeight() - streamEl.scrollTop;
  const showWindow = async (left) => {
    scroller.scrollLeft = left;
    await scroller.dispatch('scroll');
  };

  // The reader scrolls back. The timeline's window leaves the newest
  // messages, then returns to them, as it does when an update brings a new
  // sender's message: the lane goes, then comes back. The messages on screen
  // stay where they were.
  streamEl.scrollTop = streamEl.scrollHeight - streamEl.clientHeight;
  await streamEl.dispatch('scroll');
  streamEl.scrollTop = 1200;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, false);
  const withLane = lanesHeight();
  const before = contentTop();
  await showWindow(0);
  assert.ok(lanesHeight() < withLane, 'the newest sender has no lane at the start of the timeline');
  assertWholeRows();
  assert.equal(contentTop(), before, 'the messages stay put when a lane goes');
  await showWindow(newestEnd);
  assert.equal(lanesHeight(), withLane);
  assert.equal(contentTop(), before, 'the messages stay put when a lane comes');

  // A reader following the newest message, here partway through the glide
  // to it, stays with it: the timeline does not move the stream.
  streamEl.scrollTop = streamEl.scrollHeight - streamEl.clientHeight;
  await streamEl.dispatch('scroll');
  assert.equal(h.window.ChorusUI.state.pinnedToBottom, true);
  streamEl.scrollTop -= 100;
  const gliding = streamEl.scrollTop;
  await showWindow(0);
  assert.ok(lanesHeight() < withLane);
  assert.equal(streamEl.scrollTop, gliding, 'the glide to the newest message goes on undisturbed');
});

test('seen unanswered questions stay visible outside top-5 DMs, question focus respects touch vs mouse/keyboard and drafts, title tooltips populate, and timeline adapts to 1-turn overview vs detail and phone resize', async () => {
  const peers = ['nina', 'omar', 'priya', 'quinn', 'rosa', 'stefan', 'zinnia'];
  const initialView = {
    swarm: 'library',
    attention: { viewer: 'sam', conversations: [] },
    agents: peers.map((handle) => ({
      handle, model: 'Muse', channels: ['#library-catalog-import-plan'], last_seen_unix: 100, watching_on_this_server: true,
    })),
    channels: [{
      name: '#library-catalog-import-plan',
      head_seq: 1,
      positions: [],
      pin: null,
      messages: [{ seq: 1, sender: 'nina', model: 'Muse', sent_at_ms: 9000, text: 'Catalog import plan is ready.' }],
    }],
    inboxes: [{
      recipient: 'sam',
      head_seq: 7,
      read_seq: 7,
      messages: [
        { seq: 1, sender: 'zinnia', model: 'Muse', sent_at_ms: 1000, text: 'Which import format should we support first?' },
        { seq: 2, sender: 'stefan', model: 'Muse', sent_at_ms: 2000, text: 'FYI finished review.' },
        { seq: 3, sender: 'rosa', model: 'Muse', sent_at_ms: 3000, text: 'FYI updated fixtures.' },
        { seq: 4, sender: 'quinn', model: 'Muse', sent_at_ms: 4000, text: 'FYI checked schema.' },
        { seq: 5, sender: 'priya', model: 'Muse', sent_at_ms: 5000, text: 'FYI ran lint.' },
        { seq: 6, sender: 'omar', model: 'Muse', sent_at_ms: 6000, text: 'FYI verified docs.' },
        { seq: 7, sender: 'nina', model: 'Muse', sent_at_ms: 7000, text: 'FYI ready for smoke.' },
      ],
    }],
  };

  const h = createWorkspaceHarness({
    initialView,
    swarms: ['library'],
    handle: 'sam',
    hash: '#swarm=library&target=conversations',
  });
  await h.flush();
  const textarea = h.byId.get('send-text');
  const titleEl = h.byId.get('active-title');
  const mapEl = h.byId.get('discussion-map');
  const qLink = h.byId.get('question-link');

  // 1. The explicit All conversations link sets the active rail item and tooltip.
  assert.equal(h.window.ChorusUI.state.selectedTarget.kind, 'conversations');
  assert.equal(h.byId.get('nav-conversations').getAttribute('aria-current'), 'page');
  assert.equal(titleEl.title, 'All conversations');

  // 2. Single-question pill puts DM source type ahead of @zinnia on wide bars, carries compact icon+count spans for constrained widths, and preserves full aria-label.
  assert.equal(qLink.textContent, '1 question · DM · @zinnia');
  assert.equal(qLink.querySelector('.question-count-num')?.textContent, '1');
  assert.ok(qLink.querySelector('.question-compact-icon'), 'compact question icon present for narrow widths');
  assert.equal(qLink.getAttribute('aria-label'), 'Question from @zinnia · DM');

  // 3. Even with unseen=0 and 6 newer DMs ahead of @zinnia, @zinnia stays visible in #dm-nav with "?" pill,
  // while @stefan (6th newest, no question, no unseen) folds under Earlier messages (1).
  const zinniaNav = h.byId.get('dm-nav').querySelector('[data-nav-key="dm:sam↔zinnia"]');
  assert.ok(zinniaNav, 'seen unanswered question DM must remain visible outside top-5');
  assert.equal(zinniaNav.querySelector('.question-pill')?.textContent, '?');
  assert.equal(zinniaNav.getAttribute('aria-label'), '@zinnia, question for you');
  assert.equal(h.byId.get('dm-nav').querySelector('[data-nav-key="dm:sam↔stefan"]'), null);
  assert.equal(h.byId.get('mobile-attention-dot').hidden, false);

  // 4. Filtering overview to Channels leaves 1 matching turn and keeps the 1-dot overview timeline visible,
  // whereas opening a 1-message channel or 1-message DM detail hides the timeline.
  await h.byId.get('conversation-filters').querySelector('[data-filter="channels"]').click();
  assert.equal(mapEl.hidden, false, '1-dot overview timeline stays visible for matching filter');
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library-catalog-import-plan"]').click();
  assert.equal(titleEl.textContent, '#library-catalog-import-plan');
  assert.equal(titleEl.title, '#library-catalog-import-plan', 'a long channel name stays readable on hover');
  assert.equal(mapEl.hidden, true, '1-message channel detail hides timeline');

  // 5. Touch tap on #question-link opens @zinnia's 1-message DM (hiding timeline) without focusing #send-text;
  // touch tap on "Not now" likewise keeps focus off #send-text so no mobile keyboard opens.
  await qLink.dispatch('click', { detail: 1, pointerType: 'touch' });
  assert.equal(h.window.ChorusUI.state.selectedTarget.pairKey, 'sam↔zinnia');
  assert.equal(titleEl.textContent, '@zinnia');
  assert.equal(mapEl.hidden, true, '1-message DM detail hides timeline');
  assert.equal(h.document.activeElement, titleEl, 'touch tap must not summon mobile keyboard');
  await h.byId.get('composer-context-bar').querySelector('.question-later-btn').dispatch('click', { detail: 1, pointerType: 'touch' });
  assert.equal(h.document.activeElement, titleEl, 'touch Not now keeps focus on conversation title');

  // 6. Desktop mouse click and keyboard Enter on #question-link focus #send-text when empty,
  // and desktop mouse "Not now" moves focus to #send-text while preserving any typed draft.
  await h.byId.get('nav-conversations').click();
  h.window.ChorusUI.state.handledQuestions.clear();
  h.pushLiveView(structuredClone(initialView), '"reset-1"');
  await h.flush();
  await qLink.dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(h.document.activeElement, textarea, 'desktop mouse choice focuses answer box when empty');
  await h.byId.get('composer-context-bar').querySelector('.question-later-btn').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(h.document.activeElement, textarea, 'desktop mouse Not now moves focus to message box instead of body');

  // When destination already holds an unsent draft, neither keyboard nor mouse overwrites it or drops focus into it blindly.
  textarea.value = 'Hold on, checking catalog export.';
  await textarea.dispatch('input');
  await h.byId.get('nav-conversations').click();
  h.window.ChorusUI.state.handledQuestions.clear();
  h.pushLiveView(structuredClone(initialView), '"reset-2"');
  await h.flush();
  await qLink.dispatch('click', { detail: 0 });
  assert.equal(textarea.value, 'Hold on, checking catalog export.');
  assert.equal(h.document.activeElement, titleEl, 'existing draft is preserved and not auto-focused blindly');

  // 7. Viewport crossing 768px without a saved localStorage override collapses timeline on phone and restores on desktop.
  await h.byId.get('nav-conversations').click();
  await h.byId.get('conversation-filters').querySelector('[data-filter="all"]').click();
  assert.equal(h.window.ChorusUI.state.mapCollapsed, false);
  h.window.innerWidth = 390;
  await h.window.dispatch('resize');
  assert.equal(h.window.ChorusUI.state.mapCollapsed, true);
  h.window.innerWidth = 1280;
  await h.window.dispatch('resize');
  assert.equal(h.window.ChorusUI.state.mapCollapsed, false);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('All conversations renders a bounded chronological feed at 2000-turn scale with colliding seqs, preserves reader place on arrivals, toggles Overview, and routes Reply/source labels to original drafts without surprise reads', async () => {
  const baseMs = Date.UTC(2026, 11, 15, 12, 0, 0);
  const opsMsgs = [];
  const newsMsgs = [];
  const danaInbox = [];
  const botInbox = [];
  const editorInbox = [];
  for (let i = 1; i <= 400; i++) {
    const t = baseMs + (i - 1) * 5000;
    opsMsgs.push({
      seq: i,
      sender: i % 2 === 0 ? 'alder' : 'bot',
      sent_at_ms: t,
      text: i === 395 ? Array.from({ length: 34 }, (_, ln) => `Ops log line ${ln + 1}`).join('\n') : `Ops update ${i}`,
    });
    newsMsgs.push({ seq: i, sender: 'editor', sent_at_ms: t + 1000, text: `News item ${i}` });
    danaInbox.push({ seq: i, sender: 'bot', sent_at_ms: t + 2000, text: i === 400 ? 'Ready to ship?' : `Bot DM ${i}` });
    botInbox.push({ seq: i, sender: 'dana', human: true, sent_at_ms: t + 3000, text: `Dana reply ${i}` });
    editorInbox.push({ seq: i, sender: 'alder', sent_at_ms: t + 4000, text: `Team sync ${i}` });
  }
  const initialView = {
    swarm: 'scale-swarm',
    attention: {
      viewer: 'dana',
      conversations: [
        { count: 2, oldest_seq: 399, position: { source: '#ops', peer: '', seq: 400 } },
        { count: 1, oldest_seq: 400, position: { source: '@dana', peer: 'bot', seq: 400 } },
      ],
    },
    agents: [
      { handle: 'alder', model: 'gpt-5.4', channels: ['#ops', '#news'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'bot', model: 'claude-sonnet-4-6', channels: ['#ops'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'editor', model: 'Muse', channels: ['#news'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [
      { name: '#ops', head_seq: 400, positions: [], pin: { seq: 1, sender: 'alder', sent_at_ms: baseMs, text: 'Goal: Ship unified shell | Owners: @alder ui | Verify: go test ./...' }, messages: opsMsgs },
      { name: '#news', head_seq: 400, positions: [], pin: null, messages: newsMsgs },
    ],
    inboxes: [
      { recipient: 'dana', head_seq: 400, read_seq: 0, messages: danaInbox },
      { recipient: 'bot', head_seq: 400, read_seq: 0, messages: botInbox },
      { recipient: 'editor', head_seq: 400, read_seq: 0, messages: editorInbox },
    ],
  };

  const h = createWorkspaceHarness({ initialView, swarms: ['scale-swarm'], handle: 'dana',
    hash: '#swarm=scale-swarm&target=conversations' });
  await h.flush();

  const { state } = h.window.ChorusUI;
  const streamEl = h.byId.get('message-stream');
  const mapEl = h.byId.get('discussion-map');
  const convList = h.byId.get('conversation-list');
  const filtersEl = h.byId.get('conversation-filters');

  // 1. Lands on All conversations chronological feed: mounts bounded 150 rows (never all 2,000), docks composer in choose-first state, and makes zero POST /seen calls.
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(streamEl.hidden, false);
  assert.equal(convList.hidden, true);
  assert.equal(h.byId.get('composer-dock').hidden, false);
  assert.equal(h.byId.get('composer-sendto').hidden, false);
  assert.equal(h.byId.get('send-text').disabled, true);
  const mountedRows = streamEl.querySelectorAll('article.message-row');
  assert.equal(mountedRows.length, 150, '2000-turn All feed mounts bounded 150-row tail window');
  const earlierBtn = streamEl.querySelector('[data-focus-key="stream-earlier"]');
  assert.ok(earlierBtn, 'keyboard-reachable Show earlier messages button is rendered');
  assert.match(earlierBtn.textContent, /1,850 more/);
  assert.deepEqual(h.acknowledged, []);

  // Colliding seq=400 across 5 streams all keep distinct (source, seq) keys and clickable source labels.
  const tailKeys = mountedRows.slice(-5).map((r) => r.dataset.messageKey);
  assert.deepEqual(tailKeys, ['#ops:400', '#news:400', '@dana:400', '@bot:400', '@editor:400']);
  assert.equal(streamEl.querySelector('[data-focus-key="source:#ops:400"]').textContent, '#ops');
  assert.equal(streamEl.querySelector('[data-focus-key="source:@dana:400"]').textContent, 'DM · @bot');
  assert.equal(streamEl.querySelector('[data-focus-key="source:@bot:400"]').textContent, 'DM · @bot');
  assert.equal(streamEl.querySelector('[data-focus-key="source:@editor:400"]').textContent, 'DM · @alder ↔ @editor');
  assert.equal(streamEl.querySelector('[data-focus-key="reply:#ops:400"]').textContent.trim(), 'Reply');
  assert.equal(streamEl.querySelector('[data-focus-key="reply:@dana:400"]').textContent.trim(), 'Reply');
  const teamDmAction = streamEl.querySelector('[data-focus-key="reply:@editor:400"]');
  assert.equal(teamDmAction.textContent.trim(), 'Message sender', 'Team DM in All offers a message to its sender instead of Reply');
  assert.equal(teamDmAction.getAttribute('aria-label'), 'Message @alder');
  assert.equal(teamDmAction.title, 'Open your direct message with @alder');

  // 2. Clicking Show earlier messages expands window by +150; clicking an early timeline dot (#news:1) slides the bounded window (never mounting all 2,000 rows), reveals exact (source, seq) without marking read, and Jump to Latest returns to the live tail.
  await earlierBtn.click();
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 300);
  await mapEl.querySelector('[data-focus-key="map-dot:#news:1"]').click();
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(streamEl.querySelector('.message-row.is-selected')?.dataset.messageKey, '#news:1');
  assert.equal(streamEl.querySelectorAll('article.message-row').length, 300, 'early timeline jump stays bounded instead of mounting all 2,000 rows');
  assert.ok(streamEl.querySelector('[data-focus-key="stream-newer"]'), 'bounded early window offers Show newer messages');
  assert.deepEqual(h.acknowledged, [], 'timeline dot jump in All must never mark seen');
  await h.byId.get('btn-jump-latest').click();

  // 3. Expanding a long clamped message (#ops:395) and receiving a live arrival while scrolled back keeps reader in place.
  const longRow = streamEl.querySelector('[data-message-key="#ops:395"]');
  await longRow.querySelector('[data-focus-key="clamp:#ops:395"]').click();
  assert.equal(longRow.querySelector('.message-body').classList.contains('is-clamped'), false);
  streamEl.scrollHeight = 8000;
  streamEl.clientHeight = 600;
  streamEl.scrollTop = 7400;
  await streamEl.dispatch('scroll');
  streamEl.scrollTop = 2400;
  await streamEl.dispatch('scroll');
  assert.equal(state.pinnedToBottom, false);

  const cachedRow400 = streamEl.querySelector('[data-message-key="#ops:400"]');
  const VMArray = state.pairedDMs.constructor;
  const origSort = VMArray.prototype.sort;
  let workspaceSorts = 0;
  VMArray.prototype.sort = function (...args) {
    if (this.length > 1000) workspaceSorts++;
    return origSort.apply(this, args);
  };
  let workspaceSortsInAll = 0;
  try {
    const updatedView = structuredClone(initialView);
    updatedView.channels[0].head_seq = 401;
    updatedView.channels[0].messages.push({ seq: 401, sender: 'alder', sent_at_ms: baseMs + 401 * 5000, text: 'Fresh arrival' });
    workspaceSorts = 0;
    h.pushLiveView(updatedView, '"scale-401"');
    await h.flush();
    workspaceSortsInAll = workspaceSorts;
    assert.equal(streamEl.querySelector('[data-message-key="#ops:400"]'), cachedRow400, 'existing rows reuse cached DOM nodes on incremental arrival');
    assert.equal(state.pinnedToBottom, false, 'scrolled-back reader stays unpinned on live arrival');
    assert.equal(state.hasNewBelow, true);
    assert.equal(h.byId.get('btn-jump-latest').getAttribute('aria-label'), 'Jump to new messages');
    assert.deepEqual(h.acknowledged, []);
  } finally {
    VMArray.prototype.sort = origSort;
  }
  assert.equal(workspaceSortsInAll, 1, 'All conversations derives and sorts the 2,000-row workspace feed once per render');

  // Reconstructed updatedView for downstream scenarios
  const updatedView = structuredClone(state.view);

  // 4. Compact Overview toggle switches in place to grouped conversations and syncs audience filters; hiding Plan subtitle while Plan is open protects #ops title.
  const overviewToggle = filtersEl.querySelector('[data-overview="grouped"]');
  await overviewToggle.click();
  assert.equal(overviewToggle.getAttribute('aria-pressed'), 'true');
  assert.equal(convList.hidden, false);
  assert.equal(streamEl.hidden, true);
  await filtersEl.querySelector('[data-filter="team"]').click();
  assert.equal(convList.querySelectorAll('.conversation-row').length, 1);
  await overviewToggle.click();
  await filtersEl.querySelector('[data-filter="all"]').click();
  assert.equal(streamEl.hidden, false);

  // 5. Save drafts in #ops and @bot, return to All, and verify Reply / clickable source badge open the exact original conversation with its saved draft.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#ops"]').click();
  assert.equal(h.byId.get('active-subtitle').hidden, false);
  await h.byId.get('btn-toggle-plan').click();
  assert.equal(h.byId.get('active-subtitle').hidden, true, 'open Plan hides duplicate header goal subtitle to protect title width');
  const box = h.byId.get('send-text');
  box.value = 'Draft waiting in #ops';
  await box.dispatch('input');

  await h.byId.get('nav-conversations').click();
  assert.equal(h.byId.get('composer-dock').hidden, false);
  assert.equal(box.disabled, true);
  await streamEl.querySelector('[data-focus-key="reply:#ops:400"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(state.selectedTarget.kind, 'conversations', 'Reply in All keeps All open in place');
  assert.equal(h.byId.get('send-target').value, '#ops');
  assert.equal(box.disabled, false);
  assert.equal(box.value, 'Draft waiting in #ops', 'Reply in All preserves #ops draft and attaches reply target');
  assert.equal(state.replyTo.target, '#ops');
  assert.equal(state.replyTo.seq, 400);
  assert.equal(streamEl.querySelector('[data-message-key="#ops:400"]').classList.contains('is-reply-target'), true);

  await h.byId.get('nav-conversations').click();
  await streamEl.querySelector('[data-focus-key="source:@dana:400"]').click();
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(state.selectedTarget.pairKey, 'bot↔dana');
  assert.equal(h.byId.get('send-target').value, '@bot');

  // 6. Team DM action in All opens 1:1 DM with @alder, whereas clicking its source badge opens read-only @alder ↔ @editor.
  await h.byId.get('nav-conversations').click();
  await streamEl.querySelector('[data-focus-key="source:@editor:400"]').click();
  assert.equal(state.selectedTarget.pairKey, 'alder↔editor');
  assert.match(h.byId.get('composer-readonly-hint').textContent, /Choose Message on one of their messages to write to its sender/);
  await h.byId.get('nav-conversations').click();
  await streamEl.querySelector('[data-focus-key="reply:@editor:400"]').click();
  assert.equal(state.selectedTarget.pairKey, 'alder↔dana');
  assert.equal(h.byId.get('send-target').value, '@alder');

  // 7. Reopening All after 15 trailing departure notices keeps All focused on conversation messages while #ops retains departure history.
  const departedView = structuredClone(updatedView);
  for (let g = 1; g <= 15; g++) {
    departedView.channels[0].head_seq = 401 + g;
    departedView.channels[0].messages.push({
      seq: 401 + g,
      sender: `worker-${g}`,
      gone: 'expired',
      last_seen_unix: 100,
      sent_at_ms: baseMs + (401 + g) * 5000,
      text: '',
    });
  }
  await h.byId.get('nav-conversations').click();
  h.pushLiveView(departedView, '"departed-15"');
  await h.flush();
  assert.equal([...streamEl.children].filter((n) => n.classList?.contains('is-departure-event')).length, 0, 'All feed omits trailing departure notices');
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#ops"]').click();
  assert.equal([...streamEl.children].filter((n) => n.classList?.contains('is-departure-event')).length, 15, '#ops channel retains departure history');

  // 8. Scrolled back in All with an active search: unmatched arrival does not raise New messages; matching arrival does.
  await h.byId.get('nav-conversations').click();
  const searchInput = h.byId.get('search-input');
  searchInput.value = 'build';
  await searchInput.dispatch('input');
  const withSearchSeed = structuredClone(departedView);
  for (let b = 1; b <= 5; b++) {
    withSearchSeed.channels[1].head_seq = 400 + b;
    withSearchSeed.channels[1].messages.push({
      seq: 400 + b,
      sender: 'editor',
      sent_at_ms: baseMs + (420 + b) * 5000,
      text: `build step ${b} green`,
    });
  }
  h.pushLiveView(withSearchSeed, '"search-seed"');
  await h.flush();
  streamEl.scrollHeight = 4000;
  streamEl.clientHeight = 500;
  streamEl.scrollTop = 3500;
  await streamEl.dispatch('scroll');
  streamEl.scrollTop = 1000;
  await streamEl.dispatch('scroll');
  assert.equal(state.pinnedToBottom, false);
  assert.equal(state.hasNewBelow, false);

  const unmatchedArrival = structuredClone(withSearchSeed);
  unmatchedArrival.channels[1].head_seq = 406;
  unmatchedArrival.channels[1].messages.push({
    seq: 406,
    sender: 'editor',
    sent_at_ms: baseMs + 430 * 5000,
    text: 'unrelated lunch note',
  });
  h.pushLiveView(unmatchedArrival, '"search-unmatched"');
  await h.flush();
  assert.equal(state.hasNewBelow, false, 'unmatched arrival must not raise New messages under active search');

  const matchedArrival = structuredClone(unmatchedArrival);
  matchedArrival.channels[1].head_seq = 407;
  matchedArrival.channels[1].messages.push({
    seq: 407,
    sender: 'editor',
    sent_at_ms: baseMs + 431 * 5000,
    text: 'build artifact published',
  });
  h.pushLiveView(matchedArrival, '"search-matched"');
  await h.flush();
  assert.equal(state.hasNewBelow, true, 'matching arrival raises New messages');
  assert.equal(h.byId.get('btn-jump-latest').getAttribute('aria-label'), 'Jump to new messages');

  // 9. Member-filter arrivals: unmatched sender does not raise New messages; filtered sender does.
  await h.byId.get('btn-clear-search').click();
  h.window.ChorusUI.actions.selectMember('editor');
  streamEl.scrollHeight = 4000;
  streamEl.clientHeight = 500;
  streamEl.scrollTop = 3500;
  await streamEl.dispatch('scroll');
  streamEl.scrollTop = 1000;
  await streamEl.dispatch('scroll');
  assert.equal(state.pinnedToBottom, false);
  assert.equal(state.hasNewBelow, false);

  const otherSenderView = structuredClone(matchedArrival);
  otherSenderView.channels[0].head_seq = 417;
  otherSenderView.channels[0].messages.push({
    seq: 417,
    sender: 'lead',
    sent_at_ms: baseMs + 432 * 5000,
    text: 'non-filtered sender note',
  });
  h.pushLiveView(otherSenderView, '"member-unmatched"');
  await h.flush();
  assert.equal(state.hasNewBelow, false, 'unmatched sender arrival must not raise New messages under active member filter');

  const matchingSenderView = structuredClone(otherSenderView);
  matchingSenderView.channels[1].head_seq = 408;
  matchingSenderView.channels[1].messages.push({
    seq: 408,
    sender: 'editor',
    sent_at_ms: baseMs + 433 * 5000,
    text: 'filtered sender follow-up',
  });
  h.pushLiveView(matchingSenderView, '"member-matched"');
  await h.flush();
  assert.equal(state.hasNewBelow, true, 'matching sender arrival raises New messages under active member filter');

  // 10. Composing/updating inside a small 1:1 DM in a 2,000-row workspace never sorts the entire workspace.
  h.window.ChorusUI.actions.composeDM('lead');
  let workspaceSortsInSmallDM = 0;
  VMArray.prototype.sort = function (...args) {
    if (this.length > 1000) workspaceSortsInSmallDM++;
    return origSort.apply(this, args);
  };
  try {
    const dmArrivalView = structuredClone(matchingSenderView);
    dmArrivalView.inboxes.push({
      recipient: 'dana',
      messages: [{ seq: 1, sender: 'lead', sent_at_ms: baseMs + 434 * 5000, text: 'Quick DM check' }],
    });
    h.pushLiveView(dmArrivalView, '"small-dm-poll"');
    await h.flush();
  } finally {
    VMArray.prototype.sort = origSort;
  }
  assert.equal(workspaceSortsInSmallDM, 0, 'small DM render never sorts the entire 2,000-message workspace');

  h.window.ChorusUI.state.pollAbort?.abort();
});

test('a channel shows the direct messages that belong to it, labeled with sender and recipient, and Reply answers in the direct message while the channel draft stays', async () => {
  const initialView = {
    swarm: 'studio',
    agents: [
      { handle: 'sam', model: 'human', channels: ['#shipping'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'eli', model: 'gpt-5.4', role: 'Builder', channels: ['#shipping', '#support'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'nora', model: 'claude-opus-4-6', role: 'Reviewer', channels: ['#shipping', '#support'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [
      {
        name: '#shipping', head_seq: 2, positions: [], pin: null,
        messages: [
          { seq: 1, sender: 'eli', model: 'gpt-5.4', sent_at_ms: 1000, text: 'Starting the release build.' },
          { seq: 2, sender: 'nora', model: 'claude-opus-4-6', sent_at_ms: 4000, text: 'Release notes are ready.' },
        ],
      },
      {
        name: '#support', head_seq: 1, positions: [], pin: null,
        messages: [{ seq: 1, sender: 'nora', model: 'claude-opus-4-6', sent_at_ms: 1500, text: 'Ticket queue is clear.' }],
      },
    ],
    inboxes: [
      {
        recipient: 'nora', head_seq: 2, read_seq: 2,
        messages: [
          { seq: 1, sender: 'eli', model: 'gpt-5.4', sent_at_ms: 2000, text: 'The build needs your sign-off.', channel: '#shipping' },
          { seq: 2, sender: 'eli', model: 'gpt-5.4', sent_at_ms: 2500, text: 'Ticket 42 is a duplicate.', channel: '#support' },
        ],
      },
      {
        recipient: 'sam', head_seq: 2, read_seq: 2,
        messages: [
          { seq: 1, sender: 'eli', model: 'gpt-5.4', sent_at_ms: 3000, text: 'Can I tag the release?', channel: '#shipping' },
          { seq: 2, sender: 'eli', model: 'gpt-5.4', sent_at_ms: 3500, text: 'Unrelated note.' },
        ],
      },
      {
        recipient: 'eli', head_seq: 1, read_seq: 1,
        messages: [{ seq: 1, sender: 'nora', model: 'claude-opus-4-6', sent_at_ms: 4500, text: 'Hold the tag until the flag is off.', channel: '#shipping' }],
      },
    ],
  };
  const h = createWorkspaceHarness({ initialView, swarms: ['studio'], handle: 'sam', hash: '#swarm=studio&target=%23shipping' });
  await h.flush();
  const { state } = h.window.ChorusUI;
  const streamEl = h.byId.get('message-stream');
  const rows = () => streamEl.querySelectorAll('article.message-row').map((r) => r.dataset.messageKey);
  const badge = (key) => streamEl.querySelector(`[data-focus-key="source:${key}"]`);

  // #shipping interleaves its posts with the direct messages that belong to it, in the order they were sent.
  assert.equal(state.selectedTarget.name, '#shipping');
  assert.deepEqual(rows(), ['#shipping:1', '@nora:1', '@sam:1', '#shipping:2', '@eli:1']);
  // The row shows the sender, so the label names the recipient; its accessible name names both.
  assert.equal(badge('@nora:1').textContent, 'DM to @nora');
  assert.equal(badge('@nora:1').getAttribute('aria-label'), 'DM to @nora from @eli');
  assert.equal(badge('@sam:1').textContent, 'DM to you');
  assert.equal(badge('@sam:1').getAttribute('aria-label'), 'DM to you (@sam) from @eli');
  assert.equal(badge('@sam:1').title, 'Open the direct message from @eli to @sam');
  assert.equal(badge('#shipping:1'), null, 'a channel post needs no label in its own channel');
  // The timeline plots the same entries as the view, and a direct message's dot opens its row.
  const mapEl = h.byId.get('discussion-map');
  assert.deepEqual(mapEl.querySelectorAll('.map-dot').map((dot) => dot.dataset.focusKey),
    ['map-dot:#shipping:1', 'map-dot:@nora:1', 'map-dot:@sam:1', 'map-dot:#shipping:2', 'map-dot:@eli:1']);
  await mapEl.querySelector('[data-focus-key="map-dot:@nora:1"]').click();
  assert.equal(state.selectedTarget.name, '#shipping', 'the dot of a direct message the channel shows stays in the channel');
  assert.equal(state.selectedMessage.target, '@nora');
  assert.equal(state.selectedMessage.seq, 1);

  // A direct message between two other members offers a message to its sender, not Reply;
  // the person's own direct message offers Reply.
  assert.equal(streamEl.querySelector('[data-focus-key="reply:@nora:1"]').textContent.trim(), 'Message sender');
  assert.equal(streamEl.querySelector('[data-focus-key="reply:@nora:1"]').getAttribute('aria-label'), 'Message @eli');
  assert.equal(streamEl.querySelector('[data-focus-key="reply:@sam:1"]').textContent.trim(), 'Reply');

  // Reply on the person's own direct message answers it there; the #shipping draft stays saved.
  const textarea = h.byId.get('send-text');
  textarea.value = 'Draft for the whole channel';
  await textarea.dispatch('input');
  await streamEl.querySelector('[data-focus-key="reply:@sam:1"]').click();
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(state.selectedTarget.pairKey, 'eli↔sam');
  assert.equal(h.byId.get('send-target').value, '@eli');
  assert.equal(state.replyTo?.source, '@sam');
  assert.equal(state.replyTo?.seq, 1);
  assert.equal(textarea.value, '');
  assert.equal(h.posted.length, 0, 'Reply sends nothing on its own');
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#shipping"]').click();
  assert.equal(textarea.value, 'Draft for the whole channel');

  // The label opens the direct message the row belongs to.
  await badge('@nora:1').click();
  assert.equal(state.selectedTarget.pairKey, 'eli↔nora');

  // Message sender opens the person's own direct message with the sender, addressed to it
  // before anything is sent; an empty one says who reads it instead of the team kickoff card.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#shipping"]').click();
  await streamEl.querySelector('[data-focus-key="reply:@eli:1"]').click();
  assert.equal(state.selectedTarget.pairKey, 'nora↔sam');
  assert.equal(h.document.activeElement, textarea);
  assert.equal(h.byId.get('send-text-label').textContent, 'Message @nora');
  assert.equal(streamEl.querySelector('.empty-state h2')?.textContent, 'No messages with @nora yet');
  assert.equal(streamEl.querySelector('.cold-start-card'), null);
  assert.equal(h.posted.length, 0);

  // #support shows only its own direct message.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#support"]').click();
  assert.deepEqual(rows(), ['#support:1', '@nora:2']);
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('the Filter menu narrows All conversations by audience, channel and DM views name the conversation without a filter strip, and the roster labels Agents vs Participants truthfully', async () => {
  const baseMs = Date.UTC(2026, 11, 16, 10, 0, 0);
  const initialView = {
    swarm: 'studio',
    agents: [
      { handle: 'sam', model: 'human', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'alder', model: 'gpt-5.4', role: 'Lead', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'editor', model: 'claude-opus-4-6', role: 'Reviewer', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [
      {
        name: '#library',
        head_seq: 2,
        positions: [],
        pin: { seq: 1, sender: 'alder', sent_at_ms: baseMs + 1000, text: 'Goal: Unify navigation and filters | @editor review' },
        messages: [
          { seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 1000, text: 'Goal: Unify navigation and filters | @editor review' },
          { seq: 2, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 2000, text: 'Library build passes.' },
          { seq: 3, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 3000, text: 'Checked library contracts.' },
        ],
      },
      {
        name: '#reviews',
        head_seq: 1,
        positions: [],
        pin: null,
        messages: [
          { seq: 1, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 4000, text: 'Review queue is clear.' },
        ],
      },
    ],
    inboxes: [
      {
        recipient: 'sam',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 5000, text: 'Direct update for sam.' }],
      },
      {
        recipient: 'editor',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 6000, text: 'Peer check for editor.' }],
      },
    ],
  };

  const h = createWorkspaceHarness({ initialView, swarms: ['studio'], handle: 'sam',
    hash: '#swarm=studio&target=conversations' });
  await h.flush();
  const { state } = h.window.ChorusUI;
  const filtersEl = h.byId.get('conversation-filters');
  const streamEl = h.byId.get('message-stream');
  const titleEl = h.byId.get('active-title');
  const teamHeading = h.byId.get('team-heading');
  const memberChip = h.byId.get('member-filter');
  const filterButton = h.byId.get('filter-button');
  const filterMenu = h.byId.get('filter-menu');
  const filterChip = h.byId.get('filter-chip');
  const item = (name) => filterMenu.querySelector(`[data-filter="${name}"]`);
  const checked = () => filterMenu.querySelectorAll('[aria-checked="true"]').map((el) => el.dataset.filter);
  const rows = () => streamEl.querySelectorAll('article.message-row').map((r) => r.dataset.messageKey);

  // 1. Unfiltered All conversations offers the Filter menu, closed, with All checked.
  assert.equal(teamHeading.textContent, 'Agents');
  assert.equal(filtersEl.hidden, false);
  assert.equal(h.byId.get('filter-anchor').hidden, false);
  assert.equal(filterButton.getAttribute('aria-expanded'), 'false');
  assert.equal(filterMenu.hidden, true);
  assert.deepEqual(filterMenu.children.map((el) => el.getAttribute('role')), Array(4).fill('menuitemradio'));
  assert.deepEqual(checked(), ['all']);
  assert.equal(filterChip.hidden, true);
  assert.equal(titleEl.textContent, 'All conversations');
  assert.equal(rows().length, 6);

  // 2. Seq A: Picking @alder in roster narrows by sender without changing the audience; All conversations resets it.
  state.composeDestination = { kind: 'channel', name: '#library' };
  await h.byId.get('team-list').querySelector('[data-focus-key="team:alder"]').click();
  assert.equal(state.memberFilter, 'alder');
  assert.deepEqual(checked(), ['all']);
  assert.equal(titleEl.textContent, 'Conversations');
  assert.equal(memberChip.hidden, false);
  assert.deepEqual(state.composeDestination, { kind: 'channel', name: '#library' }, 'member filter never alters composeDestination');
  assert.equal(rows().length, 4);

  await h.byId.get('nav-conversations').click();
  assert.equal(state.memberFilter, '', 'All conversations clears stuck member filter');
  assert.equal(state.composeDestination, null, 'All conversations clears stale composeDestination');
  assert.equal(titleEl.textContent, 'All conversations');
  assert.equal(rows().length, 6);

  // 3. Seq B: the keyboard opens the menu on its first item, the arrows move and wrap, and choosing an item
  // closes it, returns focus to the button, and shows the choice as a chip.
  filterButton.focus();
  await filterButton.dispatch('keydown', { key: 'ArrowDown' });
  assert.equal(filterMenu.hidden, false);
  assert.equal(filterButton.getAttribute('aria-expanded'), 'true');
  assert.equal(h.document.activeElement, item('all'));
  await filterMenu.dispatch('keydown', { key: 'ArrowUp' });
  assert.equal(h.document.activeElement, item('team'), 'Up Arrow on the first item wraps to the last');
  await filterMenu.dispatch('keydown', { key: 'Home' });
  assert.equal(h.document.activeElement, item('all'));
  await filterMenu.dispatch('keydown', { key: 'End' });
  await h.document.activeElement.click();
  assert.equal(filterMenu.hidden, true);
  assert.equal(filterButton.getAttribute('aria-expanded'), 'false');
  assert.equal(h.document.activeElement, filterButton);
  assert.equal(state.conversationFilter, 'team');
  assert.deepEqual(checked(), ['team']);
  assert.equal(filterChip.hidden, false);
  assert.match(filterChip.textContent, /Team DMs/);
  assert.equal(rows().length, 1);
  assert.equal(titleEl.textContent, 'Conversations');

  // Up Arrow opens on the last item; Escape closes and returns focus without leaving the conversation.
  await filterButton.dispatch('keydown', { key: 'ArrowUp' });
  assert.equal(h.document.activeElement, item('team'));
  const escape = await filterMenu.dispatch('keydown', { key: 'Escape' });
  assert.equal(escape.propagationStopped, true, 'Escape stops at the menu');
  assert.equal(filterMenu.hidden, true);
  assert.equal(h.document.activeElement, filterButton);
  assert.equal(state.conversationFilter, 'team');

  // A click elsewhere closes it and leaves focus where the reader put it.
  await filterButton.click();
  assert.equal(filterMenu.hidden, false);
  await h.dispatchDocument('click', { target: streamEl });
  assert.equal(filterMenu.hidden, true);

  // The chip's × shows every conversation again and keeps the reader on the Filter button.
  await filterChip.querySelector('.scope-chip-clear').click();
  assert.equal(state.conversationFilter, 'all');
  assert.equal(filterChip.hidden, true);
  assert.equal(h.document.activeElement, filterButton);
  assert.equal(rows().length, 6);

  // A channel view names the channel and has no filter strip.
  await item('team').click();
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  assert.equal(filtersEl.hidden, true, 'a channel view has no filter strip');
  assert.equal(h.byId.get('filter-anchor').hidden, true);
  assert.equal(titleEl.textContent, '#library');
  assert.equal(titleEl.getAttribute('aria-label'), null);
  await h.byId.get('nav-conversations').click();
  assert.equal(state.conversationFilter, 'all', 'All conversations resets stuck Team DMs audience filter');
  assert.equal(filterChip.hidden, true);
  assert.equal(rows().length, 6);

  // 4. Seq C: Draft in #library + @alder filter -> the strip holds only the sender chip; clicking #reviews in left
  // nav clears the stale @alder filter so #reviews is not blank, while the #library draft stays intact.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  const textarea = h.byId.get('send-text');
  textarea.value = 'Keep this #library draft safe';
  await textarea.dispatch('input');
  await h.byId.get('team-list').querySelector('[data-focus-key="team:alder"]').click();
  assert.equal(state.memberFilter, 'alder');
  assert.deepEqual(rows(), ['#library:1', '#library:2']);
  assert.equal(filtersEl.hidden, false, 'a sender filter shows its chip in a channel');
  assert.equal(memberChip.hidden, false);
  assert.equal(h.byId.get('filter-anchor').hidden, true, 'the Filter menu belongs to All conversations');

  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#reviews"]').click();
  assert.equal(state.memberFilter, '', 'left-nav channel switch clears stale memberFilter so #reviews opens unfiltered');
  assert.deepEqual(rows(), ['#reviews:1']);
  assert.equal(filtersEl.hidden, true);

  // A search in #reviews shows its chip there; All conversations clears it.
  const searchInput = h.byId.get('search-input');
  searchInput.value = 'queue';
  await searchInput.dispatch('input');
  const searchChip = h.byId.get('search-chip');
  assert.equal(filtersEl.hidden, false);
  assert.equal(searchChip.hidden, false);
  assert.match(searchChip.textContent, /queue/);
  await h.byId.get('nav-conversations').click();
  assert.equal(state.searchQuery, '', 'All conversations clears the search');
  assert.equal(searchChip.hidden, true);
  assert.equal(rows().length, 6);

  // Returning to #library restores unsent draft byte-exact.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  assert.equal(textarea.value, 'Keep this #library draft safe');

  // 5. Seq D: When another human participant joins the roster, heading switches from "Agents" to "Participants".
  const mixedView = structuredClone(initialView);
  mixedView.agents.push({ handle: 'dana', model: 'human', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: false });
  h.pushLiveView(mixedView, '"mixed-roster"');
  await h.flush();
  assert.equal(teamHeading.textContent, 'Participants');

  h.window.ChorusUI.state.pollAbort?.abort();
});

test('All conversations composer requires an explicit Send to destination first, isolates per-destination drafts across switches and reloads, binds Reply in place without cross-channel leaks, and recovers failed sends', async () => {
  const baseMs = Date.UTC(2026, 11, 16, 12, 0, 0);
  const initialView = {
    swarm: 'library',
    agents: [
      { handle: 'sam', model: 'human', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'alder', model: 'gpt-5.4', role: 'Lead', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true },
      { handle: 'editor', model: 'claude-opus-4-6', role: 'Reviewer', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    channels: [
      {
        name: '#library',
        head_seq: 2,
        positions: [],
        messages: [
          { seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 1000, text: 'Catalog note one.' },
          { seq: 2, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 2000, text: 'Catalog note two.' },
        ],
      },
      {
        name: '#reviews',
        head_seq: 1,
        positions: [],
        messages: [
          { seq: 1, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 3000, text: 'Review check.' },
        ],
      },
    ],
    inboxes: [
      {
        recipient: 'sam',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 4000, text: 'Direct update for sam.' }],
      },
      {
        recipient: 'editor',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 5000, text: 'Peer note between alder and editor.' }],
      },
    ],
  };

  const h = createWorkspaceHarness({
    initialView,
    swarms: ['library', 'ops-swarm'],
    hash: '#swarm=library&target=conversations',
    viewsBySwarm: {
      library: initialView,
      'ops-swarm': {
        swarm: 'ops-swarm',
        agents: [{ handle: 'sam', model: 'human', channels: ['#deploy'], last_seen_unix: 100, watching_on_this_server: false }],
        channels: [{ name: '#deploy', head_seq: 1, positions: [], messages: [{ seq: 1, sender: 'ops', sent_at_ms: baseMs + 500, text: 'Deploy ready.' }] }],
        inboxes: [],
      },
    },
    handle: 'sam',
  });
  await h.flush();
  const { state } = h.window.ChorusUI;
  const dock = h.byId.get('composer-dock');
  const sendto = h.byId.get('composer-sendto');
  const trigger = h.byId.get('btn-sendto-trigger');
  const clearBtn = h.byId.get('btn-sendto-clear');
  const popover = h.byId.get('sendto-popover');
  const filterInput = h.byId.get('sendto-filter');
  const list = h.byId.get('sendto-list');
  const textarea = h.byId.get('send-text');
  const sendBtn = h.byId.get('btn-send');
  const sendTarget = h.byId.get('send-target');
  const streamEl = h.byId.get('message-stream');

  // 1. Initial All state: composer docked, Send to required first, textarea and Send disabled, no implicit target.
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(dock.hidden, false);
  assert.equal(sendto.hidden, false);
  assert.match(trigger.textContent, /Choose channel or person/i);
  assert.equal(clearBtn.hidden, true);
  assert.equal(textarea.disabled, true);
  assert.match(textarea.placeholder, /Choose where to send first/);
  assert.equal(sendBtn.disabled, true);
  assert.equal(sendTarget.value, '');

  // 2. Keyboard-reachable destination picker lists channels and writable 1:1 DMs (never viewer self or peer-only Team DMs).
  await trigger.click();
  assert.equal(popover.hidden, false);
  assert.equal(trigger.getAttribute('aria-expanded'), 'true');
  const optionTexts = () => list.querySelectorAll('[role="option"]').map((o) => o.textContent);
  assert.deepEqual(
    list.querySelectorAll('[role="option"]').map((o) => o.dataset.sendtoTarget),
    ['#library', '#reviews', '@alder', '@editor'],
  );
  assert.ok(optionTexts()[0].includes('Channel'));
  assert.ok(optionTexts()[2].includes('Direct message'));

  // Keyboard filter + ArrowDown/Enter selection picks @alder DM; Escape closes when reopened.
  filterInput.value = 'ald';
  await filterInput.dispatch('input');
  assert.deepEqual(list.querySelectorAll('[role="option"]').map((o) => o.dataset.sendtoTarget), ['@alder']);
  await filterInput.dispatch('keydown', { key: 'Enter' });
  assert.equal(popover.hidden, true);
  assert.equal(sendTarget.value, '@alder');
  assert.match(trigger.textContent, /@alder/);
  assert.equal(clearBtn.hidden, false);
  assert.equal(textarea.disabled, false);
  assert.match(textarea.placeholder, /Message @alder/);

  // 3. Per-destination draft isolation with zero automatic transfer on switch, shared with dedicated views and reload.
  textarea.value = 'draft-dm-alder';
  await textarea.dispatch('input');
  await trigger.click();
  await filterInput.dispatch('keydown', { key: 'Escape' });
  assert.equal(popover.hidden, true);
  await trigger.click();
  await list.querySelector('[data-sendto-target="#library"]').click();
  assert.equal(sendTarget.value, '#library');
  assert.equal(textarea.value, '', 'switching destination never transfers draft text to an empty destination');
  textarea.value = 'draft-channel-library';
  await textarea.dispatch('input');

  // Opening dedicated #library view shares the exact draft; returning to All resets recipient while preserving both saved drafts.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  assert.equal(sendto.hidden, true, 'dedicated channel view hides Send to bar');
  assert.equal(textarea.value, 'draft-channel-library');
  await h.byId.get('nav-conversations').click();
  assert.equal(textarea.disabled, true);
  assert.equal(textarea.value, '');

  await trigger.click();
  await list.querySelector('[data-sendto-target="@alder"]').click();
  assert.equal(textarea.value, 'draft-dm-alder');

  // Member filter and search filter never alter the chosen Send to recipient.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:editor"]').click();
  assert.equal(sendTarget.value, '@alder', 'member filter never changes Send to recipient');
  await h.byId.get('member-filter').querySelector('.member-filter-clear').click();

  // Clear recipient button saves draft and returns to choose-first state.
  await clearBtn.click();
  assert.equal(sendTarget.value, '');
  assert.equal(textarea.disabled, true);
  assert.equal(clearBtn.hidden, true);

  // 4. Reply in All binds verified channel or DM source in place, loads saved draft, marks .is-reply-target, and drops reply on recipient switch.
  await streamEl.querySelector('[data-focus-key="reply:#library:1"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(sendTarget.value, '#library');
  assert.equal(textarea.value, 'draft-channel-library');
  assert.equal(state.replyTo.target, '#library');
  assert.equal(state.replyTo.seq, 1);
  assert.equal(streamEl.querySelector('[data-message-key="#library:1"]').classList.contains('is-reply-target'), true);
  const replyContext = h.byId.get('composer-context-bar');
  assert.equal(replyContext.querySelector('.reply-context-address')?.textContent.replace(/\s+/g, ' '), 'Replying to @alder in #library');

  // Switching recipient to #reviews drops #library's reply binding so cross-channel reply_to is impossible.
  await trigger.click();
  await list.querySelector('[data-sendto-target="#reviews"]').click();
  assert.equal(sendTarget.value, '#reviews');
  assert.equal(state.replyTo, null);
  assert.equal(streamEl.querySelector('[data-message-key="#library:1"]').classList.contains('is-reply-target'), false);

  // Reply on viewer's incoming DM in All binds @alder in place, quotes it, and posts without cross-inbox reply_to seq.
  await streamEl.querySelector('[data-focus-key="reply:@sam:1"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(sendTarget.value, '@alder');
  assert.equal(textarea.value, 'draft-dm-alder');
  assert.equal(streamEl.querySelector('[data-message-key="@sam:1"]').classList.contains('is-reply-target'), true);
  assert.equal(replyContext.querySelector('.reply-context-address')?.textContent, 'Replying to @alder');
  await h.byId.get('composer-form').dispatch('submit');
  await h.flush();
  assert.equal(h.posted.length, 1);
  assert.equal(h.posted[0].to, '@alder');
  assert.equal(h.posted[0].text, 'draft-dm-alder');
  assert.equal(h.posted[0].reply_to, undefined, 'DM reply never sends cross-inbox reply_to seq');

  // 5. Combobox accessibility + stable option identity across live insertion, presence reorder, disappearance, and 0-match Enter safety.
  await trigger.click();
  assert.equal(filterInput.getAttribute('role'), 'combobox');
  assert.equal(filterInput.getAttribute('aria-expanded'), 'true');
  // Current composeDestination is @alder (index 2); one ArrowDown moves highlight to @editor (index 3).
  await filterInput.dispatch('keydown', { key: 'ArrowDown' });
  const activeBefore = filterInput.getAttribute('aria-activedescendant');
  assert.ok(activeBefore);
  assert.equal(list.querySelector(`#${activeBefore}`)?.dataset.sendtoTarget, '@editor');

  // Live poll inserts #announcements at index 0 and adds @ben before @editor: highlight stays on @editor!
  const insertedView = structuredClone(initialView);
  insertedView.channels.unshift({ name: '#announcements', head_seq: 1, positions: [], messages: [] });
  insertedView.agents.push({ handle: 'ben', model: 'gpt-5.4', role: 'Helper', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true });
  viewsBySwarmUpdate(insertedView);
  h.pushLiveView(insertedView, '"inserted-poll"');
  await h.flush();
  const activeAfterInsert = filterInput.getAttribute('aria-activedescendant');
  assert.equal(list.querySelector(`#${activeAfterInsert}`)?.dataset.sendtoTarget, '@editor', 'live insertion and reorder preserve highlighted destination by identity');

  // Live poll removes @editor while picker stays open: highlight clears (no silent substitution) and Enter does nothing.
  const removedView = structuredClone(insertedView);
  removedView.agents = removedView.agents.filter((a) => a.handle !== 'editor');
  removedView.inboxes = removedView.inboxes.filter((ib) => ib.recipient !== 'editor');
  viewsBySwarmUpdate(removedView);
  h.pushLiveView(removedView, '"removed-poll"');
  await h.flush();
  assert.equal(filterInput.getAttribute('aria-activedescendant'), null, 'disappeared active option clears activedescendant');
  assert.equal(list.querySelector('[aria-selected="true"]'), null, 'disappeared active option never silently substitutes another recipient');
  await filterInput.dispatch('keydown', { key: 'Enter' });
  assert.equal(popover.hidden, false, 'Enter with cleared highlight does not pick a substitute');

  // With a sendable draft already active on #reviews, check exact visible trigger text (no literal 'null'),
  // 0-match filter + Enter consumes Enter without submitting, tall-list Arrow navigation scrolls active option
  // into view without scrolling #message-stream, and Tabbing out of Send to into #send-text closes the popover
  // without stealing focus so Enter in #send-text sends normally.
  await list.querySelector('[data-sendto-target="#reviews"]').click();
  assert.equal(trigger.textContent, '#reviews · Channel', 'channel trigger renders clean text without literal null');
  textarea.value = 'Ready to ship #reviews';
  await textarea.dispatch('input');
  assert.equal(sendBtn.disabled, false);
  const postsBeforeNoMatch = h.posted.length;
  await trigger.click();
  filterInput.value = 'nonexistent-destination-xyz';
  await filterInput.dispatch('input');
  const enterEv = await filterInput.dispatch('keydown', { key: 'Enter' });
  assert.equal(enterEv.defaultPrevented, true, '0-match Enter in Send to filter is consumed');
  await h.byId.get('composer-form').dispatch('submit');
  await h.flush();
  assert.equal(h.posted.length, postsBeforeNoMatch, 'open Send to picker never submits the underlying draft');

  // Seed 14 extra agents so #sendto-list exceeds its 144px scroller viewport, and measure list vs stream scrollTop.
  const tallView = structuredClone(removedView);
  for (let i = 1; i <= 14; i++) {
    tallView.agents.push({ handle: `worker-${String(i).padStart(2, '0')}`, model: 'gpt-5.4', role: 'Worker', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true });
  }
  viewsBySwarmUpdate(tallView);
  h.pushLiveView(tallView, '"tall-poll"');
  await h.flush();
  const feedScroller = h.byId.get('message-stream');
  feedScroller.scrollTop = 240;
  list.scrollTop = 0;
  list.getBoundingClientRect = () => ({ top: 100, bottom: 244, left: 0, right: 320, width: 320, height: 144 });
  const origListReplace = list.replaceChildren.bind(list);
  list.replaceChildren = (...nodes) => {
    origListReplace(...nodes);
    for (const [idx, child] of [...list.children].entries()) {
      child.getBoundingClientRect = () => {
        const top = 100 + idx * 36 - (list.scrollTop || 0);
        return { top, bottom: top + 36, left: 0, right: 320, width: 320, height: 36 };
      };
    }
  };
  filterInput.value = '';
  await filterInput.dispatch('input');
  for (let step = 0; step < 9; step++) {
    await filterInput.dispatch('keydown', { key: 'ArrowDown' });
  }
  const activeTallId = filterInput.getAttribute('aria-activedescendant');
  const activeTallOpt = list.querySelector(`#${activeTallId}`);
  assert.ok(activeTallOpt, 'active option exists after 9 ArrowDown steps');
  assert.ok(list.scrollTop > 0, 'tall Send to list scrolls down to keep highlighted option visible');
  assert.ok(activeTallOpt.getBoundingClientRect().bottom <= list.getBoundingClientRect().bottom, 'active option bottom is within scroller');
  assert.equal(feedScroller.scrollTop, 240, 'scrolling active Send to option never scrolls #message-stream');

  // Tabbing out of #sendto-filter into #send-text closes the popover without stealing focus, and Enter sends.
  textarea.focus();
  assert.equal(h.document.activeElement, textarea, 'Tab focus lands on #send-text undisturbed');
  assert.equal(popover.hidden, true, 'leaving Send to controls closes the popover');
  assert.equal(trigger.getAttribute('aria-expanded'), 'false');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(h.posted.length, postsBeforeNoMatch + 1, 'Enter in #send-text after Tabbing out of Send to publishes normally');
  assert.equal(h.posted.at(-1).to, '#reviews');
  textarea.value = 'Ready to ship #reviews';
  await textarea.dispatch('input');

  // 6. Cross-workspace failed send from All: switch to ops-swarm while POST to #reviews is pending, fail POST, and verify 1 click on Open conversation reopens library -> #reviews with draft and error intact.
  const failCrossSwarm = h.holdPosts();
  await h.byId.get('composer-form').dispatch('submit');
  const swarmSelect = h.byId.get('swarm-select');
  swarmSelect.value = 'ops-swarm';
  await swarmSelect.dispatch('change');
  await h.flush();
  assert.equal(state.activeSwarm, 'ops-swarm');
  assert.equal(state.view?.swarm, 'ops-swarm');
  assert.equal(state.selectedTarget?.kind, 'channel');
  assert.equal(state.selectedTarget?.name, '#deploy');
  assert.match(streamEl.textContent, /Deploy ready\./);
  failCrossSwarm(new Error('Gateway timeout'));
  await h.flush();
  const failureBtn = h.byId.get('send-failures').querySelector('button');
  assert.ok(failureBtn, 'cross-workspace failed send renders recovery alert');
  assert.match(failureBtn.textContent, /#reviews in library/);
  await failureBtn.click();
  await h.flush();
  assert.equal(state.activeSwarm, 'library');
  assert.equal(state.selectedTarget.kind, 'channel');
  assert.equal(state.selectedTarget.name, '#reviews');
  assert.equal(textarea.value, 'Ready to ship #reviews');
  assert.equal(h.byId.get('composer-feedback').textContent, 'Gateway timeout');
  assert.equal(h.byId.get('send-failures').children.length, 0);

  // 7. Grouped Overview hides composer dock; audience pill switch clears recipient.
  await h.byId.get('nav-conversations').click();
  await trigger.click();
  await list.querySelector('[data-sendto-target="#library"]').click();
  assert.equal(sendTarget.value, '#library');
  await h.byId.get('conversation-filters').querySelector('[data-filter="channels"]').click();
  assert.equal(sendTarget.value, '', 'audience pill switch clears stale recipient');
  assert.equal(textarea.disabled, true);
  await h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]').click();
  assert.equal(dock.hidden, true, 'grouped Overview hides composer dock');

  h.window.ChorusUI.state.pollAbort?.abort();

  function viewsBySwarmUpdate(next) {
    Object.assign(initialView, next);
  }
});

test('B202: clicking sender names and inline @mentions in stream, parent quotes, captions, and grouped Overview visibly addresses a DM while preserving drafts, filters, and profile/Terminal reachability', async () => {
  const baseMs = Date.UTC(2026, 11, 15, 22, 0, 0);
  const draftStorage = new Map([
    ['chorus_draft:studio:ch:#library', JSON.stringify({ text: 'Saved #library channel draft', reply: null, error: '', edit: 1 })],
    ['chorus_draft:studio:dm:alder↔sam', JSON.stringify({ text: 'Saved @alder DM draft', reply: null, error: '', edit: 2 })],
    ['chorus_draft:studio:dm:editor↔sam', JSON.stringify({ text: 'Saved @editor DM draft', reply: null, error: '', edit: 3 })],
  ]);
  const initialView = {
    swarm: 'studio',
    attention: { viewer: 'sam', conversations: [] },
    agents: [
      { handle: 'sam', model: 'human', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'Sam', model: 'human', role: 'Release manager', channels: ['#library'], last_seen_unix: 90, watching_on_this_server: false },
      { handle: 'alice', model: 'human', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: false },
      { handle: 'alder', model: 'gpt-5.4', role: 'Lead', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true, terminal_available: true },
      { handle: 'editor', model: 'claude-opus-4-6', role: 'Reviewer', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: true },
    ],
    departed: [
      { handle: 'gonebot', model: 'gpt-5.4', role: 'Former worker', gone: 'expired', last_seen_unix: 50, unread_mentions: 0 },
    ],
    channels: [
      {
        name: '#library',
        head_seq: 6,
        positions: [],
        pin: { seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 1000, text: 'Goal: Ship B202 | @editor stream.js | Verify: make test' },
        messages: [
          { seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 1000, text: 'Goal: Ship B202 | @editor stream.js | Verify: make test' },
          { seq: 2, sender: 'sam', human: true, sent_at_ms: baseMs + 2000, text: 'Checking @all and @editor and @alice and @Sam and @sam.' },
          { seq: 3, sender: 'gonebot', model: 'gpt-5.4', sent_at_ms: baseMs + 2500, text: '', gone: 'expired', last_seen_unix: 50 },
          { seq: 4, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 3000, reply_to: 1, text: 'Replied to non-adjacent plan turn.' },
          { seq: 5, sender: 'Sam', human: true, sent_at_ms: baseMs + 3500, text: 'Case-distinct Sam note.' },
          { seq: 6, sender: 'alice', human: true, sent_at_ms: baseMs + 4000, reply_to: 2, text: 'Non-adjacent reply to sam.' },
        ],
      },
      {
        name: '#reviews',
        head_seq: 1,
        positions: [],
        pin: null,
        messages: [
          { seq: 1, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 5000, text: 'Reviews ready.' },
        ],
      },
    ],
    inboxes: [
      {
        recipient: 'editor',
        head_seq: 1,
        read_seq: 1,
        messages: [{ seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 6000, text: 'Peer Team DM note.' }],
      },
    ],
  };

  const h = createWorkspaceHarness({ initialView, swarms: ['studio'], handle: 'sam', draftStorage,
    hash: '#swarm=studio&target=conversations' });
  await h.flush();
  const { state } = h.window.ChorusUI;
  const streamEl = h.byId.get('message-stream');
  const trigger = h.byId.get('btn-sendto-trigger');
  const textarea = h.byId.get('send-text');
  const sendTarget = h.byId.get('send-target');
  const memberChip = h.byId.get('member-filter');
  const detailsEl = h.byId.get('agent-details');

  // 1. In All conversations: clicking @editor's sender name addresses @editor DM in place via Send to,
  // loads @editor's saved DM draft, keeps All open with zero memberFilter change and zero POSTs.
  assert.equal(state.selectedTarget.kind, 'conversations');
  streamEl.scrollTop = 120;
  const editorRow = streamEl.querySelector('article[data-message-key="#library:4"]');
  await editorRow.querySelector('.message-sender-btn').click();
  assert.equal(state.selectedTarget.kind, 'conversations', 'sender click in All preserves stream view');
  assert.equal(state.memberFilter, '', 'sender click never applies sidebar member filter');
  assert.equal(memberChip.hidden, true);
  assert.equal(streamEl.scrollTop, 120, 'stream scroll preserved');
  assert.equal(sendTarget.value, '@editor');
  assert.equal(trigger.textContent, '@editor · Direct message');
  assert.equal(textarea.value, 'Saved @editor DM draft');
  assert.equal(h.document.activeElement, textarea);

  // 2. Clicking inline @alice mention in #library:2 switches Send to -> @alice in place without transferring @editor's draft;
  // @all is not an interactive button; self @sam opens #agent-details instead of self-DM; case-distinct @Sam addresses @Sam.
  const samRow = streamEl.querySelector('article[data-message-key="#library:2"]');
  const mentionBtns = samRow.querySelectorAll('.handle-mention-btn');
  assert.equal(mentionBtns.some((b) => b.textContent.toLowerCase() === '@all'), false, '@all stays inert');
  const aliceMention = mentionBtns.find((b) => b.textContent === '@alice');
  const upperSamMention = mentionBtns.find((b) => b.textContent === '@Sam');
  const selfSamMention = mentionBtns.find((b) => b.textContent === '@sam');
  assert.equal(aliceMention.getAttribute('aria-label'), 'Direct message @alice');
  assert.equal(upperSamMention.getAttribute('aria-label'), 'Direct message @Sam');
  assert.equal(selfSamMention.getAttribute('aria-label'), 'Participant @sam', 'self-mention accessible name reflects opening profile');
  await aliceMention.click();
  assert.equal(sendTarget.value, '@alice');
  assert.equal(textarea.value, '', 'no draft transferred from @editor to @alice');
  assert.equal(JSON.parse(draftStorage.get('chorus_draft:studio:dm:editor↔sam')).text, 'Saved @editor DM draft');

  await upperSamMention.click();
  assert.equal(sendTarget.value, '@Sam', 'case-distinct @Sam addresses @Sam');

  await selfSamMention.click();
  assert.equal(sendTarget.value, '@Sam', 'self-mention click never creates sam↔sam DM');
  assert.equal(detailsEl.hidden, false, 'self click opens viewer profile details');
  assert.equal(detailsEl.dataset.agent, 'sam');
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(detailsEl.hidden, true);

  // 3. Non-adjacent parent quote on #library:6 ("↳ @sam ...") announces Participant @sam and opens self details,
  // whereas peer parent quote on #library:7 ("↳ @Sam ...") announces Direct message @Sam and addresses @Sam.
  const selfParentSenderBtn = streamEl.querySelector('article[data-message-key="#library:6"] .parent-quote-sender');
  assert.equal(selfParentSenderBtn?.textContent, '@sam');
  assert.equal(selfParentSenderBtn?.getAttribute('aria-label'), 'Participant @sam', 'self-authored parent quote accessible name reflects opening profile');
  await selfParentSenderBtn.click();
  assert.equal(detailsEl.hidden, false);
  assert.equal(detailsEl.dataset.agent, 'sam');
  await h.dispatchDocument('keydown', { key: 'Escape' });
  assert.equal(detailsEl.hidden, true);

  const replyToAlderView = structuredClone(initialView);
  replyToAlderView.channels[0].messages.push({
    seq: 7, sender: 'editor', model: 'claude-opus-4-6', sent_at_ms: baseMs + 4500, reply_to: 5, text: 'Replying to Sam from later.',
  });
  h.pushLiveView(replyToAlderView, '"v-parent"');
  await h.flush();
  const row7 = streamEl.querySelector('article[data-message-key="#library:7"]');
  const parentSenderBtn = row7.querySelector('.parent-quote-sender');
  assert.equal(parentSenderBtn?.textContent, '@Sam');
  assert.equal(parentSenderBtn?.getAttribute('aria-label'), 'Direct message @Sam');
  await mentionBtns[0]?.blur?.();
  await row7.querySelector('.message-sender-btn').click();
  assert.equal(sendTarget.value, '@editor');
  await parentSenderBtn.click();
  assert.equal(sendTarget.value, '@Sam', 'clicking @sender in parent reply quote addresses DM to parent author');
  await row7.querySelector('.parent-quote-jump').click();
  assert.deepEqual({ ...state.selectedMessage }, { target: '#library', seq: 5 }, 'clicking parent quote excerpt still jumps to parent turn');

  // 4. Touch tap on peer-only Team DM sender (@alder in @editor:1) in All addresses @alder DM in place WITHOUT stealing focus to #send-text.
  textarea.blur();
  const peerRowInAll = streamEl.querySelector('article[data-message-key="@editor:1"]');
  await peerRowInAll.querySelector('.message-sender-btn').dispatch('click', { pointerType: 'touch', detail: 1 });
  assert.equal(state.selectedTarget.kind, 'conversations');
  assert.equal(sendTarget.value, '@alder');
  assert.equal(textarea.value, 'Saved @alder DM draft');
  assert.notEqual(h.document.activeElement, textarea, 'touch tap never summons mobile keyboard prematurely');

  // 5. Dedicated #library channel: unsent #library draft loads; clicking departed @gonebot on departure row (#library:3)
  // and plan caption @alder (#library:1) saves #library draft intact and opens dedicated 1:1 DM.
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  assert.equal(state.selectedTarget.kind, 'channel');
  assert.equal(textarea.value, 'Saved #library channel draft');
  textarea.value = 'Edited #library draft before sender click';
  await textarea.dispatch('input');

  const departureAuthor = streamEl.querySelector('article[data-message-key="#library:3"] .plan-event-author');
  assert.equal(departureAuthor?.textContent, '@gonebot');
  await departureAuthor.click();
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(state.selectedTarget.pairKey, 'gonebot↔sam', 'absent/departed agent sender click opens 1:1 DM saved for return');
  assert.equal(sendTarget.value, '@gonebot');
  assert.equal(textarea.value, '');
  assert.equal(JSON.parse(draftStorage.get('chorus_draft:studio:ch:#library')).text, 'Edited #library draft before sender click');

  // Return to #library and verify plan-caption author click (@alder on #library:1) opens @alder DM with @alder's saved draft!
  await h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]').click();
  assert.equal(textarea.value, 'Edited #library draft before sender click');
  const planAuthor = streamEl.querySelector('article[data-message-key="#library:1"] .plan-event-author');
  assert.equal(planAuthor?.textContent, '@alder');
  await planAuthor.click();
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(state.selectedTarget.pairKey, 'alder↔sam');
  assert.equal(textarea.value, 'Saved @alder DM draft');

  // 6. Grouped Overview: clicking @editor in #reviews preview opens @editor 1:1 DM, whereas clicking the #reviews card opens #reviews!
  await h.byId.get('nav-conversations').click();
  await h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]').click();
  const convList = h.byId.get('conversation-list');
  const reviewsSenderBtn = convList.querySelector('[data-focus-key="overview-sender:channel:#reviews"]');
  assert.equal(reviewsSenderBtn?.textContent, '@editor');
  await reviewsSenderBtn.click();
  assert.equal(state.overviewGrouped, false);
  assert.equal(state.selectedTarget.kind, 'dm');
  assert.equal(state.selectedTarget.pairKey, 'editor↔sam');
  assert.equal(textarea.value, 'Saved @editor DM draft');

  await h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]').click();
  await convList.querySelector('[data-nav-key="channel:#reviews"]').click();
  assert.equal(state.selectedTarget.kind, 'channel');
  assert.equal(state.selectedTarget.name, '#reviews', 'grouped Overview card click still opens the conversation');

  // 7. Sidebar filtering & profile/Terminal remain reachable via #team-list -> #member-filter-details.
  await h.byId.get('team-list').querySelector('[data-focus-key="team:alder"]').click();
  assert.equal(state.memberFilter, 'alder');
  await memberChip.querySelector('#member-filter-details').click();
  assert.equal(detailsEl.getAttribute('role'), 'dialog');
  assert.ok(detailsEl.querySelector('[data-focus-key="terminal:alder"]'), 'Terminal remains reachable through member details');
  assert.equal(h.posted.length, 0, 'zero implicit POSTs across all sender/mention activations');

  h.window.ChorusUI.state.pollAbort?.abort();
});

test('question navigation reveals waiting and deferred questions while preserving drafts and replies', async () => {
  const baseMs = 1000;
  const catalogNote = '**Catalog note one.** See [the catalog](https://example.com/catalog).';
  const markdownQuestion = [
    '@sam, should the library ship on **Friday**?',
    '',
    '- Run `make test`.',
    '- Read the [release checklist](https://example.com/checklist) and #1.',
    '',
    '| Option | Timing |',
    '| --- | --- |',
    '| **Friday** | This week |',
    '',
    '```sh',
    'make test',
    '```',
    '',
    'Would that work for you?',
  ].join('\n');
  const makeView = ({ answerSecond = false, unseenExtra = false, unrelatedUpdate = false } = {}) => {
    const messages = [
      { seq: 1, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 1000, text: catalogNote },
      { seq: 2, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 2000, text: markdownQuestion },
      { seq: 3, sender: 'alder', model: 'gpt-5.4', sent_at_ms: baseMs + 3000, text: '@sam, should the library ship on Monday instead?' },
    ];
    if (answerSecond) {
      messages.push({ seq: 4, sender: 'sam', human: true, model: 'human', reply_to: 3, sent_at_ms: baseMs + 4000, text: 'Monday works.' });
    }
    if (unseenExtra) {
      messages.push({ seq: 5, sender: 'bot', model: 'claude-opus-4-6', sent_at_ms: baseMs + 5000, text: '@sam Release checklist uploaded.' });
    }
    if (unrelatedUpdate) {
      messages.push({ seq: 6, sender: 'bot', sent_at_ms: baseMs + 6000, text: 'The index is current.' });
    }
    return {
      swarm: 'library',
      agents: [
        { handle: 'alder', model: 'gpt-5.4', channels: ['#library'], last_seen_unix: 100, watching_on_this_server: true },
        { handle: 'bot', model: 'claude-opus-4-6', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: true },
        { handle: 'zinnia', model: 'gpt-5.4', channels: ['#reviews'], last_seen_unix: 100, watching_on_this_server: true },
        { handle: 'sam', model: 'human', channels: ['#library', '#reviews'], last_seen_unix: 100, watching_on_this_server: false },
      ],
      channels: [
        { name: '#library', head_seq: messages.at(-1).seq, positions: [], messages },
        { name: '#reviews', head_seq: 1, positions: [], messages: [{ seq: 1, sender: 'bot', sent_at_ms: baseMs + 500, text: 'Review note.' }] },
      ],
      inboxes: [
        { recipient: 'sam', head_seq: 1, read_seq: 1, messages: [{ seq: 1, sender: 'zinnia', sent_at_ms: baseMs + 1500, text: '**Freeze archive schema today?**' }] },
      ],
      attention: {
        viewer: 'sam',
        conversations: unseenExtra ? [unseenCounter('#library', 5, 1)] : [],
      },
    };
  };

  const draftStorage = new Map();
  const h = createWorkspaceHarness({
    initialView: makeView(),
    swarms: ['library'],
    handle: 'sam',
    hash: '#swarm=library&target=%23library',
    draftStorage,
  });
  await h.flush();
  const { state } = h.window.ChorusUI;
  const bar = h.byId.get('composer-context-bar');
  const textarea = h.byId.get('send-text');
  const qLink = h.byId.get('question-link');
  const qList = h.byId.get('question-list');
  const streamEl = h.byId.get('message-stream');
  const titleEl = h.byId.get('active-title');
  const libNav = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#library"]');
  const revNav = () => h.byId.get('primary-nav').querySelector('[data-nav-key="channel:#reviews"]');
  const dmNav = () => h.byId.get('dm-nav').querySelector('[data-nav-key="dm:sam↔zinnia"]');
  const dockedText = () => (bar.hidden ? null : bar.querySelector('.question-dock-text')?.textContent || null);

  const body = bar.querySelector('#question-body');
  assert.equal(body.querySelector('p strong')?.textContent, 'Friday', 'the dock presents Markdown as formatted text');
  assert.equal(body.querySelector('ul code')?.textContent, 'make test');
  assert.equal(body.querySelector('a').href, 'https://example.com/checklist');
  assert.equal(body.querySelector('table th')?.textContent, 'Option');
  assert.equal(body.querySelector('pre code')?.textContent, 'make test');
  assert.equal(body.querySelector('button.message-ref')?.textContent, '#1');
  const announce = h.byId.get('question-dock-status').textContent;
  assert.match(announce, /Option · Timing[\s\S]*Would that work for you\?/);
  assert.doesNotMatch(announce, /\*\*|`|https:\/\/|\bCopy\b/);
  body.scrollTop = 80;
  body.focus();
  h.pushLiveView(makeView({ unrelatedUpdate: true }), '"unrelated"');
  await h.flush();
  assert.equal(bar.querySelector('#question-body'), body);
  assert.equal(body.scrollTop, 80);
  assert.equal(h.document.activeElement, body);
  // 1. Deferring Q1 with "Not now" docks Q2 while keeping Q1 in #question-links; answering Q2 leaves Q1 out of passive polls.
  await bar.querySelector('.question-later-btn').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(dockedText(), 'should the library ship on Monday instead?');
  assert.equal(qLink.getAttribute('aria-label'), '1 question');
  await qLink.click();
  const preview = qList.querySelector('[data-focus-key^="#library:2:"] .nav-label');
  assert.equal(preview.querySelector('strong')?.textContent, 'Friday');
  assert.equal(preview.textContent, 'should the library ship on Friday?');
  assert.equal(preview.getAttribute('title'), preview.textContent);
  await qLink.click();
  h.pushLiveView(makeView({ answerSecond: true }), '"second-answered"');
  await h.flush();
  assert.equal(bar.hidden, true);
  assert.equal(Boolean(libNav().querySelector('.question-pill')), false);
  assert.equal(qLink.getAttribute('aria-label'), '1 question');

  // 2. The chooser recalls deferred Q1; touch on the marked DM docks without focusing the message box.
  h.scrolledIntoView.length = 0;
  await qLink.click();
  await qList.querySelector('[data-focus-key^="#library:2:"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(h.scrolledIntoView.at(-1)?.key, '#library:2');
  assert.equal(bar.querySelector('#question-body p')?.textContent, 'should the library ship on Friday?');
  assert.equal(h.document.activeElement, textarea);

  await dmNav().dispatch('click', { detail: 1, pointerType: 'touch' });
  assert.equal(h.scrolledIntoView.at(-1)?.key, '@sam:1');
  assert.equal(dockedText(), 'Freeze archive schema today?');
  assert.equal(h.document.activeElement, titleEl);
  await bar.querySelector('.question-later-btn').dispatch('click', { detail: 1, pointerType: 'touch' });
  textarea.value = 'Archive DM draft';
  await textarea.dispatch('input');

  // 3. Pre-existing channel draft + manual reply survive cross-conversation recall (clearing conflicting filters) and reload.
  await libNav().dispatch('click', { detail: 1, pointerType: 'mouse' });
  await bar.querySelector('.question-later-btn').dispatch('click', { detail: 1, pointerType: 'mouse' });
  await h.window.ChorusUI.actions.setReplyTo('#library', 1, 'alder', false, 'gpt-5.4');
  const excerpt = bar.querySelector('.reply-context-excerpt');
  assert.equal(excerpt.querySelector('strong')?.textContent, 'Catalog note one.');
  assert.equal(excerpt.querySelector('a'), null);
  assert.equal(excerpt.textContent, '“Catalog note one. See the catalog.”');
  textarea.value = 'Catalog note draft';
  await textarea.dispatch('input');

  await revNav().click();
  await h.byId.get('team-list').querySelector('[data-focus-key="team:bot"]').click();
  state.searchQuery = 'unmatched-query';
  h.scrolledIntoView.length = 0;
  await qLink.click();
  await qList.querySelector('[data-focus-key^="#library:2:"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(state.memberFilter, '');
  assert.equal(state.searchQuery, '');
  assert.equal(h.scrolledIntoView.at(-1)?.key, '#library:2');
  assert.equal(textarea.value, 'Catalog note draft');
  assert.equal(state.replyTo?.seq, 1);
  assert.equal(state.replyTo?.question, undefined);

  // 4. Source badge opens conversation without question redirect; Overview row & #question-list work alongside unseen counts.
  await h.byId.get('nav-conversations').click();
  await streamEl.querySelector('.message-source-btn[data-nav-key="channel:#library"]').click();
  assert.equal(state.selectedMessage, null);

  await h.byId.get('nav-conversations').click();
  await h.byId.get('conversation-filters').querySelector('[data-overview="grouped"]').click();
  h.scrolledIntoView.length = 0;
  const overviewDM = h.byId.get('conversation-list').querySelector('[data-nav-key="dm:sam↔zinnia"]');
  assert.equal(overviewDM.closest('.conversation-row').querySelector('.conversation-preview strong')?.textContent,
    'Freeze archive schema today?');
  await overviewDM.click();
  assert.equal(h.scrolledIntoView.length, 0, 'a grouped row opens a conversation without recalling its deferred question');
  assert.equal(textarea.value, 'Archive DM draft');

  h.pushLiveView(makeView({ answerSecond: true, unseenExtra: true }), '"unseen-extra"');
  await h.flush();
  await libNav().click();
  assert.equal(h.scrolledIntoView.at(-1)?.key, '#library:5');
  await qLink.click();
  await qList.querySelector('[data-focus-key^="#library:2:"]').dispatch('click', { detail: 1, pointerType: 'mouse' });
  assert.equal(h.scrolledIntoView.at(-1)?.key, '#library:2');
  assert.equal(textarea.value, 'Catalog note draft');
  assert.equal(state.replyTo?.seq, 1);
  assert.equal(h.posted.length, 0);

  const hReload = createWorkspaceHarness({
    initialView: makeView({ answerSecond: true }),
    swarms: ['library'],
    handle: 'sam',
    hash: '#swarm=library&target=%23library',
    draftStorage,
  });
  await hReload.flush();
  assert.equal(hReload.byId.get('send-text').value, 'Catalog note draft');
  assert.equal(hReload.window.ChorusUI.state.replyTo?.seq, 1);
  await hReload.byId.get('dm-nav').querySelector('[data-nav-key="dm:sam↔zinnia"]').click();
  assert.equal(hReload.byId.get('send-text').value, 'Archive DM draft');
  hReload.window.ChorusUI.state.pollAbort?.abort();

  // Answering the DM question from All conversations while views are held clears its ? marker and header entry immediately.
  const holdDMView = h.holdViews();
  await h.byId.get('nav-conversations').click();
  await h.byId.get('btn-sendto-trigger').click();
  await h.byId.get('sendto-list').querySelector('[data-sendto-target="@zinnia"]').click();
  textarea.value = 'Freeze it today.';
  await textarea.dispatch('input');
  await textarea.dispatch('keydown', { key: 'Enter' });
  await h.flush();
  assert.equal(dmNav().querySelector('.question-pill'), null, 'accepted cross-view DM answer clears ? marker while views are held');
  assert.equal(qLink.getAttribute('aria-label'), 'Saved for later');
  holdDMView();
  await h.flush();
  h.window.ChorusUI.state.pollAbort?.abort();
});

test('forget inactive asks first, sends the listed inactive agents, and reports agents that came back', async () => {
  const initialView = {
    swarm: 'passkey-rollout',
    agents: [{ handle: 'lead', model: 'Muse', channels: ['#passkeys'], last_seen_unix: 900, watching_on_this_server: true }],
    departed: [
      { handle: 'qa', gone: 'left', last_seen_unix: 100, unread_mentions: 0 },
      { handle: 'api', gone: 'expired', last_seen_unix: 200, unread_mentions: 0 },
    ],
    channels: [{ name: '#passkeys', head_seq: 0, positions: [], messages: [] }],
    inboxes: [],
  };
  const h = createWorkspaceHarness({ initialView });
  await h.flush();

  const button = h.byId.get('btn-forget-inactive');
  const status = h.byId.get('team-forget-status');
  assert.equal(button.hidden, false);
  assert.equal(button.textContent, 'Forget inactive (2)');

  // Declining sends nothing.
  h.answerConfirm(false);
  await button.click();
  await h.flush();
  assert.equal(h.confirmations.length, 1);
  assert.match(h.confirmations[0], /Forget 2 inactive agents in passkey-rollout\?/);
  assert.match(h.confirmations[0], /@api, @qa/);
  assert.equal(h.forgetRequests.length, 0);

  // Confirming sends exactly the listed handles; one came back meanwhile.
  h.answerConfirm(true);
  h.answerForget(() => ({ ok: true, status: 200, async json() { return { forgotten: ['qa'] }; } }));
  await button.click();
  await h.flush();
  assert.deepEqual(h.forgetRequests, [{ url: '/swarms/passkey-rollout/forget', handles: ['api', 'qa'] }]);
  assert.equal(status.hidden, false);
  assert.equal(status.textContent, 'Forgot 1 of 2 inactive agents. 1 became active again.');
  assert.equal(button.disabled, false);

  // A failure is reported in the same line.
  h.answerForget(() => ({ ok: false, status: 403, async json() { return null; } }));
  await button.click();
  await h.flush();
  assert.equal(status.textContent, 'Could not forget inactive agents: HTTP 403');

  // Once the server's view lists nobody inactive, the button goes away.
  h.pushLiveView({ ...initialView, departed: [] }, '"forgotten"');
  await h.flush();
  assert.equal(button.hidden, true);
});

test('Ask to leave confirms in place of the card actions, shows what the request waits for after a reload, and withdraws', async () => {
  const plan = { seq: 1, sender: 'nora', model: 'fixture', sent_at_ms: 1000, lead: 'nora', text: 'Lead: @nora | Ship orders.' };
  const question = { seq: 2, sender: 'nora', model: 'fixture', sent_at_ms: 2000, text: '@sam should I ship the refund fix today?' };
  const asked = { seq: 3, sender: 'sam', human: true, sent_at_ms: 3000,
    text: 'asked @nora to hand off its work and leave #shipping',
    departure: { request_id: 'q1', handle: 'nora', state: 'requested' } };
  const withdrawn = { seq: 4, sender: 'sam', human: true, sent_at_ms: 4000,
    text: 'withdrew the request for @nora to leave #shipping',
    departure: { request_id: 'q1', handle: 'nora', state: 'withdrawn' } };
  const pending = (waiting_for) => ({
    id: 'q1', channel: '#shipping', handle: 'nora', by: 'sam', requested_unix: 3, seq: 3, waiting_for,
  });
  // The pin names nora as the lead of both channels, but only #shipping has
  // a teammate to take over, so only there does Chorus name nora the lead
  // that waits for one.
  const supportPlan = { seq: 1, sender: 'nora', model: 'fixture', sent_at_ms: 1000, lead: 'nora', text: 'Lead: @nora | Answer tickets.' };
  const viewWith = (messages, departures, {
    registration = 'r-nora', generation = '11', unread = 0, support = [],
  } = {}) => ({
    swarm: 'deliveries',
    channels: [
      { name: '#shipping', generation, pin: messages.length ? plan : undefined, head_seq: messages.at(-1)?.seq ?? 0,
        undecoded: 0, positions: [], messages, departures, lead_with_team: messages.length ? 'nora' : undefined },
      { name: '#support', generation: '21', pin: supportPlan, head_seq: 2, undecoded: 0, positions: [],
        messages: [supportPlan], departures: support },
    ],
    agents: [
      { handle: 'nora', registration_id: registration, terminal_available: true, channels: ['#shipping', '#support'], model: 'fixture',
        watching_on_this_server: true, last_seen_unix: 100, unread_mentions: unread },
      { handle: 'eli', registration_id: 'r-eli', channels: ['#shipping'], model: 'fixture',
        watching_on_this_server: true, last_seen_unix: 100 },
    ],
    inboxes: [],
  });
  const calls = [];
  let answer = null;
  const departureFetch = async (url, opts) => {
    calls.push({ url, method: opts.method, viewer: opts.headers['Chorus-Viewer'], body: opts.body ? JSON.parse(opts.body) : null });
    return answer();
  };
  const created = { ok: true, status: 201, async json() { return pending('report'); } };
  const openPage = async (view, handle = 'nora') => {
    const page = createWorkspaceHarness({ initialView: view, swarms: ['deliveries'], handle: 'sam', departureFetch });
    await page.flush();
    await page.byId.get('team-list').querySelector(`[data-focus-key="team:${handle}"]`).click();
    await page.byId.get('member-filter').querySelector('.member-filter-details').click();
    const card = page.byId.get('agent-details');
    assert.equal(card.hidden, false);
    return { page, card };
  };
  const control = (card, key) => card.querySelector(`[data-focus-key="${key}"]`);
  const status = (card) => card.querySelectorAll('.agent-leave-status').map(nodeText);
  const confirmation = (card) => card.querySelector('.agent-leave.is-confirming');

  // 1. The card's actions are buttons at rest. Opening the confirmation puts
  // it in place of them, naming the agent and the channel, and says the lead
  // step only where Chorus names the agent the lead with a teammate.
  // Opening and cancelling post nothing, and focus returns to the action.
  const { page, card } = await openPage(viewWith([plan, question], []));
  const cardActions = ['close-agent', 'terminal:nora', 'dm:nora', 'leave:nora:#shipping', 'leave:nora:#support'];
  for (const key of cardActions.slice(1)) {
    assert.ok(control(card, key).classList.contains('btn-tonal'), `${key} looks like a button`);
  }
  const mounted = cardActions.map(key => control(card, key));
  const incoming = { seq: 3, sender: 'eli', model: 'fixture', sent_at_ms: 3000, text: 'The review is ready.' };
  const whilePressing = viewWith([plan, question, incoming], []);
  whilePressing.channels[0].positions = [{ handle: 'nora', read_seq: 2, behind: 1, mentioned: false }];
  page.pushLiveView(whilePressing, '"incoming-during-action"');
  await page.flush();
  assert.match(nodeText(card), /#shipping \(1 unread\)/, 'the open card still updates its facts');
  for (const [index, key] of cardActions.entries()) {
    assert.ok(control(card, key) === mounted[index], `a new message keeps the same ${key} button connected`);
  }
  assert.equal(nodeText(control(card, 'leave:nora:#shipping')), 'Ask to leave #shipping');
  control(card, 'leave:nora:#shipping').focus();
  await control(card, 'leave:nora:#shipping').click();
  assert.equal(nodeText(confirmation(card).querySelector('.agent-leave-title')), 'Ask @nora to leave #shipping?');
  assert.equal(confirmation(card).attributes['aria-label'], 'Ask @nora to leave #shipping?');
  assert.deepEqual(status(card), ['@nora will finish or hand off its work. It leads #shipping, ' +
    'so a teammate must take over first. Its other channels and its terminal stay open.']);
  assert.equal(nodeText(control(card, 'leave-confirm:nora:#shipping')), 'Ask to leave #shipping');
  for (const key of ['dm:nora', 'leave:nora:#support']) {
    assert.equal(control(card, key), null, `${key} is out of the way while confirming`);
  }
  assert.equal(nodeText(page.document.activeElement), 'Cancel', 'focus moves to Cancel');
  const confirmButton = control(card, 'leave-confirm:nora:#shipping');
  const cancelButton = page.document.activeElement;
  page.pushLiveView(viewWith([plan, question, incoming], []), '"incoming-during-confirmation"');
  await page.flush();
  assert.ok(control(card, 'leave-confirm:nora:#shipping') === confirmButton, 'an incoming view keeps the same confirm action');
  assert.ok(page.document.activeElement === cancelButton, 'the same Cancel action keeps keyboard focus');
  await page.document.activeElement.click();
  assert.equal(confirmation(card), null);
  assert.ok(control(card, 'dm:nora'));
  assert.equal(nodeText(page.document.activeElement), 'Ask to leave #shipping', 'Cancel returns focus to the action');
  await control(card, 'leave:nora:#support').click();
  assert.doesNotMatch(status(card)[0], /leads/, 'the only agent of #support has nobody to take over');
  await control(card, 'leave:nora:#support').click();
  assert.deepEqual(calls, []);
  assert.deepEqual(page.posted, []);

  // Even two empty channels under the same name have different lifetimes.
  // The first post in a channel keeps the existing control.
  page.pushLiveView(viewWith([], []), '"empty-shipping"');
  await page.flush();
  await control(card, 'leave:nora:#shipping').click();
  const generationConfirm = control(card, 'leave-confirm:nora:#shipping');
  page.pushLiveView(viewWith([plan], []), '"first-post"');
  await page.flush();
  assert.ok(control(card, 'leave-confirm:nora:#shipping') === generationConfirm,
    'a first post keeps the confirmation attached');
  page.pushLiveView(viewWith([], [], { generation: '12' }), '"new-channel"');
  await page.flush();
  assert.equal(confirmation(card), null, 'a recreated channel needs a new confirmation');
  assert.equal(card.contains(generationConfirm), false);
  assert.ok(control(card, 'leave:nora:#shipping'), 'the replacement channel has its own action');

  const legacyView = viewWith([], []);
  delete legacyView.channels[0].generation;
  page.pushLiveView(legacyView, '"legacy-empty-channel"');
  await page.flush();
  assert.equal(control(card, 'leave:nora:#shipping'), null);
  assert.match(nodeText(card), /Ask to leave #shipping after the agent rejoins or someone posts in the channel/);
  page.pushLiveView(viewWith([plan, question], []), '"generation-established"');
  await page.flush();
  assert.ok(control(card, 'leave:nora:#shipping'), 'the action appears after the channel has a generation');

  // 2. A new session of nora closes a confirmation opened for the old one, so
  // the person never asks a session they did not confirm for.
  const oldClose = control(card, 'close-agent');
  await control(card, 'leave:nora:#shipping').click();
  const oldConfirm = control(card, 'leave-confirm:nora:#shipping');
  page.pushLiveView(viewWith([plan, question], [], { registration: 'r-nora-2' }), '"new-session"');
  await page.flush();
  assert.equal(confirmation(card), null, 'the confirmation closes for a new session');
  assert.equal(card.contains(oldConfirm), false, 'a control for an earlier registration is disconnected');
  assert.ok(control(card, 'close-agent') !== oldClose, 'the new registration renders its own controls');
  assert.ok(control(card, 'leave:nora:#shipping'));
  page.pushLiveView(viewWith([plan, question], []), '"old-session"');
  await page.flush();
  assert.equal(confirmation(card), null, 'a confirmation closed for another session does not come back');

  // 3. Confirming asks once as the person, for the session shown. Until a
  // view read after the ask arrives, the card shows the request Chorus saved
  // and offers no second request.
  await control(card, 'leave:nora:#shipping').click();
  answer = () => created;
  const releaseAfterAsk = page.holdViews();
  const viewsBeforeAsk = page.viewRequests.length;
  await control(card, 'leave-confirm:nora:#shipping').click();
  await page.flush();
  assert.equal(page.viewRequests.at(-1), '/swarms/deliveries/view?wait=0', 'an accepted ask asks for a fresh view');
  assert.ok(page.viewRequests.length > viewsBeforeAsk);
  assert.deepEqual(calls, [{
    url: '/swarms/deliveries/departures', method: 'POST', viewer: 'sam',
    body: { channel: '#shipping', handle: 'nora', registration_id: 'r-nora', generation: '11' },
  }]);
  assert.deepEqual(status(card), ['Asked to leave #shipping · waiting for its handoff report']);
  assert.ok(control(card, 'leave-withdraw:nora:#shipping'));
  assert.equal(control(card, 'leave:nora:#shipping'), null, 'no second request while the view catches up');
  assert.ok(control(card, 'leave:nora:#support'), 'the other channel keeps its own action');

  // 4. The view read after the ask lists the request and decides from then
  // on: the roster says what it waits for once nora has read the request
  // line, the line takes no reply, and it answers none of the agent's
  // questions.
  page.pushLiveView(viewWith([plan, question, asked], [pending('report')], { unread: 1 }), '"unread"');
  releaseAfterAsk();
  await page.flush();
  assert.equal(page.window.ChorusUI.state.acceptedLeaveCalls.length, 0, 'the view read after the ask replaces its result');
  assert.deepEqual(status(card), ['Asked to leave #shipping · waiting for its handoff report']);
  const roster = () => page.byId.get('team-list').querySelector('[data-focus-key="team:nora"]');
  assert.equal(roster().querySelector('.team-role.is-leaving'), null, 'an unread mention keeps its place in the roster');
  assert.ok(roster().querySelector('.team-role.is-unread'));
  const askedView = viewWith([plan, question, asked], [pending('report')]);
  page.pushLiveView(askedView, '"asked"');
  await page.flush();
  const leaving = roster().querySelector('.team-role.is-leaving');
  assert.equal(nodeText(leaving), 'Asked to leave #shipping');
  assert.equal(leaving.attributes.title, 'Asked to leave #shipping · waiting for its handoff report');
  await page.byId.get('member-filter').querySelector('.member-filter-clear').click();
  await page.byId.get('primary-nav').querySelector('[data-nav-key="channel:#shipping"]').click();
  const stream = page.byId.get('message-stream');
  assert.ok(stream.querySelector('[data-focus-key="reply:#shipping:2"]'));
  assert.equal(stream.querySelector('[data-focus-key="reply:#shipping:3"]'), null, 'a request line takes no reply');
  const questions = page.window.ChorusStream.computeAttention(askedView, 'sam').questions;
  assert.deepEqual(Array.from(questions, (q) => q.message.seq), [2], 'asking @nora to leave answers none of its questions');

  // 5. After the report, the lead waits for a teammate; a reload shows the
  // same state from the view alone.
  const reported = await openPage(viewWith([plan, question, asked], [pending('new_lead')]));
  assert.deepEqual(status(reported.card),
    ['Asked to leave #shipping · handoff reported · waiting for a teammate to take over as lead']);
  assert.ok(control(reported.card, 'leave:nora:#support'), 'the other channel can still be asked');
  const withdrawButton = control(reported.card, 'leave-withdraw:nora:#shipping');
  reported.page.pushLiveView(viewWith([plan, question, asked], [pending('leave')]), '"handoff-complete"');
  await reported.page.flush();
  assert.deepEqual(status(reported.card), ['Asked to leave #shipping · it can leave now']);
  assert.ok(control(reported.card, 'leave-withdraw:nora:#shipping') === withdrawButton,
    'progress updates keep the same withdrawal control for the same request');
  const newerRequest = { ...pending('report'), id: 'q-new', seq: 5, requested_unix: 5 };
  const newerAsked = { ...asked, seq: 5, sent_at_ms: 5000, departure: { ...asked.departure, request_id: newerRequest.id } };
  const repeated = [plan, question, asked, withdrawn, newerAsked];
  reported.page.pushLiveView(viewWith(repeated, [newerRequest]), '"different-request"');
  await reported.page.flush();
  assert.ok(control(reported.card, 'leave-withdraw:nora:#shipping') !== withdrawButton,
    'a request with a new identity gets a fresh withdrawal control');

  // 6. Withdrawing ends the request at once, while the only view still lists
  // it, and the view read after the withdrawal decides.
  answer = () => ({ ok: true, status: 204 });
  const releaseAfterWithdraw = reported.page.holdViews();
  await control(reported.card, 'leave-withdraw:nora:#shipping').click();
  await reported.page.flush();
  assert.deepEqual(calls.at(-1), { url: '/swarms/deliveries/departures/q-new', method: 'DELETE', viewer: 'sam', body: null });
  assert.deepEqual(status(reported.card), []);
  assert.equal(nodeText(control(reported.card, 'leave:nora:#shipping')), 'Ask to leave #shipping');
  const withdrawnAgain = { ...withdrawn, seq: 6, sent_at_ms: 6000, departure: { ...withdrawn.departure, request_id: newerRequest.id } };
  reported.page.pushLiveView(viewWith([...repeated, withdrawnAgain], []), '"withdrawn"');
  releaseAfterWithdraw();
  await reported.page.flush();
  assert.equal(reported.page.byId.get('team-list').querySelector('.team-role.is-leaving'), null);
  assert.ok(control(reported.card, 'leave:nora:#shipping'));

  // 7. A refusal stays beside the confirmation, which stays open.
  answer = () => ({
    ok: false, status: 409,
    async json() { return { name: 'agent_unavailable', message: 'the agent is not in this channel' }; },
  });
  await control(reported.card, 'leave:nora:#shipping').click();
  await control(reported.card, 'leave-confirm:nora:#shipping').click();
  await reported.page.flush();
  const refusal = reported.card.querySelector('.agent-leave-error');
  assert.equal(refusal.attributes.role, 'alert');
  assert.equal(nodeText(refusal), '@nora is no longer in #shipping as the session shown here. Check its details again.');
  assert.ok(control(reported.card, 'leave-confirm:nora:#shipping'), 'the confirmation stays open');

  // 8. Nothing of an ask outlives the view read after it. #shipping is then
  // removed and created again, starting over at seq 1, and nora joins it in
  // the same session: the new channel has no request, and the card offers
  // to ask.
  const late = await openPage(viewWith([plan, question], []));
  answer = () => created;
  const releaseLate = late.page.holdViews();
  await control(late.card, 'leave:nora:#shipping').click();
  await control(late.card, 'leave-confirm:nora:#shipping').click();
  await late.page.flush();
  assert.ok(control(late.card, 'leave-withdraw:nora:#shipping'));
  late.page.pushLiveView(viewWith([plan, question, asked], [pending('report')]), '"late-asked"');
  releaseLate();
  await late.page.flush();
  assert.ok(control(late.card, 'leave-withdraw:nora:#shipping'));
  const restart = { seq: 1, sender: 'eli', model: 'fixture', sent_at_ms: 9000, text: 'Starting #shipping again.' };
  late.page.pushLiveView(viewWith([restart], [], { generation: '12' }), '"late-recreated"');
  await late.page.flush();
  assert.equal(control(late.card, 'leave-withdraw:nora:#shipping'), null, 'a channel created again has no request');
  assert.ok(control(late.card, 'leave:nora:#shipping'));

  // 9. An agent in one channel keeps only its terminal.
  const single = await openPage(viewWith([plan, question], []), 'eli');
  await control(single.card, 'leave:eli:#shipping').click();
  assert.deepEqual(status(single.card), ['@eli will finish or hand off its work. Its terminal stays open.']);

  // 10. Each call owns its progress. While the request for #shipping is
  // being sent, withdrawing the request for #support neither re-enables
  // #shipping's confirmation nor ends its wait, and #shipping's answer
  // leaves the #support withdrawal standing.
  const supportRequest = { id: 'q2', channel: '#support', handle: 'nora', by: 'sam', requested_unix: 5, seq: 2, waiting_for: 'leave' };
  const both = await openPage(viewWith([plan, question], [], { support: [supportRequest] }));
  const releaseBoth = both.page.holdViews();
  await control(both.card, 'leave:nora:#shipping').click();
  let answerAsk = null;
  answer = () => new Promise((resolve) => { answerAsk = () => resolve(created); });
  const shippingConfirm = control(both.card, 'leave-confirm:nora:#shipping');
  const callsBeforeShipping = calls.length;
  await shippingConfirm.click();
  await both.page.flush();
  assert.equal(control(both.card, 'leave-confirm:nora:#shipping').disabled, true, 'the #shipping request is being sent');
  await shippingConfirm.click();
  assert.equal(calls.length, callsBeforeShipping + 1, 'another activation cannot resend a busy channel action');
  answer = () => ({ ok: true, status: 204 });
  await control(both.card, 'leave-withdraw:nora:#support').click();
  await both.page.flush();
  assert.deepEqual(calls.at(-1), { url: '/swarms/deliveries/departures/q2', method: 'DELETE', viewer: 'sam', body: null });
  assert.equal(control(both.card, 'leave-withdraw:nora:#support'), null, 'the #support withdrawal is accepted');
  assert.equal(control(both.card, 'leave-confirm:nora:#shipping').disabled, true, 'the #shipping request is still being sent');
  answerAsk();
  await both.page.flush();
  assert.deepEqual(status(both.card), ['Asked to leave #shipping · waiting for its handoff report']);
  assert.ok(control(both.card, 'leave:nora:#support'), 'the #shipping answer leaves the #support withdrawal standing');
  both.page.pushLiveView(viewWith([plan, question, asked], [pending('report')]), '"both-settled"');
  releaseBoth();
  await both.page.flush();
  assert.deepEqual(status(both.card), ['Asked to leave #shipping · waiting for its handoff report']);
  assert.ok(control(both.card, 'leave:nora:#support'));

  // 11. With the view down, only the latest accepted ask or withdrawal for
  // this session and channel stands. The recovering view takes over again.
  const failing = await openPage(viewWith([plan, question], []));
  const restoreViews = failing.page.failViews();
  answer = () => created;
  await control(failing.card, 'leave:nora:#shipping').click();
  await control(failing.card, 'leave-confirm:nora:#shipping').click();
  await failing.page.flush();
  assert.equal(failing.page.window.ChorusUI.state.connectionState, 'error', 'the view failed to load');
  assert.deepEqual(status(failing.card), ['Asked to leave #shipping · waiting for its handoff report']);
  assert.equal(control(failing.card, 'leave:nora:#shipping'), null, 'no second request while the view fails');
  answer = () => ({ ok: true, status: 204 });
  await control(failing.card, 'leave-withdraw:nora:#shipping').click();
  await failing.page.flush();
  assert.ok(control(failing.card, 'leave:nora:#shipping'), 'the withdrawal restores the ask action while the view is down');
  const laterRequest = { ...pending('report'), id: 'q3', seq: 5 };
  answer = () => ({ ok: true, status: 201, async json() { return laterRequest; } });
  await control(failing.card, 'leave:nora:#shipping').click();
  await control(failing.card, 'leave-confirm:nora:#shipping').click();
  await failing.page.flush();
  const accepted = () => failing.page.window.ChorusUI.state.acceptedLeaveCalls;
  assert.equal(accepted().length, 1, 'ask, withdraw, and ask again retain only the latest outcome');
  assert.equal(accepted()[0].request.id, 'q3');
  assert.ok(control(failing.card, 'leave-withdraw:nora:#shipping'));
  assert.equal(control(failing.card, 'leave:nora:#shipping'), null);
  restoreViews();
  const askedAgain = { ...asked, seq: 5, departure: { ...asked.departure, request_id: 'q3' } };
  const handoff = { seq: 6, sender: 'nora', model: 'fixture', sent_at_ms: 6000, text: 'Eli will take over.' };
  failing.page.pushLiveView(viewWith([plan, question, asked, withdrawn, askedAgain, handoff],
    [{ ...laterRequest, waiting_for: 'new_lead' }]), '"recovered"');
  await new Promise((resolve) => setTimeout(resolve, 1000));
  await failing.page.flush();
  assert.equal(accepted().length, 0, 'the first recovered view clears the saved outcome');
  assert.deepEqual(status(failing.card),
    ['Asked to leave #shipping · handoff reported · waiting for a teammate to take over as lead']);
  failing.page.window.ChorusUI.state.pollAbort?.abort();

  // 12. An answer that arrives after the person moved on closes nothing it
  // does not own. The person confirms #shipping, closes the card while the
  // request is sent, reopens it and opens the confirmation for #support:
  // the #shipping answer leaves that confirmation open.
  const moved = await openPage(viewWith([plan, question], []));
  const releaseMoved = moved.page.holdViews();
  let answerMoved = null;
  answer = () => new Promise((resolve) => { answerMoved = () => resolve(created); });
  await control(moved.card, 'leave:nora:#shipping').click();
  await control(moved.card, 'leave-confirm:nora:#shipping').click();
  await moved.page.flush();
  await control(moved.card, 'close-agent').click();
  await moved.page.byId.get('member-filter').querySelector('.member-filter-details').click();
  assert.equal(control(moved.card, 'leave:nora:#shipping').disabled, true, 'the #shipping request is still being sent');
  await control(moved.card, 'leave:nora:#support').click();
  answerMoved();
  await moved.page.flush();
  assert.equal(nodeText(confirmation(moved.card).querySelector('.agent-leave-title')), 'Ask @nora to leave #support?',
    'the #shipping answer leaves the #support confirmation open');
  assert.deepEqual(status(moved.card).at(-1), 'Asked to leave #shipping · waiting for its handoff report');
  releaseMoved();
  moved.page.window.ChorusUI.state.pollAbort?.abort();
});

test('The line that ends a request to leave is written by Chorus, not by the agent', async () => {
  const report = { seq: 1, sender: 'nora', model: 'fixture', sent_at_ms: 1000, text: 'Refunds ship tomorrow.' };
  const ended = { seq: 2, sender: 'nora', sent_at_ms: 2000,
    text: 'the request for nora to leave #shipping ended: its session ended',
    departure: { request_id: 'q1', handle: 'nora', state: 'dropped' } };
  const view = {
    swarm: 'deliveries',
    channels: [{ name: '#shipping', head_seq: 2, undecoded: 0, positions: [], messages: [report, ended], departures: [] }],
    agents: [{ handle: 'nora', registration_id: 'r-nora', channels: ['#shipping'], model: 'fixture', last_seen_unix: 100 }],
    inboxes: [{ recipient: 'sam', head_seq: 1, read_seq: 1, messages: [{
      seq: 1, sender: 'nora', sent_at_ms: 1500, text: 'Please share the release date.', channel: '#shipping',
    }] }],
  };
  const page = createWorkspaceHarness({ initialView: view, swarms: ['deliveries'], handle: 'sam' });
  await page.flush();
  const stream = page.window.ChorusStream;
  assert.equal(stream.writtenByChorus(ended), true);
  assert.equal(stream.writtenByChorus({ ...ended, departure: { ...ended.departure, state: 'requested' } }), false);
  assert.equal(stream.matchesMember(ended, 'nora'), false, 'filtering by @nora leaves out the line Chorus wrote');
  await page.byId.get('primary-nav').querySelector('[data-nav-key="channel:#shipping"]').click();
  const row = page.byId.get('message-stream').querySelector('[data-message-key="#shipping:2"]');
  assert.ok(row.classList.contains('is-departure-event'));
  assert.equal(nodeText(row.querySelector('.plan-event-summary')), ended.text);
  assert.equal(row.querySelector('.plan-event-author'), null, 'the line names the agent in its text only');
  assert.equal(row.querySelector('[data-focus-key^="reply:"]'), null);
  const map = page.byId.get('discussion-map');
  assert.deepEqual(map.querySelectorAll('.map-dot').map((dot) => dot.dataset.focusKey),
    ['map-dot:#shipping:1', 'map-dot:@sam:1'], 'the channel timeline plots the messages people sent');
});
