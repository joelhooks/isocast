import { bootRune, selectGpuVariant } from '/loader.js';

const BUILD = '6da9c507';
const RAW_WASM = { webgpu: 14667409, webgl: 16416265 };
const WIRE_LABEL = { webgpu: '4.2 MB', webgl: '4.8 MB' };
const LATEST_PAGE = 'https://github.com/anomalyco/isocast/releases/latest';
const LATEST_API = 'https://api.github.com/repos/anomalyco/isocast/releases/latest';

// ── OS-aware download ────────────────────────────────────────────────────────
const download = document.querySelector('#download');
const systems = document.querySelector('select');
const platformEl = document.querySelector('#platform');
const rawPlatform = navigator.userAgentData?.platform || navigator.platform || '';
const linuxArch = /aarch64|arm64/i.test(`${rawPlatform} ${navigator.userAgent}`) ? 'arm64' : 'amd64';

function matchAsset(os, name) {
  if (os === 'Mac') return /-arm64\.dmg$/i.test(name);
  if (os === 'Windows') return /-windows-x64-setup\.exe$/i.test(name);
  return new RegExp(`ubuntu24\\.04-${linuxArch}\\.deb$`, 'i').test(name);
}

function selectPlatform() {
  platformEl.textContent = systems.value;
  download.setAttribute('aria-label', `Download for ${systems.value}`);
  download.href = LATEST_PAGE;
}
systems.value = /^win/i.test(rawPlatform) || /windows/i.test(navigator.userAgent)
  ? 'Windows'
  : (/linux/i.test(`${rawPlatform} ${navigator.userAgent}`) && !/android|cros/i.test(navigator.userAgent) ? 'Linux' : 'Mac');
systems.addEventListener('change', selectPlatform);
selectPlatform();

download.addEventListener('click', async (event) => {
  if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
  event.preventDefault();
  let dest = LATEST_PAGE;
  try {
    const res = await fetch(LATEST_API, { signal: AbortSignal.timeout(1800) });
    if (res.ok) {
      const rel = await res.json();
      const hit = Array.isArray(rel.assets) && rel.assets.find((a) => matchAsset(systems.value, a.name));
      if (hit?.browser_download_url) dest = hit.browser_download_url;
    }
  } catch { /* fall back to the release page */ }
  location.assign(dest);
});

// ── Streaming WASM progress & slow-connection handling ───────────────────────
const poster = document.querySelector('#poster');
const progress = document.querySelector('#progress');
const progressBar = document.querySelector('#progress-bar');
const pill = document.querySelector('#pill');
const pillText = document.querySelector('#pill-text');
const pillBtn = document.querySelector('#pill-btn');

let done = false;
let stallTimer = 0;

function setProgress(frac, label) {
  if (done) return;
  const clamped = Math.max(0.04, Math.min(0.99, frac));
  progress.hidden = false;
  progress.classList.remove('is-indet');
  progress.setAttribute('aria-valuenow', String(Math.round(clamped * 100)));
  progressBar.style.transform = `scaleX(${clamped.toFixed(3)})`;
  if (label) {
    pill.hidden = false;
    pillText.textContent = label;
  }
}

function setPrompt(text, btnLabel, onClick) {
  if (done) return;
  clearTimeout(stallTimer);
  progress.hidden = true;
  pill.hidden = false;
  pillText.textContent = text;
  if (btnLabel && onClick) {
    pillBtn.textContent = btnLabel;
    pillBtn.hidden = false;
    pillBtn.onclick = () => {
      pillBtn.hidden = true;
      onClick();
    };
  } else {
    pillBtn.hidden = true;
  }
}

function finish() {
  if (done) return;
  done = true;
  clearTimeout(stallTimer);
  poster.hidden = true;
  progress.hidden = true;
  pill.hidden = true;
}

document.addEventListener('isocast:ready', finish, { once: true });

// Wrap fetch solely to report decompressed streaming progress for *_bg.wasm
// while keeping WebAssembly.instantiateStreaming intact.
const origFetch = globalThis.fetch.bind(globalThis);
let activeVariant = 'webgpu';
globalThis.fetch = async (input, init) => {
  const url = typeof input === 'string' ? input : (input instanceof Request ? input.url : String(input));
  const res = await origFetch(input, init);
  if (done || !res.ok || !/\.wasm(\?|$)/.test(url)) return res;
  if (typeof TransformStream !== 'function' || !res.body) {
    progress.classList.add('is-indet');
    return res;
  }
  const expectedRaw = url.includes('app-webgl') ? RAW_WASM.webgl : (RAW_WASM[activeVariant] || RAW_WASM.webgpu);
  let loaded = 0;
  let lastPaint = 0;
  const ts = new TransformStream({
    transform(chunk, controller) {
      loaded += chunk.byteLength;
      const now = performance.now();
      if (now - lastPaint > 90 || loaded >= expectedRaw) {
        lastPaint = now;
        const frac = loaded / expectedRaw;
        setProgress(frac, frac >= 0.99 ? 'Starting' : `Loading ${Math.min(99, Math.round(frac * 100))}%`);
      }
      controller.enqueue(chunk);
    },
    flush() {
      setProgress(0.99, 'Starting');
    },
  });
  const headers = new Headers();
  headers.set('content-type', res.headers.get('content-type') || 'application/wasm');
  return new Response(res.body.pipeThrough(ts), { status: res.status, statusText: res.statusText, headers });
};

let booted = false;
async function startApp() {
  if (booted || done) return;
  booted = true;
  setProgress(0.05, `Loading ${WIRE_LABEL[activeVariant]}`);
  clearTimeout(stallTimer);
  stallTimer = setTimeout(() => {
    if (!done) setPrompt('Slow connection', 'Reload', () => location.reload());
  }, 45000);
  try {
    await bootRune({
      baseUrl: '',
      cacheBust: BUILD,
      onFallback: () => {
        activeVariant = 'webgl';
        setProgress(0.1, 'Switching to WebGL');
      },
    });
  } catch (err) {
    console.error(err);
    booted = false;
    setPrompt('Preview unavailable', 'Retry', startApp);
  }
}

window.addEventListener('runepanic', (e) => {
  e?.preventDefault?.();
  booted = false;
  setPrompt('Preview unavailable', 'Retry', () => location.reload());
});
window.addEventListener('runegpufallback', (e) => {
  // Defer a microtask so loader.js's one-shot WebGL2 reload can call preventDefault first.
  queueMicrotask(() => {
    if (e?.defaultPrevented || done) return;
    booted = false;
    setPrompt('Preview unavailable', 'Retry', () => location.reload());
  });
});

// Check GPU variant first (zero bytes fetched), then respect Data Saver / 2G.
try {
  const sel = await selectGpuVariant();
  activeVariant = sel.variant;
} catch { /* default webgpu */ }

const conn = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
const constrained = !!(conn && (conn.saveData || /^(slow-)?2g$/.test(conn.effectiveType || '')));
if (constrained) {
  setPrompt('Static preview', `Load app (${WIRE_LABEL[activeVariant]})`, startApp);
} else {
  startApp();
}