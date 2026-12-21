// Relay dashboard. Plain JavaScript, no framework and no build step.
//
// It uses the same /v1 API as any other client, with the API key the user
// types in. Data from the server is only ever inserted with textContent,
// never innerHTML, so a prompt containing "<script>" is shown as text.

const STATES = ['scheduled', 'queued', 'running', 'retrying', 'succeeded', 'dead', 'cancelled'];
const FINAL = new Set(['succeeded', 'dead', 'cancelled']);
const CANCELLABLE = new Set(['scheduled', 'queued', 'retrying']);
const LABEL = { dead: 'Failed' }; // what users see for each state
const label = (state) => LABEL[state] || state.charAt(0).toUpperCase() + state.slice(1);

const $ = (selector) => document.querySelector(selector);

// ---- API key ------------------------------------------------------------------
// sessionStorage, not localStorage: the key is forgotten when the tab closes.

const KEY_STORAGE = 'relay.apiKey';
const apiKey = () => sessionStorage.getItem(KEY_STORAGE) || '';

class UnauthorizedError extends Error {}

async function api(path, { method = 'GET', body, headers = {} } = {}) {
  const res = await fetch(path, {
    method,
    headers: {
      'X-API-Key': apiKey(),
      ...(body ? { 'Content-Type': 'application/json' } : {}),
      ...headers,
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  let data = null;
  try {
    data = await res.json();
  } catch {
    // Not JSON (e.g. an empty body); fall through with data = null.
  }
  if (res.status === 401) {
    requireKey('That API key was not accepted. Check it and try again.');
    throw new UnauthorizedError('unauthorized');
  }
  if (!res.ok) {
    throw new Error(data?.error || `The server answered with HTTP ${res.status}.`);
  }
  return { data, res };
}

function requireKey(message = '') {
  sessionStorage.removeItem(KEY_STORAGE);
  stopPolling();
  $('#keybox').hidden = true;
  document.querySelectorAll('[role="tabpanel"]').forEach((p) => { p.hidden = true; });
  $('#keygate').hidden = false;
  const err = $('#key-error');
  err.textContent = message;
  err.hidden = !message;
  $('#key-input').value = '';
  $('#key-input').focus();
}

function acceptKey(key) {
  sessionStorage.setItem(KEY_STORAGE, key);
  $('#keygate').hidden = true;
  $('#keybox').hidden = false;
  $('#key-hint').textContent = `••••${key.slice(-4)}`;
  showTab(currentTab);
  startPolling();
}

// ---- Small helpers -------------------------------------------------------------

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === 'dataset') Object.assign(node.dataset, v);
    else if (k.startsWith('on')) node.addEventListener(k.slice(2), v);
    else if (v !== undefined && v !== null) node.setAttribute(k, v);
  }
  for (const c of children) node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return node;
}

function badge(state) {
  return el('span', { class: 'badge', dataset: { state } }, label(state));
}

const shortId = (id) => id.slice(0, 8);
const money = (usd) => (usd ? `$${usd.toFixed(6)}` : '$0');

// Clock time, for the tracker's timeline: those entries are written once and
// never refreshed, so "1 s ago" would soon be wrong.
function formatTime(iso) {
  return new Date(iso).toLocaleTimeString();
}

// Relative time ("12 sec. ago"), for lists that refresh every few seconds.
// Intl.RelativeTimeFormat is built into every browser, so no library is needed.
const relative = new Intl.RelativeTimeFormat('en', { numeric: 'auto', style: 'short' });
function timeAgo(iso) {
  const secs = Math.round((new Date(iso).getTime() - Date.now()) / 1000); // negative = past
  const abs = Math.abs(secs);
  if (abs < 60) return relative.format(secs, 'second');
  if (abs < 3600) return relative.format(Math.round(secs / 60), 'minute');
  if (abs < 86400) return relative.format(Math.round(secs / 3600), 'hour');
  return relative.format(Math.round(secs / 86400), 'day');
}

// A <time> element showing the relative time, with the exact time on hover.
function timeCell(iso) {
  return el('time', { datetime: iso, title: new Date(iso).toLocaleString() }, timeAgo(iso));
}

let toastTimer;
function toast(message) {
  const t = $('#toast');
  t.textContent = message;
  t.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { t.hidden = true; }, 2600);
}

// ---- The line (map) -------------------------------------------------------------

const stations = new Map(
  [...document.querySelectorAll('.station')].map((g) => [g.dataset.state, g]),
);

function renderStats(stats) {
  for (const [state, g] of stations) {
    const n = stats.jobs_last_24h[state] ?? 0;
    g.querySelector('[data-count]').textContent = n.toLocaleString();
    g.setAttribute('aria-label', `${label(state)}: ${n} jobs in the last 24 hours. Show these jobs.`);
  }
  $('#q-waiting').textContent = stats.queue.waiting.toLocaleString();
  $('#q-inflight').textContent = stats.queue.in_flight.toLocaleString();
  $('#q-delayed').textContent = stats.queue.delayed.toLocaleString();
  renderProviders(stats.providers);
}

for (const [state, g] of stations) {
  g.setAttribute('tabindex', '0');
  g.setAttribute('role', 'button');
  const open = () => { jobFilter = state; showTab('jobs'); };
  g.addEventListener('click', open);
  g.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(); }
  });
}

// Move the baton (the tracked job's marker) to a station. CSS animates it.
function moveBaton(state) {
  const g = stations.get(state);
  const baton = $('#baton');
  if (!g) return;
  baton.style.transform = `translate(${g.dataset.x}px, ${g.dataset.y}px)`;
  baton.classList.add('is-visible');
}

function highlightStation(state) {
  for (const [s, g] of stations) g.classList.toggle('is-active', s === state);
}

// ---- Tabs -------------------------------------------------------------------------

const TABS = ['overview', 'submit', 'jobs', 'failed', 'connect', 'providers'];
let currentTab = 'overview';

function showTab(name) {
  currentTab = name;
  for (const t of TABS) {
    const tab = $(`#tab-${t}`);
    const on = t === name;
    tab.setAttribute('aria-selected', String(on));
    tab.tabIndex = on ? 0 : -1;
    if (apiKey()) $(`#panel-${t}`).hidden = !on;
  }
  highlightStation(name === 'jobs' ? jobFilter : null);
  if (!apiKey()) return;
  if (name === 'jobs') loadJobs();
  if (name === 'failed') loadFailed();
}

document.querySelectorAll('[role="tab"]').forEach((tab, i, all) => {
  tab.addEventListener('click', () => showTab(tab.id.replace('tab-', '')));
  // Arrow keys move between tabs, as screen-reader users expect.
  tab.addEventListener('keydown', (e) => {
    if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
    const next = all[(i + (e.key === 'ArrowRight' ? 1 : all.length - 1)) % all.length];
    next.focus();
    showTab(next.id.replace('tab-', ''));
  });
});

// ---- Submit and track ---------------------------------------------------------------

$('#submit-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const f = e.target.elements;
  const err = $('#submit-error');
  err.hidden = true;

  const body = {
    type: 'llm.completion',
    provider: f.provider.value,
    priority: f.priority.value,
    max_attempts: Number(f.max_attempts.value) || 5,
    payload: { model: f.model.value.trim(), prompt: f.prompt.value },
  };
  if (f.run_at.value) body.run_at = new Date(f.run_at.value).toISOString();
  const headers = f.idempotency_key.value.trim()
    ? { 'Idempotency-Key': f.idempotency_key.value.trim() } : {};

  const btn = $('#submit-btn');
  btn.disabled = true;
  try {
    const { data, res } = await api('/v1/jobs', { method: 'POST', body, headers });
    const replayed = res.headers.get('Idempotent-Replayed') === 'true';
    toast(replayed ? 'Same key as before: showing the original job' : 'Job submitted');
    track(data.id, data);
    refreshStats();
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) {
      err.textContent = ex.message;
      err.hidden = false;
    }
  } finally {
    btn.disabled = false;
  }
});

let tracked = null; // { id, seen: [{state, at}] , timer }

// track follows a job on the line. `initial` (the submit response, if we
// have it) is shown at once, so a job that leaves the queue before the first
// poll still shows "Queued" in its timeline.
function track(id, initial = null) {
  if (tracked?.timer) clearTimeout(tracked.timer);
  tracked = { id, seen: [], timer: null };
  $('#tracker-empty').hidden = true;
  $('#tracker-body').hidden = false;
  $('#t-id').textContent = id;
  $('#t-timeline').replaceChildren();
  if (initial) renderTracked(initial);
  pollTracked();
}

async function pollTracked() {
  const t = tracked;
  if (!t) return;
  try {
    const { data: job } = await api(`/v1/jobs/${t.id}`);
    if (tracked !== t) return; // a newer job is being tracked now
    renderTracked(job);
    if (!FINAL.has(job.state)) t.timer = setTimeout(pollTracked, 700);
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) t.timer = setTimeout(pollTracked, 2000);
  }
}

function renderTracked(job) {
  const t = tracked;
  // Polling can skip a state that lasted less than one poll; the timeline
  // shows what was observed, and the attempt count tells the full story.
  if (t.seen.at(-1)?.state !== job.state) {
    t.seen.push({ state: job.state, at: new Date().toISOString() });
    $('#t-timeline').append(el('li', { dataset: { state: job.state } },
      label(job.state), el('time', {}, formatTime(t.seen.at(-1).at))));
    moveBaton(job.state);
  }
  $('#t-state').replaceWith(Object.assign(badge(job.state), { id: 't-state' }));
  $('#t-attempt').textContent = job.attempt ? `attempt ${job.attempt} of ${job.max_attempts}` : '';

  const facts = $('#t-facts');
  facts.replaceChildren();
  const add = (k, v) => facts.append(el('dt', {}, k), el('dd', {}, v));
  add('Priority', job.priority);
  if (job.state === 'succeeded') {
    add('Tokens in / out', `${job.tokens_in} / ${job.tokens_out}`);
    add('Cost', money(job.cost_usd));
  }
  if (job.run_at && job.state === 'scheduled') add('Starts', formatTime(job.run_at));

  const out = $('#t-result');
  if (job.result) { out.textContent = job.result.text ?? JSON.stringify(job.result, null, 2); out.hidden = false; }
  else if (job.last_error) { out.textContent = job.last_error; out.hidden = false; }
  else out.hidden = true;
}

// ---- Jobs ------------------------------------------------------------------------------

let jobFilter = null;
let selectedJob = null;

function renderFilters() {
  const box = $('#state-filters');
  box.replaceChildren(
    ...[null, ...STATES].map((s) => {
      const b = el('button', { type: 'button', 'aria-pressed': String(jobFilter === s) },
        ...(s ? [el('span', { class: 'dot', dataset: { state: s } })] : []), s ? label(s) : 'All');
      b.addEventListener('click', () => { jobFilter = s; highlightStation(s); loadJobs(); });
      return b;
    }),
  );
}

async function loadJobs() {
  renderFilters();
  const q = jobFilter ? `?state=${jobFilter}&limit=50` : '?limit=50';
  try {
    const { data } = await api(`/v1/jobs${q}`);
    const body = $('#jobs-body');
    body.replaceChildren(...data.jobs.map(jobRow));
    const empty = $('#jobs-empty');
    empty.hidden = data.jobs.length > 0;
    empty.textContent = jobFilter
      ? `No ${label(jobFilter).toLowerCase()} jobs right now.`
      : 'No jobs yet. Submit one from "Submit a job", or from your app (see "Connect your app").';
    if (selectedJob) {
      const fresh = data.jobs.find((j) => j.id === selectedJob.id);
      if (fresh) showDetail(fresh);
    }
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) toast(ex.message);
  }
}

function jobRow(job) {
  const open = () => showDetail(job);
  const tr = el('tr', { class: selectedJob?.id === job.id ? 'is-selected' : null, onclick: open },
    el('td', {}, badge(job.state)),
    el('td', {}, el('button', { type: 'button', class: 'link', 'aria-label': `Show job ${job.id}` }, shortId(job.id))),
    el('td', {}, job.payload?.model ?? ''),
    el('td', {}, job.priority),
    el('td', {}, `${job.attempt} / ${job.max_attempts}`),
    el('td', {}, timeCell(job.created_at)),
    el('td', { class: 'num' }, money(job.cost_usd)),
  );
  return tr;
}

function showDetail(job) {
  selectedJob = job;
  document.querySelectorAll('#jobs-body tr').forEach((tr) => tr.classList.remove('is-selected'));
  $('#job-detail').hidden = false;
  $('#d-id').textContent = shortId(job.id);
  $('#d-json').textContent = JSON.stringify(job, null, 2);
  $('#d-cancel').hidden = !CANCELLABLE.has(job.state);
}

$('#d-cancel').addEventListener('click', async () => {
  if (!selectedJob) return;
  try {
    await api(`/v1/jobs/${selectedJob.id}/cancel`, { method: 'POST' });
    toast('Job cancelled');
    loadJobs();
    refreshStats();
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) toast(ex.message);
  }
});

$('#d-track').addEventListener('click', () => {
  if (!selectedJob) return;
  track(selectedJob.id);
  showTab('submit');
});

// ---- Failed jobs -------------------------------------------------------------------------

async function loadFailed() {
  try {
    const { data } = await api('/v1/dlq');
    $('#failed-list').replaceChildren(...data.jobs.map((job) => el('li', {},
      el('code', {}, job.id),
      el('span', { class: 'why' }, job.last_error ?? 'No error recorded'),
      el('span', { class: 'meta' }, `${job.attempt} attempts · ${job.payload?.model ?? ''} · failed `,
        job.finished_at ? timeCell(job.finished_at) : ''),
      el('button', { type: 'button', onclick: () => retryFailed(job.id) }, 'Retry job'),
    )));
    $('#failed-empty').hidden = data.jobs.length > 0;
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) toast(ex.message);
  }
}

async function retryFailed(id) {
  try {
    await api(`/v1/dlq/${id}/retry`, { method: 'POST' });
    toast('Job retried');
    loadFailed();
    refreshStats();
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) toast(ex.message);
  }
}

// ---- Connect your app ---------------------------------------------------------------------

function renderSnippets() {
  const base = window.location.origin;
  const job = '{"type":"llm.completion","provider":"mock","payload":{"model":"small","prompt":"Summarise this chapter"}}';
  const snippets = [
    ['curl', `# Submit a job (returns its id immediately)
curl -s -X POST ${base}/v1/jobs \\
  -H "X-API-Key: $RELAY_API_KEY" \\
  -H "Idempotency-Key: chapter-7-summary" \\
  -d '${job}'

# Check on it
curl -s ${base}/v1/jobs/<id> -H "X-API-Key: $RELAY_API_KEY"`],
    ['Python', `import os, time, requests

BASE = "${base}"
HEADERS = {"X-API-Key": os.environ["RELAY_API_KEY"]}

job = requests.post(f"{BASE}/v1/jobs", headers={**HEADERS, "Idempotency-Key": "chapter-7-summary"}, json={
    "type": "llm.completion",
    "provider": "mock",
    "payload": {"model": "small", "prompt": "Summarise this chapter"},
}).json()

while job["state"] not in ("succeeded", "dead", "cancelled"):
    time.sleep(2)
    job = requests.get(f"{BASE}/v1/jobs/{job['id']}", headers=HEADERS).json()

print(job["state"], job.get("result"))`],
    ['JavaScript', `const BASE = "${base}";
const headers = { "X-API-Key": process.env.RELAY_API_KEY, "Content-Type": "application/json" };

let job = await fetch(\`\${BASE}/v1/jobs\`, {
  method: "POST",
  headers: { ...headers, "Idempotency-Key": "chapter-7-summary" },
  body: JSON.stringify({
    type: "llm.completion",
    provider: "mock",
    payload: { model: "small", prompt: "Summarise this chapter" },
  }),
}).then((r) => r.json());

while (!["succeeded", "dead", "cancelled"].includes(job.state)) {
  await new Promise((r) => setTimeout(r, 2000));
  job = await fetch(\`\${BASE}/v1/jobs/\${job.id}\`, { headers }).then((r) => r.json());
}
console.log(job.state, job.result);`],
  ];
  $('#snippets').replaceChildren(...snippets.map(([name, code]) => el('div', { class: 'snippet' },
    el('div', { class: 'snippet-head' },
      el('h3', {}, name),
      el('button', {
        type: 'button',
        onclick: async () => {
          await navigator.clipboard.writeText(code);
          toast(`${name} example copied`);
        },
      }, 'Copy'),
    ),
    el('pre', {}, el('code', {}, code)),
  )));
}

// ---- Providers -------------------------------------------------------------------------------

let providersShown = '';
function renderProviders(providers) {
  const key = providers.join(',');
  if (key === providersShown) return; // unchanged: don't reset the form's selection
  providersShown = key;
  $('#providers-list').replaceChildren(...providers.map((p) => el('li', {},
    el('span', { class: 'name' }, p),
    el('span', { class: 'on' }, 'Enabled'),
  )));
  $('#f-provider').replaceChildren(...providers.map((p) => el('option', { value: p }, p)));
}

// ---- Polling ---------------------------------------------------------------------------------
// Stats refresh every 3 s; the jobs list too while its tab is open. Polling
// pauses while the browser tab is hidden, to spare the server.

let pollTimer;
async function refreshStats() {
  try {
    const { data } = await api('/v1/stats');
    renderStats(data);
  } catch (ex) {
    if (!(ex instanceof UnauthorizedError)) console.warn('stats:', ex.message);
  }
}

function startPolling() {
  stopPolling();
  const tick = () => {
    if (!document.hidden && apiKey()) {
      refreshStats();
      if (currentTab === 'jobs') loadJobs();
    }
    pollTimer = setTimeout(tick, 3000);
  };
  tick();
}

function stopPolling() {
  clearTimeout(pollTimer);
}

// ---- Start ------------------------------------------------------------------------------------

$('#key-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const key = $('#key-input').value.trim();
  if (!key) return;
  sessionStorage.setItem(KEY_STORAGE, key);
  try {
    await api('/v1/stats'); // check the key before showing the dashboard
    acceptKey(key);
  } catch {
    // api() has already shown the key form with a message.
  }
});

$('#forget-key').addEventListener('click', () => requireKey());

renderSnippets();
if (apiKey()) acceptKey(apiKey());
else requireKey();
