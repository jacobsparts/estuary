/* Local Vue render functions: no runtime template compiler, inline script or HTML injection. */
'use strict';
const {createApp, h, ref, computed, onMounted, onUnmounted, watch, nextTick} = Vue;
const pretty = value => JSON.stringify(value, null, 2);
const time = seconds => seconds == null ? '—' : new Date(seconds * 1000).toLocaleString();
const number = value => value == null ? '—' : Number(value).toLocaleString(undefined, {maximumFractionDigits: 3});
const pair = selected => Array.isArray(selected) ? selected.join(' / ') : selected ?? '—';
const commitOnEnter = e => { if (e.key === 'Enter' && !e.isComposing) e.target.blur(); };
const credentialRows = Symbol('credential rows');
function defaultCredentialLabel(rows) {
  if (!rows.length) return 'main';
  const labels = new Set(rows.map(row => row.label.trim()));
  let n = rows.length + 1;
  while (labels.has(`cred-${n}`)) n++;
  return `cred-${n}`;
}
const record = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const orderedConnections = connections => Object.entries(connections).sort(([, a], [, b]) =>
  (a.sort_order ?? 0) - (b.sort_order ?? 0));
const button = (label, onClick, props = {}) => h('button', {type: 'button', onClick, ...props}, label);
const badge = (text, tone = '') => h('span', {class: ['badge', tone]}, text);
const card = (title, children, extra = null) => h('section', {class: 'card'}, [
  h('header', {class: 'card-head'}, [h('h2', title), extra]), ...children,
]);
const table = (headers, rows, caption, nowrap = [], layout = null) => {
  const columnClass = i => nowrap.includes(i) ? 'nowrap' : undefined;
  return h('div', {class: ['table-wrap', layout]}, [h('table', [
    h('caption', {class: 'sr-only'}, caption),
    h('thead', [h('tr', headers.map((label, i) => h('th', {scope: 'col', class: columnClass(i)}, label)))]),
    h('tbody', rows.map((cells, i) => h('tr', {key: i}, cells.map((cell, j) =>
      h('td', {class: columnClass(j)}, cell ?? '—'))))),
  ])]);
};
const disclosure = (label, children) => h('details', [h('summary', label), ...children]);
const dump = (label, value) => disclosure(label, [h('pre', pretty(value) ?? 'Not recorded')]);
const toolbar = children => h('div', {class: 'toolbar'}, children);
const orderControls = (name, index, count, move) => h('span', {class: 'row-order'}, [
  button('↑', move(index, index - 1), {disabled: index === 0, title: 'Move up', 'aria-label': `Move ${name} up`}),
  button('↓', move(index, index + 1), {disabled: index === count - 1, title: 'Move down', 'aria-label': `Move ${name} down`}),
]);
const status = (text, kind = 'muted') => h('p', {class: kind, role: kind === 'error' ? 'alert' : 'status'}, text);

// Field specifications cover the typed gateway schema.
const nullable = (key, label, type = 'text') => ({key, label, type, nullable: true});
const fields = {
  global: [
    ['on_demand_routes', 'Enable on-demand routes', 'check', true],
    ['retain_requests', 'Retained requests', 'number', 1000],
    ['max_request_bytes', 'Maximum request bytes', 'number', 16777216],
    ['max_upstream_bytes', 'Maximum upstream bytes', 'number', 33554432],
    ['cooldown_s', 'Initial cooldown (seconds)', 'number', 2], ['max_cooldown_s', 'Maximum cooldown (seconds)', 'number', 3600],
  ],
  connection: [
    ['base_url', 'Base URL'],
    ['concurrency', 'Concurrency', 'number', 8],
    ['force_stream', 'Force upstream streaming', 'check', false],
    ['catalog_polling', 'Catalog polling', 'check', false],
    ['auth', 'Upstream authentication', ['none', 'api_key'], 'none'],
  ],
  model: [['catalog_managed', 'Manage via upstream catalog', 'check', false], ['concurrency', 'Concurrency', 'number', 4], nullable('price_per_million', 'Price per million', 'number'),
    nullable('context_limit', 'Context limit (tokens)', 'number'), nullable('input_limit', 'Input limit (tokens)', 'number'),
    nullable('output_limit', 'Output limit (tokens)', 'number')],
  quota: [
    ['requests', 'Requests per window', 'number'], ['window_s', 'Window (seconds)', 'number'],
    ['anchor_epoch', 'Anchor (Unix seconds)', 'number', 0], ['response_headers', 'Use provider headers', 'check', false],
  ],
  rolling: [
    {key: 'requests', label: 'Requests per rolling window', type: 'number', help: 'rolling_requests'},
    {key: 'window_s', label: 'Rolling window (seconds)', type: 'number', help: 'rolling_window_s'},
  ],
  route: [['strategy', 'Strategy', ['priority', 'auto'], 'priority'], ['route_timeout_s', 'Route timeout (seconds)', 'number', 900],
          ['target_timeout_s', 'Target timeout (seconds)', 'number', 300],
          ['target_retry', 'Target retries', 'number', 0], ['route_retry', 'Route retries', 'number', 1]],
};

const fieldHelp = {
  retain_requests: "Number of completed requests to keep in SQLite, including their attempts.",
  max_request_bytes: "Maximum client request body size in bytes.",
  max_upstream_bytes: "Maximum decoded upstream response size in bytes.",
  cooldown_s: "Backoff after the first upstream failure, in seconds. Doubles after each consecutive failure up to the cap. Default: 2 seconds.",
  max_cooldown_s: "Maximum delay in seconds for exponential backoff and upstream 429 Retry-After. Default: 3600 seconds.",
  base_url: "Upstream API base URL, including any prefix such as /v1. Estuary adds the endpoint path.",
  transport: "Upstream inference protocol for this connection.",
  concurrency: "Maximum simultaneous attempts at this scope. A model attempt needs capacity under both its model and connection limits.",
  on_demand_routes: 'Automatically save a priority route when a client requests a configured model with no matching route. The Create route button works regardless of this setting.',
  catalog_polling: "Sync the upstream model catalog every 12 hours when enabled.",
  catalog_managed: "Remove this model if a successful catalog poll no longer lists it. Uncheck to keep it configured.",
  auth: "Use API keys from the credential list, or explicitly connect without authentication.",
  credential_selection: "How this transport selects an eligible credential. The list order sets priority when priority selection is used.",
  price_per_million: "Optional price per million tokens used for cost scoring. Leave blank to omit the cost component for this model.",
  requests: "Maximum number of requests allowed in each local quota window.",
  window_s: "Length of each fixed local quota window in seconds.",
  anchor_epoch: "Unix timestamp in seconds used to align the local quota windows.",
  response_headers: "Use provider request-limit headers to cap the local allowance at this scope.",
  rolling_requests: "Maximum submitted requests in the immediately preceding rolling window.",
  rolling_window_s: "Rolling lookback window in seconds. This limit is independent of fixed quotas and provider signals.",
  path: "Quota endpoint path appended to the upstream base URL.",
  interval_s: "Seconds between calls to the upstream quota endpoint.",
  strategy: "Priority uses the configured target order. Auto picks the highest-scoring eligible target.",
  route_timeout_s: "Total route timeout in seconds, including waits and retries. Default: 900 seconds. An attempt starts only if its full timeout fits.",
  target_retry: "Extra consecutive attempts on the same target per pass after a timeout or transient failure. Default: 0. Wait for cooldown only if it and the full target timeout fit in the remaining route time.",
  route_retry: "Extra passes through the target list after the first pass. Default: 1 (up to two passes total). Every attempt must still fit the remaining route time.",
  target_timeout_s: "Maximum duration of each target attempt on this route in seconds, including streaming. Default: 300 seconds. Waiting for capacity does not count against this limit.",
  force_stream: "Request upstream streaming for all models on this connection, even for clients that request JSON. Codex always streams upstream.",
};

const validName = name => name.trim() && [...name].length <= 256 &&
  !['__proto__', '__v_isReactive', '__v_isReadonly', '__v_raw', '__v_skip', '__v_isRef'].includes(name);

function remainingDaysHours(timestamp, now) {
  if (timestamp == null) return '—';
  const remaining = timestamp - now;
  if (remaining <= 0) return '0h';
  const hours = Math.floor(remaining / 3600);
  if (hours === 0) return '<1h';
  const days = Math.floor(hours / 24);
  return days ? `${days}d ${hours % 24}h` : `${hours}h`;
}

function availabilityView(windows, now) {
  if (!windows?.length) return null;
  return h('table', {class: 'provider-windows', 'aria-label': 'Provider usage windows'}, [
    h('thead', [h('tr', ['Window', 'Usage', 'Resets in'].map(label => h('th', {scope: 'col'}, label)))]),
    h('tbody', windows.map(window => h('tr', {key: window.bucket}, [
      h('th', {scope: 'row'}, window.window_s == null ? '—' : `${number(window.window_s / 3600)}h`),
      h('td', window.used_percent == null ? '—' : h('span', {class: 'provider-usage'}, [
        h('progress', {max: 100, value: window.used_percent, 'aria-label': `${window.bucket} usage`}),
        `${number(window.used_percent)}%`,
      ])),
      h('td', remainingDaysHours(window.reset, now)),
    ]))),
  ]);
}

function quotaView(quota, scope, label = 'quota') {
  if (!quota) return '—';
  return h('div', {class: 'quota'}, [
    h('strong', `${quota.available} / ${quota.limit} available`),
    h('progress', {max: quota.limit, value: quota.available, 'aria-label': `${scope} ${label} available`}),
    h('small', label === 'rolling limit' ?
      `${quota.used} used · ${quota.pending} reserved · ${quota.next_release == null ? 'next release —' : `next release ${time(quota.next_release)}`}` :
      `${quota.used} used · ${quota.pending} reserved · resets ${time(quota.reset)}`),
    ...(quota.provider_caps?.length ? [disclosure('Provider caps', quota.provider_caps.map(cap =>
      h('p', `${cap.source}${cap.bucket_id ? ` / ${cap.bucket_id}` : ''}: ${cap.remaining} left · reset ${time(cap.reset)} · observed ${time(cap.observed)}`)
    ))] : []),
  ]);
}

createApp({setup() {
  const loc = ref(location.pathname + location.search);
  const page = computed(() => loc.value.split('?')[0]);
  const requestId = computed(() => page.value.startsWith('/logs/') ? page.value.slice(6) : null);
  const failed = computed(() => new URLSearchParams(loc.value.split('?')[1]).get('failed') === '1');
  const dashboard = ref(null), requests = ref(null), detail = ref(null);
  const nextBefore = ref(null), browsingOlder = ref(false);
  const loading = ref(false), busy = ref(false), auto = ref(true);
  const liveRefreshKey = 'estuary.liveRefresh';
  try { auto.value = localStorage.getItem(liveRefreshKey) !== 'false'; } catch (_) {}
  watch(auto, enabled => {
    try { localStorage.setItem(liveRefreshKey, String(enabled)); } catch (_) {}
  }, {flush: 'sync'});
  const fault = ref(''), message = ref('');
  const config = ref(null), form = ref(null), configTab = ref('Connections');
  const keysTab = computed(() => page.value === '/config' && configTab.value === 'Keys');
  const saved = ref(null);
  const pending = ref([]), editorFields = ref(null);
  const newKeyLabel = ref(null);
  let rowId = 0;
  const routeFilter = ref('');
  const authState = ref(null), keyData = ref(null), newToken = ref('');
  const managedModal = ref(null);
  let readId = 0, timer, noticeTimer, faultTimer;
  watch(message, value => {
    clearTimeout(noticeTimer);
    if (value) noticeTimer = setTimeout(() => message.value = '', 6000);
  });
  watch(fault, value => {
    clearTimeout(faultTimer);
    if (value && authState.value?.authenticated) faultTimer = setTimeout(() => fault.value = '', 10000);
  });
  const faultNotice = () => h('div', {class: 'error fault-notice'}, [
    h('p', {role: 'alert'}, fault.value),
    button('×', () => fault.value = '', {'aria-label': 'Dismiss error'}),
  ]);
  const sections = {Connections: 'connections', Routes: 'routes', Proxies: 'proxies', General: 'general'};
  function sectionValues(root, section) {
    if (section !== 'general') return root[section] ?? {};
    return Object.fromEntries(fields.global.map(([key]) => [key, root[key]]).filter(([, value]) => value !== undefined));
  }
  function credentialPayload(rows) {
    return rows.map(({id, label, proxy, quota, model_quotas, rolling_limits, model_rolling_limits, key, enabled, managed}) => ({
      ...(id == null ? {} : {id}), label, proxy, quota: quota ?? null, model_quotas,
      rolling_limits: rolling_limits ?? [], model_rolling_limits: model_rolling_limits ?? {},
      ...(managed ? {enabled, managed} : {}), ...(key ? {key} : {}),
    }));
  }
  function connectionForm(connections, upstream) {
    return Object.fromEntries(Object.entries(JSON.parse(pretty(connections))).map(([name, conn]) => {
      conn[credentialRows] = JSON.parse(pretty(Object.hasOwn(upstream, name) ? upstream[name] : []));
      return [name, conn];
    }));
  }
  function sectionDirty(section) {
    if (!saved.value) return false;
    const current = sectionValues(form.value, section);
    return pending.value.some(row => row.section === section) || pretty(current) !== pretty(sectionValues(saved.value, section)) ||
      (section === 'connections' && Object.entries(current).some(([name, conn]) => {
        const upstream = config.value.upstream;
        const stored = Object.hasOwn(upstream, name) ? upstream[name] : [];
        return pretty(credentialPayload(conn[credentialRows])) !== pretty(credentialPayload(stored));
      }));
  }
  const dirty = computed(() => Object.values(sections).some(sectionDirty));

  async function api(path, data) {
    const options = {credentials: 'same-origin', cache: 'no-store', mode: 'same-origin', redirect: 'error'};
    if (data !== undefined) {
      Object.assign(options, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(data)});
    }
    const response = await fetch(new URL(path, location.origin), options);
    const result = await response.json();
    if (!response.ok) {
      if (response.status === 401 && path !== '/api/auth') {
        clearPrivate();
        await loadAuth();
      }
      throw new Error(result.error || `HTTP ${response.status}`);
    }
    return result;
  }
  function clearPrivate() {
    ++readId;
    loading.value = false;
    newToken.value = '';
    dashboard.value = requests.value = detail.value = config.value = form.value = saved.value = keyData.value = null;
    pending.value = []; newKeyLabel.value = null; managedModal.value = null;
  }
  async function loadAuth() {
    try {
      authState.value = await api('/api/auth');
    } catch (err) { fault.value = err.message; }
  }
  async function authenticate(event) {
    event.preventDefault();
    if (busy.value) return;
    const form = event.currentTarget;
    const {username, password} = Object.fromEntries(new FormData(form));
    busy.value = true; fault.value = '';
    try {
      authState.value = await api('/api/auth', {action: authState.value.setup ? 'setup' : 'login', username, password});
      await refresh();
    } catch (err) { fault.value = err.message; }
    finally { form.reset(); busy.value = false; }
  }
  async function logout() {
    if (busy.value) return;
    busy.value = true;
    try {
      await api('/api/auth', {action: 'logout'});
      clearPrivate(); fault.value = message.value = '';
      await loadAuth();
    } catch (err) { fault.value = err.message; }
    finally { busy.value = false; }
  }
  function installConfig(data, section) {
    const parsed = JSON.parse(data.text);
    // Compute these before updating either the form or its baseline.
    const keepRoutes = section && section !== 'routes' && sectionDirty('routes');
    const keepConnections = section && section !== 'connections' && sectionDirty('connections');
    if (!section) form.value = JSON.parse(data.text);
    else if (section === 'general') {
      for (const [key] of fields.global) delete form.value[key];
      Object.assign(form.value, sectionValues(parsed, section));
    } else if (section !== 'connections') {
      form.value[section] = JSON.parse(pretty(sectionValues(parsed, section)));
    }
    if (keepRoutes) parsed.routes = saved.value.routes;
    else if (section && section !== 'routes') form.value.routes = JSON.parse(pretty(parsed.routes));
    if (keepConnections) {
      parsed.connections = saved.value.connections;
      data = {...data, upstream: config.value.upstream};
    } else form.value.connections = connectionForm(sectionValues(parsed, 'connections'), data.upstream);
    saved.value = parsed;
    config.value = data;
  }
  async function refresh({quiet = false, before = null} = {}) {
    if (!authState.value?.authenticated) return;
    const current = loc.value;
    if (quiet && (loading.value || busy.value || (page.value === '/config' &&
        (keysTab.value || editorFields.value?.contains(document.activeElement))) || detail.value?.request.outcome != null ||
        (page.value === '/logs' && browsingOlder.value))) return;
    if (page.value === '/config' && config.value && !keysTab.value &&
        (!['Routes', 'Connections'].includes(configTab.value) || dirty.value)) return;
    const id = ++readId;
    loading.value = !quiet;
    if (!quiet) fault.value = '';
    try {
      if (keysTab.value) {
        const data = await api('/api/keys');
        if (id === readId) keyData.value = data;
      } else if (page.value === '/config') {
        const data = await api('/api/config');
        if (id === readId && (!config.value || (!busy.value && !dirty.value)) &&
            (!quiet || !editorFields.value?.contains(document.activeElement))) installConfig(data);
      } else if (requestId.value) {
        const data = await api(`/api/requests/${encodeURIComponent(requestId.value)}`);
        if (id === readId) detail.value = data;
      } else if (page.value === '/logs') {
        const query = new URLSearchParams({failed: failed.value ? '1' : '0'});
        if (before !== null) query.set('before', before);
        const data = await api(`/api/requests?${query}`);
        if (id === readId && current === loc.value) {
          requests.value = before === null ? data.requests : [...requests.value, ...data.requests];
          nextBefore.value = data.next_before;
          browsingOlder.value = before !== null;
        }
      } else {
        const data = await api('/api/dashboard');
        if (id === readId) dashboard.value = data;
      }
    } catch (err) {
      if (id === readId && current === loc.value) fault.value = err.message;
    } finally {
      if (id === readId) loading.value = false;
    }
  }
  async function mutate(path, data, success, apply) {
    if (busy.value) return;
    const current = loc.value;
    busy.value = true; fault.value = ''; message.value = '';
    try {
      const result = await api(path, data);
      if (loc.value === current) {
        if (apply) apply(result);
        else if (page.value === '/') await refresh();
        message.value = typeof success === 'function' ? success(result) : success;
      }
    } catch (err) { if (loc.value === current) fault.value = err.message; }
    finally { busy.value = false; }
  }
  function syncLocation() { loc.value = location.pathname + location.search; }
  function go(event, path) {
    if (event.button || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    if (path === loc.value || busy.value) return;
    history.pushState(null, '', path); syncLocation();
    window.scrollTo(0, 0);
  }
  const link = (label, path, props = {}) => h('a', {href: path, onClick: event => go(event, path), ...props}, label);
  watch(loc, () => {
    detail.value = null; requests.value = null; nextBefore.value = null; browsingOlder.value = false;
    message.value = ''; fault.value = ''; newToken.value = ''; newKeyLabel.value = null;
    refresh();
  });
  onMounted(() => {
    loadAuth().then(() => refresh());
    timer = setInterval(() => { if (auto.value && !document.hidden) refresh({quiet: true}); }, 5000);
    window.addEventListener('popstate', syncLocation);
  });
  onUnmounted(() => {
    clearInterval(timer);
    clearTimeout(noticeTimer);
    clearTimeout(faultTimer);
    window.removeEventListener('popstate', syncLocation);
  });

  const testModel = (connection, model) => mutate('/api/test-model', {connection, model},
    result => `${connection} / ${model}: inference succeeded in ${number(result.latency_ms)} ms.`, () => {});
  const testProxy = name => mutate('/api/test-proxy', {proxy: name},
    result => `${name}: ${number(result.latency_ms)} ms to HTTPS response headers.`, () => {});
  function routingToggle(connection, model = '') {
    const scopes = config.value.disabled_scopes ?? [];
    const blocked = scopes.some(([name, id]) => name === connection && id === model);
    const parentBlocked = model && scopes.some(([name, id]) => name === connection && id === '');
    const label = model ? 'Enable model for routing' : 'Enable connection for routing';
    return h('label', {class: 'check', title: parentBlocked ? 'The connection is disabled; this model cannot receive routed requests until it is enabled.' :
      'Controls new routed attempts without interrupting in-flight requests.'}, [
      h('input', {type: 'checkbox', role: 'switch', class: 'setting-switch', checked: !blocked, onChange: async e => {
        const input = e.target, enabled = input.checked;
        let saved = false;
        await mutate('/api/action', {connection, model, action: enabled ? 'enable' : 'disable'},
          `${model || connection}: ${enabled ? 'enabled' : 'disabled'} for routing.`, () => {
            config.value.disabled_scopes = enabled ? (config.value.disabled_scopes ?? []).filter(
              ([name, id]) => name !== connection || id !== model) : [...(config.value.disabled_scopes ?? []), [connection, model]];
            saved = true;
          });
        input.checked = saved ? enabled : !blocked;
      }}), label,
    ]);
  }
  function overview() {
    const data = dashboard.value;
    if (!data) return null;
    const scopes = data.connections.flatMap(connection => connection.scopes.map(scope => ({...scope, connection: connection.name})));
    const tiles = [['Routes', data.routes.length], ['Connections', data.connections.length],
      ['In flight', scopes.filter(s => !s.model).reduce((sum, s) => sum + s.busy, 0)],
      ['Throttled scopes', scopes.filter(s => s.throttle_until).length +
        data.connections.reduce((total, conn) => total + conn.credentials.filter(c => c.throttle_until).length, 0)]];
    return [
      h('div', {class: 'tiles'}, tiles.map(([title, count]) => h('div', {class: 'tile'}, [h('small', title), h('strong', count)]))),
      card('Connection activity', data.connections.length ? [
        table(['Connection', 'State', 'Active / limit', 'Reserved', 'Models', 'Credentials'], data.connections.map(conn => {
          const scope = conn.scopes.find(s => !s.model);
          return [conn.name, scope.disabled ? badge('Disabled', 'warning') :
            scope.throttle_until ? badge('Throttled', 'warning') : badge('Enabled', 'good'),
            `${scope.busy} / ${scope.concurrency}`, String(scope.pending), String(conn.scopes.length - 1),
            String(conn.credentials.length)];
        }), 'Connection activity'),
      ] : [status('No connections configured.')], link('View quota', '/?view=operations')),
      card('Provider synchronization', data.sync.length ? [table(['Connection', 'Task', 'Health', 'Last poll'], data.sync.map(row => [
        row.connection, row.kind, badge(row.ok ? 'OK' : 'Failed', row.ok ? 'good' : 'warning'), time(row.at),
      ]), 'Provider synchronization', [1, 2, 3])] : [status('No poll results yet.')]),
    ];
  }
  function routingView(data) {
    const routes = data.routes.filter(route => route.name.toLowerCase().includes(routeFilter.value.toLowerCase()))
      .sort((a, b) => a.name.localeCompare(b.name));
    return [
      card('Routing decisions', [
        routes.length ? h('div', {class: 'table-wrap routing-table'}, [h('table', [
          h('caption', {class: 'sr-only'}, 'Live target eligibility and scores by route'),
          h('thead', [h('tr', ['Route', 'Priority', 'Model', 'Connection', 'Eligibility'].map(label =>
            h('th', {scope: 'col'}, label)))]),
          ...routes.map(route => h('tbody', {key: route.name}, [
            h('tr', [
              h('th', {scope: 'rowgroup'}, route.name),
              h('td', {colspan: 4, class: 'route-targets'}, route.targets.map(target =>
                h('div', {class: 'target-line'}, [
                  h('span', String(target.priority)), h('span', target.model), h('span', target.connection),
                  h('span', target.skip.length ? target.skip.map(reason => badge(reason, 'warning')) : [badge('Eligible', 'good')]),
                ]))),
            ]),
            h('tr', {class: 'metrics-row'}, [
              h('td', {class: 'muted'}, `${route.strategy} · ${route.route_timeout_s}s`),
              h('td', {colspan: 4}, route.targets.map(target => h('div', {class: 'metrics-strip'}, [
                route.targets.length > 1 ? h('strong', `#${target.priority}`) : null,
                target.score == null ? null : h('span', ['Score ', h('strong', number(target.score))]),
                ...Object.entries(target.metrics).map(([name, value]) => h('span', [
                  `${name} `, h('strong', number(value)),
                  target.components?.[name] == null ? null : h('small', {class: 'muted'}, ` · component ${number(target.components[name])}`),
                ])),
                h('span', `${target.samples} samples`),
              ]))),
            ]),
          ])),
        ])]) : status('No matching routes.'),
      ], h('label', {class: 'search'}, ['Filter ', h('input', {type: 'search', value: routeFilter.value, onInput: e => routeFilter.value = e.target.value})])),
    ];
  }
  function providerView(connection, account, now) {
    const {details, actions = []} = account.provider ?? {};
    const windows = availabilityView(account.availability, now);
    const items = (details?.expirations ?? []).filter(item => item.available && item.expires_at > now);
    const actionButton = action => button(action.refresh ? '↻' : action.label,
      () => providerAction(connection, account, action), {key: action.name, disabled: busy.value,
        class: action.refresh ? 'provider-refresh' : undefined, title: action.description,
        'aria-label': `${action.label} for ${account.label}`});
    const refreshActions = actions.filter(action => action.refresh);
    const otherActions = actions.filter(action => !action.refresh);
    if (!windows && !items.length && !refreshActions.length && !otherActions.length) return '—';
    return h('div', {class: 'provider-summary'}, [
      windows || refreshActions.length ? h('div', {class: 'provider-usage-row'}, [
        refreshActions.length ? h('div', {class: 'provider-refresh-actions'}, refreshActions.map(actionButton)) : null,
        windows,
      ]) : null,
      items.length || otherActions.length ? h('div', {class: 'provider-credit-row'}, [
        h('div', {class: 'provider-credit-list'}, items.map((item, i) =>
          h('small', {key: i}, `${item.label} · expires in ${remainingDaysHours(item.expires_at, now)}`))),
        ...otherActions.map(actionButton),
      ]) : null,
    ]);
  }
  function operationsView(data) {
    return [
      card('Connections, models & credentials', data.connections.map(conn => h('details', {class: 'subcard', key: conn.name}, [
        h('summary', [h('span', {class: 'group-row-summary'}, [
          h('strong', conn.name),
          h('small', {class: 'muted'}, `${conn.transport} · ${conn.catalog_size == null ? 'no catalog snapshot' : `${conn.catalog_size} catalog entries`}`),
        ])]),
        h('div', {class: 'group-row-body'}, [
          table(['Scope', 'Throttle', 'Capacity', 'Controls'], conn.scopes.map(scope => [
            scope.model || 'Connection',
            [scope.throttle_until ? h('small', {class: 'block warning-text'}, `Until ${time(scope.throttle_until)}`) : '—',
              scope.failures ? h('small', {class: 'block muted'}, `${scope.failures} consecutive failures`) : null],
            `${scope.busy} / ${scope.concurrency} active · ${scope.pending} reserved`,
            button('Reset throttle', () => mutate('/api/action', {connection: conn.name, model: scope.model, action: 'reset'},
              `${scope.model || conn.name}: throttle reset.`), {disabled: busy.value || !(scope.failures || scope.throttle_until)}),
          ]), `Scopes for ${conn.name}`, [2], 'scope-table'),
          h('section', {class: 'inset credentials'}, [h('h4', 'Credentials'), conn.credentials.length ?
            table(['Credential', 'Throttle', 'Scoped quotas', ''], conn.credentials.map(credential => [
              [h('strong', credential.label),
                credential.provider?.details ? h('small', {class: 'block muted provider-identity'}, [
                  credential.provider.details.email ? h('span', {class: 'provider-email', title: credential.provider.details.email},
                    credential.provider.details.email) : null,
                  [credential.provider.details.plan, credential.provider.details.status].filter(Boolean).join(' · '),
                ]) : null,
                credential.health ? badge(credential.health.status, credential.health.status === 'authenticated' ? 'good' : 'warning') : null],
              credential.throttle_until ? badge(`Until ${time(credential.throttle_until)}`, 'warning') : '—',
              credential.scopes.length ? h('div', {class: 'credential-scopes'}, credential.scopes.map((entry, index) => {
                const scope = entry.model ?? 'Credential-wide';
                const rolling = entry.rolling != null;
                return h('div', {key: `${entry.model}:${rolling}:${index}`}, [
                  h('small', `${scope} · ${rolling ? `${entry.rolling.window_s}s rolling limit` : 'fixed quota'}`),
                  quotaView(rolling ? entry.rolling : entry.quota, scope, rolling ? 'rolling limit' : 'quota'),
                ]);
              })) : '—',
              providerView(conn.name, credential, data.at),
            ]), `Credentials for ${conn.name}`, [], 'account-table') : status('No API credentials.')]),
        ]),
      ]))),
    ];
  }
  function requestList() {
    return card('Recent requests', [requests.value?.length ? table(['ID', 'Elapsed', 'HTTP', 'Outcome', 'Route', 'Selected target'], requests.value.map(row => [
      link(`#${row.id}`, `/logs/${row.id}`), row.elapsed == null ? '—' : `${number(row.elapsed)}s`,
      row.status == null ? '—' : String(row.status),
      badge(row.outcome ?? 'In progress', row.outcome === 'success' ? 'good' : row.outcome ? 'warning' : ''),
      row.route, pair(row.selected),
    ]), 'Recent requests', [0, 1, 2, 3]) : status(loading.value ? 'Loading requests…' : 'No matching requests.'),
      ...(nextBefore.value !== null ? [button('Load older', () => refresh({before: nextBefore.value}), {disabled: loading.value})] : []),
      ...(browsingOlder.value && auto.value ? [status('Live refresh is paused while browsing older requests. Refresh to return to the latest page.')] : []),
    ],
    h('label', {class: 'check'}, [h('input', {type: 'checkbox', checked: failed.value, onChange: event => {
      const path = event.target.checked ? '/logs?failed=1' : '/logs'; history.pushState(null, '', path); syncLocation();
    }}), 'Failures only']));
  }
  function tokenFacts(response, raw) {
    // Chat projection defaults missing counts to zero. Prefer the provider's reported fields.
    const usage = raw?.usage ?? response?.usage;
    if (!usage) return {};
    const counts = {
      'Input tokens': usage.input_tokens ?? usage.prompt_tokens,
      'Cached input tokens': usage.input_tokens_details?.cached_tokens ?? usage.prompt_tokens_details?.cached_tokens,
      'Output tokens': usage.output_tokens ?? usage.completion_tokens,
    };
    return Object.fromEntries(Object.entries(counts)
      .filter(([, count]) => Number.isSafeInteger(count) && count >= 0)
      .map(([label, count]) => [label, number(count)]));
  }
  function requestDetails() {
    const data = detail.value;
    if (!data) return link('← Request list', '/logs');
    const row = data.request;
    return [link('← Request list', '/logs'), card(`Request #${row.id}`, [
      h('dl', {class: 'facts'}, Object.entries({Route: row.route, Started: time(row.started), HTTP: row.status,
        Outcome: row.outcome ?? 'In progress', Selected: pair(row.selected),
        ...tokenFacts(row.result, data.attempts.at(-1)?.raw)}).map(([k, v]) => h('div', [h('dt', k), h('dd', v ?? '—')]))),
      dump('Client request body', row.body), dump('Client result / stream events', row.result), dump('Routing decisions, scores and skips', row.decisions),
    ]), card(`Attempts · ${data.attempts.length}`, data.attempts.length ? data.attempts.map(a => h('section', {class: 'subcard', key: a.id}, [
      h('h3', `#${a.id} · ${a.connection} / ${a.model}`),
      h('dl', {class: 'facts'}, Object.entries({Started: time(a.started), Elapsed: a.elapsed == null ? null : `${number(a.elapsed)}s`,
        Outcome: a.outcome ?? 'In progress', HTTP: a.status, Charged: a.charged ? 'Yes' : 'No', 'Charged at': time(a.charged_at),
        Detail: a.detail, ...(data.attempts.length > 1 ? tokenFacts(a.projected, a.raw) : {})}).map(([k,v]) => h('div', [h('dt', k), h('dd', v ?? '—')]))),
      dump('Upstream request body', a.sent), dump('Raw upstream response / frames', a.raw), dump('Projected response', a.projected),
    ])) : [status('No upstream attempts recorded.')])];
  }

  async function saveSection() {
    const section = sections[configTab.value];
    await nextTick();
    if (!section || section !== sections[configTab.value] || !sectionDirty(section)) return;
    const problem = editorFields.value?.querySelector('[aria-invalid="true"]');
    if (problem) return;
    // Build the write without replacing unfinished rows on failure.
    const current = sectionValues(form.value, section);
    const values = JSON.parse(pretty(current));
    const rows = pending.value.filter(row => row.section === section);
    for (const row of rows) {
      const group = row.owner ? (values[row.owner].models ??= {}) : values;
      group[row.name.trim()] = row.value;
    }
    let upstream;
    if (section === 'connections') {
      const newConnections = new Map(rows.filter(row => !row.owner).map(row => [row.name.trim(), row.value]));
      upstream = Object.fromEntries(Object.keys(values).map(name => {
        const conn = newConnections.get(name) ?? current[name];
        // Include every connection, even with no credentials; array order is priority order.
        values[name] = {...values[name], auth: conn.auth ?? 'none'};
        return [name, credentialPayload(conn[credentialRows])];
      }));
    }
    const base_routes = section === 'routes' ? saved.value.routes : undefined;
    const base_connections = section === 'connections' ? saved.value.connections : undefined;
    return mutate('/api/config', {section, values, upstream, base_routes, base_connections}, `${configTab.value} saved.`, result => {
      pending.value = pending.value.filter(row => row.section !== section);
      installConfig(result, section);
    });
  }
  function commit(change) {
    return (...args) => {
      if (busy.value) return;
      change(...args);
      return saveSection();
    };
  }
  function validURL(value, proxy = false) {
    if (typeof value !== 'string' || !/^[a-z][a-z\d+.-]*:\/\//i.test(value) || /[?#\s\\]/.test(value)) return false;
    try {
      const url = new URL(value);
      return !!url.hostname && (proxy ? ['http:', 'https:', 'socks5:'].includes(url.protocol) && ['', '/'].includes(url.pathname) :
        ['http:', 'https:'].includes(url.protocol) && !url.username && !url.password);
    } catch (_) { return false; }
  }
  function fieldError(key, value, optional, fallback) {
    if (value == null && (optional || fallback !== undefined)) return '';
    if (key === 'base_url') return validURL(value) ? '' : 'Enter an HTTP or HTTPS base URL without credentials, query, or fragment.';
    if (key === 'path') return /^\/[A-Za-z0-9_./-]+$/.test(value ?? '') && !value.includes('//') && !value.split('/').includes('..') ? '' : 'Enter a simple path, such as /quota.';
    if (key === 'anchor_epoch') return Number.isInteger(value) ? '' : 'Enter an integer.';
    if (['target_retry', 'route_retry'].includes(key)) return Number.isInteger(value) && value >= 0 ? '' : 'Enter a nonnegative integer.';
    if (['concurrency', 'requests', 'window_s', 'retain_requests', 'max_request_bytes', 'max_upstream_bytes', 'context_limit', 'input_limit', 'output_limit'].includes(key))
      return Number.isInteger(value) && value > 0 ? '' : 'Enter a positive integer.';
    if (key === 'price_per_million')
      return Number.isFinite(value) && value >= 0 && value <= 1e9 ? '' : 'Enter a number from 0 to 1 billion.';
    if (key.endsWith('_s')) return Number.isFinite(value) && value > 0 && value <= 86400 ? '' : 'Enter a value above 0 and at most 86400 seconds.';
    return '';
  }
  const invalid = reason => reason ? {'aria-invalid': 'true', title: reason} : {};
  function field(obj, spec) {
    const {key, label, type, nullable: optional, fallback, help} = Array.isArray(spec) ?
      {key: spec[0], label: spec[1], type: spec[2] ?? 'text', fallback: spec[3]} : spec;
    const value = obj[key];
    const set = value => {
      obj[key] = value;
      if (key === 'transport') alignTransport(obj, value);
    };
    const reason = fieldError(key, value, optional, fallback) ||
      (Array.isArray(type) && !type.includes(value ?? fallback) ? 'Select an option.' : '');
    let control;
    if (Array.isArray(type)) control = h('select', {...invalid(reason), value: value ?? fallback ?? '', onChange: commit(e => set(e.target.value))}, [
      ...(!fallback && value == null ? [h('option', {value: '', disabled: true}, 'Choose…')] : []),
      ...(value != null && !type.includes(value) ? [h('option', {value}, `Invalid: ${value}`)] : []),
      ...type.map(choice => h('option', {value: choice}, choice)),
    ]);
    else if (type === 'check') control = h('input', {type: 'checkbox', checked: value ?? fallback, onChange: commit(e => obj[key] = e.target.checked)});
    else control = h('input', {...invalid(reason), type, step: type === 'number' ? 'any' : undefined, value: value ?? '',
      placeholder: key === 'base_url' ? 'https://example.com/v1' : fallback === undefined ? (optional ? 'Not set' : undefined) : String(fallback),
      spellcheck: false, onKeydown: commitOnEnter,
      onChange: commit(e => {
        const input = e.target;
        // Maintain a deliberately invalid value when a required numeric field is blank;
        // do not silently replace the operator's edit with a schema default.
        set(type === 'number' ? (input.value === '' ? (optional ? null : '') : input.valueAsNumber) : (optional && !input.value ? null : input.value));
      })});
    return h('label', {class: type === 'check' ? 'check' : 'field', key}, [h('span', {title: fieldHelp[help ?? key]}, label), control]);
  }
  const grid = (obj, schema) => h('div', {class: 'fields'}, schema.map(spec => field(obj, spec)));
  function quotaPolling(conn) {
    const enabled = conn.quota_sync != null && conn.quota_sync.enabled !== false;
    const sync = conn.quota_sync ?? new Proxy({}, {set(_, key, value) {
      conn.quota_sync = {enabled: false, [key]: value};
      return true;
    }});
    return h('div', {class: 'inset'}, [h('h4', 'Quota polling'),
      h('label', {class: 'check'}, [h('input', {type: 'checkbox', checked: enabled,
        onChange: commit(e => { conn.quota_sync = {...sync, enabled: e.target.checked}; })}), 'Enable quota polling']),
      grid(sync, [enabled ? ['path', 'Quota polling path'] : nullable('path', 'Quota polling path'),
        ['interval_s', 'Polling interval (seconds)', 'number', 60]]),
    ]);
  }
  function namedGroup(parent, key, title, singular, make, render, owner = null, rowActions = null, beforeAdd = null) {
    const collapsible = key === 'models';
    const modalEditor = key === 'connections' || key === 'routes';
    const section = sections[configTab.value], items = parent[key] ?? {};
    const rows = pending.value.filter(row => row.section === section && row.owner === owner);
    function nameError(row) {
      const name = row.name.trim();
      if (!validName(name)) return 'Enter a name of 1–256 characters.';
      if (Object.hasOwn(items, name) || rows.some(other => other.id !== row.id && other.name.trim() === name))
        return 'This name is already in use.';
      return '';
    }
    const connections = key === 'connections';
    const entries = connections ? orderedConnections(items) : Object.entries(items);
    if (key === 'routes') entries.sort(([a], [b]) => a.localeCompare(b));
    const move = (index, to) => commit(() => {
      const order = [...entries];
      order.splice(to, 0, order.splice(index, 1)[0]);
      order.forEach(([, conn], position) => conn.sort_order = position);
    });
    const add = button(`Add ${singular}`, async () => {
      const id = ++rowId;
      pending.value.push({id, section, owner, name: '', value: make()});
      await nextTick();
      editorFields.value?.querySelector(`[data-new-row="${id}"] input`)?.focus();
    });
    return card(title, [
      connections && entries.length > 1 ? status('Use the arrows to set priority for future on-demand routes. Existing routes keep their order.') : null,
      ...entries.map(([name, obj], index) => {
        const remove = button('Remove', commit(() => {
          if (key !== 'models' && key !== 'routes' && !confirm(`Remove ${singular} “${name}”?`)) return;
          if (connections) pending.value = pending.value.filter(row => row.owner !== name);
          if (key === 'models') {
            for (const row of parent[credentialRows]) {
              if (Object.hasOwn(row.model_quotas, name)) delete row.model_quotas[name];
              if (Object.hasOwn(row.model_rolling_limits, name)) delete row.model_rolling_limits[name];
            }
          }
          delete items[name];
        }));
        const settings = () => render(obj, name, value => items[name] = value);
        if (modalEditor) {
          const close = event => {
            const dialog = event.currentTarget.closest('dialog');
            if (dialog.contains(document.activeElement)) document.activeElement.blur();
            dialog.close();
          };
          return h('section', {class: 'subcard config-row', key: `saved:${name}`}, [
            h('header', {class: 'card-head'}, [
              button(name, event => event.currentTarget.closest('.config-row').querySelector('dialog').showModal(),
                {class: 'config-edit', 'aria-haspopup': 'dialog', 'aria-label': `Edit ${singular} ${name}`}),
              h('span', {class: 'group-row-actions'}, [
                connections && entries.length > 1 ? orderControls(name, index, entries.length, move) : null, remove,
              ]),
            ]),
            h('dialog', {class: 'card editor-dialog', 'aria-label': `Edit ${singular} ${name}`,
              onCancel: event => { event.preventDefault(); close(event); }}, [
              h('header', {class: 'card-head editor-dialog-head'}, [h('h2', name), button('Close', close, {autofocus: true})]),
              h('div', {class: 'editor-dialog-body'}, [settings()]),
              fault.value ? faultNotice() : message.value ? status(message.value, 'success') : null,
            ]),
          ]);
        }
        return collapsible ? h('details', {class: 'subcard model-row', key: `saved:${name}`}, [
          h('summary', h('span', {class: 'model-summary'}, [h('span', name),
            h('span', {class: 'model-actions', onClick: e => e.preventDefault()}, [...rowActions(name), remove]),
          ])),
          settings(),
        ]) : h('section', {class: 'subcard', key: `saved:${name}`}, [
          h('header', {class: 'card-head'}, [h('h3', name), remove]), settings(),
        ]);
      }),
      ...rows.map(row => h('section', {class: 'subcard', key: row.id, 'data-new-row': row.id}, [
        h('header', {class: 'card-head'}, [
          h('label', {class: 'field'}, [`${singular[0].toUpperCase()}${singular.slice(1)} name`,
            h('input', {...invalid(nameError(row)), value: row.name, maxlength: 256, onKeydown: commitOnEnter,
              onInput: e => row.name = e.target.value, onChange: commit(e => row.name = e.target.value.trim())})]),
          button('Remove', commit(() => pending.value = pending.value.filter(item => item.id !== row.id))),
        ]),
        render(row.value, null, value => row.value = value),
      ])),
      ...(!rows.length && !Object.keys(items).length ? [status(`No ${title.toLowerCase()} configured.`)] : []),
    ], beforeAdd ? h('span', {class: 'group-row-actions'}, [beforeAdd, add]) : add);
  }
  const objectForm = (obj, render) => record(obj) ? render() : status('Invalid entry. Check the configuration file.', 'error');
  function knownModels(root) {
    return orderedConnections(root.connections ?? {}).flatMap(([connection, config]) =>
      Object.keys(config.models ?? {}).map(model => ({connection, model, label: pair([connection, model])})));
  }
  const targetSearch = ref(Object.create(null));
  function targets(route, root, routeKey) {
    const known = knownModels(root);
    const available = known.filter(({connection, model}) =>
      !route.targets.some(t => t?.connection === connection && t?.model === model));
    const query = (targetSearch.value[routeKey] ?? '').trim().toLowerCase();
    const matches = available.filter(({label}) => label.toLowerCase().includes(query));
    const empty = known.length ? 'All configured models are already in this route.' : 'Configure models in Connections first.';
    const move = (from, to) => commit(() => route.targets.splice(to, 0, route.targets.splice(from, 1)[0]));
    return h('div', {class: 'inset'}, [
      h('h4', invalid(route.targets.length ? '' : 'Select at least one target.'), 'Ordered targets'),
      available.length ? h('div', {class: 'fields'}, [
        h('label', {class: 'field'}, ['Search models', h('input', {type: 'search',
          value: targetSearch.value[routeKey] ?? '', placeholder: 'Model or connection',
          onInput: e => targetSearch.value[routeKey] = e.target.value,
        })]),
        h('label', {class: 'field'}, ['Add target', h('select', {
          value: '', disabled: !matches.length, onChange: commit(e => {
            if (e.target.value === '') return;
            const {connection, model} = matches[Number(e.target.value)];
            e.target.value = '';
            route.targets.push({connection, model});
          }),
        }, [h('option', {value: '', disabled: true}, matches.length ? 'Choose a connection / model…' : 'No matching models'),
        ...matches.map(({label}, index) => h('option', {value: String(index)}, label)),
        ])]),
      ]) : status(empty),
      ...route.targets.map((target, index) => {
        const label = pair([target.connection, target.model]);
        return h('section', {class: 'subcard', key: JSON.stringify([target.connection, target.model])}, [
          h('header', {class: 'card-head route-target-head'}, [h('h4', label),
            h('span', {class: 'group-row-actions'}, [
              route.targets.length > 1 ? orderControls(label, index, route.targets.length, move) : null,
              button('Remove', commit(() => route.targets.splice(index, 1)), {disabled: route.targets.length === 1}),
            ]),
          ]),
          !known.some(m => m.connection === target.connection && m.model === target.model) ?
            status('This target is not configured in Connections.', 'warning-text') : null,
        ]);
      }),
    ]);
  }
  function importModels(name) {
    return mutate('/api/import-models', {connection: name},
      ({imported, updated}) => [
        imported ? `Imported ${imported} ${imported === 1 ? 'model' : 'models'} into ${name}.` : '',
        updated ? `Filled in token limits for ${updated} ${updated === 1 ? 'model' : 'models'}.` : '',
      ].filter(Boolean).join(' ') || 'No new models or token limits to import.',
      result => installConfig(result, 'connections'));
  }
  function quotaEditor(scope, key, title, schema = fields.quota, noun = 'quota') {
    const quota = Object.hasOwn(scope, key) ? scope[key] : null;
    return h('section', {class: 'inset', key}, [
      h('header', {class: 'card-head'}, [h('h4', title), quota == null ?
        button(`Add ${noun}`, () => scope[key] = {requests: null, window_s: null}, {'aria-label': `Add ${title}`}) :
        button(`Remove ${noun}`, commit(() => delete scope[key]), {'aria-label': `Remove ${title}`})]),
      quota == null ? status('Not configured.') : grid(quota, schema),
    ]);
  }
  function rollingEditors(limits, title, addRule = rule => limits.push(rule)) {
    return h('section', {class: 'inset'}, [h('h4', title),
      ...(limits ?? []).map((limit, index) => h('section', {class: 'subcard', key: index}, [
        h('header', {class: 'card-head'}, [h('h5', `Rule ${index + 1}`),
          button('Remove rolling limit', commit(() => limits.splice(index, 1)), {'aria-label': `Remove ${title} ${index + 1}`})]),
        grid(limit, fields.rolling),
      ])),
      button('Add rolling limit', () => addRule({requests: null, window_s: null}),
        {'aria-label': `Add ${title}`}),
      ...(!limits?.length ? [status('Not configured.')] : []),
    ]);
  }
  function credentialLimitEditors(row) {
    return [quotaEditor(row, 'quota', 'Credential-wide fixed quota'),
      rollingEditors(row.rolling_limits, 'Credential-wide rolling limits')];
  }
  function modelRollingEditors(conn, model) {
    const rows = conn[credentialRows].filter(row => row.id != null);
    if (!rows.length) return null;
    return h('section', {class: 'inset'}, [h('h4', 'Credential rolling limits for this model'),
      ...rows.map(row => {
        const limits = row.model_rolling_limits;
        const rules = Object.hasOwn(limits, model) ? limits[model] : undefined;
        return h('div', {key: row.id}, [rollingEditors(rules, row.label, rule => {
          if (rules) rules.push(rule);
          else row.model_rolling_limits = {...limits, [model]: [rule]};
        })]);
      }),
    ]);
  }
  function transportCapabilities(name) {
    return config.value.transport_capabilities?.[name] ??
      {auth: ['none', 'api_key'], proxy: true, base_url: true, catalog: true, quota: true, managed: false};
  }
  function alignTransport(conn, name) {
    const supported = transportCapabilities(name);
    // Switching transports selects the only supported authentication mode; this
    // makes Codex managed immediately while preserving explicit supported choices.
    if (!supported.auth.includes(conn.auth ?? 'none')) conn.auth = supported.auth[0] ?? 'none';
    if (!supported.base_url) delete conn.base_url;
    if (!supported.catalog) delete conn.catalog_polling;
    if (!supported.quota) delete conn.quota_sync;
    if (!supported.proxy) for (const row of conn[credentialRows] ?? []) row.proxy = null;
    if (!config.value.credential_selections[name]?.includes(conn.credential_selection)) delete conn.credential_selection;
  }
  async function managedAction(data, success) {
    if (busy.value) return null;
    busy.value = true; fault.value = ''; message.value = '';
    try {
      const result = await api('/api/managed-account', data);
      const fresh = await api('/api/config');
      installConfig(fresh, 'connections');
      if (success) message.value = success;
      return result;
    } catch (err) { fault.value = err.message; return null; }
    finally { busy.value = false; }
  }
  function beginEnrollment(connection, account = null) {
    const label = account?.label ?? defaultCredentialLabel(form.value.connections[connection][credentialRows]);
    managedModal.value = {connection, account, label, proxy: account?.proxy ?? null, interaction_id: null,
      interaction: null, value: '', details: null};
  }
  async function submitManaged() {
    const modal = managedModal.value;
    if (!modal) return;
    if (!modal.interaction) {
      const result = await managedAction(modal.account ?
        {action: 'reconnect', connection: modal.connection, id: modal.account.id, proxy: modal.proxy} :
        {action: 'enroll', connection: modal.connection, label: modal.label, proxy: modal.proxy},
        modal.account ? 'Reconnect started.' : 'Enrollment started.');
      if (!result) return;
      Object.assign(modal, {account: {id: result.id, label: modal.account?.label ?? modal.label, proxy: modal.proxy},
        interaction_id: result.interaction_id, interaction: result.interaction, value: ''});
      return;
    }
    const result = await managedAction({action: 'continue', interaction_id: modal.interaction_id,
      ...(modal.interaction.kind === 'input' ? {value: modal.value} : {})});
    if (!result) return;
    if (result.ok) managedModal.value = null;
    else Object.assign(modal, {interaction: result.interaction, value: ''});
  }
  async function cancelManaged() {
    const modal = managedModal.value;
    if (!modal?.interaction_id) { managedModal.value = null; return; }
    if (await managedAction({action: 'cancel', interaction_id: modal.interaction_id}, 'Enrollment cancelled.')) managedModal.value = null;
  }
  function expiryView(expirations) {
    if (!expirations?.length) return status('No expiring provider items cached.');
    return table(['Item', 'State', 'Expires'], expirations.map(item => [
      item.label ?? 'Provider item', item.state ?? 'unknown',
      [time(item.expires_at), item.expired ? badge('Expired', 'warning') : badge('Current', 'good')],
    ]), 'Provider expiry', [0, 1, 2]);
  }
  async function inspectManaged(connection, account) {
    await mutate('/api/managed-account', {action: 'inspect', connection, id: account.id}, '', result => {
      managedModal.value = {connection, account, details: result.details, actions: result.actions ?? []};
    });
  }
  async function providerAction(connection, account, action) {
    if (action.destructive && !confirm(`${action.label} for “${account.label}”?`)) return;
    if (busy.value) return;
    busy.value = true; fault.value = ''; message.value = '';
    try {
      await api('/api/provider-action', {connection, id: account.id, operation: 'run', name: action.name});
      if (page.value === '/') await refresh();
      else if (managedModal.value?.details) {
        busy.value = false;
        await inspectManaged(connection, account);
      }
      if (!fault.value) message.value = `${action.label} completed.`;
    } catch (err) { fault.value = err.message; }
    finally { busy.value = false; }
  }
  function managedControls(connection, account) {
    return toolbar([
      button('Reconnect', () => beginEnrollment(connection, account), {disabled: busy.value}),
      button('Inspect', () => inspectManaged(connection, account), {disabled: busy.value}),
      button('Remove', () => {
        if (confirm(`Remove managed account “${account.label}”?`)) managedAction({action: 'remove', connection, id: account.id}, 'Account removed.');
      }, {disabled: busy.value}),
    ]);
  }
  function managedModalView() {
    const modal = managedModal.value;
    if (!modal) return null;
    const step = modal.interaction;
    const actions = modal.actions ?? [];
    let body;
    if (modal.details) body = [h('h3', modal.account.label),
      modal.details.expirations ? h('section', {class: 'inset'}, [h('h4', 'Provider expiry'),
        expiryView(modal.details.expirations)]) : null,
      dump('Account details', modal.details),
      ...(actions.length ? [h('section', {class: 'inset'}, [h('h4', 'Provider actions'),
        ...actions.map(action => h('div', {key: action.name, class: 'provider-action'}, [
          h('small', {class: 'block muted'}, action.description),
          button(action.label, () => providerAction(modal.connection, modal.account, action), {disabled: busy.value}),
        ]))])] : []),
      toolbar([button('Close', () => managedModal.value = null)])];
    else if (!step) body = [h('h3', modal.account ? 'Reconnect managed account' : 'Enroll managed account'),
      modal.account ? null : h('label', {class: 'field'}, ['Account label',
        h('input', {value: modal.label, maxlength: 128, autocomplete: 'off', onInput: e => modal.label = e.target.value,
          onKeydown: e => { if (e.key === 'Enter') submitManaged(); }})]),
      transportCapabilities(form.value.connections[modal.connection].transport).proxy ?
        h('label', {class: 'field'}, ['Proxy', h('select', {value: modal.proxy ?? '', onChange: e => modal.proxy = e.target.value || null}, [
          h('option', {value: ''}, 'Direct'),
          ...Object.keys(saved.value.proxies ?? {}).sort().map(name => h('option', {value: name}, name)),
        ])]) : status('This transport does not support credential proxies.'),
      toolbar([button(modal.account ? 'Start reconnect' : 'Start enrollment',
        submitManaged, {disabled: busy.value || (!modal.account && !modal.label.trim())}), button('Cancel', cancelManaged)])];
    else {
      const controls = [];
      if (step.kind === 'link') controls.push(h('a', {href: step.url, target: '_blank', rel: 'noopener noreferrer'}, 'Open provider page'));
      if (step.kind === 'code') controls.push(h('input', {readonly: true, value: step.code, 'aria-label': 'Verification code', onFocus: e => e.target.select()}));
      if (step.kind === 'input') controls.push(h('label', {class: 'field'}, [step.label, h('input', {value: modal.value, maxlength: 4096,
        autocomplete: 'off', onInput: e => modal.value = e.target.value, onKeydown: e => { if (e.key === 'Enter') submitManaged(); }})]));
      body = [h('h3', modal.account.label), status(step.message), ...controls,
        toolbar([button(step.kind === 'wait' ? 'Check status' : 'Continue', submitManaged, {disabled: busy.value || (step.kind === 'input' && !modal.value)}),
          button('Cancel enrollment', cancelManaged, {disabled: busy.value})])];
    }
    return h('dialog', {class: 'card modal-card', 'aria-label': 'Managed account',
      onVnodeMounted: ({el}) => el.showModal(),
      onCancel: event => { event.preventDefault(); if (!busy.value) cancelManaged(); }}, [
      ...body, fault.value ? faultNotice() : null,
    ]);
  }
  function upstreamFields(conn, isNew, supported, name) {
    const rows = conn[credentialRows];
    const auth = conn.auth ?? (isNew ? null : 'none');
    if (auth === 'managed') return h('section', {class: 'inset credentials'}, [
      h('header', {class: 'card-head'}, [h('h4', 'Managed accounts'),
        button('Enroll account', () => beginEnrollment(name), {disabled: busy.value || name === null,
          title: name === null ? 'Complete the connection settings to enable enrollment.' : undefined})]),
      status('Authentication stays private to the transport. Estuary stores only the stable roster entry.'),
      ...rows.map((row, index) => h('section', {class: 'subcard', key: `managed:${row.id}`}, [
        h('header', {class: 'card-head'}, [h('h4', `${index + 1}. ${row.label}`), h('label', {class: 'check'}, [
          h('input', {type: 'checkbox', role: 'switch', class: 'setting-switch', checked: row.enabled,
            disabled: busy.value, onChange: async e => {
              const input = e.target, enabled = input.checked;
              await mutate('/api/managed-account', {action: enabled ? 'enable' : 'disable', connection: name, id: row.id},
                `Account ${enabled ? 'enabled' : 'disabled'}.`, result => {
                  row.enabled = result.enabled;
                  const stored = config.value.upstream[name]?.find(account => account.id === row.id);
                  if (stored) stored.enabled = result.enabled;
                });
              input.checked = row.enabled;
            }}), 'Enable account',
        ])]),
        managedControls(name, row),
        ...(config.value.account_checkboxes?.[row.id] ?? []).map(setting => h('label', {
          key: setting.name, class: 'check', title: setting.description,
        }, [h('input', {type: 'checkbox', checked: setting.checked, disabled: busy.value, onChange: async e => {
          const input = e.target, checked = input.checked;
          await mutate('/api/managed-account', {action: 'set_checkbox', connection: name, id: row.id,
            name: setting.name, checked}, 'Account setting saved.', () => { setting.checked = checked; });
          input.checked = setting.checked;
        }}), setting.label])),
        ...credentialLimitEditors(row)])),
      ...(!rows.length ? [status('No managed accounts enrolled.')] : []),
    ]);
    const problem = auth === 'api_key' && !rows.length ? 'Add at least one credential for API-key authentication.' :
      auth === 'none' && rows.length ? 'Remove all credentials to save this connection without authentication.' : '';
    return h('section', {class: 'inset credentials'}, [
      h('header', {class: 'card-head'}, [h('h4', 'Credentials'), button('Add credential', () => {
        rows.push({draftId: ++rowId, label: defaultCredentialLabel(rows), proxy: null, quota: null, model_quotas: {},
          rolling_limits: [], model_rolling_limits: {}});
      }, {disabled: auth !== 'api_key'})]),
      problem ? h('p', {class: 'warning-text', ...invalid(problem)}, problem) :
        auth === 'none' ? status('This connection is configured to send requests without authentication.') : null,
      ...rows.map((row, index) => {
        const existing = row.id != null;
        const label = row.label.trim();
        const name = label || `Credential ${index + 1}`;
        const proxies = Object.keys(saved.value.proxies ?? {}).sort();
        const models = Object.keys(conn.models ?? {}).sort();
        const quotas = row.model_quotas;
        const remaining = models.filter(model => model !== '__proto__' && !Object.hasOwn(quotas, model));
        const move = to => commit(() => rows.splice(to, 0, rows.splice(index, 1)[0]));
        return h('section', {class: 'subcard', key: existing ? `saved:${row.id}` : `new:${row.draftId}`}, [
          h('header', {class: 'card-head'}, [h('h4', `${index + 1}. ${name}`), toolbar([
            button('Move up', move(index - 1), {disabled: index === 0, 'aria-label': `Move ${name} up`}),
            button('Move down', move(index + 1), {disabled: index === rows.length - 1, 'aria-label': `Move ${name} down`}),
            button('Remove', commit(() => {
              if (!existing || confirm(`Remove credential “${name}”?`)) rows.splice(index, 1);
            }), {'aria-label': `Remove ${name}`}),
          ])]),
          h('div', {class: 'fields'}, [
            h('label', {class: 'field'}, ['Credential label', h('input', {
              ...invalid(label ? '' : 'Enter a credential label.'), value: row.label, maxlength: 128,
              onInput: e => row.label = e.target.value, onChange: commit(e => row.label = e.target.value.trim()), onKeydown: commitOnEnter,
            })]),
            h('label', {class: 'field'}, ['API key', h('input', {
              ...invalid(!existing && !row.key?.trim() ? 'Enter an API key for the new credential.' :
                row.key?.trim() && !/^[!-~]{1,4096}$/.test(row.key.trim()) ? 'Paste only the API key, without spaces or a Bearer prefix.' : ''),
              type: 'password', autocomplete: 'new-password', maxlength: 4096, onKeydown: commitOnEnter,
              placeholder: existing ? '•••••••• (saved)' : 'Enter API key', value: row.key ?? '',
              title: existing ? 'An API key is saved. Type a replacement, or leave blank to keep it.' : undefined,
              onInput: e => row.key = e.target.value, onChange: e => {
                row.key = e.target.value = e.target.value.trim();
                return saveSection();
              },
            })]),
            supported.proxy ? h('label', {class: 'field'}, ['Proxy', h('select', {
              ...invalid(row.proxy == null || proxies.includes(row.proxy) ? '' : 'Select an available proxy or Direct.'),
              value: row.proxy ?? '', onChange: commit(e => row.proxy = e.target.value || null),
            }, [h('option', {value: ''}, 'Direct'),
              ...(row.proxy != null && !proxies.includes(row.proxy) ? [h('option', {value: row.proxy}, `Unavailable: ${row.proxy}`)] : []),
              ...proxies.map(name => h('option', {value: name}, name))])]) :
              status('This transport does not support credential proxies.'),
          ]),
          ...credentialLimitEditors(row),
          h('section', {class: 'inset credential-model-quotas'}, [h('h4', 'Credential model fixed quotas'),
            ...Object.keys(quotas).sort().map(model => quotaEditor(quotas, model, `Model quota: ${model}`)),
            remaining.length ? h('label', {class: 'field'}, ['Add a model quota', h('select', {
              value: '', onChange: e => {
                quotas[e.target.value] = {requests: null, window_s: null};
                e.target.value = '';
              },
            }, [h('option', {value: '', disabled: true}, 'Choose a model…'), ...remaining.map(model =>
              h('option', {value: model}, model))])]) : null,
            !Object.keys(quotas).length && !remaining.length ? status('Add a model to configure per-model quotas.') : null,
          ]),
        ]);
      }),
    ]);
  }
  function createModelRoute(connection, model) {
    return mutate('/api/create-model-route', {connection, model}, `Route “${model}” is ready.`,
      result => installConfig(result));
  }
  function configEditor() {
    const tabs = toolbar([...Object.keys(sections), 'Keys'].map(tab => button(tab, () => {
      if (tab === configTab.value) return;
      configTab.value = tab;
      newToken.value = ''; newKeyLabel.value = null;
      refresh();
    }, {'aria-pressed': tab === configTab.value, disabled: busy.value,
      ...(sections[tab] && sectionDirty(sections[tab]) ? {title: 'Unsaved changes'} : {})})));
    if (keysTab.value) return [tabs, keyEditor()];
    const data = config.value;
    if (!data) return [tabs];
    const root = form.value;
    const section = sections[configTab.value];
    let editor;
    if (section === 'connections') editor = namedGroup(root, 'connections', 'Connections', 'connection',
      () => ({base_url: '', transport: 'responses', models: {}, [credentialRows]: []}),
      (conn, name) => objectForm(conn, () => {
        const supported = transportCapabilities(conn.transport);
        const connectionFields = fields.connection.flatMap(spec => {
          if (spec[0] === 'base_url' && !supported.base_url) return [];
          if (name === null && spec[0] === 'auth') return [];
          if (spec[0] === 'catalog_polling' && !supported.catalog) return [];
          if (spec[0] === 'auth') return [[spec[0], spec[1], supported.auth, supported.auth[0]]];
          return [spec];
        });
        const choices = Object.hasOwn(data.credential_selections, conn.transport) ? data.credential_selections[conn.transport] : [];
        const selection = ['credential_selection', 'Credential selection', choices,
          choices[0]];
        const settings = [name === null ? null : routingToggle(name), grid(conn, [['transport', 'Transport', data.transports], ...connectionFields,
          ...(choices.length > 1 ? [selection] : [])]),
          upstreamFields(conn, name === null, supported, name), supported.quota ? quotaPolling(conn) : null];
        return [
          Object.keys(conn.models ?? {}).length ? h('details', {class: 'inset', key: 'connection-settings'}, [
            h('summary', 'Connection settings'),
            h('div', {class: 'settings-fields'}, settings),
          ]) : settings,
          name !== null ? namedGroup(conn, 'models', 'Models', 'model', () => ({}), (model, modelName) =>
            objectForm(model, () => modelName === null ? grid(model, fields.model) :
              h('div', {class: 'settings-fields'}, [routingToggle(name, modelName), grid(model, fields.model), modelRollingEditors(conn, modelName)])), name, modelName => [
            button('Test', () => testModel(name, modelName), {disabled: busy.value || dirty.value, title: 'Send a short inference request to this model.'}),
            !Object.hasOwn(saved.value.routes, modelName) ? button('Create route', () => createModelRoute(name, modelName), {
              disabled: busy.value || dirty.value,
              title: 'Save an on-demand priority route without sending an inference request.',
            }) : null,
          ], supported.catalog ? button('Import models', () => importModels(name),
            {disabled: busy.value || sectionDirty('connections')}) : null) : null,
        ];
      }));
    else if (section === 'routes') editor = namedGroup(root, 'routes', 'Routes', 'route', () => ({strategy: 'priority', targets: []}),
      (route, name) => objectForm(route, () => [grid(route, fields.route), targets(route, saved.value, JSON.stringify(name ?? pending.value.find(row => row.value === route)?.id))]));
    else if (section === 'proxies') editor = [
      h('div', {class: 'proxy-help muted'}, [
        h('p', [h('strong', 'Supported proxy URLs')]),
        h('dl', [
          h('dt', 'HTTP'), h('dd', [h('code', 'http://proxy.example:8080')]),
          h('dt', 'HTTPS'), h('dd', [h('code', 'https://proxy.example:8443')]),
          h('dt', 'SOCKS5'), h('dd', [h('code', 'socks5://proxy.example:1080')]),
        ]),
        h('p', 'Use a host and port without a path, query, or fragment.'),
        h('p', ['Assign a proxy in Connections using the ', h('strong', 'Proxy'), ' dropdown on each credential.']),
      ]),
      h('p', {class: 'proxy-help muted'}, 'Test measures HTTPS response time through the proxy to example.com.'),
      namedGroup(root, 'proxies', 'Proxies', 'proxy', () => '', (value, name, set) => [
        h('label', {class: 'field'}, [h('span', {title: 'Outbound proxy URL used by upstream keys that select this proxy.'}, 'Proxy URL'),
          h('input', {...invalid(validURL(value, true) ? '' : 'Enter an HTTP, HTTPS, or SOCKS5 proxy URL.'),
            type: 'text', autocomplete: 'off', spellcheck: false, value, placeholder: 'http://proxy.example:8080',
            onKeydown: commitOnEnter, onInput: e => set(e.target.value), onChange: commit(e => set(e.target.value.trim()))})]),
        toolbar([button('Test', () => testProxy(name), {disabled: name === null || busy.value || dirty.value})]),
      ]),
    ];
    else editor = card('Gateway settings', [grid(root, fields.global)]);
    return [tabs, h('fieldset', {ref: editorFields, disabled: busy.value, class: 'editor'}, [
      h('legend', {class: 'sr-only'}, configTab.value),
      editor,
    ])];
  }

  async function keyAction(data, success) {
    if (busy.value) return;
    busy.value = true; fault.value = ''; message.value = ''; newToken.value = '';
    try {
      const result = await api('/api/keys', data);
      newKeyLabel.value = null;
      if (result.token && keysTab.value) newToken.value = result.token;
      message.value = success;
      await refresh();
      return true;
    } catch (err) { fault.value = err.message; }
    finally { busy.value = false; }
  }
  function keyEditor() {
    const data = keyData.value;
    if (!data) return null;
    async function startCreateKey() {
      newKeyLabel.value = '';
      await nextTick();
      document.querySelector('.key-label-editor input')?.focus();
    }
    async function renameKey(key, input) {
      const label = input.value.trim();
      if (!label) {
        input.value = key.label;
        fault.value = 'Enter a client key label.';
        return;
      }
      input.value = label;
      if (label === key.label) return;
      if (!await keyAction({action: 'rename_client', id: key.id, label}, 'Label updated.')) input.value = key.label;
    }
    return [card('Client keys', [
      newToken.value ? h('section', {class: 'inset'}, [status('Copy this key now. Estuary will not show it again.'),
        h('input', {readonly: true, 'aria-label': 'New client API key', value: newToken.value, onFocus: e => e.target.select()}),
        button('Hide key', () => newToken.value = '')]) : null,
      newKeyLabel.value !== null ? h('div', {class: 'key-label-editor'}, [
        h('label', {class: 'field'}, ['Client key label', h('input', {
          ...invalid(newKeyLabel.value.trim() ? '' : 'Enter a label.'), value: newKeyLabel.value, maxlength: 128, disabled: busy.value,
          onInput: e => newKeyLabel.value = e.target.value, onKeydown: commitOnEnter,
          onChange: e => {
            const label = e.target.value.trim();
            if (label) keyAction({action: 'create_client', label}, 'Client key created.');
          },
        })]),
      ]) : null,
      table(['Label', 'ID', 'Status', 'Actions'], data.clients.map(key => [
        key.revoked ? key.label : h('input', {key: key.id, value: key.label, maxlength: 128, disabled: busy.value,
          'aria-label': `Label for client key ${key.id}`, onKeydown: commitOnEnter,
          onChange: e => renameKey(key, e.target),
        }),
        key.id, key.revoked ? 'Revoked' : 'Active', key.revoked ? null : toolbar([
          button('Revoke', () => {
            if (confirm(`Revoke client key “${key.label}”?`)) keyAction({action: 'revoke_client', id: key.id}, 'Client key revoked.');
          }, {disabled: busy.value}),
        ])]), 'Managed client keys', [1, 2]),
    ], button('Create client key', startCreateKey, {disabled: busy.value}))];
  }
  function loginView() {
    const setup = authState.value?.setup;
    return h('main', {id: 'main', class: 'login-page'}, [
      h('section', {class: 'card login-card', 'aria-labelledby': 'login-title'}, [
        h('header', {class: 'brand'}, [
          h('img', {class: 'mark', src: '/ui/logo.svg', alt: '', width: 42, height: 42}),
          h('div', [h('strong', 'Estuary'), h('small', {class: 'block'}, 'OPERATOR CONSOLE')]),
        ]),
        h('h1', {id: 'login-title'}, setup ? 'Create operator account' : 'Operator login'),
        fault.value ? status(fault.value, 'error') : null,
        !authState.value ? (fault.value ? button('Check login status', loadAuth) : status('Checking login status…')) :
          h('form', {class: 'login-form', onSubmit: authenticate}, [
            setup ? h('p', {class: 'muted', id: 'password-help'}, 'Choose a password of at least 12 characters.') : null,
            h('label', {class: 'field'}, ['Username', h('input', {name: 'username', autocomplete: 'username', required: true, maxlength: 128,
              autocapitalize: 'none', spellcheck: false})]),
            h('label', {class: 'field'}, ['Password', h('input', {name: 'password', type: 'password', autocomplete: setup ? 'new-password' : 'current-password',
              required: true, minlength: setup ? 12 : undefined, maxlength: 256, 'aria-describedby': setup ? 'password-help' : undefined})]),
            h('button', {type: 'submit', class: 'primary', disabled: busy.value},
              busy.value ? (setup ? 'Creating account…' : 'Signing in…') : (setup ? 'Create account' : 'Sign in')),
          ]),
      ]),
    ]);
  }

  return () => {
    if (!authState.value?.authenticated) return loginView();
    const logPage = page.value.startsWith('/logs');
    const configPage = page.value === '/config';
    const view = new URLSearchParams(loc.value.split('?')[1]).get('view');
    const routing = page.value === '/' && view === 'routing';
    const operations = page.value === '/' && view === 'operations';
    const title = configPage ? 'Configuration' : requestId.value ? 'Request details' : logPage ? 'Requests' : routing ? 'Routing' : operations ? 'Quota' : 'Overview';
    const tagline = keysTab.value ? 'Manage client API keys' : configPage ? 'Changes save automatically' : logPage ? 'Inspect request history and upstream attempts' :
      routing ? 'Target eligibility and scores' : operations ? 'Provider usage, credentials and throttles' : 'Live capacity and synchronization';
    return h('div', {class: 'layout'}, [
      button('Sign out', logout, {class: 'sign-out-link', disabled: busy.value}),
      h('aside', {class: 'sidebar'}, [
        h('div', {class: 'brand'}, [h('img', {class: 'mark', src: '/ui/logo.svg', alt: '', width: 42, height: 42}), h('div', [h('strong', 'Estuary'), h('small', {class: 'block'}, 'OPERATOR CONSOLE')])]),
        h('nav', {'aria-label': 'Operator navigation'}, [['Overview', '/', page.value === '/' && !routing && !operations],
          ['Routing', '/?view=routing', routing], ['Quota', '/?view=operations', operations], ['Requests', '/logs', logPage], ['Configuration', '/config', configPage]].map(([label, href, active]) =>
          link(label, href, {'aria-current': active ? 'page' : undefined}))),
      ]),
      h('main', {id: 'main'}, [
        h('header', {class: 'page-head'}, [h('div', [h('p', {class: 'eyebrow'}, 'GATEWAY / OPERATOR'), h('h1', title), h('p', {class: 'muted'}, tagline)]),
          !configPage ? toolbar([h('label', {class: 'check'}, [h('input', {type: 'checkbox', checked: auto.value, onChange: e => auto.value = e.target.checked}), 'Live refresh']),
            button(loading.value ? 'Refreshing…' : 'Refresh', () => refresh(), {disabled: loading.value || busy.value})]) : null]),
        h('div', {class: 'notices'}, [fault.value ? faultNotice() :
          message.value ? status(message.value, 'success') : configPage && busy.value ? status('Working…', 'notice-working') : null]),
        !logPage && !configPage && dashboard.value ? h('small', {class: 'muted'}, `Snapshot ${time(dashboard.value.at)}`) : null,
        configPage ? configEditor() : requestId.value ? requestDetails() : logPage ? requestList() :
          !dashboard.value ? null : routing ? routingView(dashboard.value) : operations ? operationsView(dashboard.value) : overview(),
        loading.value && !(dashboard.value || requests.value || detail.value || config.value) ? status('Loading operator data…') : null,
      ]),
      managedModalView(),
    ]);
  };
}}).mount('#app');
