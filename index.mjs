// magpie-sparkdash — a magpie plugin provider fed by sparkDash.
//
// Sign in once, giving your sparkDash address; everything else is
// automatic. The plugin subscribes to sparkDash's /ws snapshots and, from
// each snapshot:
//   - discovers every online unit and every LLM engine port it monitors
//     (using the dash host for local units and each unit's lanIp for remote ones),
//   - discovers each engine's model id(s), capabilities, and context length,
//   - declares all of them as one magpie provider (sparkdash/<model>),
//   - reports each model's load as the engine's queue depth
//     (waiting > 0 => load past any BusyLoad threshold, so magpie's
//     Busy-models-last routing sends the request to a ready candidate
//     instead of standing in the engine's queue),
// and keeps those reports fresh while sparkDash streams (including a periodic
// heartbeat before magpie's 5-minute load TTL expires). When the websocket is
// away or stale it polls each engine's /health directly; when no source is
// reachable (or the GUI load-reporting toggle is off) it retracts its reports,
// and magpie routes as it would without the plugin (fail-open).
//
// The sign-in asks one question — where sparkDash is. No key is required for
// an open sparkDash; a token-protected dash can be given as
// http://host:5555?token=... or via the plugin "token" option. An "engines"
// option still exists to pin engines directly (with or without sparkDash),
// and an optional "apiKey" (global or per pinned engine) sets the Bearer key
// sent to engines behind authentication.
//
// Works with (see also the README):
//   - sparkDash by Mia's AI Lab   https://github.com/MiaAI-Lab/sparkDash
//   - the TensorFold GLM-5.3-Flash pair recipe on 2x DGX Spark
//     https://github.com/MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104
//
// Routing notes, from magpie's own docs and code:
//   - settings' busyLoad ("Busy models last") is compared strictly greater:
//     report 100 while waiting > 0 so any threshold from 1..99 marks it busy.
//   - load reports expire after five minutes; this plugin refreshes before
//     that even when load stays unchanged.
//   - busyOf looks the model up by the plugin's own id of it (OwnModelID),
//     so the loads map is keyed by the engine's model id as the engine
//     names it, which is what discovery stores.

import { readFileSync } from "node:fs"

const PLUGIN_TAG = "[magpie-sparkdash]"
const DEFAULT_POLL_MS = 10_000          // /health fallback poll
const DEFAULT_RETRY_MS = 5_000          // initial websocket reconnect delay
const DEFAULT_MAX_RETRY_MS = 60_000     // cap for reconnect backoff
const DEFAULT_FETCH_TIMEOUT_MS = 4_000
const DEFAULT_DISCOVER_WAIT_MS = 5_000  // a listing waits this long for initial discovery
const DEFAULT_HEARTBEAT_MS = 120_000    // resend load before magpie's 5-minute TTL
const DEFAULT_STALE_WS_MS = 20_000      // 1 Hz snapshots; 20s silence => half-open ws
const DEFAULT_REFRESH_MS = 6 * 60 * 60 * 1000
const PLACEHOLDER_API_KEY = "sparkdash"

// Single source of truth for the icon: read icon.png bundled alongside this file
const ICON = (() => {
  try {
    const b64 = readFileSync(new URL("./icon.png", import.meta.url)).toString("base64")
    return `data:image/png;base64,${b64}`
  } catch {
    return undefined
  }
})()

const log = (...a) => console.log(PLUGIN_TAG, ...a)

// ---- small helpers ------------------------------------------------------

const positiveMs = (v, fallback) =>
  typeof v === "number" && Number.isFinite(v) && v > 0 ? v : fallback

const formatHostPort = (host, port) => {
  const clean = String(host ?? "").trim().replace(/^\[(.*)\]$/, "$1")
  if (!clean) return null
  const bracketed = clean.includes(":") ? `[${clean}]` : clean
  return `${bracketed}:${port}`
}

// Parse a sparkDash URL, preserving any reverse-proxy subpath and extracting
// an optional ?token=... query parameter for SPARKDASH_TOKEN auth.
const parseDashInput = (u) => {
  if (typeof u !== "string" || !u.trim()) return null
  let s = u.trim()
  if (!/^https?:\/\//i.test(s)) s = `http://${s}`
  try {
    const parsed = new URL(s)
    if (!/^https?:$/i.test(parsed.protocol) || !parsed.hostname) return null
    const token = parsed.searchParams.get("token")?.trim() || null
    const pathname = parsed.pathname.replace(/\/+$/, "")
    return {
      url: `${parsed.origin}${pathname}`,
      token,
      host: parsed.host,
      hostname: parsed.hostname,
      protocol: parsed.protocol,
    }
  } catch {
    return null
  }
}

// Normalize an engine base URL (preserving any subpath, stripping trailing /v1
// so callers can consistently append /v1/... and /health).
const normalizeEngineBase = (u) => {
  const parsed = parseDashInput(u)
  if (!parsed) return null
  return parsed.url.replace(/\/v1$/i, "")
}

async function fetchJson(url, { timeoutMs = DEFAULT_FETCH_TIMEOUT_MS, headers } = {}) {
  const r = await fetch(url, {
    signal: AbortSignal.timeout(timeoutMs),
    ...(headers ? { headers } : {}),
  })
  if (!r.ok) {
    const err = new Error(`HTTP ${r.status}`)
    err.status = r.status
    throw err
  }
  return r.json()
}

async function extractRequestedModel(req, init) {
  const body = init?.body
  if (typeof body === "string") {
    return parseModelFromJson(body)
  }
  if (body instanceof Uint8Array || body instanceof ArrayBuffer) {
    try {
      const text = new TextDecoder().decode(body)
      return parseModelFromJson(text)
    } catch {
      return null
    }
  }
  if (req instanceof Request && body === undefined && req.body) {
    const ct = req.headers.get("content-type") ?? ""
    if (!ct || ct.includes("json")) {
      try {
        const text = await req.clone().text()
        return parseModelFromJson(text)
      } catch {
        return null
      }
    }
  }
  return null
}

function parseModelFromJson(text) {
  if (!text || text[0] !== "{") return null
  try {
    const parsed = JSON.parse(text)
    return typeof parsed?.model === "string" && parsed.model.trim()
      ? parsed.model.trim()
      : null
  } catch {
    return null
  }
}

// ---- one engine ---------------------------------------------------------

class Engine {
  constructor(base, { pinned = false, apiKey = null, fetchTimeoutMs = DEFAULT_FETCH_TIMEOUT_MS } = {}) {
    this.base = base                    // http://host:port (no trailing /v1)
    this.pinned = pinned
    this.apiKey = apiKey || null
    this.fetchTimeoutMs = fetchTimeoutMs
    this.models = new Map()             // modelId -> { reasoning, toolCall }
    this.modelId = null                 // primary model id
    this.context = null
    this.waiting = null                 // queue depth, last known (number | null)
    this.running = null                 // active requests / connections (number | null)
    this.available = false
    this.seen = false                   // has at least one known model id
    this.capsLoaded = false             // /v1/models capabilities fetched for current models
    this.wsManaged = false              // true when sparkDash snapshots report this engine
    this._discovering = null
  }

  _headers() {
    return this.apiKey ? { authorization: `Bearer ${this.apiKey}` } : undefined
  }

  hasModel(id) {
    return this.models.has(id)
  }

  modelIds() {
    return [...this.models.keys()]
  }

  modelMeta(id) {
    return this.models.get(id) ?? { reasoning: false, toolCall: false }
  }

  // Apply model list observed in a sparkDash snapshot while preserving any
  // capabilities previously fetched from /v1/models. Returns true when a new
  // model appeared and /v1/models should be probed for capabilities.
  syncModelsFromSnapshot(ids) {
    const clean = []
    for (const id of ids) {
      if (typeof id === "string" && id.trim() && !clean.includes(id.trim())) {
        clean.push(id.trim())
      }
    }
    if (!clean.length) return !this.seen

    let changed = clean.length !== this.models.size
    const next = new Map()
    for (const id of clean) {
      const existing = this.models.get(id)
      if (!existing) changed = true
      next.set(id, existing ?? { reasoning: false, toolCall: false })
    }
    this.models = next
    this.modelId = clean[0]
    this.seen = true
    if (changed) this.capsLoaded = false
    return changed || !this.capsLoaded
  }

  async discover() {
    if (this._discovering) return this._discovering
    this._discovering = this._discoverImpl().finally(() => {
      this._discovering = null
    })
    return this._discovering
  }

  async _discoverImpl() {
    // Any OpenAI-compatible engine with a /v1/models list will do;
    // TensorFold answers owned_by on it and contextLength on /health.
    let list = null
    try {
      list = await fetchJson(`${this.base}/v1/models`, {
        timeoutMs: this.fetchTimeoutMs,
        headers: this._headers(),
      })
    } catch {
      return false
    }
    const entries = Array.isArray(list?.data) ? list.data : []
    const next = new Map()
    for (const item of entries) {
      const id = typeof item?.id === "string" ? item.id.trim() : ""
      if (!id) continue
      const caps = item?.capabilities
      const reasoning = !!(caps?.reasoning)
      const toolCall = caps?.tool_call !== undefined
        ? !!caps.tool_call
        : !!(caps?.tools)
      next.set(id, { reasoning, toolCall })
    }
    if (!next.size) {
      return false
    }
    this.models = next
    this.modelId = next.keys().next().value
    this.seen = true
    this.capsLoaded = true
    this.available = true
    try {
      const h = await fetchJson(`${this.base}/health`, {
        timeoutMs: this.fetchTimeoutMs,
        headers: this._headers(),
      })
      if (typeof h?.contextLength === "number" && h.contextLength > 0) {
        this.context = h.contextLength
      }
    } catch { /* context stays unknown; magpie uses its default */ }
    return true
  }

  async readHealth() {
    try {
      const r = await fetch(`${this.base}/health`, {
        signal: AbortSignal.timeout(this.fetchTimeoutMs),
        ...(this._headers() ? { headers: this._headers() } : {}),
      })
      if (r.ok) {
        let h = null
        try { h = await r.json() } catch { /* non-JSON /health (e.g. plain "ok") */ }
        if (h && typeof h === "object") {
          const waiting = h?.live?.waiting
          if (typeof waiting === "number" && Number.isFinite(waiting) && waiting >= 0) {
            this.waiting = Math.round(waiting)
          } else {
            this.waiting = null
          }
          const conns = h?.live?.connections
          if (typeof conns === "number" && Number.isFinite(conns) && conns >= 0) {
            this.running = Math.round(conns)
          }
          if (typeof h?.contextLength === "number" && h.contextLength > 0) {
            this.context = h.contextLength
          }
        } else {
          this.waiting = null
        }
        return true
      }
      // Some OpenAI-compatible servers (e.g. Ollama / custom proxies) do not
      // expose /health and return 404/405; verify reachability via /v1/models.
      if (r.status === 404 || r.status === 405) {
        this.waiting = null
        return await this.discover()
      }
    } catch { /* engine away */ }
    this.waiting = null
    this.running = null
    return false
  }
}

// ---- one monitor: the ws into sparkDash, the engines it names -----------

function startMonitor({
  dash,
  dashToken,
  provider,
  input,
  engines: pinned,
  defaultApiKey,
  isLoadEnabled,
  timings,
}) {
  const {
    pollMs,
    retryMs,
    maxRetryMs,
    fetchTimeoutMs,
    discoverWaitMs,
    heartbeatMs,
    staleWsMs,
    refreshMs,
  } = timings

  const dashParsed = dash ? parseDashInput(dash) : null
  const engines = new Map()      // base -> Engine
  const reportedModels = new Set()
  let lastReport = ""
  let lastReportAt = 0
  let ws = null
  let wsUp = false
  let wsOpenedAt = 0
  let lastSnapshotAt = 0
  let wsDownLogged = false
  let currentRetryMs = retryMs
  let wsTimer = null
  let polling = false
  let stopped = false
  let gotInitial = false
  let notifyReady = () => {}

  // Resolved on the first snapshot (or first poll when pinned-only), or after
  // discoverWaitMs so callers listing models never hang forever.
  const firstReady = new Promise((r) => { notifyReady = r })
  const markReady = () => {
    if (gotInitial) return
    gotInitial = true
    notifyReady()
  }
  const readyTimer = setTimeout(markReady, discoverWaitMs)
  readyTimer.unref?.()

  for (const item of pinned) {
    engines.set(
      item.base,
      new Engine(item.base, {
        pinned: true,
        apiKey: item.apiKey ?? defaultApiKey,
        fetchTimeoutMs,
      }),
    )
  }
  const fixed = pinned.length > 0

  const retract = (reason = "no source reachable; load reports retracted") => {
    if (reportedModels.size === 0 && lastReport === "") return
    const loads = {}
    for (const modelId of reportedModels) loads[modelId] = null
    try {
      input.magpie?.load?.(provider, loads)
      reportedModels.clear()
      lastReport = ""
      lastReportAt = 0
      log(reason)
    } catch (err) {
      log("load retract failed:", err?.message ?? err)
    }
  }

  const report = () => {
    if (!isLoadEnabled()) {
      retract("load reporting disabled; load reports retracted")
      return
    }
    const activeLoads = {}
    for (const e of engines.values()) {
      if (!e.seen || !e.available || typeof e.waiting !== "number") continue
      const load = e.waiting > 0 ? 100 : 0
      for (const modelId of e.modelIds()) {
        // Multiple engines serving the same model: free if at least one has an empty queue.
        activeLoads[modelId] = activeLoads[modelId] === undefined
          ? load
          : Math.min(activeLoads[modelId], load)
      }
    }
    const activeKeys = Object.keys(activeLoads).sort()
    if (activeKeys.length === 0) {
      retract()
      return
    }

    const payload = {}
    for (const k of activeKeys) payload[k] = activeLoads[k]
    // Retract any model whose engine went away while other models stayed up.
    for (const prev of reportedModels) {
      if (payload[prev] === undefined) payload[prev] = null
    }

    const canonicalActive = {}
    for (const k of activeKeys) canonicalActive[k] = activeLoads[k]
    const key = JSON.stringify(canonicalActive)
    const now = Date.now()
    const changed = key !== lastReport
    const stale = now - lastReportAt >= heartbeatMs
    if (!changed && !stale) return

    try {
      input.magpie?.load?.(provider, payload)
      lastReport = key
      lastReportAt = now
      reportedModels.clear()
      for (const k of activeKeys) reportedModels.add(k)
      if (changed) log("load report:", key)
    } catch (err) {
      log("load report failed:", err?.message ?? err)
    }
  }

  // Resolve the engine's reachable HTTP host from a sparkDash unit snapshot:
  // local units run on the sparkDash host itself; remote units expose lanIp.
  const unitEngineBase = (spark, port) => {
    const proto = dashParsed?.protocol ?? "http:"
    const rawHost = !spark?.isLocal && typeof spark?.lanIp === "string" && spark.lanIp.trim()
      ? spark.lanIp.trim()
      : dashParsed?.hostname
    const hostPort = formatHostPort(rawHost, port)
    return hostPort ? `${proto}//${hostPort}` : null
  }

  // sparkDash /ws: { type: "snapshot", sparks: [ ... ] }
  const readSnapshot = (data) => {
    if (data?.type !== "snapshot" || !Array.isArray(data.sparks)) return
    lastSnapshotAt = Date.now()

    // Aggregate per base URL first so a worker unit reporting available: false
    // on a shared port cannot clobber the head unit's available: true reading.
    const observed = new Map() // base -> { available, waiting, running, modelIds, context, unitId }
    for (const s of data.sparks) {
      if (!s?.online) continue
      const ports = new Set([...(s.llmPorts ?? []), ...(s.llmApiKeyPorts ?? [])])
      const metrics = Array.isArray(s.metrics?.llm) ? s.metrics.llm : []
      for (const port of ports) {
        const m = metrics.find((x) => x?.port === port)
        if (!m) continue
        const base = unitEngineBase(s, port)
        if (!base) continue
        const mIds = []
        if (typeof m.modelId === "string" && m.modelId.trim()) mIds.push(m.modelId.trim())
        if (Array.isArray(m.models)) {
          for (const id of m.models) {
            if (typeof id === "string" && id.trim() && !mIds.includes(id.trim())) {
              mIds.push(id.trim())
            }
          }
        }
        const waiting = typeof m.requestsWaiting === "number" && Number.isFinite(m.requestsWaiting)
          ? m.requestsWaiting
          : null
        const running = typeof m.requestsRunning === "number" && Number.isFinite(m.requestsRunning)
          ? m.requestsRunning
          : (typeof m.slotsActive === "number" && Number.isFinite(m.slotsActive) ? m.slotsActive : null)
        const context = typeof m.contextLength === "number" && m.contextLength > 0
          ? m.contextLength
          : null

        const prev = observed.get(base)
        if (!prev || (!prev.available && m.available)) {
          observed.set(base, {
            available: Boolean(m.available),
            waiting,
            running,
            modelIds: mIds,
            context,
            unitId: s.id,
          })
        } else if (prev.available && m.available) {
          // Both units claim available on the same base: keep conservative waiting
          if (waiting !== null && (prev.waiting === null || waiting > prev.waiting)) {
            prev.waiting = waiting
          }
          if (running !== null && (prev.running === null || running > prev.running)) {
            prev.running = running
          }
          for (const id of mIds) {
            if (!prev.modelIds.includes(id)) prev.modelIds.push(id)
          }
          if (context !== null && prev.context === null) prev.context = context
        }
      }
    }

    const discoverPromises = []
    for (const [base, info] of observed) {
      let e = engines.get(base)
      if (!e) {
        if (fixed) continue // engines pinned; ignore strays
        e = new Engine(base, { apiKey: defaultApiKey, fetchTimeoutMs })
        engines.set(base, e)
        log(`discovered engine ${base} (unit ${info.unitId})`)
      }
      e.wsManaged = true
      if (info.available) {
        e.available = true
        e.waiting = info.waiting
        e.running = info.running
        if (info.context !== null) e.context = info.context
        const prevModelId = e.modelId
        const needsDiscover = e.syncModelsFromSnapshot(info.modelIds)
        if (e.modelId && e.modelId !== prevModelId) {
          log(
            prevModelId
              ? `model switched on ${base}: ${prevModelId} -> ${e.modelId} (ctx ${e.context ?? "?"})`
              : `model ${e.modelId} on ${base} (ctx ${e.context ?? "?"})`,
          )
        }
        if (needsDiscover) {
          // Fetch /v1/models in the background to pick up reasoning / tool_call
          // capabilities (and model id if the first snapshot omitted it).
          discoverPromises.push(
            e.discover().then((ok) => {
              if (ok && !stopped) report()
            }).catch(() => {}),
          )
        }
      } else {
        e.available = false
        e.waiting = null
        e.running = null
      }
    }

    // Any previously WS-discovered engine absent from the snapshot (e.g. unit
    // went offline or port removed) must be marked unavailable.
    for (const [base, e] of engines) {
      if (observed.has(base)) continue
      if (!e.pinned || e.wsManaged) {
        e.available = false
        e.waiting = null
        e.running = null
      }
    }

    markReady()
    report()
    return discoverPromises
  }

  const wsUrl = () => {
    const base = `${dash.replace(/^http/i, "ws")}/ws`
    return dashToken ? `${base}?token=${encodeURIComponent(dashToken)}` : base
  }

  const scheduleReconnect = () => {
    if (stopped) return
    clearTimeout(wsTimer)
    const delay = currentRetryMs
    currentRetryMs = Math.min(currentRetryMs * 2, maxRetryMs)
    wsTimer = setTimeout(connect, delay)
    wsTimer.unref?.()
  }

  const connect = () => {
    if (stopped || !dash) return
    try {
      ws = new WebSocket(wsUrl())
    } catch {
      wsUp = false
      if (!wsDownLogged) {
        wsDownLogged = true
        log("sparkDash websocket down; polling engines directly")
      }
      scheduleReconnect()
      return
    }
    const socket = ws
    socket.onopen = () => {
      if (socket !== ws || stopped) return
      wsUp = true
      wsOpenedAt = Date.now()
      wsDownLogged = false
      currentRetryMs = retryMs
      log(`sparkDash websocket up: ${dash}/ws`)
    }
    socket.onmessage = (ev) => {
      if (socket !== ws || stopped) return
      try {
        readSnapshot(JSON.parse(typeof ev.data === "string" ? ev.data : String(ev.data)))
      } catch { /* partial or non-JSON frame */ }
    }
    socket.onclose = () => {
      if (socket !== ws) return
      wsUp = false
      if (stopped) return
      if (!wsDownLogged) {
        wsDownLogged = true
        log("sparkDash websocket down; polling engines directly")
      }
      scheduleReconnect()
    }
    socket.onerror = () => {
      try { socket.close() } catch { /* already */ }
    }
  }

  // Fallback & pinned-engine poll:
  // - Detects stale/half-open WS connections when snapshots stop arriving.
  // - Polls all engines when WS is down/absent, or pinned engines not managed by WS.
  const poll = async () => {
    if (stopped || polling) return
    polling = true
    try {
      const now = Date.now()
      if (wsUp && dash) {
        const refAt = lastSnapshotAt || wsOpenedAt
        if (refAt > 0 && now - refAt > staleWsMs) {
          log("sparkDash websocket stale; reconnecting and falling back to /health")
          wsUp = false
          wsDownLogged = true
          try { ws?.close() } catch { /* already */ }
        }
      }

      const targets = []
      for (const e of engines.values()) {
        if (!wsUp || (e.pinned && !e.wsManaged)) {
          targets.push(e)
        }
      }

      if (targets.length > 0) {
        await Promise.allSettled(
          targets.map(async (e) => {
            if (!e.seen || !e.capsLoaded) await e.discover()
            if (e.seen) {
              e.available = await e.readHealth()
            } else {
              e.available = false
              e.waiting = null
              e.running = null
            }
          }),
        )
      }

      if (!dash || fixed) markReady()
      report()
    } finally {
      polling = false
    }
  }

  // An engine may come back with another checkpoint: re-read its /v1/models
  const refresh = async () => {
    if (stopped) return
    const targets = [...engines.values()].filter((e) => e.available)
    await Promise.allSettled(targets.map((e) => e.discover()))
    if (!stopped) report()
  }

  if (dash) connect()
  // Immediately discover/poll when running without sparkDash or with pinned engines
  // so provider.models() doesn't wait for the first interval tick.
  if (!dash || fixed) void poll()

  const pollTimer = setInterval(() => { void poll() }, pollMs)
  const refreshTimer = setInterval(() => { void refresh() }, refreshMs)
  pollTimer.unref?.()
  refreshTimer.unref?.()

  if (dash) {
    log(`watching ${dash}/ws${fixed ? ` (${pinned.length} pinned engine${pinned.length > 1 ? "s" : ""})` : ""}`)
  } else {
    log(`polling ${pinned.length} pinned engine${pinned.length > 1 ? "s" : ""} directly`)
  }

  return {
    dash,
    engines,
    ready: () => firstReady,
    report,
    stop() {
      stopped = true
      clearTimeout(readyTimer)
      clearTimeout(wsTimer)
      clearInterval(pollTimer)
      clearInterval(refreshTimer)
      try { ws?.close() } catch { /* already */ }
      ws = null
      wsUp = false
      markReady()
      retract("monitor stopped; load reports retracted")
    },
  }
}

// ---- the plugin ---------------------------------------------------------

export const SparkdashPlugin = async (input, options) => {
  const opts = options ?? {}
  const PROVIDER = typeof opts.provider === "string" && opts.provider.trim()
    ? opts.provider.trim()
    : "sparkdash"

  const defaultApiKey = typeof opts.apiKey === "string" && opts.apiKey.trim()
    ? opts.apiKey.trim()
    : null
  const optsDashParsed = parseDashInput(opts.dash)
  const optsDashToken = (typeof opts.token === "string" && opts.token.trim()
    ? opts.token.trim()
    : null) ?? optsDashParsed?.token ?? null

  const timings = {
    pollMs: positiveMs(opts.pollMs, DEFAULT_POLL_MS),
    retryMs: positiveMs(opts.retryMs, DEFAULT_RETRY_MS),
    maxRetryMs: positiveMs(opts.maxRetryMs, DEFAULT_MAX_RETRY_MS),
    fetchTimeoutMs: positiveMs(opts.fetchTimeoutMs, DEFAULT_FETCH_TIMEOUT_MS),
    discoverWaitMs: positiveMs(opts.discoverWaitMs, DEFAULT_DISCOVER_WAIT_MS),
    heartbeatMs: positiveMs(opts.heartbeatMs, DEFAULT_HEARTBEAT_MS),
    staleWsMs: positiveMs(opts.staleWsMs, DEFAULT_STALE_WS_MS),
    refreshMs: positiveMs(opts.refreshMs, DEFAULT_REFRESH_MS),
  }

  // Engines pinned in options: {"engines": [{"url": ..., "apiKey": ...} | "http://..."]}
  const pinnedEngines = []
  const seenPinned = new Set()
  for (const e of Array.isArray(opts.engines) ? opts.engines : []) {
    const url = typeof e === "string" ? e : e?.url
    const base = normalizeEngineBase(url)
    if (!base || seenPinned.has(base)) continue
    seenPinned.add(base)
    const apiKey = typeof e === "object" && typeof e?.apiKey === "string" && e.apiKey.trim()
      ? e.apiKey.trim()
      : null
    pinnedEngines.push({ base, apiKey })
  }
  if (pinnedEngines.length) {
    log("engines pinned in options:", pinnedEngines.map((e) => e.base).join(", "))
  }

  // The GUI switch (auth.options): evaluated live so toggling it takes effect immediately.
  const isLoadEnabled = () => input.magpie?.options?.(PROVIDER)?.report_load !== false

  // One monitor per dash address (or "__pinned__" for pinned-only mode) so
  // multiple signed-in sparkDash accounts don't stop/recreate each other.
  const monitors = new Map()
  let rrCursor = 0

  const ensureMonitor = (auth) => {
    const authDashParsed = parseDashInput(auth?.metadata?.dash)
    const dash = optsDashParsed?.url ?? authDashParsed?.url ?? null
    const dashToken = optsDashToken ??
      (typeof auth?.metadata?.token === "string" && auth.metadata.token.trim()
        ? auth.metadata.token.trim()
        : null) ??
      authDashParsed?.token ??
      null

    if (!dash && pinnedEngines.length === 0) return null
    const key = dash ?? "__pinned__"
    const existing = monitors.get(key)
    if (existing) {
      existing.report()
      return existing
    }
    const monitor = startMonitor({
      dash,
      dashToken,
      provider: PROVIDER,
      input,
      engines: pinnedEngines,
      defaultApiKey,
      isLoadEnabled,
      timings,
    })
    monitors.set(key, monitor)
    return monitor
  }

  const enginesOf = (monitor) => {
    if (monitor) return [...monitor.engines.values()]
    const out = []
    for (const m of monitors.values()) out.push(...m.engines.values())
    return out
  }

  const modelEntry = (e, modelId) => {
    const meta = e.modelMeta(modelId)
    return {
      name: `${modelId} (local · sparkDash)`,
      limit: { context: e.context ?? 131_072, output: 32_000 },
      reasoning: meta.reasoning,
      tool_call: meta.toolCall,
      cost: { input: 0, output: 0, cache_read: 0 }, // own hardware
    }
  }

  return {
    auth: {
      provider: PROVIDER,
      ...(ICON ? { icon: ICON } : {}),
      // One request at a time per engine is the engine's own admission;
      // magpie's concurrency here only spaces agents' asks before that.
      maxConcurrency: 4,
      // magpie's own switches, as the provider editor's Plugin options
      // (OpenCode never reads them)
      options: [
        {
          key: "report_load",
          label: "Report queue depth as load",
          description: "When on, each engine's waiting-request count is reported to magpie as the model's load, so Busy models last sends requests elsewhere while the engine is queueing. Off: the plugin is a plain provider and magpie always routes to it as listed.",
          labels: {
            zh: "将队列深度上报为负载",
            "zh-TW": "回報佇列深度為負載",
            ja: "キューの深さを負荷として報告",
            de: "Warteschlange als Last melden",
          },
          descriptions: {
            zh: "开启后，每台引擎的等待请求数会作为模型负载上报给 magpie，引擎排队时「忙碌模型靠后」会把请求发往别处。关闭后本插件只是普通供应商，magpie 始终按列表路由。",
            "zh-TW": "開啟後，每台引擎的等待請求數會作為模型負載回報給 magpie，引擎排隊時「忙碌模型靠後」會把請求發往別處。關閉後本外掛只是普通供應商，magpie 始終按列表路由。",
            ja: "オンにすると、各エンジンの待ちリクエスト数がモデルの負荷として magpie に報告され、エンジンがキューイングしている間「Busy models last」が他の候補へ振り分けます。オフでは普通のプロバイダーとして動作します。",
            de: "Ist dies an, wird die Zahl wartender Anfragen jeder Engine als Last des Modells an magpie gemeldet, sodass „Busy models last“ Anfragen bei Warteschlangen umleitet. Aus: das Plugin ist ein gewöhnlicher Anbieter.",
          },
          default: true,
        },
      ],
      methods: [
        {
          type: "api",
          keyless: true, // no key asked: the prompts carry the address
          label: "sparkDash dashboard",
          prompts: [
            {
              type: "text",
              key: "dash",
              message: "Where is your sparkDash?",
              placeholder: "http://your-sparkdash:5555",
              validate: (v) => {
                if (!parseDashInput(v)) return "That is not an http(s) address"
                return undefined
              },
            },
          ],
          async authorize(inputs) {
            const parsed = parseDashInput(inputs?.dash)
            if (!parsed) return { type: "failed", error: "That is not an http(s) address" }
            const token = parsed.token ?? optsDashToken
            let health = null
            try {
              health = await fetchJson(`${parsed.url}/api/health`, {
                timeoutMs: timings.fetchTimeoutMs,
                headers: token ? { authorization: `Bearer ${token}` } : undefined,
              })
            } catch (e) {
              return {
                type: "failed",
                error: `sparkDash did not answer at ${parsed.url}: ${e?.message ?? e}`,
              }
            }
            if (!health?.ok) {
              return { type: "failed", error: `${parsed.url} answered, but not like sparkDash` }
            }
            if (health.authMode === "bearer" && !token) {
              return {
                type: "failed",
                error: `sparkDash at ${parsed.url} requires a token (SPARKDASH_TOKEN); append ?token=... to the address or set "token" in plugin options`,
              }
            }
            if (health.authMode === "required-missing") {
              return {
                type: "failed",
                error:
                  `sparkDash at ${parsed.url} is bound to a non-loopback address with no SPARKDASH_TOKEN set and refuses every request. ` +
                  `Set SPARKDASH_TOKEN on the dash, or bind it to 127.0.0.1, then sign in again`,
              }
            }
            log(`sign-in checked: ${parsed.url} (sparkDash v${health.version ?? "?"})`)
            return {
              type: "success",
              key: "sparkdash-local",
              accountId: parsed.host,
              metadata: {
                dash: parsed.url,
                email: parsed.host,
                ...(token ? { token } : {}),
              },
            }
          },
        },
      ],
      async loader(getAuth) {
        const auth = await getAuth().catch(() => null)
        const m = ensureMonitor(auth)
        if (!m) return {}
        return {
          baseURL: enginesBase(m),
          apiKey: defaultApiKey ?? PLACEHOLDER_API_KEY,
          async fetch(req, init) {
            // Route to the least busy available engine serving the requested model.
            const requestedModel = await extractRequestedModel(req, init)
            const target = pickEngine(m, requestedModel)
            if (target) {
              const rawUrl = req instanceof Request ? req.url : String(req)
              const url = new URL(rawUrl)
              const targetUrl = `${target.base}${url.pathname}${url.search}`
              const headers = mergeHeaders(req, init, target.apiKey ?? defaultApiKey)
              if (req instanceof Request) {
                const forwarded = new Request(targetUrl, req)
                return fetch(forwarded, { ...init, headers })
              }
              return fetch(targetUrl, { ...init, headers })
            }
            // No engine serves this (or none is known): answer here rather than
            // send the prompt to the configured base — localhost:8888 is other
            // services' port too (Jupyter's, among others).
            const message = requestedModel
              ? `no sparkDash engine serving ${requestedModel} is reachable; sign in to a dash that reports one, or pin the engine in the plugin options`
              : `no sparkDash engine is reachable; sign in to a dash that reports one, or pin the engines in the plugin options`
            log("no engine for the request; answering 503 instead of sending it anywhere")
            return new Response(
              JSON.stringify({
                error: { message, type: "service_unavailable", code: "sparkdash_no_engine" },
              }),
              { status: 503, headers: { "content-type": "application/json" } },
            )
          },
        }
      },
    },

    config: async (cfg) => {
      if (optsDashParsed || pinnedEngines.length > 0) {
        ensureMonitor(null)
      }
      cfg.provider ??= {}
      cfg.provider[PROVIDER] ??= {}
      const p = cfg.provider[PROVIDER]
      p.name ??= "sparkDash"
      p.npm ??= "@ai-sdk/openai-compatible"
      p.api ??= enginesBase(null)
      p.models ??= {}
      for (const e of enginesOf(null)) {
        if (!e.seen) continue
        for (const id of e.modelIds()) {
          p.models[id] ??= modelEntry(e, id)
        }
      }
    },

    // Per-account model list; also where a restarted engine's new model shows up.
    provider: {
      id: PROVIDER,
      async models(provider, { auth } = {}) {
        const m = ensureMonitor(auth)
        if (m) {
          // Wait briefly for the first snapshot / initial pinned poll.
          await m.ready()
        }
        const out = {}
        for (const e of m ? m.engines.values() : []) {
          if (!e.seen || !e.available) continue
          for (const id of e.modelIds()) {
            out[id] = { ...modelEntry(e, id), id }
          }
        }
        return Object.keys(out).length ? out : provider.models
      },
    },

    dispose() {
      for (const m of monitors.values()) m.stop()
      monitors.clear()
    },
  }

  // ---- helpers used by the hooks above ----------------------------------

  function mergeHeaders(req, init, apiKey) {
    const h = new Headers(req instanceof Request ? req.headers : undefined)
    if (init?.headers) {
      const overrides = new Headers(init.headers)
      for (const [k, v] of overrides.entries()) h.set(k, v)
    }
    if (apiKey) {
      const existing = h.get("authorization")
      if (!existing || existing === `Bearer ${PLACEHOLDER_API_KEY}`) {
        h.set("authorization", `Bearer ${apiKey}`)
      }
    }
    return h
  }

  function enginesBase(monitor) {
    const list = enginesOf(monitor)
    for (const e of list) {
      if (e.available && e.seen) return `${e.base}/v1`
    }
    for (const e of list) return `${e.base}/v1`
    return "http://localhost:8888/v1"
  }

  function pickEngine(monitor, requestedModel) {
    const candidates = []
    for (const e of enginesOf(monitor)) {
      if (!e.available || !e.seen) continue
      if (requestedModel && !e.hasModel(requestedModel)) continue
      candidates.push(e)
    }
    if (candidates.length === 0) return null

    // Primary sort: fewest waiting requests; secondary: fewest running requests.
    let bestWaiting = Infinity
    let bestRunning = Infinity
    let tied = []
    for (const e of candidates) {
      const w = e.waiting ?? 0
      const r = e.running ?? 0
      if (w < bestWaiting || (w === bestWaiting && r < bestRunning)) {
        bestWaiting = w
        bestRunning = r
        tied = [e]
      } else if (w === bestWaiting && r === bestRunning) {
        tied.push(e)
      }
    }
    if (tied.length === 1) return tied[0]
    const chosen = tied[rrCursor % tied.length]
    rrCursor = (rrCursor + 1) % 1_000_000
    return chosen
  }
}

export default { id: "magpie-sparkdash", server: SparkdashPlugin }
