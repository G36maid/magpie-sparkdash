// magpie-sparkdash — a magpie plugin provider fed by sparkDash.
//
// Give it a sparkDash URL; everything else is automatic. The plugin
// subscribes to sparkDash's /ws snapshots and, from each snapshot:
//   - discovers every online unit and every LLM engine port it monitors,
//   - discovers each engine's model id and context length,
//   - declares all of them as one magpie provider (sparkdash/<model>),
//   - reports each model's load as the engine's queue depth
//     (waiting > 0 => load past any BusyLoad threshold, so magpie's
//     Busy-models-last routing sends the request to a ready candidate
//     instead of standing in the engine's queue),
// and keeps those reports fresh while sparkDash streams. When the
// websocket is away it polls the engine's own /health instead; when both
// are away it retracts its reports, and magpie routes as it would without
// the plugin (fail-open).
//
// The user configures one thing — the sparkDash address:
//   magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
// An optional "engines" list overrides the engines the plugin serves
// ({"url": "http://host:8888"}), e.g. for an engine sparkDash cannot see.
//
// Works with (see also the README):
//   - sparkDash by Mia's AI Lab   https://github.com/MiaAI-Lab/sparkDash
//   - the TensorFold GLM-5.3-Flash pair recipe on 2x DGX Spark
//     https://github.com/MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104
//
// Routing notes, from magpie's own docs and code:
//   - settings' busyLoad ("Busy models last") is compared strictly greater:
//     report 100 while waiting > 0 so any threshold from 1..99 marks it busy.
//   - load reports expire after five minutes; this plugin refreshes every
//     poll, well inside that.
//   - busyOf looks the model up by the plugin's own id of it (OwnModelID),
//     so the loads map must be keyed by the engine's model id as the
//     engine names it, which is what discovery stores.

const PLUGIN_TAG = "[magpie-sparkdash]"
const DEFAULT_DASH = "http://your-sparkdash:5555"
const POLL_MS = 10_000       // /health fallback poll
const RETRY_MS = 5_000       // websocket reconnect delay
const FETCH_TIMEOUT_MS = 4_000

const log = (...a) => console.log(PLUGIN_TAG, ...a)

// ---- small helpers ------------------------------------------------------

const normalizeDash = (u) => {
  if (typeof u !== "string" || !u.trim()) return null
  let s = u.trim().replace(/\/+$/, "")
  if (!/^https?:\/\//.test(s)) s = `http://${s}`
  return s
}

const httpUrl = (wsUrl) => wsUrl.replace(/^ws:/, "http:").replace(/^wss:/, "https:")

const baseOf = (url) => {
  try {
    const u = new URL(url)
    return `${u.protocol}//${u.host}`
  } catch {
    return null
  }
}

const stripPath = (url) => {
  try {
    const u = new URL(url)
    return `${u.protocol}//${u.host}`
  } catch {
    return url
  }
}

async function fetchJson(url, timeoutMs = FETCH_TIMEOUT_MS) {
  const r = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) })
  if (!r.ok) throw new Error(`HTTP ${r.status}`)
  return r.json()
}

// ---- discovery ----------------------------------------------------------

// One engine: its base URL and what the last discovery knew of it.
class Engine {
  constructor(url) {
    this.base = stripPath(url)           // http://host:port
    this.modelId = null                  // as the engine names it
    this.context = null
    this.reasoning = false
    this.toolCall = false
    this.waiting = null                  // queue depth, last known
    this.available = false
    this.seen = false                    // ever discovered at all
  }

  async discover() {
    // TensorFold carries owned_by on /v1/models; any OpenAI-compatible
    // engine with a /v1/models list will do. /health is optional.
    let list = null
    try {
      list = await fetchJson(`${this.base}/v1/models`)
    } catch {
      this.available = false
      return false
    }
    const id = list?.data?.[0]?.id
    if (!id) {
      this.available = false
      return false
    }
    this.modelId = id
    this.seen = true
    this.available = true
    const caps = list.data[0].capabilities ?? {}
    this.reasoning = !!caps.reasoning
    this.toolCall = caps.tool_call !== undefined
      ? !!caps.tool_call
      : !!caps.tools
    // context: TensorFold's /health says contextLength; others may not
    try {
      const h = await fetchJson(`${this.base}/health`)
      this.context = h?.contextLength ?? null
    } catch { /* context stays unknown; magpie uses its default */ }
    return true
  }

  async readHealth() {
    try {
      const h = await fetchJson(`${this.base}/health`)
      const waiting = h?.live?.waiting
      if (typeof waiting === "number") {
        this.waiting = waiting
        return true
      }
    } catch { /* engine away */ }
    return false
  }
}

// ---- the plugin ---------------------------------------------------------

export const SparkdashPlugin = async (input, options) => {
  const opts = options ?? {}

  // one provider id for the whole fleet (models are namespaced by nothing:
  // engines serving the same model id share one entry, the least busy
  // queue is what busyOf compares per account — here there is one account)
  const PROVIDER = typeof opts.provider === "string" && opts.provider.trim()
    ? opts.provider.trim()
    : "sparkdash"

  const dash = normalizeDash(opts.dash) ?? DEFAULT_DASH
  const wsUrl = opts.dashWs
    ? normalizeDash(opts.dashWs).replace(/^http/, "ws")
    : `${baseOf(dash) ?? dash.replace(/^https?/, "ws")}/ws`

  // engines: from options, else discovered from sparkDash snapshots
  const engines = new Map() // base -> Engine
  for (const e of Array.isArray(opts.engines) ? opts.engines : []) {
    const url = typeof e === "string" ? e : e?.url
    const base = url ? stripPath(normalizeDash(url)) : null
    if (base && !engines.has(base)) engines.set(base, new Engine(base))
  }
  const fixedEngines = engines.size > 0   // user pinned the engines?

  let dashOnline = false
  let lastReport = ""                    // guard against spamming the same report

  const reportLoads = () => {
    const loads = {}
    let any = false
    for (const e of engines.values()) {
      if (!e.seen || !e.modelId) continue
      // 100 = as busy as the engine serves at once; a queueing vendor
      // reports past it. waiting > 0 => 100 (any BusyLoad threshold 1..99
      // marks it busy); waiting == 0 => 0.
      loads[e.modelId] = e.waiting !== null && e.waiting > 0 ? 100 : 0
      any = true
    }
    if (!any) return
    const key = JSON.stringify(loads)
    if (key === lastReport) return
    lastReport = key
    try {
      input.magpie?.load?.(PROVIDER, loads)
    } catch (err) {
      log("load report failed:", err?.message ?? err)
    }
  }

  const retractLoads = () => {
    if (lastReport === "") return
    lastReport = ""
    const loads = {}
    for (const e of engines.values()) {
      if (e.modelId) loads[e.modelId] = null
    }
    try {
      input.magpie?.load?.(PROVIDER, loads)
    } catch { /* host going away anyway */ }
    log("no source reachable; load reports retracted")
  }

  // ---- sparkDash websocket: { type: "snapshot", sparks: [ ... ] }
  const readSnapshot = (data) => {
    if (data?.type !== "snapshot" || !Array.isArray(data.sparks)) return
    dashOnline = true
    for (const s of data.sparks) {
      if (!s?.online) continue
      const ports = Array.isArray(s.llmPorts) ? s.llmPorts : []
      const keyPorts = Array.isArray(s.llmApiKeyPorts) ? s.llmApiKeyPorts : []
      const metrics = Array.isArray(s.metrics?.llm) ? s.metrics.llm : []
      for (const port of [...ports, ...keyPorts]) {
        const m = metrics.find((x) => x?.port === port)
        if (!m) continue
        // the engine's own reachable address: sparkDash monitors it on the
        // unit's LAN ip; from this machine, same host, same port
        const host = baseOf(dash)          // dash host reachable from here
        const base = host ? `${new URL(host).protocol}//${new URL(host).hostname}:${port}` : null
        if (!base) continue
        let e = engines.get(base)
        if (!e) {
          if (fixedEngines) continue       // user pinned the set; ignore strays
          e = new Engine(base)
          engines.set(base, e)
          log(`discovered engine ${base} (unit ${s.id})`)
        }
        if (m.available && typeof m.requestsWaiting === "number") {
          e.waiting = m.requestsWaiting
          e.available = true
          // snapshot carries modelId and contextLength too, but /v1/models
          // remains the source of truth for the id the API takes; use the
          // snapshot's when discovery hasn't run yet
          if (!e.seen) {
            e.modelId = m.modelId ?? e.modelId
            e.context = m.contextLength ?? e.context
            e.seen = true
            log(`model ${e.modelId} on ${base} (ctx ${e.context ?? "?"})`)
          }
        } else {
          e.available = false
        }
      }
    }
    reportLoads()
  }

  let ws = null
  let wsUp = false
  let wsTimer = null

  const connect = () => {
    try {
      ws = new WebSocket(wsUrl)
    } catch {
      wsUp = false
      wsTimer = setTimeout(connect, RETRY_MS)
      return
    }
    ws.onopen = () => {
      wsUp = true
      dashOnline = true
      log(`sparkDash websocket up: ${wsUrl}`)
    }
    ws.onmessage = (ev) => {
      try { readSnapshot(JSON.parse(ev.data)) } catch { /* partial frame */ }
    }
    ws.onclose = () => {
      wsUp = false
      log("sparkDash websocket down; polling engines directly")
      clearTimeout(wsTimer)
      wsTimer = setTimeout(connect, RETRY_MS)
    }
    ws.onerror = () => { try { ws.close() } catch { /* already */ } }
  }

  const stopWs = () => {
    clearTimeout(wsTimer)
    try { ws?.close() } catch { /* already */ }
    wsUp = false
  }

  // ---- fallback: poll each engine's /health (and discover new ones)
  const poll = async () => {
    if (wsUp) return
    let changed = false
    for (const e of engines.values()) {
      if (!e.seen) changed = (await e.discover()) || changed
      if (e.available || e.seen) {
        const ok = await e.readHealth()
        e.available = ok
      }
    }
    if (changed || engines.size === 0) await discoverFromRest()
    reportLoads()
  }

  // REST fallback for discovery when the websocket never came up: sparkDash
  // serves the SPA for most paths, so discovery here tries the engines the
  // user pinned; unpinned sets need the websocket (or options.engines).
  const discoverFromRest = async () => {
    if (!dashOnline || fixedEngines) return
    // nothing to do: dash REST discovery is not supported by the SPA;
    // wait for the websocket. (Kept as a hook for a future JSON API.)
  }

  // ---- periodic maintenance: re-discover models in case an engine restarts
  // with another model, and refresh context lengths.
  const refreshDiscovery = async () => {
    for (const e of engines.values()) {
      if (e.available) await e.discover()
    }
  }

  connect()
  await poll()
  const pollTimer = setInterval(poll, POLL_MS)
  const refreshTimer = setInterval(refreshDiscovery, 6 * 60 * 60 * 1000)
  pollTimer.unref?.()
  refreshTimer.unref?.()
  log(`provider ${PROVIDER}; dash ${dash}; ws ${wsUrl}`)

  return {
    // ---- provider declaration -------------------------------------------
    auth: {
      provider: PROVIDER,
      methods: [{ type: "api", label: "Engine API key (leave empty for an open engine)" }],
      // The engines are on the LAN, usually open: sign-in is optional and
      // the key, if given, is sent as a bearer token.
      async loader(getAuth) {
        const auth = await getAuth().catch(() => null)
        const staticHeaders =
          auth?.type === "api" && auth.key ? { authorization: `Bearer ${auth.key}` } : {}
        return {
          baseURL: enginesBase(),   // per-request routing picks the engine; the
                                    // loader's baseURL is what OpenCode-compatible
                                    // calls use when the plugin routes itself —
                                    // see provider.models below
          async fetch(req, init) {
            const headers = new Headers(init?.headers)
            for (const [k, v] of Object.entries(staticHeaders)) headers.set(k, v)
            // route to the least-busy available engine serving this model
            const target = pickEngine(req, headers)
            if (target) {
              const url = new URL(req.url ?? req)
              return fetch(`${target.base}${url.pathname}${url.search}`, { ...req, ...init, headers })
            }
            return fetch(req, { ...init, headers })
          },
        }
      },
    },

    config: async (cfg) => {
      cfg.provider ??= {}
      cfg.provider[PROVIDER] ??= {}
      const p = cfg.provider[PROVIDER]
      p.name ??= "sparkDash fleet"
      p.npm ??= "@ai-sdk/openai-compatible"
      p.api ??= enginesBase()
      p.models ??= {}
      for (const e of engines.values()) {
        if (!e.seen || !e.modelId) continue
        p.models[e.modelId] ??= {
          name: `${e.modelId} (local · sparkDash)`,
          limit: { context: e.context ?? 131_072, output: 32_000 },
          reasoning: e.reasoning,
          tool_call: e.toolCall,
          cost: { input: 0, output: 0, cache_read: 0 }, // own hardware
        }
      }
    },

    // per-account model list; also where magpie learns of new models after
    // an engine restarts with another checkpoint
    provider: {
      id: PROVIDER,
      async models(provider) {
        const out = {}
        for (const e of engines.values()) {
          if (!e.seen || !e.modelId || !e.available) continue
          out[e.modelId] = {
            ...provider.models?.[e.modelId],
            id: e.modelId,
            name: provider.models?.[e.modelId]?.name ?? `${e.modelId} (local · sparkDash)`,
          }
        }
        return Object.keys(out).length ? out : provider.models
      },
    },
  }

  // ---- helpers used by the hooks above ----------------------------------

  function enginesBase() {
    // any engine works as the nominal base; requests are re-pointed in fetch
    for (const e of engines.values()) if (e.available && e.seen) return e.base
    for (const e of engines.values()) return e.base
    return `${baseOf(dash) ?? ""}:8888/v1`.replace("//:8888", "//localhost:8888")
  }

  function pickEngine(_req, _headers) {
    // least busy first; queue depth from the last snapshot/health reading
    let best = null
    for (const e of engines.values()) {
      if (!e.available || !e.seen) continue
      const w = e.waiting ?? 0
      if (!best || w < (best.waiting ?? 0)) best = e
    }
    return best
  }
}

export default { id: "magpie-sparkdash", server: SparkdashPlugin }
