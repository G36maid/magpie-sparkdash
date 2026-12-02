// magpie-sparkdash — a magpie plugin provider fed by sparkDash.
//
// Sign in once, giving your sparkDash address; everything else is
// automatic. The plugin subscribes to sparkDash's /ws snapshots and, from
// each snapshot:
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
// The sign-in asks one question — where sparkDash is. No key: the method
// is keyless, its prompts carry the address, and its authorize checks
// sparkDash answers before saving it. An "engines" option still exists to
// pin the engines, for a dash whose engines are reachable under other
// names than the dash host's.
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
//     so the loads map is keyed by the engine's model id as the engine
//     names it, which is what discovery stores.

const PLUGIN_TAG = "[magpie-sparkdash]"
const POLL_MS = 10_000       // /health fallback poll
const RETRY_MS = 5_000       // websocket reconnect delay
const FETCH_TIMEOUT_MS = 4_000
const DISCOVER_WAIT_MS = 5_000  // a listing waits this long for the first snapshot

const ICON = "icon.png"   // sparkDash's own lightning mark, same as the package's

const log = (...a) => console.log(PLUGIN_TAG, ...a)

// ---- small helpers ------------------------------------------------------

const normalizeUrl = (u) => {
  if (typeof u !== "string" || !u.trim()) return null
  let s = u.trim().replace(/\/+$/, "")
  if (!/^https?:\/\//.test(s)) s = `http://${s}`
  try {
    const parsed = new URL(s)
    if (!/^https?:$/.test(parsed.protocol) || !parsed.hostname) return null
    return parsed.origin
  } catch {
    return null
  }
}

async function fetchJson(url, timeoutMs = FETCH_TIMEOUT_MS) {
  const r = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) })
  if (!r.ok) throw new Error(`HTTP ${r.status}`)
  return r.json()
}

// ---- one engine ---------------------------------------------------------

class Engine {
  constructor(base) {
    this.base = base               // http://host:port
    this.modelId = null            // as the engine names it
    this.context = null
    this.reasoning = false
    this.toolCall = false
    this.waiting = null            // queue depth, last known
    this.available = false
    this.seen = false              // discovered at all
  }

  async discover() {
    // Any OpenAI-compatible engine with a /v1/models list will do;
    // TensorFold answers owned_by on it and contextLength on /health.
    let list = null
    try {
      list = await fetchJson(`${this.base}/v1/models`)
    } catch {
      this.available = false
      return false
    }
    const first = list?.data?.[0]
    if (!first?.id) {
      this.available = false
      return false
    }
    this.modelId = first.id
    this.reasoning = !!(first.capabilities?.reasoning)
    this.toolCall = first.capabilities?.tool_call !== undefined
      ? !!first.capabilities.tool_call
      : !!first.capabilities.tools
    this.seen = true
    this.available = true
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

// ---- one monitor: the ws into sparkDash, the engines it names -----------

function startMonitor({ dash, provider, input, engines: pinned, reportLoad }) {
  const engines = new Map()      // base -> Engine
  let lastReport = ""
  let ws = null
  let wsUp = false
  let wsTimer = null
  let stopped = false
  let gotSnapshot = false
  let notifySnapshot = () => {}
  // resolved on the first snapshot, or after DISCOVER_WAIT_MS: a listing
  // that asks before sparkDash has spoken waits for it, not for ever
  const firstSnapshot = new Promise((r) => { notifySnapshot = r })
  setTimeout(notifySnapshot, DISCOVER_WAIT_MS).unref?.()

  for (const base of pinned) engines.set(base, new Engine(base))
  const fixed = pinned.length > 0

  const report = () => {
    if (!reportLoad) return
    const loads = {}
    let any = false
    for (const e of engines.values()) {
      if (!e.seen || !e.modelId) continue
      loads[e.modelId] = e.waiting !== null && e.waiting > 0 ? 100 : 0
      any = true
    }
    if (!any) return
    const key = JSON.stringify(loads)
    if (key === lastReport) return
    lastReport = key
    log("load report:", key)
    try {
      input.magpie?.load?.(provider, loads)
    } catch (err) {
      log("load report failed:", err?.message ?? err)
    }
  }

  const retract = () => {
    if (lastReport === "") return
    lastReport = ""
    const loads = {}
    for (const e of engines.values()) {
      if (e.modelId) loads[e.modelId] = null
    }
    try { input.magpie?.load?.(provider, loads) } catch { /* host leaving */ }
    log("no source reachable; load reports retracted")
  }

  // sparkDash /ws: { type: "snapshot", sparks: [ ... ] }
  const readSnapshot = (data) => {
    if (data?.type !== "snapshot" || !Array.isArray(data.sparks)) return
    if (!gotSnapshot) {
      gotSnapshot = true
      notifySnapshot()
    }
    let dashHost = null
    let dashProto = "http:"
    try { dashHost = new URL(dash).hostname; dashProto = new URL(dash).protocol } catch { /* keep defaults */ }
    for (const s of data.sparks) {
      if (!s?.online) continue
      const ports = [...(s.llmPorts ?? []), ...(s.llmApiKeyPorts ?? [])]
      const metrics = Array.isArray(s.metrics?.llm) ? s.metrics.llm : []
      for (const port of ports) {
        const m = metrics.find((x) => x?.port === port)
        if (!m) continue
        // the engine lives on the dash host's name, on the monitored port
        const base = dashHost ? `${dashProto}//${dashHost}:${port}` : null
        if (!base) continue
        let e = engines.get(base)
        if (!e) {
          if (fixed) continue           // engines pinned; ignore strays
          e = new Engine(base)
          engines.set(base, e)
          log(`discovered engine ${base} (unit ${s.id})`)
        }
        if (m.available && typeof m.requestsWaiting === "number") {
          e.waiting = m.requestsWaiting
          e.available = true
          if (!e.seen) {                // first sight: take what the snapshot says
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
    report()
  }

  const connect = () => {
    if (stopped) return
    try {
      ws = new WebSocket(`${dash.replace(/^http/, "ws")}/ws`)
    } catch {
      wsUp = false
      wsTimer = setTimeout(connect, RETRY_MS)
      wsTimer.unref?.()
      return
    }
    ws.onopen = () => {
      wsUp = true
      log(`sparkDash websocket up: ${dash}/ws`)
    }
    ws.onmessage = (ev) => {
      try { readSnapshot(JSON.parse(ev.data)) } catch { /* partial frame */ }
    }
    ws.onclose = () => {
      wsUp = false
      if (stopped) return
      log("sparkDash websocket down; polling engines directly")
      clearTimeout(wsTimer)
      wsTimer = setTimeout(connect, RETRY_MS)
      wsTimer.unref?.()
    }
    ws.onerror = () => { try { ws.close() } catch { /* already */ } }
  }

  // fallback: poll each engine's /health; discover pinned ones at first
  const poll = async () => {
    if (wsUp || stopped) return
    for (const e of engines.values()) {
      if (!e.seen) await e.discover()
      if (e.seen) e.available = await e.readHealth()
    }
    report()
  }

  // an engine may come back with another checkpoint: re-read its list
  const refresh = async () => {
    if (stopped) return
    for (const e of engines.values()) {
      if (e.available) await e.discover()
    }
  }

  connect()
  const pollTimer = setInterval(poll, POLL_MS)
  const refreshTimer = setInterval(refresh, 6 * 60 * 60 * 1000)
  pollTimer.unref?.()
  refreshTimer.unref?.()
  log(`watching ${dash}/ws${fixed ? ` (${pinned.length} pinned engine${pinned.length > 1 ? "s" : ""})` : ""}`)

  return {
    dash,
    engines,
    // resolves once the first snapshot is in (or shortly after, so a
    // caller listing models without a reachable dash still gets an answer)
    ready: () => firstSnapshot,
    stop() {
      stopped = true
      clearTimeout(wsTimer)
      clearInterval(pollTimer)
      clearInterval(refreshTimer)
      try { ws?.close() } catch { /* already */ }
      wsUp = false
      retract()
    },
  }
}

// ---- the plugin ---------------------------------------------------------

export const SparkdashPlugin = async (input, options) => {
  const opts = options ?? {}
  const PROVIDER = typeof opts.provider === "string" && opts.provider.trim()
    ? opts.provider.trim()
    : "sparkdash"

  // engines pinned in options: {"engines": [{"url": ...} | "http://..."]}
  const pinnedEngines = []
  for (const e of Array.isArray(opts.engines) ? opts.engines : []) {
    const url = typeof e === "string" ? e : e?.url
    const base = normalizeUrl(url)
    if (base && !pinnedEngines.includes(base)) pinnedEngines.push(base)
  }
  if (pinnedEngines.length) {
    log("engines pinned in options:", pinnedEngines.join(", "))
  }


  // the GUI switch (auth.options): turn the load reporting off to use the
  // plugin as a plain provider
  const loadOn = () => input.magpie?.options?.(PROVIDER)?.report_load !== false

  // the monitor starts at the first sign-in read, and restarts if the
  // signed-in address changes
  let monitor = null
  const ensureMonitor = (auth) => {
    const dash = normalizeUrl(opts.dash) ?? normalizeUrl(auth?.metadata?.dash)
    if (!dash) return null
    if (monitor && monitor.dash === dash) return monitor
    if (monitor) monitor.stop()
    monitor = startMonitor({
      dash,
      provider: PROVIDER,
      input,
      engines: pinnedEngines,
      reportLoad: loadOn(),
    })
    return monitor
  }

  const enginesNow = () => (monitor ? [...monitor.engines.values()] : [])

  const modelEntry = (e) => ({
    name: `${e.modelId} (local · sparkDash)`,
    limit: { context: e.context ?? 131_072, output: 32_000 },
    reasoning: e.reasoning,
    tool_call: e.toolCall,
    cost: { input: 0, output: 0, cache_read: 0 },   // own hardware
  })

  return {
    auth: {
      provider: PROVIDER,
      icon: ICON,
      // one request at a time per engine is the engine's own admission;
      // magpie's concurrency here only spaces agents' asks before that
      maxConcurrency: 4,
      // magpie's own switches, as the provider editor's Plugin options
      // (OpenCode never reads them)
      options: [
        {
          key: "report_load",
          label: "Report queue depth as load",
          description: "When on, each engine's waiting-request count is reported to magpie as the model's load, so Busy models last sends requests elsewhere while the engine is queueing. Off: the plugin is a plain provider and magpie always routes to it as listed.",
          labels: { zh: "回报队列深度为负载", "zh-TW": "回報佇列深度為負載", ja: "キューの深さを負荷として報告", de: "Warteschlange als Last melden" },
          descriptions: {
            zh: "开启后，每台引擎的等待请求数会作为模型负载回报给 magpie，引擎排队时「忙碌模型靠后」会把请求发往别处。关闭后本插件只是普通供应商，magpie 始终按列表路由。",
            "zh-TW": "開啟後，每台引擎的等待請求數會作為模型負載回報給 magpie，引擎排隊時「忙碌模型靠後」會把請求發往別處。關閉後本外掛只是普通供應商，magpie 始終按列表路由。",
            ja: "オンにすると、各エンジンの待ちリクエスト数がモデルの負荷として magpie に報告され、エンジンがキューイングしている間「Busy models last」が他处へ振り分けます。オフでは普通のプロバイダーとして動作します。",
            de: "Ist dies an, wird die Zahl wartender Anfragen jedes Engines als Last des Modells an magpie gemeldet, sodass „Busy models last“ Anfragen beim Warteschlangen umleitet. Aus: das Plugin ist ein gewöhnlicher Anbieter.",
          },
          default: true,
        },
      ],
      methods: [
        {
          type: "api",
          keyless: true,          // no key asked: the prompts carry the address
          label: "sparkDash dashboard",
          prompts: [
            {
              type: "text",
              key: "dash",
              message: "Where is your sparkDash?",
              placeholder: "http://your-sparkdash:5555",
              validate: (v) => {
                const u = normalizeUrl(v)
                if (!u) return "That is not an http(s) address"
                return undefined
              },
            },
          ],
          async authorize(inputs) {
            const dash = normalizeUrl(inputs?.dash)
            if (!dash) return { type: "failed", error: "That is not an http(s) address" }
            let health = null
            try {
              health = await fetchJson(`${dash}/api/health`)
            } catch (e) {
              return { type: "failed", error: `sparkDash did not answer at ${dash}: ${e?.message ?? e}` }
            }
            if (!health?.ok) {
              return { type: "failed", error: `${dash} answered, but not like sparkDash` }
            }
            log(`sign-in checked: ${dash} (sparkDash v${health.version ?? "?"})`)
            return {
              type: "success",
              key: "sparkdash-local",
              accountId: new URL(dash).host,
              metadata: { dash },
            }
          },
        },
      ],
      async loader(getAuth) {
        const auth = await getAuth().catch(() => null)
        const m = ensureMonitor(auth)
        if (!m) return {}
        return {
          baseURL: enginesBase(),
          apiKey: "sparkdash",     // the fetch below decides where requests go
          async fetch(req, init) {
            // route to the least busy available engine serving this model
            const target = pickEngine()
            if (target) {
              const url = new URL(req instanceof Request ? req.url : String(req))
              return fetch(`${target.base}${url.pathname}${url.search}`, { ...(req instanceof Request ? req : {}), ...init, headers: headersOf(init) })
            }
            return fetch(req, init)
          },
        }
      },
    },

    config: async (cfg) => {
      cfg.provider ??= {}
      cfg.provider[PROVIDER] ??= {}
      const p = cfg.provider[PROVIDER]
      p.name ??= "sparkDash"
      p.npm ??= "@ai-sdk/openai-compatible"
      p.api ??= enginesBase()
      p.models ??= {}
      for (const e of enginesNow()) {
        if (!e.seen || !e.modelId) continue
        p.models[e.modelId] ??= modelEntry(e)
      }
    },

    // per-account model list; also where a restarted engine's new model shows up
    provider: {
      id: PROVIDER,
      async models(provider, { auth } = {}) {
        const m = ensureMonitor(auth)
        if (m) {
          // the engines arrive with the first snapshot; give it a moment
          await m.ready()
        }
        const out = {}
        for (const e of m ? m.engines.values() : []) {
          if (!e.seen || !e.modelId || !e.available) continue
          out[e.modelId] = { ...modelEntry(e), id: e.modelId }
        }
        return Object.keys(out).length ? out : provider.models
      },
    },
  }

  // ---- helpers used by the hooks above ----------------------------------

  function headersOf(init) {
    const h = new Headers(init?.headers)
    return h
  }

  function enginesBase() {
    for (const e of enginesNow()) {
      if (e.available && e.seen) return e.base
    }
    for (const e of enginesNow()) return e.base
    return "http://localhost:8888/v1"
  }

  function pickEngine() {
    let best = null
    for (const e of enginesNow()) {
      if (!e.available || !e.seen) continue
      const w = e.waiting ?? 0
      if (!best || w < (best.waiting ?? 0)) best = e
    }
    return best
  }
}

export default { id: "magpie-sparkdash", server: SparkdashPlugin }
