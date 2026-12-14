// magpie-sparkdash — a magpie plugin provider fed by sparkDash.
//
// Sign in with two fields, one account: where sparkDash is (the sensor) and,
// optionally, one engine URL (the target — where this account's requests go,
// when the engines aren't reachable at the addresses the dash reports; its
// key rides in the address as ?token=). One engine per sign-in: several
// engines mean several accounts, and magpie routes among them per account
// exactly as it treats two OpenAI sign-ins. The plugin never picks an engine
// — it forwards each account's requests to that account's URL, and reports
// what the dash sees.
//
// Everything is validated at sign-in: the dash's /api/health (its four
// authMode cases), the engine's /v1/models with its key, and — when both
// fields are filled — the association (the dash's REST snapshot must show an
// engine matching the URL, by address or by model set; zero match fails the
// sign-in with the reason). A dash-only sign-in additionally checks that at
// least one reported engine is reachable from here. Accounts are stored
// oauth-shaped (no expires, never renewed) so magpie files them under
// 账号/Accounts, not as keys.
//
// The account's load — its engine's queue depth, as far as it can be known:
// the engine's own /health gauge first (TensorFold publishes one; the
// account is this engine, its gauge is the precise one), else the dash's row
// matched to the engine (address first, then exact model set, then overlap;
// several matching rows aggregate to the min), recomputed on every snapshot
// so a fleet that changes after sign-in follows along. Load is depth-aware:
// 100 the moment a queue forms, 25 more per waiting request, so magpie's
// Busy-models-last routing detours to a ready candidate instead of standing
// in the queue — and the routing trace shows how deep it was.
//
// Each model also carries a live tag in magpie's pickers (engine count 2×,
// lanes in use 6/8, queue N once every engine serving the model queues), and
// the quota card shows the fleet line (engines online, lanes in use, queued).
// While sparkDash streams, reports stay fresh (heartbeat before magpie's
// 5-minute TTL); when the ws is away the dash's REST snapshot takes over
// (GET /api/sparks + /api/sparks/:id/metrics — every backend's queue depth,
// not only TensorFold's /health), then per-engine /health; when nothing is
// reachable (or the GUI load toggle is off) reports are retracted and magpie
// routes as it would without the plugin (fail-open).
//
// Two fallbacks, kept as they always were: leave the engine field empty and
// the account is the dash's whole fleet (engines at dash-reported addresses);
// leave the dash empty and the account is its engine alone (/v1/models +
// /health). An "engines" option still pins engines without signing in, and
// "apiKey" sets a global Bearer.
//
// Works with (see also the README):
//   - sparkDash by Mia's AI Lab   https://github.com/MiaAI-Lab/sparkDash
//   - the TensorFold GLM-5.3-Flash pair recipe on 2x DGX Spark
//     https://github.com/MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104
//
// Routing notes, from magpie's own docs and code:
//   - settings' busyLoad ("Busy models last") is compared strictly greater:
//     report past 100 while waiting > 0 so any threshold from 1..99 marks it
//     busy (and a threshold of exactly 100 — "as busy as the engine serves
//     at once" — also marks it once a queue has formed). The "lane-based
//     load" option switches to the engine's own numbers: 100 × (running +
//     waiting) / slotsTotal, so a full-but-not-queueing engine reads up to
//     100 and a queue pushes past it.
//   - load reports expire after five minutes; this plugin refreshes before
//     that even when load stays unchanged. Reports carry the account they
//     belong to when magpie names one (input.magpie.account), so two
//     signed-in dashes never overwrite each other's load.
//   - busyOf looks the model up by the plugin's own id of it (OwnModelID),
//     so the loads map is keyed by the engine's model id as the engine
//     names it, which is what discovery stores.
//   - a model an engine lists on /v1/models but sparkDash does not report as
//     served (llama-swap lists every configured model, loaded or not) is not
//     listed: the snapshot's model set wins, so a request never lands on a
//     model that is not actually loaded.
//   - workers never carry engines: the dash's registry keeps them from LLM
//     monitoring, and a stray row on one must not become a second engine.

import { readFileSync } from "node:fs"

const PLUGIN_TAG = "[magpie-sparkdash]"
const DEFAULT_POLL_MS = 10_000          // /health + REST fallback poll
const DEFAULT_RETRY_MS = 5_000          // initial websocket reconnect delay
const DEFAULT_MAX_RETRY_MS = 60_000     // cap for reconnect backoff
const DEFAULT_FETCH_TIMEOUT_MS = 4_000
const DEFAULT_DISCOVER_WAIT_MS = 5_000  // a listing waits this long for initial discovery
const DEFAULT_HEARTBEAT_MS = 120_000    // resend load before magpie's 5-minute TTL
const DEFAULT_STALE_WS_MS = 20_000      // 1 Hz snapshots; 20s silence => half-open ws
const DEFAULT_REFRESH_MS = 6 * 60 * 60 * 1000
const LOAD_STEP = 25                    // load points per waiting request past 100
const LOAD_CAP = 9_999                  // below magpie's own 10000 sanity cap
const TAG_MAX = 16                      // magpie trims tags at 16 characters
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

// Load while only the queue is watched: 0 while nothing waits, past 100 once
// something does (magpie: "100 is as busy as the vendor serves at once; a
// vendor that queues reports past it").
const queueLoadOf = (waiting) =>
  typeof waiting === "number" && waiting > 0
    ? Math.min(100 + LOAD_STEP * Math.round(waiting), LOAD_CAP)
    : 0

// Lane-based load: the share of the engine's serving lanes in use. Returns
// null when the engine's lane count is unknown (queue-only reporting then).
const honestLoadOf = (running, waiting, lanes) => {
  if (typeof lanes !== "number" || !(lanes > 0)) return null
  const r = typeof running === "number" && running > 0 ? running : 0
  const w = typeof waiting === "number" && waiting > 0 ? waiting : 0
  return Math.min(Math.max(0, Math.round((100 * (r + w)) / lanes)), LOAD_CAP)
}

// How long without a snapshot before the ws is presumed half-open. A dash
// may poll as slowly as 60 s (refreshInterval in the snapshot envelope), so
// the threshold grows with it instead of misfiring.
const staleThresholdOf = (staleWsMs, refreshIntervalMs) =>
  Math.max(
    positiveMs(staleWsMs, DEFAULT_STALE_WS_MS),
    typeof refreshIntervalMs === "number" && refreshIntervalMs > 0
      ? refreshIntervalMs * 3 + 5_000
      : 0,
  )

// Queue depth of an engine: its own /health gauge when it publishes one
// (TensorFold), else the dash row matched to it. Plain objects (tests) carry
// plain fields.
const depthOf = (e) => {
  const d = typeof e?.queueDepth === "function" ? e.queueDepth() : e?.waiting
  return typeof d === "number" && d > 0 ? d : 0
}
const runningOf = (e) => {
  const r = typeof e?.effectiveRunning === "function" ? e.effectiveRunning() : e?.running
  return typeof r === "number" && r > 0 ? r : 0
}
const slotsOf = (e) => {
  const s = typeof e?.effectiveSlots === "function" ? e.effectiveSlots() : e?.slotsTotal
  return typeof s === "number" && s > 0 ? s : 0
}

// The live model tag: engine count once there are several, the lanes in use
// while anything is running (6/8), and the deepest queue once every engine
// serving the model is queueing — queue depth outranks lanes in the budget.
const tagOf = (engines) => {
  const list = Array.isArray(engines) ? engines.filter(Boolean) : []
  if (!list.length) return ""
  const parts = []
  if (list.length > 1) parts.push(`${list.length}×`)
  if (list.every((e) => depthOf(e) > 0)) {
    parts.push(`queue ${Math.max(...list.map(depthOf))}`)
  } else {
    const lanes = list.reduce((n, e) => n + slotsOf(e), 0)
    const used = list.reduce((n, e) => n + runningOf(e), 0)
    if (lanes > 0 && (used > 0 || list.some((e) => depthOf(e) > 0))) parts.push(`${used}/${lanes}`)
  }
  return parts.join(" · ").slice(0, TAG_MAX)
}

// ---- the account's card: a static plan, a live fleet window ---------------

// The plan label stays still: magpie folds the accounts' list by provider +
// account + plan (routing/client.js foldActs), so a moving line here once
// drew a card per state the fleet passed through — one engine showing as
// "14 個帳號". The live fleet state rides the card as its text window:
// a display with no count is text alone to magpie — information, never a
// share it routes or rests the account by.
const FLEET_PLAN = "local"

const fleetWindowOf = (engines) => {
  const live = engines.filter((e) => e.seen && e.available)
  const online = live.length
  const waiting = live.reduce((n, e) => n + depthOf(e), 0)
  const lanes = live.reduce((n, e) => n + slotsOf(e), 0)
  const used = live.reduce((n, e) => n + runningOf(e), 0)
  return {
    name: "fleet",
    display: online
      ? `${online} engine${online > 1 ? "s" : ""} online${lanes > 0 ? ` · ${used}/${lanes} lanes` : ""}${waiting ? ` · ${waiting} queued` : ""}`
      : "no engine reachable",
  }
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

// ---- auth.same: how magpie tells one of our accounts from another ---------

// The dash an account record points at, as far as the record tells: the
// stored dash's host, else the account's own id (the sign-in names it by
// the dash host — or the engine's, for engine-only accounts). "" when the
// record says neither.
const dashHostOf = (r) => {
  const parsed = parseDashInput(r?.metadata?.dash)
  if (parsed) return parsed.host
  const who = typeof r?.metadata?.email === "string" ? r.metadata.email : r?.accountId
  return typeof who === "string" && who ? who : ""
}

// The engine an account record forwards to: its normalized base, "" when
// the account is the dash's whole fleet, null when what it stored doesn't
// parse (older or hand-edited records — magpie's own rules decide then).
const engineBaseOf = (r) => {
  const raw = r?.metadata?.engine
  if (!raw) return ""
  return normalizeEngineBase(raw)
}

// The auth.same hook magpie consults before its own rules when a sign-in
// settles (internal/plugin/host.js): two records of the same shape — same
// dash host, same engine (or both fleet-wide) — are one account, so
// signing in again replaces the record instead of piling a duplicate onto
// 帳號/Accounts. It also heals a list that already accumulated duplicates:
// settle folds every matching record into the first, so one re-sign-in
// after updating the plugin clears them all. Records without a readable
// dash identity are left to magpie's defaults (undefined), and credentials
// ride along: the newer sign-in's tokens win, the way re-signing updates
// an account. A dash-only account and a dash+engine account of one dash
// stay apart — one account per engine is the design.
const sameAccount = (a, b) => {
  const da = dashHostOf(a)
  const db = dashHostOf(b)
  if (!da || !db) return undefined
  const ea = engineBaseOf(a)
  const eb = engineBaseOf(b)
  if (ea === null || eb === null) return undefined
  return da === db && ea === eb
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

// Match a pinned engine (an account's engine URL) to the dash's rows: its own
// address first (host:port), then the model set it serves — an exact model
// set beats a partial overlap, and several equally good rows stay (their
// queues aggregate to the min upstream). Zero matches means the dash cannot
// be this engine's sensor.
const matchRowsForEngine = (engineBase, engineModels, rows) => {
  const exact = rows.filter((r) => r.base === engineBase)
  if (exact.length) return exact
  const ids = Array.isArray(engineModels) ? engineModels.filter(Boolean) : []
  if (!ids.length) return []
  const wanted = new Set(ids)
  const candidates = rows.filter((r) => (r.modelIds ?? []).some((m) => wanted.has(m)))
  if (!candidates.length) return []
  const sameSet = candidates.filter(
    (r) => r.modelIds.length === wanted.size && r.modelIds.every((m) => wanted.has(m)),
  )
  if (sameSet.length) return sameSet
  const overlap = (r) => r.modelIds.filter((m) => wanted.has(m)).length
  let best = 0
  for (const r of candidates) best = Math.max(best, overlap(r))
  return candidates.filter((r) => overlap(r) === best)
}

// Resolve an engine's reachable HTTP host from a sparkDash unit snapshot:
// local units run on the sparkDash host itself; remote units expose lanIp.
// A remote unit without a lanIp has no address to derive — no engine.
const unitEngineBase = (spark, port, dashParsed) => {
  const proto = dashParsed?.protocol ?? "http:"
  const remote = !spark?.isLocal
  const lanIp = typeof spark?.lanIp === "string" ? spark.lanIp.trim() : ""
  const rawHost = remote ? lanIp : (dashParsed?.hostname ?? "")
  if (!rawHost) return null
  const hostPort = formatHostPort(rawHost, port)
  return hostPort ? `${proto}//${hostPort}` : null
}

// Aggregate a set of spark snapshot entries into engine rows keyed by base
// URL, so a worker unit reporting available: false on a shared port cannot
// clobber the head unit's available: true reading. Workers never carry
// engines (the registry keeps them from LLM monitoring; a stray row on one
// must not become a second engine).
const aggregateRows = (sparkEntries, dashParsed) => {
  const observed = new Map() // base -> { available, waiting, running, slotsTotal, modelIds, context, backend, unitId }
  for (const s of sparkEntries) {
    if (!s?.online) continue
    if (s.role === "worker" || s.workerHeadId) continue
    const ports = new Set([...(s.llmPorts ?? []), ...(s.llmApiKeyPorts ?? [])])
    const metrics = Array.isArray(s.metrics?.llm) ? s.metrics.llm : []
    for (const port of ports) {
      const m = metrics.find((x) => x?.port === port)
      if (!m) continue
      const base = unitEngineBase(s, port, dashParsed)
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
      const slotsTotal = typeof m.slotsTotal === "number" && Number.isFinite(m.slotsTotal)
        ? m.slotsTotal
        : null
      const context = typeof m.contextLength === "number" && m.contextLength > 0
        ? m.contextLength
        : null
      const backend = typeof m.backend === "string" && m.backend.trim()
        ? m.backend.trim()
        : null

      const prev = observed.get(base)
      if (!prev || (!prev.available && m.available)) {
        observed.set(base, {
          base,
          available: Boolean(m.available),
          waiting,
          running,
          slotsTotal,
          modelIds: mIds,
          context,
          backend,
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
        if (slotsTotal !== null && (prev.slotsTotal === null || slotsTotal < prev.slotsTotal)) {
          prev.slotsTotal = slotsTotal
        }
        for (const id of mIds) {
          if (!prev.modelIds.includes(id)) prev.modelIds.push(id)
        }
        if (context !== null && prev.context === null) prev.context = context
        if (backend && !prev.backend) prev.backend = backend
      }
    }
  }
  return observed
}

// The dash's fleet as spark entries, over REST — the same endpoints the
// websocket's fallback uses. Returns null when the dash doesn't answer REST
// (an older dash, or a proxy that only passes /ws): the caller then skips
// whatever it wanted to check rather than failing on missing evidence.
async function fetchDashSparks(dashUrl, token, timeoutMs = DEFAULT_FETCH_TIMEOUT_MS) {
  const headers = token ? { authorization: `Bearer ${token}` } : undefined
  let list = null
  try {
    list = await fetchJson(`${dashUrl}/api/sparks`, { timeoutMs, headers })
  } catch {
    return null
  }
  const cfgs = Array.isArray(list?.sparks) ? list.sparks : []
  const sparks = []
  await Promise.allSettled(cfgs.map(async (cfg) => {
    const id = typeof cfg?.id === "string" ? cfg.id.trim() : ""
    if (!id) return
    try {
      const snap = await fetchJson(`${dashUrl}/api/sparks/${encodeURIComponent(id)}/metrics`, {
        timeoutMs,
        headers,
      })
      if (snap && typeof snap === "object") sparks.push(snap)
    } catch { /* unit without a monitor (404), or away */ }
  }))
  return sparks
}

// Is an engine reachable from here? A 401 still counts: the engine answered,
// it just wants its key.
async function engineReachable(base, apiKey, timeoutMs = DEFAULT_FETCH_TIMEOUT_MS) {
  try {
    const r = await fetch(`${base}/v1/models`, {
      signal: AbortSignal.timeout(timeoutMs),
      ...(apiKey ? { headers: { authorization: `Bearer ${apiKey}` } } : {}),
    })
    if (r.status === 401) return true
    if (!r.ok) return false
    const body = await r.json().catch(() => null)
    return Array.isArray(body?.data) && body.data.length > 0
  } catch {
    return false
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
    this.waiting = null                 // queue depth from the engine's own /health (number | null)
    this.running = null                 // active requests from the engine's own /health (number | null)
    this.slotsTotal = null              // serving lanes from the engine's own /health (number | null)
    this.waitingDash = null             // queue depth from the dash row matched to this engine
    this.runningDash = null             // active requests from the dash row matched to this engine
    this.slotsDash = null               // serving lanes from the dash row matched to this engine
    this.available = false
    this.seen = false                   // has at least one known model id
    this.capsLoaded = false             // /v1/models capabilities fetched for current models
    this.dashManaged = false            // true when sparkDash snapshots report this engine
    this.backend = null                 // sparkDash's backend label (TensorFold, vLLM, ...)
    this.ownedBy = null                 // /v1/models owned_by, when it names the engine
    this.snapshotModels = null          // Set of model ids the last snapshot reported served
    this._discovering = null
  }

  _headers() {
    return this.apiKey ? { authorization: `Bearer ${this.apiKey}` } : undefined
  }

  // The engine's own /health wins (the account is this engine — its gauge is
  // the precise one); the dash row matched by address or model set follows.
  queueDepth() {
    return typeof this.waiting === "number" ? this.waiting : this.waitingDash
  }
  effectiveRunning() {
    return typeof this.running === "number" ? this.running : this.runningDash
  }
  effectiveSlots() {
    return typeof this.slotsTotal === "number" ? this.slotsTotal : this.slotsDash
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
    // What the dash reports as served is authoritative: llama-swap lists
    // every configured model on /v1/models, loaded or not, and only the
    // loaded one should be listed (routing to an unloaded one swaps the
    // model in and evicts the running one).
    this.snapshotModels = new Set(clean)
    if (changed) this.capsLoaded = false
    return changed || !this.capsLoaded
  }

  // The dash's served set as a narrowing hint only, for pinned engines —
  // the account's own engine, whose /v1/models is the base truth. The hint
  // trims what the engine lists down to what the dash sees serving (the
  // llama-swap shape); a stale or empty hint never replaces the engine's
  // list, and discover's own rule (empty intersection → the full list)
  // keeps a lagging row from erasing a model the engine serves.
  noteServedHint(ids) {
    const clean = []
    for (const id of ids) {
      if (typeof id === "string" && id.trim() && !clean.includes(id.trim())) {
        clean.push(id.trim())
      }
    }
    if (!clean.length) return false
    const next = new Set(clean)
    const changed = !this.snapshotModels
      || this.snapshotModels.size !== next.size
      || [...next].some((id) => !this.snapshotModels.has(id))
    this.snapshotModels = next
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
      const owner = typeof item?.owned_by === "string" ? item.owned_by.trim() : ""
      if (owner && owner !== "organization" && owner !== "owner") {
        if (!this.ownedBy) this.ownedBy = owner
      }
    }
    if (!next.size) {
      return false
    }
    // The snapshot's served set wins over the engine's whole list; keep the
    // full list only when the two have nothing in common (a stale snapshot
    // while the engine switched models, or an id the dash never names).
    let served = next
    if (this.snapshotModels && this.snapshotModels.size) {
      const known = new Map([...next].filter(([id]) => this.snapshotModels.has(id)))
      if (known.size) served = known
    }
    this.models = served
    this.modelId = served.keys().next().value
    this.seen = true
    this.capsLoaded = true
    this.available = true
    if (!this.backend && this.ownedBy) this.backend = this.ownedBy
    try {
      const h = await fetchJson(`${this.base}/health`, {
        timeoutMs: this.fetchTimeoutMs,
        headers: this._headers(),
      })
      if (typeof h?.contextLength === "number" && h.contextLength > 0) {
        this.context = h.contextLength
      }
      if (typeof h?.slotsTotal === "number" && h.slotsTotal > 0) {
        this.slotsTotal = h.slotsTotal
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
          if (typeof h?.slotsTotal === "number" && h.slotsTotal > 0) {
            this.slotsTotal = h.slotsTotal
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
  isHonestLoad,
  isQueueTag,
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
  const accountKeys = new Set()  // magpie accounts this monitor reports load for
  const reportedModels = new Set()
  const taggedModels = new Set()
  let lastReport = ""
  let lastBusyKey = ""
  let lastReportAt = 0
  let lastTagsKey = ""
  let ws = null
  let wsUp = false
  let wsOpenedAt = 0
  let lastSnapshotAt = 0
  let lastRows = []                    // the last aggregated dash rows, for re-association
  let refreshIntervalMs = 0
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


  // One load call per recipient: provider-wide (the fallback for accounts
  // without their own report) and once per account this monitor serves.
  const sendLoads = (payload) => {
    const recipients = [null, ...accountKeys]
    let sent = 0
    for (const account of recipients) {
      try {
        input.magpie?.load?.(provider, payload, account ? { account } : undefined)
        sent++
      } catch (err) {
        log("load report failed:", err?.message ?? err)
      }
    }
    return sent
  }

  const clearTags = (reason) => {
    if (!taggedModels.size || !input.magpie?.tag) return
    const tags = {}
    for (const modelId of taggedModels) tags[modelId] = ""
    try {
      input.magpie.tag(provider, tags)
      taggedModels.clear()
      lastTagsKey = ""
      if (reason) log(reason)
    } catch { /* tag reporting away */ }
  }

  const retract = (reason = "no source reachable; load reports retracted") => {
    if (reportedModels.size === 0 && lastReport === "") return
    const loads = {}
    for (const modelId of reportedModels) loads[modelId] = null
    sendLoads(loads)
    reportedModels.clear()
    lastReport = ""
    lastBusyKey = ""
    lastReportAt = 0
    log(reason)
  }

  const reportTags = (modelEngines) => {
    if (!input.magpie?.tag) return
    if (!isQueueTag()) {
      clearTags("queue tags disabled; model tags cleared")
      return
    }
    const next = {}
    for (const [modelId, list] of modelEngines) next[modelId] = tagOf(list)
    for (const prev of taggedModels) {
      if (next[prev] === undefined) next[prev] = ""
    }
    const key = JSON.stringify(next)
    if (key === lastTagsKey) return
    try {
      input.magpie.tag(provider, next)
      lastTagsKey = key
      taggedModels.clear()
      for (const k of Object.keys(next)) {
        if (next[k]) taggedModels.add(k)
      }
    } catch { /* tag reporting away */ }
  }

  const report = () => {
    // modelEngines is computed whatever the switches say: the tag is its own
    // switch, independent of load reporting.
    const activeLoads = {}
    const modelEngines = new Map() // modelId -> Engine[]
    const honest = isHonestLoad()
    for (const e of engines.values()) {
      const depth = e.queueDepth()
      if (!e.seen || !e.available || typeof depth !== "number") continue
      const load = honest
        ? (honestLoadOf(e.effectiveRunning(), depth, e.effectiveSlots()) ?? queueLoadOf(depth))
        : queueLoadOf(depth)
      for (const modelId of e.modelIds()) {
        // Multiple engines serving the same model: free if at least one has an empty queue.
        activeLoads[modelId] = activeLoads[modelId] === undefined
          ? load
          : Math.min(activeLoads[modelId], load)
        if (!modelEngines.has(modelId)) modelEngines.set(modelId, [])
        modelEngines.get(modelId).push(e)
      }
    }

    if (isLoadEnabled()) {
      const activeKeys = Object.keys(activeLoads).sort()
      if (activeKeys.length === 0) {
        retract()
      } else {
        const payload = {}
        for (const k of activeKeys) payload[k] = activeLoads[k]
        // Retract any model whose engine went away while other models stayed up.
        for (const prev of reportedModels) {
          if (payload[prev] === undefined) payload[prev] = null
        }

        const canonicalActive = {}
        for (const k of activeKeys) canonicalActive[k] = activeLoads[k]
        const key = JSON.stringify(canonicalActive)
        const busyKey = JSON.stringify(
          Object.fromEntries(activeKeys.map((k) => [k, activeLoads[k] > 0 ? 1 : 0])),
        )
        const now = Date.now()
        const changed = key !== lastReport
        const stale = now - lastReportAt >= heartbeatMs
        if (changed || stale) {
          sendLoads(payload)
          // Depth changes are sent quietly (the routing trace reads them at
          // decision time); a busy/free flip or the heartbeat is what gets a line.
          if (busyKey !== lastBusyKey || stale) log("load report:", key)
          lastReport = key
          lastBusyKey = busyKey
          lastReportAt = now
          reportedModels.clear()
          for (const k of activeKeys) {
            if (payload[k] !== null) reportedModels.add(k)
          }
        }
      }
    } else {
      retract("load reporting disabled; load reports retracted")
    }

    reportTags(modelEngines)
  }

  // Apply a set of spark snapshot entries (from the websocket envelope or the
  // REST fallback) to the engine map: create and refresh engines, then match
  // the dash's rows to any pinned engine.
  const applySnapshots = (sparkEntries) => {
    const observed = aggregateRows(sparkEntries, dashParsed)

    const discoverPromises = []
    for (const [base, info] of observed) {
      let e = engines.get(base)
      if (!e) {
        if (fixed) continue // engines pinned; ignore strays
        e = new Engine(base, { apiKey: defaultApiKey, fetchTimeoutMs })
        engines.set(base, e)
        log(`discovered engine ${base} (unit ${info.unitId})`)
      }
      const prevModelId = e.modelId
      e.dashManaged = true
      if (info.backend && (!e.pinned || !e.backend)) e.backend = info.backend
      if (e.pinned) {
        // The account is this engine: its own /health owns availability, the
        // queue and lanes (poll reads it every tick), its /v1/models owns the
        // model list, its owned_by the backend label. The dash's row lands in
        // the *Dash fields as the fallback gauge, its contextLength fills
        // only what the engine hasn't said, and its served set narrows the
        // engine's list (the llama-swap shape) without ever replacing it.
        if (info.available) {
          e.waitingDash = info.waiting
          e.runningDash = info.running
          if (info.slotsTotal !== null) e.slotsDash = info.slotsTotal
          if (info.context !== null && e.context == null) e.context = info.context
        } else {
          // the dash's view went away: its fallback gauge is stale — clear
          // it; the engine's own health still owns availability
          e.waitingDash = null
          e.runningDash = null
          e.slotsDash = null
        }
        if (e.noteServedHint(info.modelIds)) {
          // Re-apply the narrowing against the engine's own /v1/models.
          discoverPromises.push(
            e.discover().then((ok) => {
              if (ok && !stopped) { associatePinned(); report() }
            }).catch(() => {}),
          )
        }
      } else if (info.available) {
        e.available = true
        e.waiting = info.waiting
        e.running = info.running
        if (info.slotsTotal !== null) e.slotsTotal = info.slotsTotal
        if (info.context !== null) e.context = info.context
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
              if (ok && !stopped) { associatePinned(); report() }
            }).catch(() => {}),
          )
        }
      } else {
        e.available = false
        e.waiting = null
        e.running = null
      }
    }

    // Any previously dash-discovered engine absent from the snapshot (e.g. unit
    // went offline or port removed) must be marked unavailable. A pinned
    // engine keeps its own health's verdict: only its fallback gauge clears —
    // the next poll decides whether the account's engine is up.
    for (const [base, e] of engines) {
      if (observed.has(base)) continue
      if (e.pinned) {
        e.waitingDash = null
        e.runningDash = null
        e.slotsDash = null
      } else {
        e.available = false
        e.waiting = null
        e.running = null
        e.waitingDash = null
        e.runningDash = null
        e.slotsDash = null
      }
    }

    lastRows = [...observed.values()]
    associatePinned()

    return discoverPromises
  }

  // Pinned engines (an account's engine URL, or engines pinned in options)
  // are not created from the snapshot — they get the dash row matched to them
  // instead: their own address first, then the model set they serve. Re-run
  // from the last rows whenever discovery completes, so a snapshot that
  // arrived before the engine's model list was known still lands.
  const associatePinned = () => {
    for (const e of engines.values()) {
      if (!e.pinned) continue
      const matched = matchRowsForEngine(e.base, e.modelIds(), lastRows)
      if (!matched.length) {
        e.waitingDash = null
        e.runningDash = null
        e.slotsDash = null
        continue
      }
      const waits = matched.map((r) => r.waiting).filter((w) => typeof w === "number")
      e.waitingDash = waits.length ? Math.min(...waits) : null
      const runs = matched.map((r) => r.running).filter((x) => typeof x === "number")
      e.runningDash = runs.length ? Math.max(...runs) : null
      const lanes = matched.map((r) => r.slotsTotal).filter((x) => typeof x === "number")
      e.slotsDash = lanes.length ? Math.max(...lanes) : null
      if (!e.backend && matched[0].backend) e.backend = matched[0].backend
    }
  }

  // sparkDash /ws: { type: "snapshot", sparks: [ ... ], refreshInterval? }
  const readSnapshot = (data) => {
    if (data?.type !== "snapshot" || !Array.isArray(data.sparks)) return
    lastSnapshotAt = Date.now()
    if (typeof data.refreshInterval === "number" && data.refreshInterval > 0) {
      refreshIntervalMs = data.refreshInterval
    }
    const discoverPromises = applySnapshots(data.sparks)
    // For a fleet monitor the snapshot itself lists the engines (ready);
    // for a pinned-engine account it doesn't — readiness waits for the poll
    // that discovers the account's engine.
    if (!fixed) markReady()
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

  // REST fallback: sparkDash's own snapshot, per unit, when the websocket is
  // away but the dash answers. Unlike per-engine /health (TensorFold only),
  // this carries every backend's queue depth, model set and lanes.
  const pollDashRest = async () => {
    if (!dash || wsUp) return false
    const snaps = await fetchDashSparks(dash, dashToken, fetchTimeoutMs)
    if (!snaps || !snaps.length) return false
    applySnapshots(snaps)
    return true
  }

  // Fallback & pinned-engine poll:
  // - Detects stale/half-open WS connections when snapshots stop arriving
  //   (threshold grows with the dash's own refreshInterval).
  // - Polls the dash's REST snapshot when the WS is away, then each engine
  //   directly when even the dash is away, and pinned engines not named by
  //   the dash in all cases.
  const poll = async () => {
    if (stopped || polling) return
    polling = true
    try {
      const now = Date.now()
      if (wsUp && dash) {
        const refAt = lastSnapshotAt || wsOpenedAt
        const threshold = staleThresholdOf(staleWsMs, refreshIntervalMs)
        if (refAt > 0 && now - refAt > threshold) {
          log(`sparkDash websocket stale (${Math.round(threshold / 1000)}s without a snapshot); reconnecting and falling back to the REST snapshot`)
          wsUp = false
          wsDownLogged = true
          try { ws?.close() } catch { /* already */ }
        }
      }

      const rest = !wsUp && dash && !fixed ? await pollDashRest() : false
      const dashLike = wsUp || rest

      const targets = []
      for (const e of engines.values()) {
        // Pinned engines are polled whatever the dash says — even one the
        // snapshot claims: its own /health is the account's precise gauge
        // (context, lanes, queue), and skipping it once the dash names its
        // base was leaving the model context at the 128K default forever
        // whenever the dash's rows carry no contextLength.
        if (!dashLike || e.pinned) {
          targets.push(e)
        }
      }

      if (targets.length > 0) {
        await Promise.allSettled(
          targets.map(async (e) => {
            if (!e.seen || !e.capsLoaded) await e.discover()
            if (e.seen) {
              // The engine's own health answers for itself — a pinned engine
              // most of all: the account forwards to its URL, so its verdict
              // is ours, not the dash's view of its own reachability.
              e.available = await e.readHealth()
            } else {
              e.available = false
              e.waiting = null
              e.running = null
            }
          }),
        )
      }

      if (rest || !dash || fixed) markReady()
      // An in-flight poll can outlive stop(); never report after it. Re-associate
      // first: a snapshot may have arrived before the engine's models were known.
      if (!stopped) { associatePinned(); report() }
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
    addAccountKey(key) {
      if (typeof key === "string" && key) accountKeys.add(key)
    },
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
      clearTags()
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
  const concurrency = typeof opts.concurrency === "number" &&
    Number.isInteger(opts.concurrency) && opts.concurrency > 0 ? opts.concurrency : null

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

  // The GUI switches (auth.options): evaluated live so toggling takes effect at once.
  const providerOptions = () => input.magpie?.options?.(PROVIDER) ?? {}
  const isLoadEnabled = () => providerOptions().report_load !== false
  const isHonestLoad = () => providerOptions().honest_load === true
  const isQueueTag = () => providerOptions().queue_tag !== false

  // The account magpie names for this request's scope, when it does: load
  // reports then carry it, so two signed-in dashes don't overwrite each other.
  const accountKeyOf = () => {
    try {
      const key = input.magpie?.account?.(PROVIDER)
      return typeof key === "string" && key ? key : null
    } catch {
      return null
    }
  }

  // One monitor per dash address (or "__pinned__" for pinned-only mode) so
  // multiple signed-in sparkDash accounts don't stop/recreate each other.
  const monitors = new Map()
  let rrCursor = 0

  const ensureMonitor = (auth, accountKey = null) => {
    const authDashParsed = parseDashInput(auth?.metadata?.dash)
    const dash = optsDashParsed?.url ?? authDashParsed?.url ?? null
    const dashToken = optsDashToken ??
      (typeof auth?.metadata?.token === "string" && auth.metadata.token.trim()
        ? auth.metadata.token.trim()
        : null) ??
      authDashParsed?.token ??
      null
    // The account's engine, when it signed in with one: the literal target
    // its requests are forwarded to, polled directly, with the dash's rows
    // matched to it for load.
    const engineBase = normalizeEngineBase(auth?.metadata?.engine)
    const engineKey = typeof auth?.metadata?.engineKey === "string" && auth.metadata.engineKey.trim()
      ? auth.metadata.engineKey.trim()
      : null

    if (!dash && !engineBase && pinnedEngines.length === 0) return null
    // One monitor per (dash, engine) shape so accounts don't stop/recreate
    // each other: two dash-only accounts of one dash share its fleet monitor,
    // two engine accounts of the same dash each keep their own engine.
    const engineSig = engineBase ?? (pinnedEngines.length
      ? `opts:${pinnedEngines.map((e) => e.base).sort().join(",")}`
      : "fleet")
    const key = `${dash ?? "nodash"}::${engineSig}`
    let monitor = monitors.get(key)
    if (!monitor) {
      monitor = startMonitor({
        dash,
        dashToken,
        provider: PROVIDER,
        input,
        engines: engineBase ? [{ base: engineBase, apiKey: engineKey ?? defaultApiKey }] : pinnedEngines,
        defaultApiKey,
        isLoadEnabled,
        isHonestLoad,
        isQueueTag,
        timings,
      })
      monitors.set(key, monitor)
    }
    if (accountKey) monitor.addAccountKey(accountKey)
    monitor.report()
    return monitor
  }

  const enginesOf = (monitor) => {
    if (monitor) return [...monitor.engines.values()]
    const out = []
    for (const m of monitors.values()) out.push(...m.engines.values())
    return out
  }

  const backendLabel = (e) => {
    const raw = String(e?.backend ?? e?.ownedBy ?? "").trim()
    if (!raw) return "sparkDash"
    const known = {
      vllm: "vLLM",
      sglang: "SGLang",
      tensorfold: "TensorFold",
      "llama.cpp": "llama.cpp",
      lmstudio: "LM Studio",
      "lm-studio": "LM Studio",
      ollama: "Ollama",
      pico: "Pico",
      ignis: "ignis",
      infernix: "infernix",
      ds4: "ds4",
      exl3: "EXL3",
      freetoken: "FreeToken",
      radiance: "Radiance",
      strata: "Strata",
      flare: "Flare",
      locals: "Locals",
      splash: "Splash",
      "llama-swap": "llama-swap",
      maya: "Maya",
    }
    const label = known[raw.toLowerCase()]
    if (label) return label
    return raw.charAt(0).toUpperCase() + raw.slice(1)
  }

  const modelEntry = (e, modelId) => {
    const meta = e.modelMeta(modelId)
    return {
      name: `${modelId} (local · ${backendLabel(e)})`,
      limit: { context: e.context ?? 131_072, output: 32_000 },
      reasoning: meta.reasoning,
      tool_call: meta.toolCall,
      cost: { input: 0, output: 0, cache_read: 0 }, // own hardware
    }
  }

  return {
    auth: {
      provider: PROVIDER,
      // One account per shape: magpie asks this before its own rules when
      // a sign-in settles — a repeated sign-in replaces, never duplicates.
      same: sameAccount,
      ...(ICON ? { icon: ICON } : {}),
      // No concurrency is declared by default: the engine is its own
      // admission (it queues, never 429s) and busy-last is the control loop —
      // a cap we cannot size (lanes arrive only after discovery) would only
      // add a second queue in front of the engine's. The "concurrency"
      // option opts into a magpie-side cap for those who want the pacing.
      ...(concurrency ? { maxConcurrency: concurrency } : {}),
      // magpie's own switches, as the provider editor's Plugin options
      // (OpenCode never reads them)
      options: [
        {
          key: "report_load",
          label: "Report queue depth as load",
          description: "When on, each engine's waiting-request count is reported to magpie as the model's load (100 plus 25 per waiting request, so the routing trace shows the depth), so Busy models last sends requests elsewhere while the engine is queueing. Off: the plugin is a plain provider and magpie always routes to it as listed.",
          labels: {
            zh: "将队列深度上报为负载",
            "zh-TW": "回報佇列深度為負載",
            ja: "キューの深さを負荷として報告",
            de: "Warteschlange als Last melden",
          },
          descriptions: {
            zh: "开启后，每台引擎的等待请求数会作为模型负载上报给 magpie（100 加上每个等待请求 25，路由轨迹能看到深度），引擎排队时「忙碌模型靠后」会把请求发往别处。关闭后本插件只是普通供应商，magpie 始终按列表路由。",
            "zh-TW": "開啟後，每台引擎的等待請求數會作為模型負載回報給 magpie（100 加上每個等待請求 25，路由軌跡能看到深度），引擎排隊時「忙碌模型靠後」會把請求發往別處。關閉後本外掛只是普通供應商，magpie 始終按列表路由。",
            ja: "オンにすると、各エンジンの待ちリクエスト数がモデルの負荷として magpie に報告され（待ち 1 件につき 25 を加算、ルーティング痕跡に深さが表示されます）、エンジンがキューイングしている間「Busy models last」が他の候補へ振り分けます。オフでは普通のプロバイダーとして動作します。",
            de: "Ist dies an, wird die Zahl wartender Anfragen jeder Engine als Last des Modells an magpie gemeldet (100 plus 25 je wartender Anfrage, damit die Routing-Spur die Tiefe zeigt), sodass „Busy models last“ Anfragen bei Warteschlangen umleitet. Aus: das Plugin ist ein gewöhnlicher Anbieter.",
          },
          default: true,
        },
        {
          key: "honest_load",
          label: "Lane-based load (all slots, not just the queue)",
          description: "When on, load is the share of the engine's serving lanes in use — 100 × (running + waiting) ÷ total lanes, when the dash reports them — so a full-but-not-queueing engine reads up to 100 and a queue pushes past it. When off (default), load is 0 while the queue is empty and 100 + 25 per waiting request once it isn't.",
          labels: {
            zh: "按并发道计算负载",
            "zh-TW": "按併發道計算負載",
            ja: "レーンによる負荷（キューだけでなく全スロット）",
            de: "Last aus Lanes (alle Slots, nicht nur die Warteschlange)",
          },
          descriptions: {
            zh: "开启后，负载按引擎并发道的使用比例计算——100 ×（运行中 + 等待）÷ 总道数（需要 dash 上报）——满载但未排队时读到 100 以内，排队则超过它。默认关闭：队列空时负载为 0，一旦排队则为 100 + 每个等待请求 25。",
            "zh-TW": "開啟後，負載按引擎併發道的使用比例計算——100 ×（執行中 + 等待）÷ 總道數（需要 dash 回報）——滿載但未排隊時讀到 100 以內，排隊則超過它。預設關閉：佇列空時負載為 0，一旦排隊則為 100 + 每個等待請求 25。",
            ja: "オンにすると、負荷はエンジンのサービスレーンの使用割合（100 ×（実行中 + 待ち）÷ 総レーン数、dash が報告する場合）となり、満杯でもキューなしのエンジンは 100 まで、キューはそれを超えます。デフォルトのオフでは、キューが空の間は 0、空でない間は待ち 1 件につき 25 を加算します。",
            de: "An: die Last ist der Anteil der belegten Lanes der Engine — 100 × (laufend + wartend) ÷ Lanes gesamt, wenn der Dash sie meldet — eine volle, aber nicht wartende Engine liest bis 100, eine Warteschlange darüber. Aus (Standard): 0, solange die Warteschlange leer ist, sonst 100 + 25 je wartender Anfrage.",
          },
          default: false,
        },
        {
          key: "queue_tag",
          label: "Show fleet state as a model tag",
          description: "When on, each model carries a live tag in magpie's model pickers: the engine count once several serve it (2×), the lanes in use (6/8) while anything runs, and the queue depth (queue 3) once every engine serving it is queueing. Off: no tags are set.",
          labels: {
            zh: "将机群状态显示为模型标签",
            "zh-TW": "將機群狀態顯示為模型標籤",
            ja: "フリート状態をモデルタグとして表示",
            de: "Flottenstatus als Modell-Tag",
          },
          descriptions: {
            zh: "开启后，每个模型在 magpie 的模型选择器里带一个实时标签：多台引擎服务时显示数量（2×），有请求在跑时显示并发道使用（6/8），所有引擎都在排队时显示队列深度（queue 3）。关闭后不设置标签。",
            "zh-TW": "開啟後，每個模型在 magpie 的模型選擇器裡帶一個即時標籤：多台引擎服務時顯示數量（2×），有請求在跑時顯示併發道使用（6/8），所有引擎都在排隊時顯示佇列深度（queue 3）。關閉後不設定標籤。",
            ja: "オンにすると、magpie のモデル選択画面で各モデルにライブタグが付きます：複数エンジンが担当すればその数（2×）、リクエストが走っている間は使用中のレーン（6/8）、担当エンジン全部がキューイング中ならキューの深さ（queue 3）。オフではタグを付けません。",
            de: "An: jedes Modell trägt in magpies Modellauswahl einen Live-Tag — die Zahl der Engines, wenn mehrere dienen (2×), die belegten Lanes, solange etwas läuft (6/8), und die Tiefe der Warteschlange (queue 3), sobald jede dienende Engine wartet. Aus: keine Tags.",
          },
          default: true,
        },
      ],
      methods: [
        {
          type: "api",
          keyless: true, // no key asked: the prompts carry the address
          label: "sparkDash fleet",
          prompts: [
            {
              type: "text",
              key: "dash",
              message: "Where is your sparkDash?",
              placeholder: "http://your-sparkdash:5555  (empty: engines only)",
              validate: (v) => {
                const s = (v ?? "").trim()
                if (!s) return undefined
                return parseDashInput(s) ? undefined : "That is not an http(s) address"
              },
            },
            {
              type: "text",
              key: "engine",
              message: "Engine URL — where this account's requests go (optional)",
              placeholder: "http://spark-1:8888  (?token=sk-… carries its key)",
              validate: (v) => {
                const s = (v ?? "").trim()
                if (!s) return undefined
                return parseDashInput(s) ? undefined : "That is not an http(s) address"
              },
            },
          ],
          async authorize(inputs) {
            const dashRaw = typeof inputs?.dash === "string" ? inputs.dash.trim() : ""
            const engineRaw = typeof inputs?.engine === "string" ? inputs.engine.trim() : ""
            const dashParsed = dashRaw ? parseDashInput(dashRaw) : null
            if (dashRaw && !dashParsed) return { type: "failed", error: "That is not an http(s) address" }
            const engineParsed = engineRaw ? parseDashInput(engineRaw) : null
            if (engineRaw && !engineParsed) return { type: "failed", error: "That is not an http(s) address" }
            const engineBase = engineParsed ? normalizeEngineBase(engineParsed.url) : null
            const engineKey = engineParsed?.token ?? null
            if (!dashParsed && !engineBase) {
              return { type: "failed", error: "Give a sparkDash address, an engine URL, or both" }
            }

            // The dash: health, and its four authMode cases.
            if (dashParsed) {
              const token = dashParsed.token ?? optsDashToken
              let health = null
              try {
                health = await fetchJson(`${dashParsed.url}/api/health`, {
                  timeoutMs: timings.fetchTimeoutMs,
                  headers: token ? { authorization: `Bearer ${token}` } : undefined,
                })
              } catch (e) {
                return {
                  type: "failed",
                  error: `sparkDash did not answer at ${dashParsed.url}: ${e?.message ?? e}`,
                }
              }
              if (!health?.ok) {
                return { type: "failed", error: `${dashParsed.url} answered, but not like sparkDash` }
              }
              if (health.authMode === "bearer" && !token) {
                return {
                  type: "failed",
                  error: `sparkDash at ${dashParsed.url} requires a token (SPARKDASH_TOKEN); append ?token=... to the address or set "token" in plugin options`,
                }
              }
              if (health.authMode === "required-missing") {
                return {
                  type: "failed",
                  error:
                    `sparkDash at ${dashParsed.url} is bound to a non-loopback address with no SPARKDASH_TOKEN set and refuses every request. ` +
                    `Set SPARKDASH_TOKEN on the dash, or bind it to 127.0.0.1, then sign in again`,
                }
              }
            }

            // The engine: it must answer /v1/models from here, with its key.
            let engineModels = null
            if (engineBase) {
              try {
                const list = await fetchJson(`${engineBase}/v1/models`, {
                  timeoutMs: timings.fetchTimeoutMs,
                  headers: engineKey ? { authorization: `Bearer ${engineKey}` } : undefined,
                })
                const ids = (Array.isArray(list?.data) ? list.data : [])
                  .map((item) => (typeof item?.id === "string" ? item.id.trim() : ""))
                  .filter(Boolean)
                if (!ids.length) throw new Error("answered, but not like an LLM engine")
                engineModels = ids
              } catch (e) {
                return {
                  type: "failed",
                  error: `the engine at ${engineBase} did not answer: ${e?.message ?? e}`,
                }
              }
            }

            // What the dash can see, from its REST snapshot. An older dash
            // without REST skips the checks rather than failing on no evidence.
            if (dashParsed) {
              const token = dashParsed.token ?? optsDashToken
              const sparks = await fetchDashSparks(dashParsed.url, token, timings.fetchTimeoutMs)
              if (sparks) {
                const rows = [...aggregateRows(sparks, dashParsed).values()]
                if (engineBase) {
                  const matched = matchRowsForEngine(engineBase, engineModels, rows)
                  if (!matched.length) {
                    return {
                      type: "failed",
                      error:
                        `sparkDash at ${dashParsed.url} reports no engine matching ${engineBase} — it cannot be this engine's sensor. ` +
                        `Check that the dash monitors it, or leave the engine field empty`,
                    }
                  }
                  // Several rows matching by model is a legitimate capacity
                  // shape: the queues aggregate to the min. Not a failure.
                } else {
                  if (!rows.length) {
                    return { type: "failed", error: `sparkDash at ${dashParsed.url} reports no engines` }
                  }
                  const probes = await Promise.allSettled(
                    rows.map((r) => engineReachable(r.base, defaultApiKey, timings.fetchTimeoutMs)),
                  )
                  if (!probes.some((p) => p.status === "fulfilled" && p.value)) {
                    return {
                      type: "failed",
                      error:
                        `the dash at ${dashParsed.url} reports engines at ${rows.map((r) => r.base).join(", ")}, ` +
                        `but this machine can't reach them — fill the engine field with the engines' real addresses`,
                    }
                  }
                }
              }
            }

            const accountId = dashParsed?.host ?? engineParsed?.host
            log(`sign-in checked: ${dashParsed ? `${dashParsed.url} ` : ""}${engineBase ?? ""}`)
            // oauth-shaped (no expires, never renewed) so magpie files each
            // sign-in under 账号/Accounts — an account of the fleet, not a key.
            return {
              type: "success",
              refresh: "sparkdash",
              access: "sparkdash",
              accountId,
              metadata: {
                ...(dashParsed ? { dash: dashParsed.url } : {}),
                ...(dashParsed?.token ? { token: dashParsed.token } : {}),
                ...(engineBase ? { engine: engineBase } : {}),
                ...(engineKey ? { engineKey } : {}),
                email: accountId,
              },
            }
          },
        },
      ],
      async loader(getAuth) {
        const auth = await getAuth().catch(() => null)
        const m = ensureMonitor(auth, accountKeyOf())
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
              ? `no sparkDash engine serving ${requestedModel} is reachable; sign in with the engine's URL (dash + engine), or with a dash that reports one`
              : `no sparkDash engine is reachable; sign in with a dash that reports one, or with each engine's URL`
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
      // magpie's own hook: the account's card (its plan and windows) —
      // see FLEET_PLAN above for why the plan must not move.
      async usage(getAuth) {
        const auth = await getAuth().catch(() => null)
        const m = ensureMonitor(auth, accountKeyOf())
        return { plan: FLEET_PLAN, windows: [fleetWindowOf(m ? [...m.engines.values()] : [])] }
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
          const fresh = modelEntry(e, id)
          // Follow reality: a fresh read whose engine knows its context
          // replaces what's stored (the first write may have raced the
          // engine's /health and frozen the 128K default in); a fresh read
          // from an engine without one keeps what's stored, so a temporary
          // health outage doesn't stomp a real context with the default.
          p.models[id] = e.context == null && p.models[id] ? p.models[id] : fresh
        }
      }
    },

    // Per-account model list; also where a restarted engine's new model shows up.
    provider: {
      id: PROVIDER,
      async models(provider, { auth } = {}) {
        const m = ensureMonitor(auth, accountKeyOf())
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
        if (Object.keys(out).length) return out
        // Nothing reachable: keep magpie's last list, and say why.
        const list = { ...(provider.models ?? {}) }
        list[Symbol.for("magpie.fellBack")] = true
        list[Symbol.for("magpie.fellBackWhy")] =
          "no sparkDash engine is reachable right now; magpie keeps the models it had. Sign in again when the fleet is back."
        return list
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

    // Primary sort: fewest waiting requests; secondary: fewest running;
    // tertiary: most serving lanes (an engine with more lanes takes the tie);
    // then round-robin.
    let bestWaiting = Infinity
    let bestRunning = Infinity
    let bestLanes = -1
    let tied = []
    for (const e of candidates) {
      const w = e.waiting ?? 0
      const r = e.running ?? 0
      const lanes = e.slotsTotal ?? 0
      if (w < bestWaiting || (w === bestWaiting && r < bestRunning) ||
          (w === bestWaiting && r === bestRunning && lanes > bestLanes)) {
        bestWaiting = w
        bestRunning = r
        bestLanes = lanes
        tied = [e]
      } else if (w === bestWaiting && r === bestRunning && lanes === bestLanes) {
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

// Pure helpers for the smoke test (an object, never called as a plugin).
export const _internal = {
  queueLoadOf,
  honestLoadOf,
  staleThresholdOf,
  tagOf,
  parseDashInput,
  normalizeEngineBase,
}
