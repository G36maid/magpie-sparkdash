// End-to-end smoke run: no dependencies, one process, in-process mocks.
//   node test/smoke.mjs
//
// The per-case suite (one test per discussed case, node:test) lives in
// test/*.test.mjs with the shared mocks in test/helpers.mjs; this file is
// the single full-pipeline walk that catches wiring between them.
//
// It stands up OpenAI-compatible engines and sparkDash dashes (a /api/health
// + hand-rolled /ws that pushes a snapshot, and a ws-less one that answers
// the REST fallback), then drives the plugin the way magpie does: config →
// models → load reports → tags → fetch routing → sign-in authorize →
// websocket discovery → REST fallback discovery → account-scoped reports.

import http from "node:http"
import { createHash } from "node:crypto"
import assert from "node:assert"

const { default: PLUGIN, _internal } = await import("../index.mjs")

const TAG = "[smoke]"
const results = []
const check = (name, ok, detail = "") => {
  results.push([name, ok, detail])
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}   ${detail}`)
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

// ---- mocks ---------------------------------------------------------------

const json = (res, body) =>
  res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(body))

const modelsBody = {
  data: [
    { id: "GLM-5.3-Flash", capabilities: { reasoning: true, tool_call: true } },
    { id: "GLM-5.3-Flash-2B", capabilities: { reasoning: false, tool_call: false } },
  ],
}

let engineWaiting = 2
const engine = http.createServer((req, res) => {
  const auth = req.headers.authorization
  if (auth && auth !== "Bearer sk-engine") {
    res.writeHead(401).end()
    return
  }
  if (req.url === "/v1/models") {
    json(res, modelsBody)
  } else if (req.url === "/health") {
    json(res, {
      ok: true,
      contextLength: 131072,
      slotsTotal: 4,
      live: { waiting: engineWaiting, connections: engineWaiting + 1 },
    })
  } else {
    json(res, { echo: req.url })
  }
})

// A second engine the REST-fallback dash points at.
const engine2 = http.createServer((req, res) => {
  if (req.url === "/v1/models") {
    json(res, { data: [{ id: "rest-model", capabilities: { reasoning: false, tool_call: true } }] })
  } else if (req.url === "/health") {
    json(res, { ok: true, contextLength: 65536, slotsTotal: 4, live: { waiting: 1, connections: 1 } })
  } else {
    json(res, { echo: req.url })
  }
})

// A third engine that lists more models than the dash reports as served
// (the llama-swap shape: /v1/models lists every configured model).
const engine3 = http.createServer((req, res) => {
  if (req.url === "/v1/models") {
    json(res, { data: [{ id: "loaded-model" }, { id: "swap-unloaded" }] })
  } else {
    json(res, { echo: req.url })
  }
})

let wsSockets = new Set()
const dash = http.createServer((req, res) => {
  if (req.url === "/api/health") {
    json(res, { ok: true, version: "2.91.0", authMode: "loopback-open" })
  } else {
    res.writeHead(404).end()
  }
})

const snapshot = {
  type: "snapshot",
  sparks: [{
    id: "unit-1", name: "head-1", online: true, isLocal: true, llmPorts: [8888],
    metrics: {
      llm: [{ port: 8888, available: true, modelId: "snapshot-model", requestsWaiting: 5 }],
    },
  }],
}

dash.on("upgrade", (req, socket) => {
  const accept = createHash("sha1")
    .update(req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
    .digest("base64")
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
  )
  wsSockets.add(socket)
  const payload = Buffer.from(JSON.stringify(snapshot))
  let header
  if (payload.length <= 125) {
    header = Buffer.from([0x81, payload.length])
  } else {
    header = Buffer.alloc(4)
    header[0] = 0x81
    header[1] = 126
    header.writeUInt16BE(payload.length, 2)
  }
  socket.write(Buffer.concat([header, payload]))
})

// A dash with no websocket: only /api/health and the REST snapshot answer.
const restSpark = {
  id: "u1", name: "rest-1", online: true, isLocal: true, llmPorts: [9393],
  metrics: {
    llm: [{
      port: 9393, available: true, modelId: "rest-model", backend: "tensorfold",
      requestsWaiting: 1, requestsRunning: 0, slotsTotal: 4,
    }],
  },
}
const dash2 = http.createServer((req, res) => {
  if (req.url === "/api/sparks") {
    json(res, { sparks: [{ id: "u1", name: "rest-1", isLocal: true, llmPorts: [9393] }] })
  } else if (req.url === "/api/sparks/u1/metrics") {
    json(res, restSpark)
  } else if (req.url === "/api/health") {
    json(res, { ok: true, version: "2.91.0", authMode: "loopback-open" })
  } else {
    res.writeHead(404).end()
  }
})

const listen = (server, port) =>
  new Promise((r) => { server.listen(port, "127.0.0.1", r) })

// ---- drive the plugin ----------------------------------------------------

const loads = []
const input = {
  magpie: {
    load: (_provider, loadsMap) => loads.push(loadsMap),
    options: () => ({}),
  },
}

await listen(engine, 9391)
await listen(dash, 9392)
await listen(engine2, 9393)
await listen(dash2, 9394)
await listen(engine3, 9395)

// 1. config hook discovers the pinned engines' models
const plugin = await PLUGIN.server(input, {
  engines: ["http://127.0.0.1:9391"],
  apiKey: "sk-engine",
  pollMs: 500,
})
for (let i = 0; i < 20; i++) {
  const cfg = { provider: {} }
  await plugin.config(cfg)
  if (Object.keys(cfg.provider.sparkdash?.models ?? {}).length >= 2) {
    check("config models discovered", true, "2 models")
    break
  }
  await sleep(250)
}

// 2. provider.models lists them, with capabilities from /v1/models
const models = await plugin.provider.models({ models: {} })
check("provider.models lists engines' models",
  Object.keys(models).join(",") === "GLM-5.3-Flash,GLM-5.3-Flash-2B",
  Object.keys(models).join(","))

// 3. load report: waiting=2 → 100 + 25×2 = 150, busy at any threshold ≤ 100
const busy = loads.find((l) => l["GLM-5.3-Flash"] !== undefined)
check("load report busy (waiting=2 → 150)", busy?.["GLM-5.3-Flash"] === 150,
  JSON.stringify(busy))

// 4. engine goes idle → next poll flips the report to free
engineWaiting = 0
let flipped = false
for (let i = 0; i < 30 && !flipped; i++) {
  await sleep(500)
  flipped = loads.at(-1)?.["GLM-5.3-Flash"] === 0
}
check("load report flips to free", flipped, JSON.stringify(loads.at(-1)))

// 5. fetch hook routes to the engine serving the requested model
const loader = await plugin.auth.loader(async () => null)
const res = await loader.fetch("http://placeholder/v1/chat/completions", {
  method: "POST",
  headers: { authorization: "Bearer sparkdash", "content-type": "application/json" },
  body: JSON.stringify({ model: "GLM-5.3-Flash", messages: [] }),
})
const echoed = await res.json()
check("fetch routed to engine base",
  echoed?.echo === "/v1/chat/completions", JSON.stringify(echoed))

// 5b. a model no engine serves → 503 from the plugin itself, never sent elsewhere
const res503 = await loader.fetch("http://placeholder/v1/chat/completions", {
  method: "POST",
  headers: { authorization: "Bearer sparkdash", "content-type": "application/json" },
  body: JSON.stringify({ model: "model-nobody-serves", messages: [] }),
})
const err503 = await res503.json().catch(() => null)
check("unknown model → 503 answered by the plugin",
  res503.status === 503 && err503?.error?.message?.includes("model-nobody-serves"),
  `${res503.status} ${JSON.stringify(err503)}`)

// 6. sign-in authorize checks the dash's /api/health
const auth = await plugin.auth.methods[0].authorize({ dash: "http://127.0.0.1:9392" })
check("authorize succeeds vs mock dash", auth?.type === "success",
  JSON.stringify(auth?.metadata))

// 7. pinned mode ignores engines discovered from the websocket
await plugin.auth.loader(async () => auth)
await sleep(1500)
const wsModels = await plugin.provider.models({ models: {} }, { auth })
check("pinned mode ignores stray ws engine", !wsModels["snapshot-model"],
  Object.keys(wsModels).join(","))
await plugin.dispose?.()

// 8. dash-only instance: websocket discovery + load reporting work
const plugin2 = await PLUGIN.server(input, {})
const auth2 = { metadata: { dash: "http://127.0.0.1:9392" } }
await plugin2.auth.loader(async () => auth2)
await sleep(2500)
const wsModels2 = await plugin2.provider.models({ models: {} }, { auth: auth2 })
check("ws snapshot model discovered", !!wsModels2["snapshot-model"],
  Object.keys(wsModels2).join(","))
const busy2 = loads.filter((l) => l["snapshot-model"] !== undefined).at(-1)
check("ws engine load reported (waiting=5 → 225)", busy2?.["snapshot-model"] === 225,
  JSON.stringify(busy2))
await plugin2.dispose?.()

// 9. account-scoped load reports + live queue tags
engineWaiting = 2
const loads3 = []
const tags3 = []
const input3 = {
  magpie: {
    load: (_p, loadsMap, opts) => loads3.push({ loads: loadsMap, account: opts?.account ?? null }),
    tag: (_p, tagMap) => tags3.push(tagMap),
    options: () => ({}),
    account: () => "acct-9",
  },
}
const plugin3 = await PLUGIN.server(input3, {
  engines: ["http://127.0.0.1:9391"],
  apiKey: "sk-engine",
  pollMs: 200,
})
await plugin3.auth.loader(async () => null) // registers the account key
let acctReport = null
for (let i = 0; i < 30 && !acctReport; i++) {
  await sleep(200)
  acctReport = loads3.find((c) => c.account === "acct-9" && c.loads["GLM-5.3-Flash"] === 150)
}
check("load reported account-scoped", !!acctReport,
  JSON.stringify(loads3.find((c) => c.account === "acct-9")?.loads))
let tagged = null
for (let i = 0; i < 30 && !tagged; i++) {
  tagged = tags3.find((t) => t["GLM-5.3-Flash"] === "queue 2")
  if (!tagged) await sleep(200)
}
check("live queue tag set (queue 2)", !!tagged, JSON.stringify(tags3.at(-1)))

// engine idle → the queue tag yields to the lanes-in-use tag (1 running of 4
// lanes on the mock /health); queue depth no longer shows when nothing waits
engineWaiting = 0
let tagLanes = false
for (let i = 0; i < 30 && !tagLanes; i++) {
  await sleep(200)
  tagLanes = tags3.at(-1)?.["GLM-5.3-Flash"] === "1/4"
}
check("queue tag yields to lanes when idle", tagLanes, JSON.stringify(tags3.at(-1)))
await plugin3.dispose?.()

// 10. lane-based (honest) load: 100 × (running + waiting) / slotsTotal
engineWaiting = 2 // running = 3, waiting = 2, lanes = 4 → 125
const loads4 = []
const input4 = {
  magpie: {
    load: (_p, loadsMap) => loads4.push(loadsMap),
    options: () => ({ honest_load: true }),
  },
}
const plugin4 = await PLUGIN.server(input4, {
  engines: ["http://127.0.0.1:9391"],
  apiKey: "sk-engine",
  pollMs: 200,
})
await plugin4.auth.loader(async () => null) // starts the pinned monitor
let honest = null
for (let i = 0; i < 30 && !honest; i++) {
  await sleep(200)
  honest = loads4.find((l) => l["GLM-5.3-Flash"] === 125)
}
check("lane-based load (5 of 4 lanes → 125)", !!honest, JSON.stringify(loads4.at(-1)))
await plugin4.dispose?.()

// 11. ws-less dash: REST snapshot fallback discovers the engine and reports load
const loads5 = []
const tags5 = []
const input5 = {
  magpie: {
    load: (_p, loadsMap) => loads5.push(loadsMap),
    tag: (_p, tagMap) => tags5.push(tagMap),
    options: () => ({}),
  },
}
const plugin5 = await PLUGIN.server(input5, {
  dash: "http://127.0.0.1:9394",
  pollMs: 300,
  retryMs: 200,
  maxRetryMs: 500,
  fetchTimeoutMs: 1500,
})
await plugin5.config({ provider: {} })
let restLoad = null
for (let i = 0; i < 40 && !restLoad; i++) {
  await sleep(250)
  restLoad = loads5.find((l) => l["rest-model"] === 125)
}
check("REST fallback reports load (waiting=1 → 125)", !!restLoad,
  JSON.stringify(loads5.at(-1)))
const restModels = await plugin5.provider.models({ models: {} })
check("REST fallback discovers the model", !!restModels["rest-model"],
  Object.keys(restModels).join(","))
check("REST fallback sets the queue tag", tags5.some((t) => t["rest-model"] === "queue 1"),
  JSON.stringify(tags5.at(-1)))
// the usage card reads the monitor's live state
const usage = await plugin5.auth.usage(async () => null)
check("usage hook answers a static plan with the fleet state as its window",
  usage?.plan === "local" && usage?.windows?.[0]?.display === "1 engine online · 0/4 lanes · 1 queued", JSON.stringify(usage))
await plugin5.dispose?.()

// 12. the snapshot's served model set beats the engine's whole /v1/models
//     list (llama-swap lists every configured model, loaded or not)
snapshot.sparks[0].llmPorts = [9395]
snapshot.sparks[0].metrics.llm = [{ port: 9395, available: true, modelId: "loaded-model", requestsWaiting: 0 }]
const plugin6 = await PLUGIN.server(input, {})
const auth6 = { metadata: { dash: "http://127.0.0.1:9392" } }
await plugin6.auth.loader(async () => auth6)
await sleep(2500)
const swapModels = await plugin6.provider.models({ models: {} }, { auth: auth6 })
check("snapshot model set beats /v1/models list",
  !!swapModels["loaded-model"] && !swapModels["swap-unloaded"],
  Object.keys(swapModels).join(","))
await plugin6.dispose?.()
snapshot.sparks[0].llmPorts = [8888]
snapshot.sparks[0].metrics.llm = [{ port: 8888, available: true, modelId: "snapshot-model", requestsWaiting: 5 }]

// 13. pure helpers
const { queueLoadOf, honestLoadOf, staleThresholdOf, tagOf } = _internal
check("queueLoadOf: 0 idle, depth past 100, capped",
  queueLoadOf(0) === 0 && queueLoadOf(2) === 150 && queueLoadOf(500) === 9999,
  `${queueLoadOf(0)} ${queueLoadOf(2)} ${queueLoadOf(500)}`)
check("honestLoadOf: lanes, clamped, null without lanes",
  honestLoadOf(3, 2, 4) === 125 && honestLoadOf(4, 3, 4) === 175 &&
    honestLoadOf(0, 0, 0) === null && honestLoadOf(2, 2, 1) === 400,
  `${honestLoadOf(3, 2, 4)} ${honestLoadOf(4, 3, 4)} ${honestLoadOf(0, 0, 0)}`)
check("staleThresholdOf: grows with the dash's refreshInterval",
  staleThresholdOf(20000, 1000) === 20000 && staleThresholdOf(20000, 30000) === 95000,
  `${staleThresholdOf(20000, 1000)} ${staleThresholdOf(20000, 30000)}`)
check("tagOf: engine count, all-queued depth, empty",
  tagOf([{ waiting: 3 }]) === "queue 3" &&
    tagOf([{ waiting: 0 }, { waiting: 3 }]) === "2×" &&
    tagOf([{ waiting: 3 }, { waiting: 5 }]) === "2× · queue 5" &&
    tagOf([]) === "",
  JSON.stringify([tagOf([{ waiting: 3 }]), tagOf([{ waiting: 0 }, { waiting: 3 }]), tagOf([{ waiting: 3 }, { waiting: 5 }])]))

// 14. (moved above: the usage hook runs while the monitor is alive)

// ---- verdict -------------------------------------------------------------

const failed = results.filter(([, ok]) => !ok)
console.log(`\n${TAG} ${results.length - failed.length}/${results.length} checks passed`)
for (const [name, ok, detail] of failed) {
  console.error(`${TAG} FAILED: ${name}   ${detail}`)
}
for (const s of wsSockets) { try { s.destroy() } catch { /* already */ } }
engine.closeAllConnections?.()
dash.closeAllConnections?.()
engine2.closeAllConnections?.()
dash2.closeAllConnections?.()
engine3.closeAllConnections?.()
engine.close()
dash.close()
engine2.close()
dash2.close()
engine3.close()
process.exit(failed.length ? 1 : 0)
