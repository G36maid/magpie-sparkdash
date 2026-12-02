// Smoke test: no dependencies, runs against two in-process mock servers.
//   node test/smoke.mjs
//
// It stands up one OpenAI-compatible engine (models / health / echo) and one
// sparkDash (/api/health + a hand-rolled /ws that pushes a snapshot), then
// drives the plugin the way magpie does: config → models → load reports →
// fetch routing → sign-in authorize → websocket discovery.

import http from "node:http"
import { createHash } from "node:crypto"
import assert from "node:assert"

const PLUGIN = (await import("../index.mjs")).default

const TAG = "[smoke]"
const results = []
const check = (name, ok, detail = "") => {
  results.push([name, ok, detail])
  console.log(`${ok ? "PASS" : "FAIL"}  ${name}   ${detail}`)
}

// ---- mocks ---------------------------------------------------------------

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
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(modelsBody))
  } else if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
      ok: true,
      contextLength: 131072,
      live: { waiting: engineWaiting, connections: engineWaiting + 1 },
    }))
  } else {
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ echo: req.url }))
  }
})

let wsSockets = new Set()
const dash = http.createServer((req, res) => {
  if (req.url === "/api/health") {
    res.writeHead(200, { "content-type": "application/json" })
      .end(JSON.stringify({ ok: true, version: "2.91.0", authMode: "loopback-open" }))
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

// 1. config hook discovers the pinned engines' models
const plugin = await PLUGIN.server(input, {
  engines: ["http://127.0.0.1:9391"],
  apiKey: "sk-engine",
})
for (let i = 0; i < 20; i++) {
  const cfg = { provider: {} }
  await plugin.config(cfg)
  if (Object.keys(cfg.provider.sparkdash?.models ?? {}).length >= 2) {
    check("config models discovered", true, "2 models")
    break
  }
  await new Promise((r) => setTimeout(r, 250))
}

// 2. provider.models lists them, with capabilities from /v1/models
const models = await plugin.provider.models({ models: {} })
check("provider.models lists engines' models",
  Object.keys(models).join(",") === "GLM-5.3-Flash,GLM-5.3-Flash-2B",
  Object.keys(models).join(","))
check("reasoning capability picked up", models["GLM-5.3-Flash"]?.reasoning === true,
  String(models["GLM-5.3-Flash"]?.reasoning))

// 3. load report: waiting=2 → busy
const busy = loads.at(-1)
check("load report busy (waiting>0)", busy?.["GLM-5.3-Flash"] === 100, JSON.stringify(busy))

// 4. engine goes idle → next poll flips the report to free
engineWaiting = 0
let flipped = false
for (let i = 0; i < 15 && !flipped; i++) {
  await new Promise((r) => setTimeout(r, 1000))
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
await new Promise((r) => setTimeout(r, 1500))
const wsModels = await plugin.provider.models({ models: {} }, { auth })
check("pinned mode ignores stray ws engine", !wsModels["snapshot-model"],
  Object.keys(wsModels).join(","))
await plugin.dispose?.()

// 8. dash-only instance: websocket discovery + load reporting work
const plugin2 = await PLUGIN.server(input, {})
const auth2 = { metadata: { dash: "http://127.0.0.1:9392" } }
await plugin2.auth.loader(async () => auth2)
await new Promise((r) => setTimeout(r, 2500))
const wsModels2 = await plugin2.provider.models({ models: {} }, { auth: auth2 })
check("ws snapshot model discovered", !!wsModels2["snapshot-model"],
  Object.keys(wsModels2).join(","))
const busy2 = loads.filter((l) => l["snapshot-model"] !== undefined).at(-1)
check("ws engine load reported (waiting=5 → busy)", busy2?.["snapshot-model"] === 100,
  JSON.stringify(busy2))
await plugin2.dispose?.()

// ---- verdict -------------------------------------------------------------

const failed = results.filter(([, ok]) => !ok)
console.log(`\n${TAG} ${results.length - failed.length}/${results.length} checks passed`)
for (const [name, ok, detail] of failed) {
  console.error(`${TAG} FAILED: ${name}   ${detail}`)
}
engine.closeAllConnections?.()
dash.closeAllConnections?.()
engine.close()
dash.close()
process.exit(failed.length ? 1 : 0)
