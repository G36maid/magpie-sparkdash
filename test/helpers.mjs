// Shared in-process mocks for the .test.mjs suites: an OpenAI-compatible
// engine and a sparkDash (health + ws snapshot + REST snapshot).
// Every server listens on an ephemeral port; every handle registers itself
// so cleanupAll() can shut the process down after each test.

import http from "node:http"
import { createHash } from "node:crypto"

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

const json = (res, body) =>
  res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(body))

const listen = (server) =>
  new Promise((r) => { server.listen(0, "127.0.0.1", r) })

const registry = []
export const cleanupAll = async () => {
  const handles = registry.splice(0)
  for (const h of handles) {
    try { await h.close() } catch { /* already */ }
  }
}

// Wait until fn() returns truthy, bounded by attempts.
export const eventually = async (fn, { attempts = 100, gap = 100 } = {}) => {
  for (let i = 0; i < attempts; i++) {
    const v = await fn()
    if (v) return v
    await sleep(gap)
  }
  return null
}

// ---- engine mock ---------------------------------------------------------

export async function startEngine({
  models,
  waiting = 0,
  running,
  slotsTotal,
  contextLength = 131072,
  apiKey,
  fail = false,
  failHealth = false, // /health away, /v1/models fine: TensorFold restarting
  noHealth = false, // vLLM shape: no /health with a queue gauge
} = {}) {
  const state = { waiting, running, slotsTotal, models: models ?? [{ id: "model-1" }], failHealth }
  const requests = []
  const server = http.createServer((req, res) => {
    const auth = req.headers.authorization
    requests.push({ url: req.url, auth })
    if (fail) { res.destroy(); return }
    if (apiKey && auth !== `Bearer ${apiKey}`) { res.writeHead(401).end(); return }
    if (req.url === "/v1/models") {
      return json(res, { data: state.models.map((m) => (typeof m === "string" ? { id: m } : m)) })
    }
    if (req.url === "/health") {
      if (state.failHealth) { res.destroy(); return }
      if (noHealth) return res.writeHead(404).end()
      return json(res, {
        ok: true,
        contextLength,
        ...(state.slotsTotal != null ? { slotsTotal: state.slotsTotal } : {}),
        live: {
          waiting: state.waiting,
          connections: state.running ?? state.waiting + 1,
        },
      })
    }
    return json(res, { echo: req.url, via: "engine" })
  })
  await listen(server)
  const port = server.address().port
  const handle = {
    server,
    port,
    requests,
    base: `http://127.0.0.1:${port}`,
    url: `http://127.0.0.1:${port}${apiKey ? `?token=${encodeURIComponent(apiKey)}` : ""}`,
    set: (patch) => Object.assign(state, patch),
    close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r) }),
  }
  registry.push(handle)
  return handle
}

// ---- sparkDash mock ------------------------------------------------------

// One LLM metrics row on a spark entry.
export const row = ({
  port,
  modelId,
  models = [],
  available = true,
  requestsWaiting = 0,
  requestsRunning,
  slotsTotal,
  backend = "tensorfold",
} = {}) => ({
  port, modelId, models, available, requestsWaiting,
  ...(requestsRunning != null ? { requestsRunning } : {}),
  ...(slotsTotal != null ? { slotsTotal } : {}),
  backend,
})

// One spark snapshot entry.
export const spark = ({ id, online = true, isLocal = false, lanIp, role, ports = [8888], rows: llmRows }) => ({
  id,
  name: id,
  online,
  isLocal,
  ...(lanIp != null ? { lanIp } : {}),
  ...(role != null ? { role } : {}),
  llmPorts: ports,
  metrics: { llm: llmRows ?? [row({ port: ports[0] })] },
})

export async function startDash({
  sparks = [],
  authMode = "loopback-open",
  version = "2.91.0",
  rest = true,
  token,
} = {}) {
  let current = sparks
  const sockets = new Set()
  const snapshot = () => JSON.stringify({ type: "snapshot", sparks: current, refreshInterval: 1000 })

  const server = http.createServer((req, res) => {
    if (req.url === "/api/health") {
      // Real sparkDash answers the health probe before the token gate: the
      // sign-in reads authMode from it to say what is missing.
      return json(res, { ok: true, version, authMode })
    }
    if (token && req.headers.authorization !== `Bearer ${token}`) {
      res.writeHead(401).end()
      return
    }
    if (!rest) {
      return res.writeHead(404).end()
    }
    if (req.url === "/api/sparks") {
      return json(res, { sparks: current.map((s) => ({ id: s.id, isLocal: s.isLocal, lanIp: s.lanIp, llmPorts: s.llmPorts })) })
    }
    const m = /^\/api\/sparks\/([^/]+)\/metrics$/.exec(req.url)
    if (m) {
      const s = current.find((x) => x.id === decodeURIComponent(m[1]))
      if (!s) return res.writeHead(404).end()
      return json(res, s)
    }
    return res.writeHead(404).end()
  })

  const push = () => {
    const payload = Buffer.from(snapshot())
    let header
    if (payload.length <= 125) {
      header = Buffer.from([0x81, payload.length])
    } else {
      header = Buffer.alloc(4)
      header[0] = 0x81
      header[1] = 126
      header.writeUInt16BE(payload.length, 2)
    }
    for (const s of sockets) {
      try { s.write(Buffer.concat([header, payload])) } catch { /* gone */ }
    }
  }

  server.on("upgrade", (req, socket) => {
    const accept = createHash("sha1")
      .update(req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
      .digest("base64")
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
      "Upgrade: websocket\r\n" +
      "Connection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
    )
    sockets.add(socket)
    socket.on("close", () => sockets.delete(socket))
    push()
  })

  await listen(server)
  const port = server.address().port
  const handle = {
    server,
    port,
    base: `http://127.0.0.1:${port}`,
    url: `http://127.0.0.1:${port}${token ? `?token=${encodeURIComponent(token)}` : ""}`,
    setSparks: (next) => { current = next; push() },
    push,
    close: () => new Promise((r) => {
      for (const s of sockets) { try { s.destroy() } catch { /* gone */ } }
      server.closeAllConnections?.()
      server.close(r)
    }),
  }
  registry.push(handle)
  return handle
}

// ---- magpie input mock ---------------------------------------------------

export const mockMagpie = () => {
  const loads = []
  const tags = []
  let accountKey = null
  const input = {
    magpie: {
      load: (_provider, loadsMap, opts) => loads.push({ loads: loadsMap, account: opts?.account ?? null }),
      tag: (_provider, tagMap) => tags.push(tagMap),
      options: () => ({}),
      account: () => accountKey,
    },
  }
  return {
    input,
    loads,
    tags,
    setAccount: (k) => { accountKey = k },
    // The last load payload for a model (undefined = never reported).
    lastLoadFor: (model) => {
      for (let i = loads.length - 1; i >= 0; i--) {
        const v = loads[i].loads[model]
        if (v !== undefined) return v
      }
      return undefined
    },
  }
}
