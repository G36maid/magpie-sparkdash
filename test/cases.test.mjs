// The runtime cases, one discussion case per test: engine accounts forward
// without choosing, the three-layer load association (address, model, /health),
// worker units skipped, dash placement, dash-only multi-engine legacy, min
// aggregation, tags with lanes, the status card, concurrency declaration,
// and multi-instance isolation.
// Run: node --test test/cases.test.mjs

import { test, afterEach } from "node:test"
import assert from "node:assert"
import { startEngine, startDash, spark, row, mockMagpie, eventually, cleanupAll } from "./helpers.mjs"

const { default: PLUGIN } = await import("../index.mjs")

const opts = (extra = {}) => ({ pollMs: 150, retryMs: 150, fetchTimeoutMs: 600, ...extra })
const livePlugins = []
const makePlugin = async (input, extra) => {
  const p = await PLUGIN.server(input, opts(extra))
  livePlugins.push(p)
  return p
}
afterEach(async () => {
  for (const p of livePlugins.splice(0)) { try { await p.dispose?.() } catch { /* already */ } }
  await cleanupAll()
})

// The account shape authorize() saves, for driving the runtime directly.
const account = (dash, engine, engineKey) => ({
  type: "oauth",
  refresh: "sparkdash",
  access: "sparkdash",
  accountId: (dash ?? engine).replace(/^https?:\/\//, ""),
  metadata: {
    ...(dash ? { dash } : {}),
    ...(engine ? { engine } : {}),
    ...(engineKey ? { engineKey } : {}),
  },
})

const chat = (model) => ({
  method: "POST",
  headers: { authorization: "Bearer sparkdash", "content-type": "application/json" },
  body: JSON.stringify({ model, messages: [] }),
})

// ---------------------------------------------------------------------------
// Case: dash + engine (the main line) — forwarding, models, load association.

test("main line: requests are forwarded to the account's engine URL, models from its /v1/models", async () => {
  const target = await startEngine({ models: [{ id: "X" }] })   // the account's engine (renamed URL)
  const decoy = await startEngine({ models: [{ id: "X" }] })    // what the dash reports (different address)
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [decoy.port], rows: [row({ port: decoy.port, modelId: "X", requestsWaiting: 2 })] })],
  })
  const magpie = mockMagpie()
  magpie.setAccount("acct-1")
  const plugin = await makePlugin(magpie.input)
  const auth = account(dash.base, `http://localhost:${target.port}`)

  const loader = await plugin.auth.loader(async () => auth)
  await plugin.provider.models({ models: {} }, { auth }) // wait for the engine's discovery
  const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
  const body = await res.json()
  assert.equal(body.echo, "/v1/chat/completions")
  assert.ok(target.requests.some((r) => r.url === "/v1/chat/completions"), "sent to the account's engine")
  assert.ok(!decoy.requests.some((r) => r.url === "/v1/chat/completions"), "never sent to the dash-reported address")

  const models = await plugin.provider.models({ models: {} }, { auth })
  assert.ok(models.X, "models come from the engine's /v1/models")
})

test("main line: engine key from ?token= rides as the Bearer to the engine", async () => {
  const target = await startEngine({ apiKey: "sk-1", models: [{ id: "X" }] })
  const dash = await startDash({ sparks: [spark({ id: "u1", isLocal: true, rows: [row({ port: 8888, modelId: "X" })] })] })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const loader = await plugin.auth.loader(async () => account(dash.base, target.base, "sk-1"))
  await plugin.provider.models({ models: {} }, { auth: account(dash.base, target.base, "sk-1") })
  const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
  assert.equal(res.status, 200)
})

test("load association layer 1: engine URL matches the dash row by host:port", async () => {
  const a = await startEngine({ models: [{ id: "X" }] })
  const b = await startEngine({ models: [{ id: "Y" }], noHealth: true }) // vLLM shape: the dash row is the only queue source
  const c = await startEngine({ models: [{ id: "Z" }] })
  const dash = await startDash({
    sparks: [
      spark({ id: "u1", lanIp: "127.0.0.1", ports: [a.port], rows: [row({ port: a.port, modelId: "X", requestsWaiting: 2 })] }),
      spark({ id: "u2", lanIp: "127.0.0.1", ports: [b.port], rows: [row({ port: b.port, modelId: "Y", requestsWaiting: 0 })] }),
      spark({ id: "u3", lanIp: "127.0.0.1", ports: [c.port], rows: [row({ port: c.port, modelId: "Z", requestsWaiting: 4 })] }),
    ],
  })
  const magpie = mockMagpie()
  magpie.setAccount("acct-2")
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, b.base)) // account for engine B

  await eventually(() => magpie.lastLoadFor("Y") !== undefined)
  assert.equal(magpie.lastLoadFor("Y"), 0, "engine B's row (waiting 0), not the neighbors'")
})

test("load association layer 2: renamed URL matches by unique model", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], noHealth: true }) // vLLM shape: the dash row is the only queue source
  const other = await startEngine({ models: [{ id: "Y" }] })
  const dash = await startDash({
    sparks: [
      spark({ id: "u1", lanIp: "10.9.9.9", ports: [8888], rows: [row({ port: 8888, modelId: "X", requestsWaiting: 3 })] }),
      spark({ id: "u2", lanIp: "10.9.9.8", ports: [other.port], rows: [row({ port: other.port, modelId: "Y", requestsWaiting: 0 })] }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, `http://localhost:${engine.port}`))

  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 175, "100 + 25×3 from the row reporting X")
})

test("load priority: the engine's own /health waiting beats the dash row", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], waiting: 2 }) // own /health: waiting 2
  const dash = await startDash({
    sparks: [spark({ id: "u1", lanIp: "10.9.9.9", ports: [8888], rows: [row({ port: 8888, modelId: "X", requestsWaiting: 5 })] })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, `http://localhost:${engine.port}`))

  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 150, "own /health (waiting 2 → 150), not the dash row (waiting 5 → 225)")
})

test("load association, ambiguous: same model on two rows → min", async () => {
  const busy = await startEngine({ models: [{ id: "X" }] })
  const idle = await startEngine({ models: [{ id: "X" }] })
  const engine = await startEngine({ models: [{ id: "X" }], noHealth: true }) // vLLM shape: the dash rows are the only queue source
  const dash = await startDash({
    sparks: [
      spark({ id: "u1", lanIp: "10.0.0.1", ports: [busy.port], rows: [row({ port: busy.port, modelId: "X", requestsWaiting: 5 })] }),
      spark({ id: "u2", lanIp: "10.0.0.2", ports: [idle.port], rows: [row({ port: idle.port, modelId: "X", requestsWaiting: 0 })] }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, `http://localhost:${engine.port}`))

  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 0, "min(225, 0) — one idle row keeps the model free")
})

test("load association: an exact model-set row beats a partial-overlap row", async () => {
  const engine = await startEngine({ models: [{ id: "X" }, { id: "Y" }], noHealth: true }) // vLLM shape: the dash rows are the only queue source
  const dash = await startDash({
    sparks: [
      spark({ id: "u1", lanIp: "10.0.0.1", ports: [8888], rows: [row({ port: 8888, modelId: "X", models: ["X", "Y"], requestsWaiting: 5 })] }),
      spark({ id: "u2", lanIp: "10.0.0.2", ports: [8889], rows: [row({ port: 8889, modelId: "X", requestsWaiting: 0 })] }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, `http://localhost:${engine.port}`))

  await eventually(() => magpie.lastLoadFor("Y") !== undefined)
  assert.equal(magpie.lastLoadFor("Y"), 225, "the [X,Y] row is this engine's, not a min with the X-only row")
})

test("engine away → the plugin answers 503, magpie fails over", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({ sparks: [] })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const loader = await plugin.auth.loader(async () => account(dash.base, engine.base))
  await engine.close()
  await eventually(async () => {
    const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
    return res.status === 503 ? res : null
  })
})

test("engine-only account: models and load from the engine's own /health", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], waiting: 2 })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const auth = account(null, engine.base)
  await plugin.auth.loader(async () => auth)

  const models = await plugin.provider.models({ models: {} }, { auth })
  assert.ok(models.X)
  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 150)
})

// ---------------------------------------------------------------------------
// Case: head + worker (tp=2) — workers never become engines.

test("head + worker: the engine appears once, on the head", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [
      spark({ id: "head", isLocal: true, ports: [engine.port], rows: [row({ port: engine.port, modelId: "X", requestsWaiting: 2 })] }),
      spark({ id: "worker", role: "worker", lanIp: "10.0.0.2", ports: [] }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const auth = account(dash.base)
  const loader = await plugin.auth.loader(async () => auth)

  const models = await plugin.provider.models({ models: {} }, { auth })
  assert.deepEqual(Object.keys(models), ["X"], "one engine, one model")
  const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
  assert.equal((await res.json()).echo, "/v1/chat/completions")
})

test("defensive: a worker unit carrying a full LLM row is skipped", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [
      // head busy, worker's phantom row idle: without the role skip, the pick
      // would prefer the phantom (fewest waiting) and the fetch would die on
      // 127.0.0.2 — nothing listens there.
      spark({ id: "head", isLocal: true, ports: [engine.port], rows: [row({ port: engine.port, modelId: "X", requestsWaiting: 2 })] }),
      spark({
        id: "worker", role: "worker", lanIp: "127.0.0.2", ports: [engine.port],
        rows: [row({ port: engine.port, modelId: "X", requestsWaiting: 0 })],
      }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const loader = await plugin.auth.loader(async () => account(dash.base))
  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 150, "the load is the head's queue alone (waiting 2), never the phantom row's 0")
  for (let i = 0; i < 4; i++) {
    const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
    assert.equal(res.status, 200, `fetch ${i}: never routed to the phantom worker engine`)
  }
})

// ---------------------------------------------------------------------------
// Case: the dash runs anywhere.

test("dash on the worker: the engine's address is the head's lanIp", async () => {
  const head = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [
      spark({ id: "worker", isLocal: true, ports: [] }),
      spark({ id: "head", lanIp: "127.0.0.1", ports: [head.port], rows: [row({ port: head.port, modelId: "X", requestsWaiting: 2 })] }),
    ],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const auth = account(dash.base)
  const loader = await plugin.auth.loader(async () => auth)
  await plugin.provider.models({ models: {} }, { auth }) // wait for discovery
  const res = await loader.fetch("http://placeholder/v1/chat/completions", chat("X"))
  assert.ok(head.requests.some((r) => r.url === "/v1/chat/completions"), "routed via the head's lanIp")
  await eventually(() => magpie.lastLoadFor("X") !== undefined)
  assert.equal(magpie.lastLoadFor("X"), 150)
})

test("remote unit without lanIp → no engine, no crash", async () => {
  const dash = await startDash({
    sparks: [spark({ id: "u1", ports: [8888], rows: [row({ port: 8888, modelId: "X" })] })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base))
  const models = await plugin.provider.models({ models: {} }, { auth: account(dash.base) })
  assert.equal(Object.keys(models).length, 0)
})

// ---------------------------------------------------------------------------
// Case: one machine, several engines / models (dash-only legacy, locked).

test("dash only: two ports, two models, independent loads", async () => {
  const a = await startEngine({ models: [{ id: "S1" }, { id: "S2" }] })
  const b = await startEngine({ models: [{ id: "T1" }] })
  const dash = await startDash({
    sparks: [spark({
      id: "u1", isLocal: true, ports: [a.port, b.port],
      rows: [
        row({ port: a.port, modelId: "S1", models: ["S1", "S2"], requestsWaiting: 2 }),
        row({ port: b.port, modelId: "T1", requestsWaiting: 0 }),
      ],
    })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base))

  await eventually(() => magpie.lastLoadFor("T1") !== undefined)
  assert.equal(magpie.lastLoadFor("S1"), 150, "same row as S2 — one queue")
  assert.equal(magpie.lastLoadFor("S2"), 150)
  assert.equal(magpie.lastLoadFor("T1"), 0, "the other engine's queue is independent")
})

test("dash only: one model on two ports → min, tag 2×", async () => {
  const a = await startEngine({ models: [{ id: "S1" }] })
  const c = await startEngine({ models: [{ id: "S1" }] })
  const dash = await startDash({
    sparks: [spark({
      id: "u1", isLocal: true, ports: [a.port, c.port],
      rows: [
        row({ port: a.port, modelId: "S1", requestsWaiting: 3 }),
        row({ port: c.port, modelId: "S1", requestsWaiting: 0 }),
      ],
    })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base))

  await eventually(() => magpie.lastLoadFor("S1") !== undefined)
  assert.equal(magpie.lastLoadFor("S1"), 0, "one idle engine keeps the model free")
  await eventually(() => magpie.tags.some((t) => t.S1 === "2×"))
})

// ---------------------------------------------------------------------------
// Utilization display and the status card.

test("tag shows lanes in use; queue depth takes priority", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], waiting: 0, running: 1, slotsTotal: 4 })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(null, engine.base))

  assert.ok(
    await eventually(() => magpie.tags.some((t) => t.X === "1/4")),
    "tag shows lanes in use while active",
  )
  engine.set({ waiting: 2 })
  assert.ok(
    await eventually(() => magpie.tags.some((t) => t.X === "queue 2"), { attempts: 200 }),
    "queue depth takes priority over lanes",
  )
})

test("status card: a static plan, the live fleet state as a text window", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], waiting: 2, running: 1, slotsTotal: 4 })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const auth = account(null, engine.base)
  await plugin.auth.loader(async () => auth)
  await eventually(() => magpie.lastLoadFor("X") !== undefined)

  const usage = await plugin.auth.usage(async () => auth)
  assert.equal(usage.plan, "local")
  assert.equal(usage.windows.length, 1)
  assert.match(usage.windows[0].display, /1 engine online/)
  assert.match(usage.windows[0].display, /1\/4 lanes/)
  assert.match(usage.windows[0].display, /2 queued/)
})

test("status card: the fleet window says why there is nothing to say", async () => {
  // a dash that answers, reporting engines this machine cannot reach
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [59998], rows: [row({ port: 59998, modelId: "X" })] })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  const auth = account(dash.base)
  await plugin.auth.loader(async () => auth)

  const usage = await plugin.auth.usage(async () => auth)
  assert.equal(usage.plan, "local")
  assert.match(usage.windows[0].display, /no engine reachable/)
})

// ---------------------------------------------------------------------------
// Concurrency: declared only when asked.

test("concurrency: no declaration by default; the option declares it", async () => {
  const bare = await makePlugin(mockMagpie().input)
  assert.equal("maxConcurrency" in bare.auth, false, "the engine is its own admission; magpie needs no cap")

  const capped = await makePlugin(mockMagpie().input, { concurrency: 6 })
  assert.equal(capped.auth.maxConcurrency, 6)
})

// ---------------------------------------------------------------------------
// Multi-magpie isolation.

test("two magpie instances are fully isolated", async () => {
  const engineA = await startEngine({ models: [{ id: "X" }], waiting: 2 })
  const engineB = await startEngine({ models: [{ id: "Y" }], waiting: 0 })
  const dashA = await startDash({ sparks: [spark({ id: "u1", isLocal: true, ports: [engineA.port], rows: [row({ port: engineA.port, modelId: "X", requestsWaiting: 2 })] })] })
  const dashB = await startDash({ sparks: [spark({ id: "u1", isLocal: true, ports: [engineB.port], rows: [row({ port: engineB.port, modelId: "Y", requestsWaiting: 0 })] })] })

  const magpieA = mockMagpie()
  const magpieB = mockMagpie()
  const pluginA = await makePlugin(magpieA.input)
  const pluginB = await makePlugin(magpieB.input)
  await pluginA.auth.loader(async () => account(dashA.base))
  await pluginB.auth.loader(async () => account(dashB.base))

  await eventually(() => magpieA.lastLoadFor("X") !== undefined)
  await eventually(() => magpieB.lastLoadFor("Y") !== undefined)
  assert.equal(magpieA.lastLoadFor("X"), 150)
  assert.equal(magpieB.lastLoadFor("Y"), 0)
  assert.equal(magpieA.lastLoadFor("Y"), undefined, "instance A never reports B's fleet")
  assert.equal(magpieB.lastLoadFor("X"), undefined, "instance B never reports A's fleet")
})

// ---------------------------------------------------------------------------
// Fleet drift after sign-in: the association follows the snapshot.

test("post-sign-in drift: the association follows the snapshot", async () => {
  const engine = await startEngine({ models: [{ id: "X" }], noHealth: true })
  const dash = await startDash({
    sparks: [spark({ id: "u1", lanIp: "10.9.9.9", ports: [8888], rows: [row({ port: 8888, modelId: "X", requestsWaiting: 5 })] })],
  })
  const magpie = mockMagpie()
  const plugin = await makePlugin(magpie.input)
  await plugin.auth.loader(async () => account(dash.base, `http://localhost:${engine.port}`))
  await eventually(() => magpie.lastLoadFor("X") === 225) // matched while the dash reports X

  // The fleet changes after sign-in: the dash stops reporting X — the report
  // is retracted (fail-open: magpie keeps its place, no stale number).
  dash.setSparks([spark({ id: "u1", lanIp: "10.9.9.9", ports: [8888], rows: [row({ port: 8888, modelId: "OTHER", requestsWaiting: 9 })] })])
  await eventually(() => magpie.lastLoadFor("X") === null)
})
