// The sign-in matrix: two fields (dash, engine), validation before saving,
// association check, dash-only servability check, oauth-shaped accounts.
// Run: node --test test/signin.test.mjs

import { test, afterEach } from "node:test"
import assert from "node:assert"
import { startEngine, startDash, spark, row, mockMagpie, cleanupAll } from "./helpers.mjs"

const { default: PLUGIN } = await import("../index.mjs")

const opts = (extra = {}) => ({ fetchTimeoutMs: 500, ...extra })
const livePlugins = []
const makePlugin = async (extra) => {
  const p = await PLUGIN.server(mockMagpie().input, opts(extra))
  livePlugins.push(p)
  return p
}
afterEach(async () => {
  for (const p of livePlugins.splice(0)) { try { await p.dispose?.() } catch { /* already */ } }
  await cleanupAll()
})

const authorize = (plugin, inputs) => plugin.auth.methods[0].authorize(inputs)

const engineUrl = (engine) => `http://localhost:${engine.port}` // renamed host: never equals the dash-derived 127.0.0.1

test("prompts: two fields, both optional, URLs validated", async () => {
  const plugin = await makePlugin()
  const prompts = plugin.auth.methods[0].prompts
  assert.equal(prompts.length, 2)
  assert.deepEqual(prompts.map((p) => p.key), ["dash", "engine"])
  for (const p of prompts) {
    assert.equal(p.validate(""), undefined, `${p.key}: empty allowed`)
    assert.equal(p.validate("   "), undefined, `${p.key}: blank allowed`)
    assert.notEqual(p.validate("not a url"), undefined, `${p.key}: junk rejected`)
  }
})

test("both fields empty → failed", async () => {
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: "", engine: "" })
  assert.equal(res.type, "failed")
})

test("dash only, healthy dash → success, oauth-shaped account", async () => {
  const engine = await startEngine()
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [engine.port], rows: [row({ port: engine.port, modelId: "model-1" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: "" })
  assert.equal(res.type, "success")
  assert.equal(typeof res.refresh, "string", "account stored as oauth, not an api key")
  assert.equal(res.accountId, `127.0.0.1:${dash.port}`)
  assert.equal(res.metadata.dash, dash.base)
  assert.equal(res.metadata.engine, undefined)
})

test("dash only, dash unreachable → failed", async () => {
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: "http://127.0.0.1:1", engine: "" })
  assert.equal(res.type, "failed")
  assert.match(res.error, /did not answer/)
})

test("dash only, bearer dash without token → failed", async () => {
  const dash = await startDash({ authMode: "bearer", token: "t-1" })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.base, engine: "" })
  assert.equal(res.type, "failed")
  assert.match(res.error, /token/)
})

test("engine only → success, engine metadata saved (base, key, /v1 stripped)", async () => {
  const engine = await startEngine({ apiKey: "sk-1", models: [{ id: "X" }] })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: "", engine: `${engine.base}/v1?token=sk-1` })
  assert.equal(res.type, "success")
  assert.equal(typeof res.refresh, "string")
  assert.equal(res.accountId, `127.0.0.1:${engine.port}`)
  assert.equal(res.metadata.engine, engine.base, "/v1 stripped, token stripped")
  assert.equal(res.metadata.engineKey, "sk-1")
})

test("engine only, engine unreachable → failed", async () => {
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: "", engine: "http://127.0.0.1:1" })
  assert.equal(res.type, "failed")
  assert.match(res.error, /engine/)
})

test("engine only, wrong key → failed", async () => {
  const engine = await startEngine({ apiKey: "sk-1" })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: "", engine: `${engine.base}?token=wrong` })
  assert.equal(res.type, "failed")
})

test("dash + engine, exact address match → success", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [engine.port], rows: [row({ port: engine.port, modelId: "X" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: engine.base })
  assert.equal(res.type, "success")
  assert.equal(res.metadata.engine, engine.base)
})

test("dash + engine, unique model match through a renamed host → success", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [spark({ id: "u1", lanIp: "10.9.9.9", ports: [engine.port], rows: [row({ port: engine.port, modelId: "X" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: engineUrl(engine) })
  assert.equal(res.type, "success")
  assert.equal(res.metadata.engine, `http://localhost:${engine.port}`)
})

test("dash + engine, zero association → failed with the reason", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const other = await startEngine({ models: [{ id: "Y" }] })
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [other.port], rows: [row({ port: other.port, modelId: "Y" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: engineUrl(engine) })
  assert.equal(res.type, "failed")
  assert.match(res.error, /no engine/i)
  assert.match(res.error, /matching/i)
})

test("dash + engine, ambiguous (two rows, same model) → success, not a failure", async () => {
  const a = await startEngine({ models: [{ id: "X" }] })
  const b = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({
    sparks: [
      spark({ id: "u1", isLocal: true, ports: [a.port], rows: [row({ port: a.port, modelId: "X" })] }),
      spark({ id: "u2", isLocal: true, ports: [b.port], rows: [row({ port: b.port, modelId: "X" })] }),
    ],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: engineUrl(a) })
  assert.equal(res.type, "success")
})

test("dash + engine, dash without REST endpoints → checks skipped, success", async () => {
  const engine = await startEngine({ models: [{ id: "X" }] })
  const dash = await startDash({ rest: false, sparks: [] })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: engineUrl(engine) })
  assert.equal(res.type, "success")
})

test("dash only, all reported engines unreachable → failed, told to fill the engine field", async () => {
  const dash = await startDash({
    sparks: [spark({ id: "u1", isLocal: true, ports: [59999], rows: [row({ port: 59999, modelId: "X" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: "" })
  assert.equal(res.type, "failed")
  assert.match(res.error, /engine/i)
  assert.match(res.error, /reach|can't|cannot/i)
})

test("dash only, dash reports no engines → failed", async () => {
  const dash = await startDash({ sparks: [spark({ id: "u1", isLocal: true, ports: [8888], rows: [] })] })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: "" })
  assert.equal(res.type, "failed")
  assert.match(res.error, /no engines/i)
})

test("dash only, one reachable engine → success", async () => {
  const engine = await startEngine()
  const dash = await startDash({
    sparks: [spark({ id: "u1", lanIp: "127.0.0.1", ports: [engine.port], rows: [row({ port: engine.port, modelId: "model-1" })] })],
  })
  const plugin = await makePlugin()
  const res = await authorize(plugin, { dash: dash.url, engine: "" })
  assert.equal(res.type, "success")
})
