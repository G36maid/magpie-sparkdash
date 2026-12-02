# magpie-sparkdash

A [magpie](https://github.com/yetone/magpie) plugin provider fed by
[sparkDash](https://github.com/MiaAI-Lab/sparkDash): point it at your
sparkDash dashboard and your DGX Spark fleet's local engines become magpie
models — **with live queue-depth load reporting**, so magpie stops standing
in an engine's queue when other clients have filled it.

Give it one thing — where sparkDash is. Sign in once in magpie (the
prompt asks for the address, no key), or set it in the plugin options:

```bash
magpie plugin add github:G36maid/magpie-sparkdash
magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
```

Everything else is discovered from sparkDash itself: the units online, the
LLM engine ports each one monitors, each engine's model id(s) and context
length. Models are served as `sparkdash/<model>` by one provider for the
whole fleet, with each model's `reasoning` and `tool_call` flags read from
the engine's own `/v1/models` capabilities.

## Why

A local engine queues requests once its slots are full. If some clients
bypass magpie and hit the engine directly (a local job, a notebook, a
friend's script), magpie's requests silently land in that queue and every
"fast local model" turn waits minutes. magpie has the fix built in —
**Busy models last**: a plugin can report each model's load, and candidates
whose load is over the threshold are routed behind the ready ones.

This plugin is the sensor: it watches sparkDash's websocket (1 Hz
snapshots carry `requestsWaiting` per engine port) and reports
`load = 100` while an engine's queue is non-empty, `0` while it is empty.
The report is re-sent as a heartbeat every two minutes even when nothing
changes, well inside magpie's five-minute load TTL. Pair it with magpie's
**Busy models last** setting (any threshold 1–99 works; 50 is a good
default):

| engine queue | load reported | routing |
|---|---|---|
| empty | 0 | spark leads, as usual |
| queueing | 100 | cloud candidates lead, at once |
| queue empties | 0 | spark leads again, next turn |

Nothing is rejected and the engine is never touched: local-only jobs that
*want* to queue keep queueing exactly as before. When both sparkDash and
the engines are unreachable, the plugin retracts its reports and magpie
routes as it would without it (fail-open). magpie's group setting
`firstToken` (e.g. 120–150 s) still makes a good fuse for a hung engine.

## Compatibility

Built and tested against **sparkDash 2.91** (the current upstream, MiaAI-Lab/sparkDash). The fields and routes it reads all exist since:

| what the plugin reads | in sparkDash since |
|---|---|
| unit snapshots' `lanIp` and per-port `metrics.llm` | 1.0 |
| `llmPorts` — several LLM ports on one unit | 1.0.5 |
| queue depth `metrics.llm[].requestsWaiting` (vLLM, SGLang) | 1.1.5 / 1.4.5 |
| `llmApiKeyPorts` — per-port API-key gateways (optional read) | 1.4.4 |
| TensorFold queue depth (`live.waiting`) | 1.9.0 |
| `/api/health` with `authMode` — the sign-in check | 1.8.6 (first tagged release with it: 2.31.0) |

In practice: **sparkDash ≥ 2.31** signs in and reports load. An older dash without `/api/health` fails the sign-in check with a clear message. A token-protected dash needs `SPARKDASH_TOKEN`, and its WebSocket accepts the token as `?token=…`, which is how this plugin sends it (a browser socket cannot set headers — the same reason sparkDash reads the query parameter).

The four `/api/health` `authMode` values map to sign-in like this: `loopback-open` (dash on 127.0.0.1, no token) signs in only from the dash's own machine; `open-remote` (remote bind, tokenless allowed) needs no token; `bearer` needs one, as `?token=…` or the `token` option; `required-missing` (remote bind with no token configured — the dash refuses everything) is reported at sign-in with the fix spelled out.

No minimum is stated for magpie: the plugin uses magpie's plugin `load` API and the `busyLoad` routing setting, both long-standing; magpie runs plugins on Bun, which it manages itself.

## Install

```bash
magpie plugin add github:G36maid/magpie-sparkdash        # or a local path
magpie plugin login magpie-sparkdash                     # asks only: where is your sparkDash?
# …or skip the sign-in entirely:
magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
```

The sign-in checks sparkDash's `/api/health` before saving the address.
A token-protected dash (sparkDash's `SPARKDASH_TOKEN`) can be given as
`http://host:5555?token=…` or via the `token` option below.

Then turn on **Busy models last** in magpie's Settings (or
`"busyLoad": 50` in `~/.config/magpie/settings.json`) and pick
`sparkdash/<model>` in an agent or a routing group. The provider shows
up as **sparkDash**.

## Options

```jsonc
{
  "dash": "http://your-sparkdash:5555",     // sparkDash URL (optional if signed in
                                        //   or `engines` is set; subpaths are kept)
  "token": "…",                         // for a SPARKDASH_TOKEN-protected dash
                                        //   (or append ?token=… to the address)
  "provider": "sparkdash",              // provider id in magpie (optional)
  "apiKey": "sk-…",                     // Bearer key sent to every engine (optional)
  "engines": [                          // optional: pin engines instead of (or in
    "http://your-sparkdash:8888",           //   addition to) discovering them from
    { "url": "http://spark-2:8888",     //   sparkDash; per-engine apiKey overrides
      "apiKey": "sk-…" }               //   the global one
  ]
}
```

Notes:

- The plugin reaches each engine at the **dash host's** name for units
  running on the dash host, and at each remote unit's `lanIp` for the
  rest — dash and engines must be reachable from the machine magpie runs
  on, by those names. Pin `engines` when that does not hold (e.g. dash
  behind a reverse proxy or NAT).
- Engine discovery works over sparkDash's websocket (`/ws`, token auth
  included). With `engines` pinned, the plugin polls each engine's
  `/health` directly and the websocket is not required; pinned engines
  are additionally polled even while the websocket is up.
- Models are declared from the engine's `/v1/models` (TensorFold answers
  `owned_by: tensorfold`; any OpenAI-compatible engine on a monitored
  port works — a missing `/health` degrades gracefully). Context comes
  from `/health` `contextLength` when the engine says it; `reasoning`
  and `tool_call` come from `/v1/models` `capabilities`.
- Two engines serving the same model are one candidate pool: the request
  goes to the one with the fewest waiting requests, ties broken by
  running requests then round-robin, and the model's load is reported
  free while at least one engine's queue is empty.
- The provider editor's **Report queue depth as load** switch turns the
  load reporting off without touching discovery; on switch-off the last
  reports are retracted.
- The websocket's silence is watched: no snapshot for 20 s means a
  half-open connection, which is closed (reconnect with exponential
  backoff, 5 s → 60 s cap) and `/health` polling takes over.

## How it works

```
sparkDash  ws://…/ws  ──1 Hz snapshot──▶  magpie-sparkdash (bun plugin host)
   │                                          │  input.magpie.load(
   │ requestsWaiting per port                 │    "sparkdash",
   ▼                                          │    { "<model>": waiting>0 ? 100 : 0 })
 engines on the fleet  ◀──/health fallback──┘  ▼
                                    magpie Busy-models-last routing
```

- Websocket away or stale → the plugin polls each engine's `/health`
  (`live.waiting`) every 10 s; an engine without `/health` (404/405) is
  still counted reachable via `/v1/models`, minus the queue depth.
- Both away → reports are retracted; magpie forgets the load after five
  minutes and routes by its normal order.
- A fresh model on a restarted engine is picked up by the websocket
  snapshot, the `/health` poll, and the periodic re-discovery (6 h);
  capabilities are fetched again when a model list changes.
- Several signed-in sparkDash addresses are watched in parallel, one
  monitor each.

## Sources

- [MiaAI-Lab/sparkDash](https://github.com/MiaAI-Lab/sparkDash) — the
  multi-DGX-Spark monitoring dashboard this plugin is fed by; its
  TensorFold probe and `/ws` snapshots are what `requestsWaiting` comes
  from.
- [MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104](https://github.com/MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104)
  — the TensorFold recipe this was built against: GLM-5.3-Flash on two
  DGX Sparks (`--parallel 4`), served on `:8888`.
- [yetone/magpie](https://github.com/yetone/magpie) — the gateway; its
  plugin `load` API, `BusyLoad` setting and busy-last ordering are the
  consumer of everything above (`internal/gateway/fallback.go: busyOf`,
  `affinity.go: busyBehind`).

## License

MIT
