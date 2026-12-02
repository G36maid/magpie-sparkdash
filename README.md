# magpie-sparkdash

A [magpie](https://github.com/yetone/magpie) plugin provider fed by
[sparkDash](https://github.com/MiaAI-Lab/sparkDash): point it at your
sparkDash dashboard and your DGX Spark fleet's local engines become magpie
models — **with live queue-depth load reporting**, so magpie stops standing
in an engine's queue when other clients have filled it.

Give it one thing:

```bash
magpie plugin add github:G36maid/magpie-sparkdash
magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
```

Everything else is discovered from sparkDash itself: the units online, the
LLM engine ports each one monitors, each engine's model id and context
length. The models are served as `sparkdash/<model>` by one provider for
the whole fleet.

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
Pair it with magpie's **Busy models last** setting (any threshold 1–99
works; 50 is a good default):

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

## Install

```bash
magpie plugin add github:G36maid/magpie-sparkdash        # or a local path
magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
magpie plugin login sparkdash                             # only for an engine behind a key
```

Then turn on **Busy models last** in magpie's Settings (or
`"busyLoad": 50` in `~/.config/magpie/settings.json`) and pick
`sparkdash/<model>` in an agent or a routing group. The provider shows
up as **sparkDash**.

## Options

```jsonc
{
  "dash": "http://your-sparkdash:5555",   // your sparkDash URL (the only required one)
  "provider": "sparkdash",            // provider id in magpie (optional)
  "engines": [                        // optional: pin the engines instead of
    { "url": "http://your-sparkdash:8888" } // discovering them from sparkDash
  ]
}
```

Notes:

- The plugin reaches each engine at the **dash host's** name, on the port
  sparkDash monitors — it assumes dash and engines are reachable from the
  machine magpie runs on, by the same hostnames. Pin `engines` when that
  does not hold (e.g. dash behind a reverse proxy).
- Engine discovery needs sparkDash's websocket (`/ws`). With `engines`
  pinned, the plugin polls each engine's `/health` directly and the
  websocket is not required.
- Models are declared from the engine's `/v1/models` (TensorFold answers
  `owned_by: tensorfold`; any OpenAI-compatible engine on a monitored port
  works). Context comes from TensorFold's `/health` `contextLength` when
  the engine says it.

## How it works

```
sparkDash  ws://…/ws  ──1 Hz snapshot──▶  magpie-sparkdash (bun plugin host)
   │                                          │  input.magpie.load(
   │ requestsWaiting per port                 │    "sparkdash",
   ▼                                          │    { "<model>": waiting>0 ? 100 : 0 })
 engines on the fleet  ◀──/health fallback──┘  ▼
                                    magpie Busy-models-last routing
```

- Websocket away → the plugin polls each engine's `/health`
  (`live.waiting`) every 10 s.
- Both away → reports are retracted; magpie forgets the load after five
  minutes and routes by its normal order.
- A fresh model on a restarted engine is picked up by the periodic
  re-discovery (6 h) and the websocket snapshot.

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
