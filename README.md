<div align="center">

<img src="icon.png" width="110" alt="magpie-sparkdash — a lightning bolt on amber, sparkDash's mark">

# magpie-sparkdash

**Your DGX Spark fleet, as magpie models — with live queue-depth routing.**

A [magpie](https://github.com/yetone/magpie) plugin provider fed by
[sparkDash](https://github.com/MiaAI-Lab/sparkDash): point it at your sparkDash
dashboard and every engine in the fleet becomes a `sparkdash/<model>` provider —
and magpie stops standing in an engine's queue when other clients have filled it.

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![sparkDash](https://img.shields.io/badge/sparkDash-%E2%89%A52.31-orange)](https://github.com/MiaAI-Lab/sparkDash)
[![magpie](https://img.shields.io/badge/magpie-plugin-8A2BE2)](https://usemagpie.ai/docs/plugins)
[![tests](https://img.shields.io/badge/tests-smoke%2023%2F23-success)](test/smoke.mjs)

*Give it one thing — where sparkDash is. Everything else is discovered.*

</div>

---

## The one-minute version

Your engine's slots fill up. Someone's notebook is churning through a local job,
and every "fast local model" turn in magpie silently waits *minutes* in that
queue. magpie already has the fix — **Busy models last** — it just needs a
sensor. This plugin is the sensor:

| engine queue | load reported | routing |
|:---:|:---:|---|
| empty | `0` | spark leads, as usual |
| queueing | `100 + 25 × waiting` | cloud candidates lead, at once |
| queue empties | `0` | spark leads again, next turn |

The value magpie sees is depth-aware: 100 the moment a queue forms, 25 more
per waiting request, so the routing trace shows how deep it was — and a
`busyLoad` of exactly 100 ("as busy as the engine serves at once") demotes
once a queue has formed, the way magpie's own load scale means it. The
provider editor's **Lane-based load** switch swaps the scale for the engine's
own numbers (see [Options](#options)), and every model also carries a live
tag — engine count (`2×`) and queue depth (`queue 3`) once every engine
serving it is queueing — in magpie's model pickers.

Nothing is rejected and the engine is never touched: local-only jobs that *want*
to queue keep queueing exactly as before. When sparkDash and the engines are
both unreachable, the plugin retracts its reports and magpie routes as it would
without the plugin (fail-open).

## Quick start

```bash
magpie plugin add github:G36maid/magpie-sparkdash        # or a local path
magpie plugin login magpie-sparkdash                     # asks only: where is your sparkDash?
```

…or skip the sign-in entirely:

```bash
magpie plugin options magpie-sparkdash '{"dash": "http://your-sparkdash:5555"}'
```

The sign-in checks sparkDash's `/api/health` before saving the address; a
token-protected dash (`SPARKDASH_TOKEN`) can be given as
`http://host:5555?token=…` or via the [`token` option](#options).

Then:

1. Turn on **Busy models last** in magpie's Settings (`"busyLoad": 50` in
   `~/.config/magpie/settings.json` is a good default; any threshold 1–99 works —
   100 only demotes once a queue has actually formed).
2. Pick `sparkdash/<model>` in an agent or a routing group. The provider shows
   up as **sparkDash**.

> **⚠️ Trust** — the dash decides where prompts and engine keys go: engine
> addresses come from the dash's own reports, and requests carry the engine
> `apiKey`. Point the plugin only at a dash you control, or one behind a
> private network (a Tailscale tailnet, a VPN, your LAN) rather than the
> open internet.

## What it discovers

Everything, from sparkDash itself — nothing to configure per unit:

- the units online, and every LLM engine port each one monitors
  (dash host for units on the dash's machine, `lanIp` for the rest),
- each engine's model id(s), `reasoning` and `tool_call` flags (from the
  engine's own `/v1/models` capabilities) and context length,
- the queue depth of each port, once per second from the websocket.

Two engines serving the same model are one candidate pool: the request goes to
the one with the fewest waiting requests (ties broken by running requests,
then serving lanes, then round-robin), and the model reads as free while at
least one engine's queue is empty. A model the engine lists on `/v1/models`
but the dash does not report as served (llama-swap lists every configured
model, loaded or not) is not listed: the snapshot's model set wins, so a
request never lands on a model that is not actually loaded.

## Compatibility

Built and tested against **sparkDash 2.91** (current upstream). What it reads
and when that landed:

| what the plugin reads | in sparkDash since |
|---|---|
| unit snapshots' `lanIp` and per-port `metrics.llm` | 1.0 |
| `llmPorts` — several LLM ports on one unit | 1.0.5 |
| queue depth `metrics.llm[].requestsWaiting` (vLLM, SGLang) | 1.1.5 / 1.4.5 |
| `llmApiKeyPorts` — per-port API-key gateways (optional read) | 1.4.4 |
| TensorFold queue depth (`live.waiting`) | 1.9.0 |
| `/api/health` with `authMode` — the sign-in check | 1.8.6 (first tagged release with it: 2.31.0) |

Also read, when the dash reports them (all optional — the plugin degrades
gracefully on an older dash): `metrics.llm[].backend` (shown in model names),
`requestsRunning` / `slotsActive` and `slotsTotal` (lane-aware load and
tie-breaks), the snapshot envelope's `refreshInterval` (staleness threshold
that grows with a slow-polling dash), and the REST snapshot endpoints
`GET /api/sparks` + `GET /api/sparks/:id/metrics` as the websocket's fallback.

In practice **sparkDash ≥ 2.31** signs in and reports load; an older dash fails
the sign-in check with a clear message. No minimum is claimed for magpie: the
plugin uses its plugin `load` API and `busyLoad` routing, both long-standing.

<details>
<summary>How the four <code>authMode</code> values map to sign-in</summary>

| `authMode` | what the dash is | signing in |
|---|---|---|
| `loopback-open` | bound to 127.0.0.1, no token | only from the dash's own machine |
| `open-remote` | remote bind, tokenless allowed | no token needed |
| `bearer` | token configured (`SPARKDASH_TOKEN`) | give it as `?token=…` or the `token` option |
| `required-missing` | remote bind with no token — refuses everything | reported at sign-in, with the fix spelled out |

The WebSocket takes the token as `?token=…` — sparkDash reads the query
parameter on purpose, because a browser socket cannot set headers.
</details>

## Options

```jsonc
{
  "dash": "http://your-sparkdash:5555", // sparkDash URL (optional if signed in
                                        //   or `engines` is set; subpaths are kept)
  "token": "…",                         // for a SPARKDASH_TOKEN-protected dash
                                        //   (or append ?token=… to the address)
  "provider": "sparkdash",              // provider id in magpie (optional)
  "apiKey": "sk-…",                     // Bearer key sent to every engine (optional)
  "concurrency": 4,                      // requests magpie sends at once per
                                        //   account before queueing (default 4;
                                        //   raise it when several engines serve
                                        //   the same model)
  "engines": [                          // optional: pin engines instead of (or in
    "http://your-sparkdash:8888",       //   addition to) discovering them from
    { "url": "http://spark-2:8888",     //   sparkDash; per-engine apiKey overrides
      "apiKey": "sk-…" }               //   the global one
  ]
}
```

<details>
<summary>Notes on reaching the engines</summary>

- The plugin reaches each engine at the **dash host's** name for units running
  on the dash host, and at each remote unit's `lanIp` for the rest — dash and
  engines must be reachable from the machine magpie runs on, by those names.
  Pin `engines` when that does not hold (dash behind a reverse proxy or NAT).
- Engine discovery works over sparkDash's websocket (`/ws`, token auth
  included). When the websocket is away but the dash answers, the plugin falls
  back to the dash's REST snapshot (`GET /api/sparks` +
  `GET /api/sparks/:id/metrics`) — every backend's queue depth, not only
  TensorFold's `/health`. Only when even the dash is away does it poll each
  engine directly. With `engines` pinned, the plugin polls each engine's
  `/health` directly and the websocket is not required; pinned engines are
  additionally polled even while the websocket is up.
- Any OpenAI-compatible engine on a monitored port works (TensorFold answers
  `owned_by: tensorfold`); a missing `/health` degrades gracefully — the engine
  is still counted reachable via `/v1/models`, minus the queue depth.
- The provider editor's switches: **Report queue depth as load** turns load
  reporting off without touching discovery (on switch-off the last reports are
  retracted); **Lane-based load** scales load by the engine's serving lanes
  (100 × (running + waiting) ÷ lanes — a full-but-not-queueing engine reads up
  to 100, a queue pushes past it) instead of the queue-only scale;
  **Show queue state as a model tag** puts the live engine count and queue
  depth in magpie's model pickers.
- Several signed-in sparkDash addresses are watched in parallel, one monitor
  each — and each account's load reports carry their own account, so two
  fleets never overwrite each other's numbers.
</details>

## How it works

```mermaid
flowchart LR
    subgraph fleet[DGX Spark fleet]
        E1[engine :8888]
        E2[engine :8888 on another unit]
    end
    SD[sparkDash dashboard]
    P[magpie-sparkdash]
    M[magpie gateway]

    SD -- "1 Hz snapshots<br/>requestsWaiting per port" --> P
    P -- "load: 0 idle, 100 + 25/waiting<br/>live tags, per account" --> M
    P -- "route requests<br/>to the least-busy engine" --> E1
    P --> E2
    P -. "REST snapshot /health fallback<br/>when the ws is away" .-> SD
    P -. "engine /health" .-> E1
    M -- "Busy models last" --> CLOUD[cloud candidates]
```

- The websocket is watched for silence: no snapshot for 20 s (or three of the
  dash's own `refreshInterval`, whichever is longer) means a half-open
  connection — it is closed (reconnect with exponential backoff, 5 s → 60 s
  cap) and the dash's REST snapshot (`/api/sparks` +
  `/api/sparks/:id/metrics`) takes over every 10 s, then each engine's
  `/health` directly when even the dash is away.
- Load reports are re-sent as a heartbeat every two minutes even when nothing
  changes, well inside magpie's five-minute load TTL; each report carries the
  account it belongs to, plus a provider-wide copy as the fallback for
  accounts without their own.
- A fresh model on a restarted engine is picked up by the websocket snapshot,
  the fallback polls, and the periodic re-discovery (6 h); capabilities are
  fetched again whenever a model list changes.
- No engine serves the request → the plugin answers 503 itself instead of
  sending the prompt anywhere: the configured base could be another
  service's port.
- magpie's group setting `firstToken` (e.g. 120–150 s) still makes a good fuse
  for a hung engine.
- The quota card (`magpie quota`) shows the fleet's live status line — engines
  online and requests queued — from the same monitor.

## Testing

Zero dependencies, against in-process mock servers standing in for the engine
and the dashboard:

```bash
npm test        # node test/smoke.mjs — 23 checks: discovery, load scale and
                # flips, lane-based load, tags, account-scoped reports,
                # routing, sign-in, ws snapshot, REST fallback, llama-swap
                # model-set authority, pinned-mode isolation
```

## Sources

- [MiaAI-Lab/sparkDash](https://github.com/MiaAI-Lab/sparkDash) — the
  multi-DGX-Spark monitoring dashboard this plugin is fed by; its TensorFold
  probe and `/ws` snapshots are what `requestsWaiting` comes from.
- [MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104](https://github.com/MiaAI-Lab/GLM-5.3-Flash-DGX-Sparks-1104)
  — the TensorFold recipe this was built against: GLM-5.3-Flash on two DGX
  Sparks (`--parallel 4`), served on `:8888`.
- [yetone/magpie](https://github.com/yetone/magpie) — the gateway; its plugin
  `load` API, `BusyLoad` setting and busy-last ordering are the consumer of
  everything above (`internal/gateway/fallback.go: busyOf`, `affinity.go: busyBehind`).

## License

MIT — see [LICENSE](LICENSE).
