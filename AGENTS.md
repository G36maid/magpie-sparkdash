# AGENTS.md

A magpie plugin provider fed by sparkDash: one file (`index.mjs`), ESM, zero
dependencies. The file header comment (lines 1–80) is the architecture doc —
read it first; it explains the account shapes, load layers and invariants this
file exists to keep.

## Commands

```bash
npm test                                   # node --test "test/*.test.mjs" && node test/smoke.mjs
node --test test/cases.test.mjs            # one suite
node --test --test-name-pattern="gauge" test/cases.test.mjs   # one test
```

- The glob is **required**: `node --test test/` breaks on node ≥ 24 (directory
  arguments no longer expand; CI caught this).
- Zero dependencies — never add an install step, never add a lockfile.
- Runtime used by magpie's plugin host is **bun**; tests run on node (24 + 26
  in CI, dev on 26).

## Test layout

- `test/cases.test.mjs` — runtime cases, one test per discussed design case.
- `test/signin.test.mjs` — sign-in matrix + `auth.same` semantics.
- `test/smoke.mjs` — end-to-end run (23 checks), separate expectations file.
- `test/helpers.mjs` — in-process mock engine + sparkDash. No network needed.

Mock quirks that shape the tests:

- The mock dash pushes **one** snapshot per websocket connection; production
  pushes every second. Tests that must span snapshot cycles call
  `dash.push()` on their own interval.
- The engine mock answers on `127.0.0.1`; dash rows derive their base from
  the dash hostname + port, so `account(dash.base, engine.base)` **matches by
  address** (engine becomes dash-managed) while
  `account(dash.base, \`http://localhost:${port}\`)` deliberately does not
  (exercises the model-set association layers).
- `engine.set({ failHealth, noHealth, waiting, slotsTotal, contextLength })`
  patches the mock live; `cleanupAll()` + disposing plugins is mandatory per
  test (afterEach does it).
- Ownership/regression checks are verified to fail on the old code via
  `git stash push index.mjs` → run → `git stash pop`.

## Invariants (each one broke in production — do not regress)

- **Accounts' list folding**: magpie folds accounts by provider + account +
  plan (`routing/client.js` `foldActs`). The plan must stay the static
  `"local"` — a live status line there drew one card per fleet state ("14
  個帳號" over one engine). Live fleet state goes in the usage hook's
  **text window** (`display` with no count → Text+Aside in magpie's
  `plugin_usage.go` → shown, never routed).
- **The account's engine comes first** (dash+engine accounts): availability,
  queue, lanes, contextLength, served models and `owned_by` are read from the
  engine's own `/health` and `/v1/models` every poll. sparkDash rows land in
  the `*Dash` fallback fields only — never stomp an engine-given value, never
  erase a model the engine lists (pinned engines take the row as a narrowing
  *hint* via `noteServedHint`; dash-discovered engines take the row via
  `syncModelsFromSnapshot`).
- **`auth.same`**: same dash host + same engine (or both fleet-wide) → one
  account; unreadable records return `undefined` for magpie's own rules.
- **config hook follows reality**: a fresh read with a known context replaces
  the stored entry (the old `??=` froze the first write forever); without one
  keeps it.
- No engine for a request → answer **503 from the plugin**; the configured
  base may be another service's port.

## Releasing

- Bump `package.json` → commit → `git tag vX.Y.Z` → push. CI (`.github/workflows/release.yml`) tests, **stages** to npm (`npm stage publish` via
  trusted publishing — `id-token: write`, **no token secret**; adding
  `NODE_AUTH_TOKEN`/`NPM_TOKEN` breaks the OIDC publish) and opens the GitHub
  release. A maintainer approves in npmjs.com → Staged Packages (2FA).
- `package.json` **must keep** `repository.url` matching the GitHub repo —
  npm verifies it, and its absence caused a misleading publish 404.
- The npm script glob (`test/*.test.mjs`) and node ≥ 24 matter (see above);
  release.yml bumps npm itself (stage commands need npm 11.15+).
- `magpie-community/plugins` `registry.json` lists this plugin **without a
  version pin** — npm `latest` serves updates; no registry PR is needed for
  code releases.

## Conventions

- `index.mjs` comments are long-form prose explaining **why**; keep new
  invariants documented at the constant/hook they guard.
- Option labels/descriptions are written in five languages
  (en, `zh`, `zh-TW`, `ja`, `de`) — new options must carry all five.
- `_internal` exports are pure helpers for the smoke test only; hooks and
  state stay on the plugin object.
- Local testing: a **folder install** loads this directory in place —
  `magpie plugin add /path/to/magpie-sparkdash`, removed by the same path.
  The desktop app needs a plugin toggle (or full quit) after edits; terminal
  commands always load the current code.
