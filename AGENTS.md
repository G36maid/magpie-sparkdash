# AGENTS.md

A single-file magpie plugin (`index.mjs`, ESM, zero dependencies, bun host).
The header comment (lines 1–80) is the architecture doc — read it first.

## Commands

```bash
npm test                                                # the glob is the contract — see the table
node --test test/cases.test.mjs                         # one suite
node --test --test-name-pattern="gauge" test/cases.test.mjs
```

## Rules — each paired with what enforces it

| Rule | Enforced by |
|---|---|
| The plan stays `"local"`; live fleet state goes in the usage hook's text window, never the plan (magpie folds accounts by provider + account + plan) | `test/cases` "a static plan, the live fleet state as a text window" |
| The account's engine wins: dash rows only fill the `*Dash` fallback fields; a pinned engine takes the dash's served set as a narrowing hint, never a replacement | `test/cases` gauge-ownership, availability, hint-narrowing checks |
| `auth.same`: same dash host + engine → one account; unreadable records → `undefined` | `test/signin` matrix + settle-shape mirror |
| config hook: a fresh read with a known context replaces the stored entry; without one keeps it | `test/cases` "config: a stored context follows…" |
| No engine for a request → 503 from the plugin | `test/cases` "engine away → 503" |
| `package.json` keeps `repository.url` on this GitHub repo and the glob test script | CI `package contracts` step in `test.yml` |
| Zero dependencies, no lockfile | CI runs the suite with no install step — any new import fails there |
| `release.yml` publishes via OIDC only — never set `NODE_AUTH_TOKEN`/`NPM_TOKEN` | judgment: a token secret sends npm back to legacy auth and the publish fails loudly |

## Test-writing judgment calls (nothing enforces these)

- The mock dash pushes one snapshot per connection; span cycles with
  `dash.push()` on an interval.
- `127.0.0.1` vs `localhost` in engine URLs decides address-match
  (dash-managed or not); the association-layer tests rename the host
  deliberately.
- Prove a regression check fails on the old code: `git stash push index.mjs`
  → run → pop.
- Hooks live on the plugin object (`plugin.auth.same` …); `_internal` is
  smoke-test helpers only.
- Folder installs load this directory in place; the desktop app needs a
  plugin toggle (or full quit) after edits — terminal commands always read
  the current file.

## Releasing

Bump `package.json` → commit → `git tag vX.Y.Z` → push. CI tests, stages to
npm, opens the GitHub release; approve in npmjs.com → Staged Packages (2FA).
The community registry pins no version — npm `latest` serves updates.
