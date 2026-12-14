# AGENTS.md

A magpie plugin — `index.mjs` only, ESM, zero dependencies.

- **What it is**: a plugin provider for [magpie](https://github.com/yetone/magpie)
  fed by [sparkDash](https://github.com/MiaAI-Lab/sparkDash). Point it at a
  sparkDash dashboard and the DGX Spark fleet's engines become magpie
  providers, each reporting its live queue depth so magpie's Busy-models-last
  routes away while an engine queues.
- Repos: this one (published to npm as `magpie-sparkdash`), [magpie](https://github.com/yetone/magpie)
  (the gateway that loads the plugin), [sparkDash](https://github.com/MiaAI-Lab/sparkDash)
  (the dashboard it reads).

## Commands

```bash
npm test
```

## Verifying in the web UI

`magpie web` serves the full app in a browser (it prints the link, e.g.
`http://127.0.0.1:3430/?k=…`). Use it to check behavior visually: 路由 shows
live routing and the 帳號與金鑰 section; the sparkDash provider editor shows
accounts and models.
