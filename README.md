<p align="center"><img src=".github/media/banner.jpg" alt="Ravelin: a transaction firewall for AI agents on Ink" width="100%"></p>

<p align="center">
  <a href="https://ravelin.cloud"><img src="https://img.shields.io/badge/site-ravelin.cloud-7132F5?style=flat-square" alt="site"></a>
  <a href="https://ravelin.cloud/docs.html"><img src="https://img.shields.io/badge/docs-read-9E70FF?style=flat-square" alt="docs"></a>
  <a href="https://x.com/useravelin"><img src="https://img.shields.io/badge/X-@useravelin-000000?style=flat-square&logo=x" alt="X"></a>
  <img src="https://img.shields.io/badge/status-beta-C9B3FF?style=flat-square" alt="beta">
  <img src="https://img.shields.io/badge/chain-Ink%2057073-160F1F?style=flat-square" alt="Ink">
  <img src="https://img.shields.io/badge/dependencies-0-160F1F?style=flat-square" alt="zero dependencies">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-160F1F?style=flat-square" alt="MIT"></a>
</p>

<h1><img src=".github/media/logo.png" alt="" width="40" align="center">&nbsp;Ravelin</h1>

A pre-sign firewall between an AI agent and Ink (chain 57073). Every send the agent makes is
replayed on a fork of the live chain first, then **allowed**, **held for you**, or **blocked**, with the reason in plain words.

- **Live:** https://ravelin.cloud · **App:** https://ravelin.cloud/app · **Docs:** https://ravelin.cloud/docs.html · **X:** https://x.com/useravelin
- **Status:** beta, free while in beta. Site, approval scan and firewall v1 are running: fork simulation (`eth_simulateV1`),
  verdicts, owner rules, held sends (24 h), activity log, MCP server, RPC proxy and REST API, and the app
  (sign in with a wallet signature, agent keys, rules, held queue).

<p align="center"><img src=".github/media/home.jpg" alt="Ravelin homepage" width="49%"> <img src=".github/media/guard.jpg" alt="Dry run panel" width="49%"></p>

## What it stops today

| Finding | Verdict |
|---|---|
| Approval to a plain wallet (the usual drainer pattern), also through Permit2 | block |
| Unlimited (`MAX`) approval | block (default rule; can be relaxed to a hold) |
| Send that reverts on the fork | block, before gas is spent |
| Send that would break your daily ETH cap | block |
| Send over your per-send ETH cap | held for your tap |
| Assets routed to a plain wallet through a contract call | held for your tap |
| Assets leave and nothing comes back | held for your tap |
| Target contract younger than your hold window (24 h default) | held for your tap |
| Target or token recipient not on your allowlist (allowlist-only mode) | held for your tap |
| Token transfer (ERC-20, ERC-721, ERC-1155) to a plain wallet not on your allowlist | held for your tap |
| Approval covering your whole balance of that token | held for your tap |
| Spender contract younger than your hold window | held for your tap |
| More approvals, assets or recipients in one send than it checks one by one | held for your tap |
| Network fee that could pass 0.01 ETH | held for your tap |
| Anything the engine could not verify (chain read failed) | held for your tap, never waved through |

Roadmap, not live yet: explorer and community scam flags, source verification, honeypot / sell-tax checks, caps in USD or tokens.

## Connect an agent

Create a key in the [app](https://ravelin.cloud/app), then pick one of three doors. All share the same key and rules.

**MCP** (Claude Code, Claude Desktop, Cursor and other MCP clients), with tools `simulate_tx`, `submit_signed_tx`,
`check_approvals`, `risk_score`, `explain_verdict`, `get_rules`, `get_activity`:

```sh
claude mcp add --transport http ravelin https://ravelin.cloud/api/mcp \
  --header "Authorization: Bearer rvl_YOUR_KEY"
```

**RPC proxy**: swap the agent's RPC URL. Allowed sends are broadcast, held ones wait for you, blocked ones return error `-32003`.

```js
const wallet = createWalletClient({
  account,
  chain: ink, // id 57073
  transport: http("https://ravelin.cloud/api/rpc/rvl_YOUR_KEY"),
});
```

**REST**: ask before signing.

```sh
curl -X POST https://ravelin.cloud/api/v1/check \
  -H "Authorization: Bearer rvl_YOUR_KEY" -H "content-type: application/json" \
  -d '{"from":"0xYourAgent","to":"0xRouter","value_eth":"0.01","data":"0x..."}'
```

```json
{ "verdict": "review", "risk": 25,
  "reasons": [{ "level": "review", "text": "1.5 ETH is over your 1 ETH per-send cap." }],
  "diff": [{ "dir": "out", "symbol": "ETH", "amount": "1.5" }],
  "simulated": { "status": "success", "gasUsed": 21000 } }
```

Ravelin never asks for a private key or seed phrase. Agents keep signing their own transactions.

## Security

Found a hole? Please report it privately through
[GitHub security advisories](https://github.com/ravelinshield/ravelin/security/advisories/new), not in a public issue.

## Run locally

```sh
node engine/server.mjs          # http://127.0.0.1:5995
```

Needs Node 22.13 or newer, no packages. Environment variables (all optional):

| Var | Default | What |
|---|---|---|
| `PORT` / `HOST` | 5995 / 127.0.0.1 | listen address |
| `RPC_URL` | https://rpc-gel.inkonchain.com | chain RPC; it must support `eth_simulateV1` and keep old state |
| `RPC_BACKUP_URL` | https://ink.drpc.org | read-only stand-in when `RPC_URL` fails (`off` to disable; off when you set your own `RPC_URL`) |
| `LOG_RPC_URLS` | three public Ink RPCs | `url\|largest block range`, comma separated; read by the approval indexer |
| `RPC_CONC` / `RPC_RPS` | 8 / 25 | in-flight and per-second cap toward the RPC |
| `BACKFILL_CONC` / `BACKFILL_REST_MS` | 2 / 500 | windows read at once, and the pause between rounds, while the index walks back to block 0 |
| `NO_INDEX=1` | | skip the background indexer |
| `DATA_DIR` | engine/data | where `approvals.db` and `firewall.json` (owners, key hashes, rules, log) live |

## Layout

| Path | What |
|---|---|
| `site/index.html`, `ravelin.css`, `ravelin.js` | landing page |
| `site/iso.js` | isometric SVG scene renderer used by every illustration |
| `site/img/logo-*.png` | logo and favicons |
| `site/docs.html`, `learn.html`, `security.html`, `terms.html`, `privacy.html`, `app.html` | sub-pages, generated by `pages/build.py` (Python 3.12+) |
| `site/page.css`, `page.js`, `app.js` | sub-page styles, docs helpers, the app |
| `engine/approvals.mjs` | the approval index (SQLite, built into Node) and its indexer |
| `engine/server.mjs` | static server, `/rpc` read proxy, `/api/scan`, `/api/stats` (aggregate public counters, no addresses), `/api/health` |
| `engine/firewall.mjs` | the firewall: checks, rules, keys, held sends, `/api/v1/*`, `/api/rpc/<key>`, `/api/mcp`, `/api/auth/*`, `/api/app/*` |
| `engine/crypto.mjs` | keccak256, secp256k1 recovery, RLP and signed-transaction decoding, no dependencies |
| `engine/data/approvals.db` | the approval index (generated; the first run takes a few hours to reach block 0) |

## Approval scan, and why it works this way

Public Ink RPCs cap `eth_getLogs` at 1,000 to 18,000 blocks a call, and the chain has tens of millions of blocks, so a wallet's
history cannot be read on demand. The engine walks the whole chain once, newest block first, and keeps one row per
(owner, token, spender) in SQLite; after that it only follows the head. A scan looks the owner up, reads the few newest blocks
directly, and asks the chain which of those approvals are still open. The answer has `fullHistory: true` only when the index
reaches block 0 and every read succeeded. Not covered: approvals of a single NFT, and allowances kept inside Permit2.

## How a check works

1. The send is replayed with `eth_simulateV1` on the head block (`traceTransfers` on, so ETH moves show up as transfer logs).
   If the wallet cannot cover the value, the simulation runs with a balance override and the shortfall becomes its own finding.
2. Transfer, Approval and ApprovalForAll logs give the balance change and any approvals the send grants.
3. Spenders and destinations are classified (contract or plain wallet), the target contract's age is found by bisecting `eth_getCode`.
4. Findings are matched against the owner's rules; the strongest finding sets the verdict.

Signed sends (RPC proxy `eth_sendRawTransaction`, REST `/api/v1/submit`, MCP `submit_signed_tx`) are decoded and the signer
recovered locally; allowed ones are broadcast, reviews are held for the owner for 24 h, blocks are refused with error `-32003`.

## License

MIT, see [LICENSE](LICENSE).
