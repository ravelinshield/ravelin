// Ravelin engine: serves the site, proxies read-only RPC, runs the approval scan, and loads the firewall (firewall.mjs).
// No dependencies. Run: node engine/server.mjs   (PORT, RPC_URL, SITE_DIR env vars are optional)
import http from "node:http";
import fs from "node:fs";
import crypto from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { AsyncLocalStorage } from "node:async_hooks";
import { openIndex, runIndexer, tail } from "./approvals.mjs";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const PORT = +(process.env.PORT || 5995);
const HOST = process.env.HOST || "127.0.0.1";
const RPC_URL = process.env.RPC_URL || "https://rpc-gel.inkonchain.com";
// read-only stand-in while RPC_URL is unreachable or rate limits us; sends never go here. RPC_BACKUP_URL=off turns it off
const RPC_BACKUP = process.env.RPC_BACKUP_URL === "off" || (process.env.RPC_URL && !process.env.RPC_BACKUP_URL) ? "" : process.env.RPC_BACKUP_URL || "https://ink.drpc.org";
const SITE = path.resolve(process.env.SITE_DIR || path.join(HERE, "..", "site"));
export const CHAIN_ID = 57073;

const TYPES = { ".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".svg": "image/svg+xml", ".png": "image/png", ".jpg": "image/jpeg", ".ico": "image/x-icon", ".woff2": "font/woff2", ".json": "application/json", ".txt": "text/plain; charset=utf-8", ".xml": "application/xml" };

// Read methods the public page may call through /rpc. Sends and signing go through the firewall routes, never here.
const READ_METHODS = new Set(["eth_blockNumber", "eth_getBlockByNumber", "eth_chainId", "eth_gasPrice", "eth_call", "eth_getCode", "eth_getBalance", "eth_getTransactionCount", "eth_feeHistory", "net_version"]);

/* ---------------- rpc ----------------
   Every chain read goes through one queue so the public RPC's rate limit is respected:
   at most RPC_CONC requests in flight, at most RPC_RPS started per second. Three lanes: "high" (firewall checks
   and sends), "mid" (public reads, the approval scan, the key proxy's pass-through reads) and "low" (the background
   indexer's head reads, which only run when nothing else is waiting; its log reads are in approvals.mjs). Rate-limit answers are retried, except for sends. */
const RPC_CONC = +(process.env.RPC_CONC || 8);
const RPC_RPS = +(process.env.RPC_RPS || 25);
let rpcId = 0, inFlight = 0, lastStarts = [];
const qHigh = [], qMid = [], qLow = [];
const LANES = { high: qHigh, mid: qMid, low: qLow };
// the lane for every rpc() made inside fn (and anything it awaits), without threading a parameter through helpers
const lane = new AsyncLocalStorage();
export const withPrio = (prio, fn) => lane.run(prio, fn);
// Map with a size cap: the oldest entries go first
export function capSet(map, k, v, max) { if (map.has(k)) map.delete(k); map.set(k, v); while (map.size > max) map.delete(map.keys().next().value); return v; }
// a rate-limit answer pauses background work for long, user-facing work only briefly
let pausedUntil = 0, pausedHighUntil = 0;
function pump() {
  // background ("low") work never takes the last two slots or the last third of the per-second budget,
  // so a firewall check or a scan does not queue behind the indexer
  while (inFlight < RPC_CONC && (qHigh.length || qMid.length || qLow.length)) {
    const now = Date.now(), fg = qHigh.length || qMid.length;
    const pause = fg ? pausedHighUntil : pausedUntil;
    if (now < pause) { setTimeout(pump, pause - now); return; }
    lastStarts = lastStarts.filter((t) => now - t < 1000);
    if (lastStarts.length >= RPC_RPS) { setTimeout(pump, 1000 - (now - lastStarts[0]) + 5); return; }
    if (!fg && (inFlight >= RPC_CONC - 2 || lastStarts.length >= Math.floor(RPC_RPS * 2 / 3))) { setTimeout(pump, 120); return; }
    const job = qHigh.length ? qHigh.shift() : qMid.length ? qMid.shift() : qLow.shift();
    lastStarts.push(now); inFlight++;
    job().finally(() => { inFlight--; pump(); });
  }
}
const isRateLimit = (e) => /rate limit|too many requests|429|fetch failed|timeout|aborted|ECONNRESET/i.test(e.message || "");
async function rpcOnce(method, params, url = RPC_URL) {
  const r = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: ++rpcId, method, params }), signal: AbortSignal.timeout(25000) });
  if (r.status === 429) throw new Error("Too Many Requests");
  const j = await r.json();
  if (j.error) { const e = new Error(j.error.message || "rpc error"); e.code = j.error.code; throw e; }
  return j.result;
}
// the head block, shared for a moment so a burst of checks does not ask for it again and again
let headMemo = { at: 0, p: null };
export function headHex() {
  if (!headMemo.p || Date.now() - headMemo.at > 1500) { headMemo = { at: Date.now(), p: rpc("eth_blockNumber") }; headMemo.p.catch(() => (headMemo.p = null)); }
  return headMemo.p;
}
// a send is retried only on a clear 429 (nothing was accepted); a timeout or a dropped connection may already have
// broadcast it, so that error goes back to the caller as is
const retryable = (method, e) => (method === "eth_sendRawTransaction" ? e.code == null && /rate limit|too many requests|429/i.test(e.message || "") : isRateLimit(e));
export function rpc(method, params = [], prio = lane.getStore() || "high") {
  if (!LANES[prio]) prio = "high";
  return new Promise((ok, bad) => {
    let tries = 0;
    const run = () => rpcOnce(method, params, RPC_BACKUP && tries % 2 && method !== "eth_sendRawTransaction" ? RPC_BACKUP : RPC_URL).then(ok, (e) => {
      if (retryable(method, e) && tries++ < 6) {
        const wait = /reset in (\d+)/i.test(e.message) ? +RegExp.$1 * 1000 : 3000 * tries;
        pausedUntil = Math.max(pausedUntil, Date.now() + Math.min(wait, 20000));
        pausedHighUntil = Math.max(pausedHighUntil, Date.now() + Math.min(250 * tries, 1500));
        if (process.env.RPC_DEBUG) console.log("rpc backoff", method, prio, wait, e.message.slice(0, 80));
        LANES[prio].unshift(run);
        pump();
      } else bad(e);
    });
    LANES[prio].push(run);
    pump();
  });
}

/* ---------------- approval scan ----------------
   approvals.mjs keeps every approval event on Ink in one SQLite file; a scan looks the owner up there, reads the few
   blocks newer than the index, then asks the chain which of those approvals are still open. */
const hex = (n) => "0x" + n.toString(16);
const scanCache = new Map();
const metaCache = new Map();
const DATA = path.resolve(process.env.DATA_DIR || path.join(HERE, "data"));
const index = openIndex(path.join(DATA, "approvals.db"));
const MAX_PAIRS = +(process.env.SCAN_MAX_PAIRS || 3000); // a wallet with more approvals than this gets a partial answer, and is told so
export const idxStatus = () => index.status();
// other modules (the firewall store) register a synchronous flush here; it runs before the process exits
const exitHooks = [];
export const onExit = (fn) => exitHooks.push(fn);

/* ---------------- public stats ----------------
   Aggregate counters only, for the live numbers on the site: no addresses are stored. A scanned wallet is kept as a
   short salted hash, so the count is of distinct wallets and its latest scan result replaces the previous one. */
const STATS_FILE = path.join(DATA, "stats.json");
const stats = (() => {
  try { const j = JSON.parse(fs.readFileSync(STATS_FILE, "utf8")); if (j && typeof j === "object" && j.v === 1) return j; } catch {}
  return { v: 1, since: Date.now(), salt: crypto.randomBytes(16).toString("hex"), scans: 0, wallets: {}, checks: { allow: 0, review: 0, block: 0 }, sent: 0, held: 0, blocked: 0 };
})();
let statsT = null;
function statsSave() { if (!statsT) statsT = setTimeout(() => { statsT = null; try { fs.writeFileSync(STATS_FILE + ".tmp", JSON.stringify(stats)); fs.renameSync(STATS_FILE + ".tmp", STATS_FILE); } catch (e) { console.error("stats save", e.message); } }, 2000); }
onExit(() => { if (statsT) { clearTimeout(statsT); statsT = null; try { fs.writeFileSync(STATS_FILE, JSON.stringify(stats)); } catch {} } });
const WALLETS_MAX = 200_000;
export function statScan(owner, approvals) {
  const h = crypto.createHash("sha256").update(stats.salt + owner.toLowerCase()).digest("hex").slice(0, 16);
  const risky = approvals.filter((x) => x.unlimited || x.spenderKind === "wallet").length;
  if (!(h in stats.wallets)) { const ks = Object.keys(stats.wallets); if (ks.length >= WALLETS_MAX) delete stats.wallets[ks[0]]; }
  stats.wallets[h] = [approvals.length, risky]; stats.scans++; statsSave();
}
/** one firewall event: status is sent | failed | held | blocked | checked */
export function statEvent(verdict, status) {
  if (verdict in stats.checks) stats.checks[verdict]++;
  if (status === "sent") stats.sent++; else if (status === "held") stats.held++; else if (status === "blocked") stats.blocked++;
  statsSave();
}
export function publicStats() {
  let open = 0, risky = 0, riskyWallets = 0;
  for (const [n, r] of Object.values(stats.wallets)) { open += n; risky += r; if (r) riskyWallets++; }
  const st = idxStatus();
  return { since: new Date(stats.since).toISOString(), walletsScanned: Object.keys(stats.wallets).length, scans: stats.scans,
    approvalsFound: open, riskyApprovalsFound: risky, walletsWithRisk: riskyWallets,
    checks: { ...stats.checks, total: stats.checks.allow + stats.checks.review + stats.checks.block }, sent: stats.sent, held: stats.held, blocked: stats.blocked,
    index: { wallets: st.wallets, approvals: st.approvals, fromBlock: st.indexedFrom, toBlock: st.indexedTo } };
}
for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => { for (const fn of exitHooks) { try { fn(); } catch (e) { console.error("exit hook", e.message); } } try { index.close(); } catch {} process.exit(0); });

/* When a contract was deployed. Ink's public RPC keeps old state, so eth_getCode at an old block answers exactly.
   Only "is it younger than `span` blocks" matters to the rules: one read at the far edge settles every older contract,
   and a younger one is narrowed down with eight reads a round. A failed read throws and nothing is guessed. */
const bornAt = new Map(), oldAt = new Map(); // address -> deploy block; address -> a block where it already had code
export async function bornInfo(addr, head, span) {
  const known = bornAt.get(addr); if (known != null) return { block: known, older: known < head - span };
  const edge = Math.max(0, head - span), old = oldAt.get(addr);
  if (old != null && old <= edge) return { older: true };
  const has = async (b) => { const c = await rpc("eth_getCode", [addr, hex(b)]); if (typeof c !== "string") throw new Error("code not readable"); return c !== "0x"; };
  if (await has(edge)) { capSet(oldAt, addr, edge, 50_000); return { older: true }; }
  let lo = edge, hi = head; // no code at lo, code at hi
  if (!(await has(head))) return { block: head, older: false }; // deployed this very moment: not kept
  while (hi - lo > 1) {
    const step = (hi - lo) / 9, at = [...new Set(Array.from({ length: 8 }, (_, i) => Math.round(lo + step * (i + 1))))].filter((b) => b > lo && b < hi);
    const r = await Promise.all(at.map(has)), k = r.indexOf(true);
    if (k < 0) lo = at.at(-1); else { hi = at[k]; if (k) lo = at[k - 1]; }
  }
  capSet(bornAt, addr, hi, 50_000);
  return { block: hi, older: false };
}

/* Many reads in one eth_call through Multicall3 (deployed on Ink at its usual address). A call that reverts comes back as
   "0x"; one the RPC could not answer comes back as null, so the caller can say so instead of showing "nothing found". */
const MULTICALL = "0xcA11bde05977b3631167028862bE2a173976CA11";
const w32 = (n) => BigInt(n).toString(16).padStart(64, "0");
async function multi(calls) {
  if (!calls.length) return [];
  if (calls.length === 1) {
    try { return [(await rpc("eth_call", [{ to: calls[0].to, data: calls[0].data }, "latest"])) || "0x"]; }
    catch (e) { return [e.code === 3 || /revert|invalid opcode|out of gas|stack/i.test(e.message || "") ? "0x" : null]; }
  }
  const items = calls.map((c) => { const d = c.data.slice(2), n = d.length / 2; return w32(c.to) + w32(1) + w32(96) + w32(n) + d.padEnd(Math.ceil(n / 32) * 64, "0"); });
  let at = calls.length * 32; const heads = items.map((x) => { const h = w32(at); at += x.length / 2; return h; });
  try {
    const r = (await rpc("eth_call", [{ to: MULTICALL, data: "0x82ad56cb" + w32(32) + w32(calls.length) + heads.join("") + items.join("") }, "latest"])).slice(2);
    const num = (byte) => Number(BigInt("0x" + r.slice(byte * 2, byte * 2 + 64)));
    const base = num(0) + 32;
    if (num(base - 32) !== calls.length) throw new Error("unexpected multicall answer");
    return calls.map((_, i) => { const t = base + num(base + i * 32), d = t + num(t + 32); return num(t) ? "0x" + r.slice((d + 32) * 2, (d + 32 + num(d)) * 2) : "0x"; });
  } catch {
    // one hostile token can sink the whole batch: halve it until only that token stands alone
    const m = calls.length >> 1; return (await multi(calls.slice(0, m))).concat(await multi(calls.slice(m)));
  }
}
async function multiAll(calls, size = 150) {
  const parts = []; for (let i = 0; i < calls.length; i += size) parts.push(multi(calls.slice(i, i + size)));
  return (await Promise.all(parts)).flat();
}
function decodeStr(r) {
  if (!r || r === "0x") return "";
  try {
    const b = Buffer.from(r.slice(2), "hex");
    if (b.length === 32) return b.toString("utf8").replace(/\0+$/, "");
    const len = Number(BigInt("0x" + b.subarray(32, 64).toString("hex")));
    return b.subarray(64, 64 + len).toString("utf8");
  } catch { return ""; }
}
// decimals() comes from any contract: anything outside 0..36 is treated as 18 (a huge value would make fmtUnits
// build a giant string and stall the process)
export const safeDecimals = (d) => (Number.isInteger(d) && d >= 0 && d <= 36 ? d : 18);
export async function tokenMeta(token) {
  if (metaCache.has(token)) return metaCache.get(token);
  let symbol = "", decimals = 18;
  try { symbol = decodeStr(await rpc("eth_call", [{ to: token, data: "0x95d89b41" }, "latest"])); } catch {}
  try { const d = await rpc("eth_call", [{ to: token, data: "0x313ce567" }, "latest"]); if (d && d !== "0x") decimals = safeDecimals(Number(BigInt(d.slice(0, 66)))); } catch {}
  return keepMeta(token, symbol, decimals);
}
const keepMeta = (token, symbol, decimals) => { const m = { symbol: symbol.replace(/[^\x20-\x7e]/g, "").slice(0, 16) || "?", decimals }; capSet(metaCache, token, m, 20_000); return m; };
// "wallet" (no code), "delegated" (an EIP-7702 EOA: 0xef0100 + address) or "contract". Throws if the read fails.
export async function codeKind(addr) {
  const code = await rpc("eth_getCode", [addr, "latest"]);
  if (!code || code === "0x") return "wallet";
  if (code.startsWith("0xef0100") && code.length === 48) return "delegated";
  return "contract";
}
// for display and spender checks a delegated EOA is still a wallet: whoever holds its key can move what it is approved
export async function kindOf(addr) { const k = await codeKind(addr); return k === "delegated" ? "wallet" : k; }
export function fmtUnits(v, d) {
  d = safeDecimals(d);
  const s = v.toString().padStart(d + 1, "0");
  // keep 4 places first, then trim: trimming the whole fraction with /0+$/ backtracks quadratically
  const i = s.slice(0, s.length - d), f = s.slice(s.length - d, s.length - d + 4).replace(/0+$/, "");
  return BigInt(i).toLocaleString("en-US") + (f ? "." + f : "");
}

export async function scanApprovals(owner) {
  owner = owner.toLowerCase();
  const hit = scanCache.get(owner);
  if (hit && Date.now() - hit.at < 60_000) return hit.res;
  const head = parseInt(await headHex(), 16), st = index.status();
  const known = index.of(owner, MAX_PAIRS + 1), fresh = await tail(index, owner, head).catch(() => null);
  const pairs = [...new Map([...(fresh || []), ...known].map((p) => [p.join(":"), p])).values()].slice(0, MAX_PAIRS);
  const o = owner.slice(2).padStart(64, "0");
  const live = await multiAll(pairs.map(([token, spender, type]) => ({ to: token, data: (type === "erc20" ? "0xdd62ed3e" : "0xe985e9c5") + o + spender.slice(2).padStart(64, "0") })));
  const unread = live.filter((r) => r == null).length;
  const open = pairs.map((p, i) => [p, live[i] && live[i].length >= 66 ? BigInt(live[i].slice(0, 66)) : 0n]).filter(([, v]) => v > 0n);
  // names and spender kinds, each looked up once
  const names = [...new Set(open.map(([p]) => p[0]))].filter((t) => !metaCache.has(t));
  const meta = await multiAll(names.flatMap((t) => [{ to: t, data: "0x95d89b41" }, { to: t, data: "0x313ce567" }]));
  names.forEach((t, i) => { const [sym, dec] = [meta[2 * i], meta[2 * i + 1]]; if (sym != null && dec != null) keepMeta(t, decodeStr(sym), dec.length >= 66 ? safeDecimals(Number(BigInt(dec.slice(0, 66)))) : 18); });
  const kinds = new Map(await Promise.all([...new Set(open.map(([p]) => p[1]))].map(async (a) => [a, await kindOf(a).catch(() => "unknown")])));
  const approvals = await Promise.all(open.map(async ([[token, spender, type], v]) => {
    const m = await tokenMeta(token), all = type === "operator", unlimited = all || v >= 1n << 128n;
    return { token, spender, type, symbol: m.symbol, allowance: all ? "all" : v.toString(), unlimited, amount: all ? "all items" : unlimited ? "unlimited" : fmtUnits(v, m.decimals) + " " + m.symbol, spenderKind: kinds.get(spender) };
  }));
  approvals.sort((a, b) => (b.unlimited - a.unlimited) || ((a.spenderKind === "wallet" ? 0 : 1) - (b.spenderKind === "wallet" ? 0 : 1)));
  // what this answer covers: `fullHistory` only when the index reaches block 0, the newest blocks were read, and no pair was dropped
  const res = { owner, chainId: CHAIN_ID, head, indexedFrom: st.indexedFrom, indexedTo: fresh ? head : st.indexedTo, checked: pairs.length, unread,
    fullHistory: st.complete && !!fresh && known.length <= MAX_PAIRS && unread === 0, approvals };
  if (!unread && fresh) capSet(scanCache, owner, { at: Date.now(), res }, 2_000);
  return res;
}

/* ---------------- http ---------------- */
export function send(res, code, body, headers) {
  const isStr = typeof body === "string" || Buffer.isBuffer(body);
  res.writeHead(code, Object.assign({ "content-type": isStr ? "text/plain; charset=utf-8" : "application/json", "x-content-type-options": "nosniff" }, headers));
  res.end(isStr ? body : JSON.stringify(body));
}
export function readBody(req, max = 1 << 20) {
  return new Promise((ok, bad) => {
    let n = 0; const parts = [];
    req.on("data", (c) => { n += c.length; if (n > max) { bad(new Error("body too large")); req.destroy(); } else parts.push(c); });
    req.on("end", () => ok(Buffer.concat(parts).toString("utf8")));
    req.on("error", bad);
  });
}
// tiny per-IP rate limit
const hits = new Map();
export function limited(ip, key, perMin) {
  const k = ip + key, now = Date.now();
  const h = hits.get(k) || { n: 0, t: now };
  if (now - h.t > 60_000) { h.n = 0; h.t = now; }
  h.n++; hits.set(k, h);
  return h.n > perMin;
}
setInterval(() => { const now = Date.now(); for (const [k, h] of hits) if (now - h.t > 120_000) hits.delete(k); }, 60_000).unref();

const routes = [];
export const route = (method, re, fn) => routes.push({ method, re, fn });

// identical public reads within a second share one upstream call (every open page polls the head)
const readMemo = new Map();
route("POST", /^\/rpc$/, async (req, res, ip) => {
  if (limited(ip, "rpc", 150)) return send(res, 429, { error: "slow down" });
  let msg;
  try { msg = JSON.parse(await readBody(req, 16 * 1024)); } catch { return send(res, 400, { jsonrpc: "2.0", id: null, error: { code: -32700, message: "parse error" } }); }
  if (!msg || typeof msg !== "object" || Array.isArray(msg) || !READ_METHODS.has(msg.method)) return send(res, 200, { jsonrpc: "2.0", id: msg?.id ?? null, error: { code: -32601, message: "method not available on the public read proxy" } });
  const params = Array.isArray(msg.params) ? msg.params : [], mk = msg.method + JSON.stringify(params);
  let hit = readMemo.get(mk);
  if (!hit || Date.now() - hit.at > 1000) { hit = capSet(readMemo, mk, { at: Date.now(), p: withPrio("mid", () => rpc(msg.method, params)) }, 500); hit.p.catch(() => readMemo.delete(mk)); }
  try { send(res, 200, { jsonrpc: "2.0", id: msg.id, result: await hit.p }); }
  catch (e) { send(res, 200, { jsonrpc: "2.0", id: msg.id, error: { code: e.code || -32603, message: e.message } }); }
});

route("GET", /^\/api\/scan$/, async (req, res, ip, url) => {
  const a = url.searchParams.get("address") || "";
  if (!/^0x[0-9a-fA-F]{40}$/.test(a)) return send(res, 400, { error: "address must be 0x followed by 40 hex characters" });
  if (limited(ip, "scan", 10)) return send(res, 429, { error: "Too many scans from this address. Try again in a minute." });
  try { const r = await withPrio("mid", () => scanApprovals(a)); statScan(a, r.approvals || []); send(res, 200, r); }
  catch (e) { send(res, 502, { error: "Chain read failed: " + e.message }); }
});

let statsMemo = { at: 0, v: null };
route("GET", /^\/api\/stats$/, async (req, res) => {
  if (Date.now() - statsMemo.at > 15_000) statsMemo = { at: Date.now(), v: publicStats() };
  send(res, 200, statsMemo.v, { "cache-control": "public, max-age=15" });
});

route("GET", /^\/api\/health$/, async (req, res) => {
  try { send(res, 200, { ok: true, chainId: CHAIN_ID, head: parseInt(await rpc("eth_blockNumber"), 16), index: idxStatus() }); }
  catch (e) { send(res, 503, { ok: false, error: e.message }); }
});

function serveStatic(req, res, url) {
  let p; try { p = decodeURIComponent(url.pathname); } catch { return send(res, 400, "bad request"); }
  if (p === "/app" || p.startsWith("/app/")) p = "/app.html";
  if (p.endsWith("/")) p += "index.html";
  const file = path.resolve(SITE, "." + p);
  if (!file.startsWith(SITE + path.sep) && file !== SITE) return send(res, 403, "forbidden");
  const tryFiles = [file, file + ".html"];
  for (const f of tryFiles) {
    try {
      const st = fs.statSync(f);
      if (!st.isFile()) continue;
      const ext = path.extname(f).toLowerCase();
      res.writeHead(200, { "content-type": TYPES[ext] || "application/octet-stream", "cache-control": ext === ".woff2" ? "public, max-age=86400" : "no-cache", "x-content-type-options": "nosniff", "x-frame-options": "DENY", "referrer-policy": "strict-origin-when-cross-origin" });
      if (req.method === "HEAD") return res.end();
      return fs.createReadStream(f).pipe(res);
    } catch {}
  }
  send(res, 404, "not found");
}

export function start() {
  process.on("uncaughtException", (e) => console.error("uncaught", e));
  process.on("unhandledRejection", (e) => console.error("unhandled", e));
  const server = http.createServer(async (req, res) => {
    let url;
    try { url = new URL(req.url.replace(/^\/+/, "/"), "http://x"); } catch { return send(res, 400, "bad request"); }
    const ip = (req.headers["x-real-ip"] || req.socket.remoteAddress || "").toString();
    for (const r of routes) {
      if (r.method === req.method && r.re.test(url.pathname)) {
        try { return await r.fn(req, res, ip, url, url.pathname.match(r.re)); }
        catch (e) { console.error(e); return send(res, 500, { error: "internal error" }); }
      }
    }
    if (req.method === "GET" || req.method === "HEAD") return serveStatic(req, res, url);
    send(res, 405, "method not allowed");
  });
  if (process.env.NO_INDEX !== "1") runIndexer(index, async () => parseInt(await rpc("eth_blockNumber", [], "low"), 16));
  // the firewall (keys, rules, REST, RPC proxy, MCP, app API) registers its routes before the server listens
  import("./firewall.mjs").then(() => server.listen(PORT, HOST, () => console.log(`ravelin engine on http://${HOST}:${PORT}  (rpc ${RPC_URL}, site ${SITE})`)), (e) => { console.error("firewall failed to load", e); process.exit(1); });
  return server;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) start();
