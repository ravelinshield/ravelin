// The approval index: every Approval and ApprovalForAll event on Ink since block 0, kept in one SQLite file, so a scan
// answers for every token a wallet ever approved and not only for the busy ones. SQLite ships with Node (22.13+).
//
// Public Ink RPCs cap eth_getLogs by block range (1,000 to 18,000 blocks a call), so history cannot be read per wallet
// on demand. Instead the indexer walks the whole chain once, newest block first, and then follows the head. Each
// step writes its rows and its new position in one transaction: a restart or a crash continues where it stopped.
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

const T_APPROVAL = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925";
const T_APPROVAL_ALL = "0x17307eab39ab6107e8899845ad3d59bd9653f200f220920489ca2b5937696c31";
const TOPICS = [T_APPROVAL, T_APPROVAL_ALL];
const TYPES = ["erc20", "operator"];
const hex = (n) => "0x" + n.toString(16);
const pad = (a) => "0x" + a.toLowerCase().replace(/^0x/, "").padStart(64, "0");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const buf = (h) => Buffer.from(h, "hex");
export const TAIL = 20; // blocks left for the scan itself to read, so a short reorg never lands in the index

/* ---------------- reading logs ---------------- */
// "url|largest block range", tried in turn; a call wider than a provider's range skips that provider
const LOG_RPCS = (process.env.LOG_RPC_URLS || "https://rpc-qnd.inkonchain.com|10000,https://ink.gateway.tenderly.co|10000,https://rpc-gel.inkonchain.com|1000")
  .split(",").map((s) => { const [url, span] = s.trim().split("|"); return { url, span: +span || 1000, restUntil: 0 }; });
export const SPAN = Math.max(...LOG_RPCS.map((r) => r.span));
let turn = 0;
async function ask(url, params, ms) {
  const r = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "eth_getLogs", params: [params] }), signal: AbortSignal.timeout(ms) });
  if (r.status === 429) throw new Error("Too Many Requests");
  const j = await r.json();
  if (j.error) throw new Error(j.error.message + " " + (typeof j.error.data === "string" ? j.error.data : ""));
  if (!Array.isArray(j.result)) throw new Error("no log list in the answer");
  return j.result;
}
const tooBig = (e) => /size exceeded|response size|query returned more|too many (logs|results)|exceeds limit|timed out|timeout/i.test(e.message) && !/too many requests/i.test(e.message);
/** All logs for `filter` in [from, to]. Throws if any part of the range could not be read: never a silent gap. */
export async function logs(filter, from, to, { ms = 25_000, tries = 6 } = {}) {
  let last;
  for (let i = 0; i < tries; i++) {
    const fit = LOG_RPCS.filter((r) => r.span >= to - from + 1);
    if (!fit.length) break;
    const now = Date.now(), up = fit.filter((r) => r.restUntil <= now), p = (up.length ? up : fit)[turn++ % (up.length || fit.length)];
    try { return await ask(p.url, { ...filter, fromBlock: hex(from), toBlock: hex(to) }, ms); }
    catch (e) { last = e; if (tooBig(e) && to - from > 50) break; p.restUntil = Date.now() + 1500 * (i + 1); await sleep(300 * (i + 1)); }
  }
  if (to - from <= 50) throw last || new Error("logs not readable");
  const mid = Math.floor((from + to) / 2);
  return (await logs(filter, from, mid, { ms, tries })).concat(await logs(filter, mid + 1, to, { ms, tries }));
}
/** [token, spender, type] of an approval that grants something, else null. NFT approvals of a single item (4 topics) and
 *  revokes (value 0) are left out: the grant a revoke cancels has its own event, and the live allowance decides anyway. */
export function grant(l) {
  if (l.topics.length !== 3) return null;
  const type = TOPICS.indexOf(l.topics[0]);
  if (type < 0 || (l.data.length > 2 && /^0x0+$/.test(l.data))) return null;
  return [l.address.toLowerCase().slice(2), l.topics[2].slice(26).toLowerCase(), type];
}

/* ---------------- the store ---------------- */
export function openIndex(file) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-${+(process.env.IDX_CACHE_KB || 16_000)};
    CREATE TABLE IF NOT EXISTS addr(id INTEGER PRIMARY KEY, a BLOB NOT NULL UNIQUE);
    CREATE TABLE IF NOT EXISTS ap(owner BLOB NOT NULL, token INTEGER NOT NULL, spender INTEGER NOT NULL, type INTEGER NOT NULL, PRIMARY KEY(owner, token, spender, type)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER);`);
  const q = {
    get: db.prepare("SELECT v FROM meta WHERE k=?"), set: db.prepare("INSERT INTO meta VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"),
    id: db.prepare("SELECT id FROM addr WHERE a=?"), newId: db.prepare("INSERT INTO addr(a) VALUES(?)"),
    has: db.prepare("SELECT 1 FROM ap WHERE owner=? LIMIT 1"), add: db.prepare("INSERT OR IGNORE INTO ap VALUES(?,?,?,?)"),
    of: db.prepare("SELECT t.a token, s.a spender, ap.type type FROM ap JOIN addr t ON t.id=ap.token JOIN addr s ON s.id=ap.spender WHERE ap.owner=? LIMIT ?"),
  };
  const m = Object.fromEntries(["lo", "hi", "owners", "pairs"].map((k) => [k, q.get.get(k)?.v ?? null]));
  const ids = new Map(); // busy tokens and spenders repeat all the time
  const idOf = (h) => {
    let n = ids.get(h); if (n !== undefined) return n;
    const b = buf(h); n = q.id.get(b)?.id ?? Number(q.newId.run(b).lastInsertRowid);
    if (ids.size > 50_000) ids.clear(); ids.set(h, n); return n;
  };
  return {
    status: () => ({ indexedFrom: m.lo, indexedTo: m.hi, complete: m.lo === 0, wallets: m.owners || 0, approvals: m.pairs || 0 }),
    /** rows and the new edge of the indexed range, all or nothing */
    commit(list, edge) {
      const next = { ...m, ...edge }, seen = new Set();
      db.exec("BEGIN");
      try {
        for (const l of list) {
          const g = grant(l); if (!g) continue;
          const o = l.topics[1].slice(26).toLowerCase(), ob = buf(o);
          if (!seen.has(o)) { seen.add(o); if (!q.has.get(ob)) next.owners = (next.owners || 0) + 1; }
          next.pairs = (next.pairs || 0) + Number(q.add.run(ob, idOf(g[0]), idOf(g[1]), g[2]).changes);
        }
        for (const k in next) if (next[k] !== m[k]) q.set.run(k, next[k]);
        db.exec("COMMIT");
      } catch (e) { db.exec("ROLLBACK"); ids.clear(); throw e; }
      Object.assign(m, next);
    },
    of: (owner, max) => q.of.all(buf(owner.slice(2).toLowerCase()), max).map((r) => ["0x" + Buffer.from(r.token).toString("hex"), "0x" + Buffer.from(r.spender).toString("hex"), TYPES[r.type]]),
    close: () => db.close(),
  };
}

/* ---------------- the indexer ---------------- */
/** Follows the head and, beside it, walks back to block 0. `head` returns the newest block number. */
export function runIndexer(ix, head, { conc = +(process.env.BACKFILL_CONC || 2), rest = +(process.env.BACKFILL_REST_MS || 500), once = false } = {}) {
  const all = { topics: [TOPICS] };
  const follow = async () => {
    for (;;) {
      try {
        const top = (await head()) - TAIL, st = ix.status();
        if (st.indexedTo == null) ix.commit([], { lo: top + 1, hi: top });
        else for (let hi = st.indexedTo; hi < top; ) { const to = Math.min(top, hi + SPAN); ix.commit(await logs(all, hi + 1, to), { hi: to }); hi = to; }
      } catch (e) { console.error("index (new blocks):", e.message); }
      if (once && ix.status().complete) return;
      await sleep(5000);
    }
  };
  const back = async () => {
    if (!(conc > 0)) return; // BACKFILL_CONC=0: only follow the head
    while (!ix.status().complete) {
      const lo = ix.status().indexedFrom;
      if (lo == null) { await sleep(300); continue; }
      const wins = [];
      for (let top = lo - 1; wins.length < conc && top >= 0; top -= SPAN) wins.push([Math.max(0, top - SPAN + 1), top]);
      try {
        const parts = wins.map(([a, b]) => logs(all, a, b)); parts.forEach((p) => p.catch(() => {}));
        for (let i = 0; i < parts.length; i++) ix.commit(await parts[i], { lo: wins[i][0] }); // in order, so the range has no hole
      } catch (e) { console.error("index (history):", e.message); await sleep(5000); }
      if (rest) await sleep(rest);
    }
  };
  return Promise.all([follow(), back()]);
}
/** approvals of one owner in the newest blocks the index does not hold yet; null when that gap is too wide to read now */
export async function tail(ix, owner, head) {
  const { indexedTo: hi } = ix.status();
  if (hi == null || head - hi > SPAN) return null;
  if (head <= hi) return [];
  // a visitor is waiting: 8 seconds at most, then the scan answers from the index and says it is partial
  const got = await Promise.race([logs({ topics: [TOPICS, pad(owner)] }, hi + 1, head, { ms: 3500, tries: 3 }), sleep(8000).then(() => { throw new Error("newest blocks not readable in time"); })]);
  return got.map(grant).filter(Boolean).map(([t, s, y]) => ["0x" + t, "0x" + s, TYPES[y]]);
}
