#!/usr/bin/env node
// Leaderboard Quest server: zero dependencies.
// Mirrors the report's FastAPI app: REST endpoints, Sorted-Set store, Pub/Sub, SSE.
// Run:  node server.js   (then open http://<this-laptop-ip>:8080/play on every device)
const http = require('http'), fs = require('fs'), path = require('path'), os = require('os');
const PORT = +process.env.PORT || 8080, ROOT = __dirname, MIN_PUSH_INTERVAL = 100;

/* ---------- tiny Redis-like store (sorted sets, hashes, strings, TTL, pub/sub) ---------- */
const Z = new Map(), H = new Map(), S = new Map(), TTL = new Map();
const subs = new Set();
const alive = k => { const t = TTL.get(k); if (t && t <= Date.now()) { Z.delete(k); H.delete(k); S.delete(k); TTL.delete(k) } };
const zget = k => { alive(k); if (!Z.has(k)) Z.set(k, { m: new Map(), cache: null }); return Z.get(k) };
const zincr = (k, d, m) => { const z = zget(k); z.m.set(m, (z.m.get(m) || 0) + d); z.cache = null; return z.m.get(m) };
const zsorted = k => { const z = zget(k); if (!z.cache) z.cache = [...z.m].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? 1 : -1)); return z.cache };
const zrevrange = (k, a, b) => zsorted(k).slice(a, b + 1);
const zrevrank = (k, m) => { const z = zget(k); return z.m.has(m) ? zsorted(k).findIndex(e => e[0] === m) : null };
const publish = (ch, msg) => { subs.forEach(f => f(ch, msg)) };
const expire = (k, s) => TTL.set(k, Date.now() + s * 1000);

const pad = n => String(n).padStart(2, '0');
const today = () => { const d = new Date(); return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}` };
const isoWeek = () => { const n = new Date(), d = new Date(Date.UTC(n.getFullYear(), n.getMonth(), n.getDate())), dn = d.getUTCDay() || 7;
  d.setUTCDate(d.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(d.getUTCFullYear(), 0, 1));
  return `${d.getUTCFullYear()}-W${pad(Math.ceil(((d - y0) / 864e5 + 1) / 7))}` };
const boardKey = (board, game) => ({ global: 'lb:global', daily: 'lb:daily:' + today(), weekly: 'lb:weekly:' + isoWeek(), game: 'lb:game:' + game })[board];

/* ---------- helpers ---------- */
class HttpErr { constructor(code, detail) { this.code = code; this.detail = detail } }
const json = (res, obj, code = 200) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)) };
const intIn = (v, lo, hi, def) => { if (v === null || v === undefined || v === '') return def; const n = Number(v); if (!Number.isInteger(n) || n < lo || n > hi) throw new HttpErr(422, `value must be an integer between ${lo} and ${hi}`); return n };
const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));
const rows = (list, start = 0) => list.map(([player, score], i) => ({ rank: start + i + 1, player, score }));
const getBoard = (q) => { const board = q.get('board') || 'global', game = q.get('game') || 'clickrush', key = boardKey(board, game); if (!key) throw new HttpErr(400, 'unknown board'); return { board, game, key } };
const lanIPs = () => Object.values(os.networkInterfaces()).flat().filter(i => i && i.family === 'IPv4' && !i.internal).map(i => i.address);

/* ---------- route handlers (same contract as the report, section 8) ---------- */
function postScore(q) {
  const player = (q.get('player') || '').trim();
  if (player.length < 1 || player.length > 32) throw new HttpErr(422, 'player must be 1-32 chars');
  const points = intIn(q.get('points'), 1, 1000), game = q.get('game') || 'clickrush', country = q.get('country'), avatar = q.get('avatar');
  const g = 'lb:game:' + game, d = 'lb:daily:' + today(), w = 'lb:weekly:' + isoWeek();
  // MULTI ... EXEC  (single synchronous block = atomic)
  const total = zincr('lb:global', points, player);
  zincr(d, points, player); expire(d, 2 * 86400);
  zincr(w, points, player); expire(w, 14 * 86400);
  zincr(g, points, player);
  const h = H.get('player:' + player) || new Map();
  h.set('name', player); h.set('last_seen', String(Math.floor(Date.now() / 1000)));
  if (country) h.set('country', country); if (avatar) h.set('avatar', avatar);
  h.set('level', String((+h.get('level') || 0) + 0)); H.set('player:' + player, h);
  publish('lb:updates', JSON.stringify({ player, points, score: total, game })); // PUBLISH after EXEC
  return { player, added: points, score: total };
}
function getTop(n, q) { const { key } = getBoard(q); return rows(zrevrange(key, 0, clamp(n, 1, 100) - 1)) }
function getRank(player, q) {
  const { board, key } = getBoard(q), r = zrevrank(key, player);
  if (r === null) throw new HttpErr(404, 'player not on board');
  const prof = H.get('player:' + player);
  return { player, rank: r + 1, score: zget(key).m.get(player), board, profile: prof ? Object.fromEntries(prof) : {} };
}
function getAround(player, q) {
  const { key } = getBoard(q), n = intIn(q.get('n'), 0, 50, 5), pos = zrevrank(key, player);
  if (pos === null) throw new HttpErr(404, 'player not on board');
  const start = Math.max(0, pos - n);
  return { player, rank: pos + 1, neighbours: rows(zrevrange(key, start, pos + n), start) };
}
function getState() { const t = +S.get('game:state') * 1000 || 0; alive('game:state'); const rem = S.has('game:state') ? Math.max(0, t - Date.now()) : 0; return { status: rem > 0 ? 'running' : 'idle', remaining_ms: rem } }
function postStart(q) { const dur = intIn(q.get('duration'), 5, 300, 30), end = Date.now() + dur * 1000;
  S.set('game:state', String(end / 1000)); expire('game:state', dur + 5); publish('lb:updates', JSON.stringify({ type: 'start', duration: dur })); return getState() }
function reset() { let n = 0; for (const m of [Z, H, S]) for (const k of [...m.keys()]) if (/^(lb:|player:|game:state)/.test(k)) { m.delete(k); TTL.delete(k); n++ }
  publish('lb:updates', JSON.stringify({ type: 'reset' })); return { deleted: n } }

/* ---------- SSE (section 7.2): snapshot, coalesce @100 ms, keepalive 15 s, unsubscribe on close ---------- */
function stream(req, res, q) {
  const n = intIn(q.get('n'), 1, 50, 10), { key } = getBoard(q);
  res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
  const snap = last => `data: ${JSON.stringify({ top: rows(zrevrange(key, 0, n - 1)), last: last || null })}\n\n`;
  res.write('retry: 1000\n\n' + snap());
  let dirty = false, last = null, lastPush = 0, timer = null;
  const flush = () => { timer = null; if (!dirty) return; dirty = false; lastPush = Date.now(); res.write(snap(last)) };
  const onMsg = (ch, msg) => {
    const ev = JSON.parse(msg);
    if (ev.type === 'start' || ev.type === 'reset') { res.write(`event: ${ev.type}\ndata: ${msg}\n\n`); if (ev.type === 'reset') { dirty = true; last = null } }
    else { dirty = true; last = ev }
    if (dirty && !timer) timer = setTimeout(flush, Math.max(0, MIN_PUSH_INTERVAL - (Date.now() - lastPush)));
  };
  subs.add(onMsg);
  const ka = setInterval(() => res.write(': keepalive\n\n'), 15000);
  req.on('close', () => { subs.delete(onMsg); clearInterval(ka); clearTimeout(timer) });
}

/* ---------- static + routing ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.css': 'text/css', '.js': 'text/javascript', '.json': 'application/json', '.md': 'text/markdown; charset=utf-8', '.png': 'image/png' };
const PAGES = { '/': 'index.html', '/play': 'play.html', '/board': 'board.html' };
function serveStatic(res, p) {
  const rel = PAGES[p] || p.slice(1), file = path.join(ROOT, path.normalize(rel));
  if (!file.startsWith(ROOT) || !/\.(html|css|js|png|md|json)$/.test(file) || /server\.js$/.test(file)) return json(res, { detail: 'Not Found' }, 404);
  fs.readFile(file, (e, buf) => { if (e) return json(res, { detail: 'Not Found' }, 404); res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' }); res.end(buf) });
}
http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'), p = decodeURIComponent(u.pathname).replace(/\/+$/, '') || '/', q = u.searchParams, M = req.method;
  let m;
  try {
    if (M === 'POST' && p === '/score') return json(res, postScore(q));
    if (M === 'GET' && (m = p.match(/^\/(?:leaderboard\/)?top\/(\d+)$/))) return json(res, getTop(+m[1], q));
    if (M === 'GET' && (m = p.match(/^\/(?:players\/)?rank\/([^/]+)$/) || p.match(/^\/players\/([^/]+)\/rank$/))) return json(res, getRank(m[1], q));
    if (M === 'GET' && (m = p.match(/^\/around\/([^/]+)$/) || p.match(/^\/players\/([^/]+)\/around$/))) return json(res, getAround(m[1], q));
    if (M === 'POST' && p === '/start') return json(res, postStart(q));
    if (M === 'GET' && p === '/state') return json(res, getState());
    if ((M === 'POST' || M === 'DELETE') && p === '/reset') return json(res, reset());
    if (M === 'GET' && p === '/stream') return stream(req, res, q);
    if (M === 'GET' && p === '/info') return json(res, { port: PORT, ips: lanIPs(), players: zget('lb:global').m.size });
    if (M === 'GET' || M === 'HEAD') return serveStatic(res, p);
    json(res, { detail: 'Method Not Allowed' }, 405);
  } catch (e) { if (e instanceof HttpErr) json(res, { detail: e.detail }, e.code); else { console.error(e); json(res, { detail: 'Server error' }, 500) } }
}).listen(PORT, '0.0.0.0', () => {
  console.log('\n  LEADERBOARD QUEST  (Node, in-memory Redis-style store)\n');
  console.log('  Projector board : http://localhost:' + PORT + '/board');
  console.log('  Whole arcade    : http://localhost:' + PORT + '/\n');
  console.log('  Players join on the SAME Wi-Fi / hotspot at:');
  lanIPs().forEach(ip => console.log('      http://' + ip + ':' + PORT + '/play'));
  console.log('\n  If phones cannot connect, allow incoming connections for "node" in the macOS firewall.\n');
});
