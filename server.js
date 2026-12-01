/* Pitch Fury server: serves the game page, ranked matchmaking (Elo MMR), private rooms, leaderboard,
   and a validated relay. The HOST client runs the match; this server pairs players, enforces roles,
   sanitises squads, rate-limits and settles ranked results. It adds no batching, buffering or
   compression to the live match traffic, so it never adds delay of its own.
   Run: npm install && npm start (PORT env, default 8080). Put index.html next to this file to serve the game at "/". */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean); // empty = allow all
const DATA_FILE = process.env.DATA_FILE || './players.json';      // on hosts with ephemeral disks, use a mounted volume or a DB
const MIN_MATCH_SEC = +(process.env.MIN_MATCH_SEC || 60);        // results of shorter matches never change ratings
const MAX_MSG_PER_SEC = 200;
const MAX_CONN_PER_IP = +(process.env.MAX_CONN_PER_IP || 20);
const START_MMR = 1000, WIN_BASE = 60, WIN_GROW = 30;            // search window = 60 + 30 per second waiting
const PAIR_LIMIT = 3;                                            // rated games between the same two players per hour
const RTC_MAX = 8192;
/* ---------- anti-cheat settings ---------- */
const MIN_SEC_PER_GOAL = +(process.env.MIN_SEC_PER_GOAL || 6);   // a result claiming more goals than the match length allows is voided
const VOID_LIMIT = 4, VOID_WINDOW = 24 * 3600e3, COOLDOWN_MS = 3600e3;   // 4 voided ranked games in 24h = 1 hour out of ranked
const STRIKE_LIMIT = 8, STRIKE_BAN_MS = 10 * 60e3;               // protocol abuse: 8 strikes in a connection = kicked and 10 min out of ranked
const FLAG_LIMIT = 3;                                            // snapshot-integrity flags from one client per match that void the match
const RATE = { in: 90, joy: 90, s: 120, ping: 3, find: 3, create: 3, join: 6, lb: 2, auth: 3, cancel: 5, rm: 4, rtc: 40, flag: 4, over: 3, live: 3, gend: 3, aclaim: 3, asearch: 5, agift: 5, gack: 5 };   // messages per second, per type
const ADMIN_KEY = String(process.env.ADMIN_KEY || ''), ADMIN_ON = ADMIN_KEY.length >= 12;   // developer gifting: set ADMIN_KEY (12+ characters) on the host to switch on the in-game admin panel                                            // bytes allowed for one WebRTC signalling message

/* ---------- persistence ---------- */
let DB = {}; try { DB = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch (e) { }
let dirty = false;
const flush = () => { if (!dirty) return; dirty = false; try { fs.writeFileSync(DATA_FILE, JSON.stringify(DB)); } catch (e) { } };
setInterval(() => { if (!dirty) return; dirty = false; fs.writeFile(DATA_FILE, JSON.stringify(DB), () => { }); }, 10000);
/* unrated accounts nobody has used for 30 days are dropped so the file cannot grow forever */
setInterval(() => { const cut = Date.now() - 30 * 864e5; for (const k in DB) if (!DB[k].g && !DB[k].adm && !(DB[k].gifts && DB[k].gifts.length) && (DB[k].seen || 0) < cut) { delete DB[k]; dirty = true; } }, 6 * 3600e3);
const player = uid => { const p = DB[uid] || (DB[uid] = { name: '', mmr: START_MMR, g: 0, w: 0, l: 0, d: 0, first: Date.now() }); p.seen = Date.now(); return p; };
const banLeft = p => Math.max(0, (p.ban || 0) - Date.now());
const banMsg = p => 'Ranked is paused on this account for ' + Math.ceil(banLeft(p) / 60e3) + ' more minutes because of suspicious matches.';
function addVoid(c) { if (!c || !c.p) return; const now = Date.now(); c.p.vd = (c.p.vd || []).filter(t => now - t < VOID_WINDOW); c.p.vd.push(now); if (c.p.vd.length >= VOID_LIMIT) { c.p.ban = now + COOLDOWN_MS; c.p.vd = []; console.log('ranked cooldown (voids) for', c.p.name || c.uid.slice(0, 8)); } dirty = true; }
const pub = p => ({ mmr: p.mmr, g: p.g, w: p.w, l: p.l, d: p.d });
const rankOf = p => 1 + Object.values(DB).filter(q => q.g > 0 && q.mmr > p.mmr).length;
process.on('SIGTERM', () => { flush(); process.exit(0); });   // Render sends this on every redeploy
process.on('uncaughtException', e => console.error('uncaught', e && e.stack || e));


/* ---------- developer gifts: an admin panel inside the game, for ONE account.
   The account is unlocked once by typing ADMIN_KEY in the game; the server then remembers that player's secret random ID as admin.
   Every admin action is checked here on the server, so nobody else can gift. A gift waits on the player's record and is handed over the next time their game connects. ---------- */
const sha = v => crypto.createHash('sha256').update(String(v)).digest();
const KH = ADMIN_ON ? sha(ADMIN_KEY).toString('hex').slice(0, 16) : '';   // changing ADMIN_KEY makes every old unlock invalid
const adminFails = new Map();   // ip -> { n, t }: 10 wrong passwords in 15 minutes locks that address out for the rest of the window
const byUid = new Map();        // uid -> connected client
const GIFT_MAX_PENDING = 50;
const ADMIN_NAME = String(process.env.ADMIN_NAME || 'habib').replace(/\s+/g, ' ').trim().toLowerCase();   // the in-game name that owns the admin panel
/* the admin name is reserved: once the owner has claimed it, no other account can use it (case, spaces and look-alike letters ignored) */
const skel = v => normName(v).normalize('NFKD').replace(/[\u0300-\u036f]/g, '').replace(/[\u0400-\u04ff\u0370-\u03ff]/g, ch => ({ 'а': 'a', 'е': 'e', 'о': 'o', 'р': 'p', 'с': 'c', 'х': 'x', 'у': 'y', 'і': 'i', 'ѕ': 's', 'ο': 'o', 'α': 'a', 'ι': 'i' }[ch] || ch)).replace(/[^a-z0-9]/g, '').replace(/1/g, 'i').replace(/0/g, 'o').replace(/4/g, 'a');
function isImpostor(c) { const n = skel(c.name); return !!n && n === skel(ADMIN_NAME) && !(c.p && c.p.adm === 'name') && Object.values(DB).some(q => q.adm === 'name'); }
/* one owner per name (case, spaces and look-alike letters ignored). The owner is the admin, then whoever has played the most rated games, then whoever registered first. A player who loses a name is asked to pick another. */
const nameKey = q => [q.adm === 'name' ? 0 : 1, -(q.g || 0), q.first || 0];
function nameTaken(uid, name) {
  const n = skel(name); if (!n) return false; const me = DB[uid] || { first: Date.now() }, mk = nameKey(me);
  for (const u in DB) {
    if (u === uid || !DB[u].name || skel(DB[u].name) !== n) continue;
    const k = nameKey(DB[u]); for (let i = 0; i < 3; i++) { if (k[i] !== mk[i]) { if (k[i] < mk[i]) return true; break; } if (i === 2 && u < uid) return true; }
  }
  return false;
}
const normName = v => String(v == null ? '' : v).replace(/\s+/g, ' ').trim().toLowerCase();
function findByName(name) {
  const n = normName(name); if (!n) return [];
  return Object.keys(DB).filter(u => DB[u].name && normName(DB[u].name) === n).map(u => ({ uid: u, p: DB[u] }));
}
const whoIs = (uid, p) => ({ uid, name: p.name, mmr: p.mmr, g: p.g, online: byUid.has(uid), pending: (p.gifts || []).length });
function sendGifts(c) { if (c && c.p && c.p.gifts && c.p.gifts.length) send(c, { t: 'gifts', list: c.p.gifts.slice(0, 20) }); }
function adminClaim(c, m, ip) {
  if (!ADMIN_ON) return send(c, { t: 'admin', on: 0, err: 'Admin is switched off on this server. Set ADMIN_KEY (12+ characters) and restart.' });
  const now = Date.now(); let f = adminFails.get(ip);
  if (f && now - f.t > 15 * 60e3) { adminFails.delete(ip); f = null; }
  if (f && f.n >= 10) return send(c, { t: 'admin', on: 0, err: 'Too many wrong passwords. Try again in 15 minutes.' });
  if (!crypto.timingSafeEqual(sha(String(m.key || '').slice(0, 200)), sha(ADMIN_KEY))) {
    adminFails.set(ip, { n: (f ? f.n : 0) + 1, t: f ? f.t : now }); return send(c, { t: 'admin', on: 0, err: 'Wrong password.' });
  }
  adminFails.delete(ip); c.adm = true; c.p.adm = KH; dirty = true; flush();
  console.log('admin unlocked for', c.p.name || '(no name)');
  send(c, { t: 'admin', on: 1 });
}
function adminGift(c, m) {
  const reply = o => send(c, { t: 'agr', ...o });
  const pos = String(m.pos), ovr = +m.ovr, age = +m.age, nm = String(m.nm || '').replace(/\s+/g, ' ').trim();
  if (pos.length !== 1 || !'GDMA'.includes(pos)) return reply({ err: 'Pick a position.' });
  if (!Number.isInteger(ovr) || ovr < 40 || ovr > 125) return reply({ err: 'Rating must be a whole number from 40 to 125.' });
  if (!Number.isInteger(age) || age < 16 || age > 40) return reply({ err: 'Age must be a whole number from 16 to 40.' });
  if (nm && !/^[\p{L}\p{N} _.-]{1,16}$/u.test(nm)) return reply({ err: 'Card names can only use letters, numbers, spaces and _ . - (16 max).' });
  let hits = findByName(m.who);
  if (m.uid) hits = hits.filter(h => h.uid === String(m.uid));
  if (!hits.length) return reply({ err: 'No player called "' + clean(m.who, 16) + '" has connected to the server yet. They need to open Play Online once.' });
  if (hits.length > 1) return reply({ err: 'More than one player has that name. Pick the right one.', candidates: hits.slice(0, 8).map(h => whoIs(h.uid, h.p)) });
  const { uid, p } = hits[0];
  p.gifts = p.gifts || [];
  if (p.gifts.length >= GIFT_MAX_PENDING) return reply({ err: 'That player already has ' + GIFT_MAX_PENDING + ' gifts waiting.' });
  const g = { id: crypto.randomBytes(8).toString('hex'), pos, ovr, age, nm };
  p.gifts.push(g); dirty = true; flush();   // written straight away so a restart cannot lose a gift
  console.log('gift', g.id, pos, ovr, 'to', p.name);
  const t = byUid.get(uid); if (t) sendGifts(t);
  reply({ ok: true, to: { name: p.name }, delivered: !!t });
}

/* ---------- http: the game page (gzip + ETag), health, stats ---------- */
const GAME_FILE = path.join(__dirname, 'index.html');
let GAME = { m: 0, raw: null, gz: null, etag: '' };
function loadGame(cb) {
  fs.stat(GAME_FILE, (e, st) => {
    if (e) return cb(null);
    if (GAME.raw && GAME.m === st.mtimeMs) return cb(GAME);
    fs.readFile(GAME_FILE, (e2, buf) => {
      if (e2) return cb(null);
      GAME = { m: st.mtimeMs, raw: buf, gz: zlib.gzipSync(buf, { level: 9 }), etag: '"' + Math.floor(st.mtimeMs).toString(36) + '-' + buf.length.toString(36) + '"' };
      cb(GAME);
    });
  });
}
const server = http.createServer((req, res) => {
  const url = String(req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/stats') { res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' }); return res.end(JSON.stringify({ connected: wss.clients.size, searching: queue.length, rooms: rooms.size, players: Object.keys(DB).length })); }
  if (url === '/ads.txt') { return fs.readFile(path.join(__dirname, 'ads.txt'), (e, buf) => { if (e) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('ads.txt not found'); } res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'cache-control': 'no-cache' }); res.end(buf); }); }
  if (url === '/favicon.ico') { res.writeHead(204); return res.end(); }
  if (req.method === 'GET' && (url === '/' || url === '/index.html')) {
    return loadGame(g => {
      if (!g) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('index.html was not found next to server.js'); }
      const h = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag: g.etag, vary: 'Accept-Encoding', 'x-content-type-options': 'nosniff' };
      if (req.headers['if-none-match'] === g.etag) { res.writeHead(304, h); return res.end(); }
      if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) { h['content-encoding'] = 'gzip'; h['content-length'] = g.gz.length; res.writeHead(200, h); return res.end(g.gz); }
      h['content-length'] = g.raw.length; res.writeHead(200, h); res.end(g.raw);
    });
  }
  res.writeHead(404); res.end();
});
/* live traffic is never compressed or batched: snapshots are already deltas, and deflate only adds latency and CPU */
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024, perMessageDeflate: false });

let nextId = 1;
const queue = [];
const rooms = new Map();
const recent = new Map();      // "uidA|uidB" -> [timestamps of rated games]
const ipCount = new Map();
/* the proxy appends the real address LAST; the first entry is whatever the client claimed, so it can be forged */
const clientIp = req => String(req.headers['x-forwarded-for'] || '').split(',').pop().trim() || req.socket.remoteAddress || '?';
const originOk = o => { if (!ORIGINS.length) return true; let h = ''; try { h = new URL(String(o || '')).host; } catch (e) { return false; } return ORIGINS.some(a => { try { return new URL(a.includes('://') ? a : 'https://' + a).host === h; } catch (e) { return h === a; } }); };
const ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
const code4 = () => { for (let n = 0; n < 50; n++) { let c = ''; for (let i = 0; i < 4; i++) c += ALPHA[Math.random() * ALPHA.length | 0]; if (!rooms.has(c)) return c; } return null; };

const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f<>]/g, '').slice(0, n);
const num = (v, lo, hi, d) => { v = +v; return Number.isFinite(v) ? Math.max(lo, Math.min(hi, Math.round(v))) : d; };
const color = v => /^#[0-9a-fA-F]{3,8}$/.test(String(v)) ? String(v) : '#888888';
const POS = new Set(['G', 'D', 'M', 'A', 'LB', 'RB', 'CB', 'LM', 'RM', 'CM', 'ST', 'W']);

function sanitizeInfo(i) {
  if (!i || !Array.isArray(i.pl) || i.pl.length !== 6 || !Array.isArray(i.tn)) return null;
  const pl = i.pl.map(p => p && ({
    name: clean(p.name, 26), pos: POS.has(String(p.pos)) ? String(p.pos) : clean(p.pos, 3),
    ovr: num(p.ovr, 1, 130, 50), pac: num(p.pac, 1, 130, 50), sho: num(p.sho, 1, 130, 50),
    pas: num(p.pas, 1, 130, 50), def: num(p.def, 1, 130, 50), dri: num(p.dri, 1, 130, 50), xp: 0,
  }));
  if (pl.some(p => !p || !p.name)) return null;
  return { tn: [clean(i.tn[0], 24), color(i.tn[1]), color(i.tn[2])], pl };
}
const send = (c, o) => { if (c && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };

/* ---------- ratings (Elo, bigger steps while a player is new) ---------- */
const kFor = p => p.g < 10 ? 40 : p.g < 30 ? 28 : 20;
function elo(p, oppMmr, S, gd, capped) {
  if (capped) return 0;
  const E = 1 / (1 + Math.pow(10, (oppMmr - p.mmr) / 400));
  const mult = S === 1 ? 1 + 0.1 * Math.min(Math.max(gd - 1, 0), 3) : 1;
  return Math.round(kFor(p) * (S - E) * mult);
}
const ratedMsg = (c, d, capped) => ({ t: 'rated', delta: d, capped, ...pub(c.p), rank: rankOf(c.p) });
/* sa = result for side a: 1 win, .5 draw, 0 loss */
function settle(match, sa, gd) {
  if (match.done || match.rated) return; match.done = true; match.live = false; match.rated = true;
  const A = match.a, B = match.b; if (!A.p || !B.p) return;
  const key = [A.uid, B.uid].sort().join('|'), now = Date.now();
  const hist = (recent.get(key) || []).filter(t => now - t < 3600e3), capped = hist.length >= PAIR_LIMIT;
  if (!capped) hist.push(now); recent.set(key, hist);
  const am = A.p.mmr, bm = B.p.mmr;
  const da = elo(A.p, bm, sa, gd, capped), db = elo(B.p, am, 1 - sa, gd, capped);
  for (const [c, d, s] of [[A, da, sa], [B, db, 1 - sa]]) {
    c.p.mmr = Math.max(100, c.p.mmr + d); c.p.g++; if (s === 1) c.p.w++; else if (s === 0) c.p.l++; else c.p.d++;
    send(c, ratedMsg(c, d, capped));
  }
  dirty = true;
}
/* the host reports the final score: a = host */
const MAX_GOALS_TOTAL = 30, SCORE_TOLERANCE = 1, GUEST_WAIT_MS = 8000;
/* the host reports the final score, the guest reports the score it saw. A result is rated only if both agree (within a goal, since the last snapshot can be lost) and it is plausible; otherwise it is voided, so a modified host cannot invent a result. */
function settleScore(match, sc, pw) {
  if (!match || !match.ranked || !match.live || match.done || match.hs) return;
  match.hs = { sc: [num(sc && sc[0], 0, 99, 0), num(sc && sc[1], 0, 99, 0)], pw };
  if (match.gs) return finalize(match);
  clearTimeout(match.tm); match.tm = setTimeout(() => finalize(match), GUEST_WAIT_MS);
}
function voidMatch(match, why, blame) {
  if (match.done) return; if (why) console.log('void ranked match:', why);
  if (blame) addVoid(match.a), addVoid(match.b); match.done = true; match.live = false; clearTimeout(match.tm);
  send(match.a, ratedMsg(match.a, 0, true)); send(match.b, ratedMsg(match.b, 0, true));
}
function finalize(match) {
  if (!match || match.done || !match.hs) return; clearTimeout(match.tm);
  const h = match.hs.sc, g = match.gs;
  const secs = (Date.now() - match.t0) / 1000;
  if (h[0] + h[1] > MAX_GOALS_TOTAL) return voidMatch(match, 'too many goals', 1);
  if (h[0] + h[1] > Math.ceil(secs / MIN_SEC_PER_GOAL)) return voidMatch(match, 'goals faster than the clock allows', 1);   // a rewritten host cannot score faster than a real match
  if (match.flags >= FLAG_LIMIT) return voidMatch(match, 'guest flagged host snapshots', 0);
  if (g && Math.abs(g[0] - h[0]) + Math.abs(g[1] - h[1]) > SCORE_TOLERANCE) return voidMatch(match, 'host and guest scores disagree', 1);   // host and guest disagree: no rating change
  settleFinal(match, h, match.hs.pw);
}
function settleFinal(match, sc, pw) {
  if (!match || !match.ranked || !match.live || match.done) return;
  const a = num(sc && sc[0], 0, 99, 0), b = num(sc && sc[1], 0, 99, 0);
  if (Date.now() - match.t0 < MIN_MATCH_SEC * 1000) { match.done = true; match.live = false; send(match.a, ratedMsg(match.a, 0, true)); send(match.b, ratedMsg(match.b, 0, true)); return; }
  const hostSide = match.a.role === 'host' ? match.a : match.b;
  const s = a > b ? 1 : a < b ? 0 : (pw === 0 ? 1 : pw === 1 ? 0 : .5);   // from the host's side
  settle(match, hostSide === match.a ? s : 1 - s, Math.abs(a - b));
}

/* ---------- pairing ---------- */
function unlink(c, notify) {
  const p = c.partner; c.partner = null; c.match = null;
  if (p) { p.partner = null; p.match = null; if (notify) send(p, { t: 'left' }); }
}
function leaveAll(c, notify) {
  const qi = queue.indexOf(c); if (qi >= 0) queue.splice(qi, 1);
  if (c.room) { if (rooms.get(c.room) === c) rooms.delete(c.room); c.room = null; }
  const m = c.match;   // leaving a live ranked match = a loss
  if (m && m.hs && !m.done) finalize(m);
  else if (m && m.ranked && m.live && !m.done) settle(m, m.a === c ? 0 : 1, 1);
  unlink(c, notify);
}
function pair(host, guest, ranked) {
  leaveAll(host, false); leaveAll(guest, false);
  const match = { a: host, b: guest, ranked, live: false, done: false, roles: 0, t0: Date.now() };
  host.match = guest.match = match; host.partner = guest; guest.partner = host; host.role = 'host'; guest.role = 'guest';
  send(host, { t: 'matched', role: 'host', opp: guest.name, ranked, oppMmr: ranked ? guest.p.mmr : 0 });
  send(guest, { t: 'matched', role: 'guest', opp: host.name, ranked, oppMmr: ranked ? host.p.mmr : 0 });
}
setInterval(() => {
  const now = Date.now(); queue.sort((a, b) => a.since - b.since);
  for (let i = 0; i < queue.length; i++) {
    const a = queue[i];
    for (let j = i + 1; j < queue.length; j++) {
      const b = queue[j]; if (a.uid && a.uid === b.uid) continue;
      const w = Math.min(WIN_BASE + WIN_GROW * (now - a.since) / 1000, WIN_BASE + WIN_GROW * (now - b.since) / 1000);
      if (Math.abs(a.p.mmr - b.p.mmr) <= w) { pair(a, b, true); i = -1; break; }   // longest waiter hosts
    }
  }
  for (const c of queue) send(c, { t: 'q', range: Math.round(WIN_BASE + WIN_GROW * (now - c.since) / 1000), n: queue.length });
}, 1000);

/* protocol abuse (flooding, malformed or impossible messages): a few are tolerated, then the connection is dropped and ranked is paused */
function strike(c, why) {
  if (c.kicked || ++c.strikes < STRIKE_LIMIT) return;
  c.kicked = true;
  console.log('kicked for', why, c.p && c.p.name || c.ip);
  if (c.p) { c.p.ban = Date.now() + STRIKE_BAN_MS; dirty = true; }
  try { c.ws.close(1008, 'abuse'); } catch (e) { }
}
const HOST_ONLY = new Set(['start', 's', 'over']), GUEST_ONLY = new Set(['hello', 'in', 'joy', 'gend']), EITHER = new Set(['rm', 'nonce', 'rtc']);

wss.on('connection', (ws, req) => {
  req.socket.setNoDelay(true);   // send small packets immediately (no Nagle delay)
  if (!originOk(req.headers.origin)) { ws.close(1008, 'origin'); return; }
  const ip = clientIp(req);
  if ((ipCount.get(ip) || 0) >= MAX_CONN_PER_IP) { ws.close(1013, 'busy'); return; }
  ipCount.set(ip, (ipCount.get(ip) || 0) + 1);
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });
  const c = { id: nextId++, ws, uid: '', p: null, name: '', role: '', partner: null, match: null, room: null, since: 0, n: 0, t0: Date.now(), tn: {}, strikes: 0, ip };
  ws.on('message', raw => {
    const now = Date.now(); if (now - c.t0 >= 1000) { c.t0 = now; c.n = 0; c.tn = {}; } if (++c.n > MAX_MSG_PER_SEC) return strike(c, 'flood');
    let m; try { m = JSON.parse(raw); } catch (e) { return strike(c, 'bad json'); }
    if (!m || typeof m !== 'object' || Array.isArray(m)) return strike(c, 'bad shape');
    if (typeof m.t !== 'string' || m.t.length > 10) return strike(c, 'bad type');
    { const key = m.t === 'r' && m.d && typeof m.d.k === 'string' ? m.d.k.slice(0, 8) : m.t, lim = RATE[key]; if (lim) { c.tn[key] = (c.tn[key] || 0) + 1; if (c.tn[key] > lim) return strike(c, 'rate ' + key); } }
    if (m.name !== undefined) { c.name = clean(m.name, 16); if (m.t !== 'auth' && isImpostor(c)) c.name = 'Player'; if (m.t !== 'auth' && c.p && c.name !== c.p.name && nameTaken(c.uid, c.name)) { c.name = c.p.name; send(c, { t: 'nametaken' }); } if (c.p) c.p.name = c.name; }
    switch (m.t) {
      case 'auth': {
        const uid = clean(m.uid, 64); if (uid.length < 8 || c.uid) return;   // one identity per connection: no swapping accounts mid-session
        c.uid = uid; c.p = player(uid); if (c.name && nameTaken(uid, c.name)) { c.name = c.p.name = ''; send(c, { t: 'nametaken' }); } else if (c.name) c.p.name = c.name; dirty = true;
        /* admin is locked to one player name: the first account to connect with it claims it for good, nobody else can take it afterwards */
        if (isImpostor(c)) { c.name = c.p.name = 'Player'; dirty = true; send(c, { t: 'err', m: 'That name belongs to the game owner and was changed to Player.' }); }
        if (normName(c.p.name) === ADMIN_NAME && !c.p.adm && !Object.values(DB).some(q => q.adm === 'name')) { c.p.adm = 'name'; dirty = true; flush(); console.log('admin claimed by', c.p.name, uid.slice(0, 8)); }
        byUid.set(uid, c); c.adm = (c.p.adm === 'name' && normName(c.p.name) === ADMIN_NAME) || (ADMIN_ON && c.p.adm === KH); if (c.adm) send(c, { t: 'admin', on: 1 });
        send(c, { t: 'me', ...pub(c.p), rank: c.p.g ? rankOf(c.p) : 0 }); sendGifts(c); break;
      }
      case 'find':
        if (c.partner) return; if (!c.p) return send(c, { t: 'err', m: 'Sign-in failed, reconnect and try again.' });
        if (banLeft(c.p)) return send(c, { t: 'err', m: banMsg(c.p) });
        leaveAll(c, false); c.since = Date.now(); queue.push(c); send(c, { t: 'queued', mmr: c.p.mmr }); break;
      case 'create': {
        if (c.partner) return; leaveAll(c, false);
        const code = code4(); if (!code) return send(c, { t: 'err', m: 'Server is busy, try again.' });
        c.room = code; rooms.set(code, c); send(c, { t: 'room', code }); break;
      }
      case 'join': {
        if (c.partner) return; const code = clean(m.code, 4).toUpperCase(), h = rooms.get(code);
        if (!h || h === c || h.partner) return send(c, { t: 'err', m: 'Room not found or already full.' });
        pair(h, c, false); break;
      }
      case 'lb': {
        const top = Object.values(DB).filter(q => q.g > 0).sort((a, b) => b.mmr - a.mmr).slice(0, 20).map(q => ({ n: q.name || 'Player', mmr: q.mmr, w: q.w, l: q.l, d: q.d }));
        send(c, { t: 'lb', top, me: c.p ? { ...pub(c.p), rank: c.p.g ? rankOf(c.p) : 0 } : null }); break;
      }
      case 'aclaim': if (!c.p) return; adminClaim(c, m, ip); break;
      case 'asearch': case 'agift':
        if (!c.adm) return send(c, { t: 'admin', on: 0 });   // not the admin account: nothing happens
        if (m.t === 'agift') { adminGift(c, m); break; }
        { const q = normName(m.q); const out = q ? Object.keys(DB).filter(u => DB[u].name && normName(DB[u].name).includes(q)).slice(0, 8).map(u => whoIs(u, DB[u])) : []; send(c, { t: 'asr', players: out }); }
        break;
      case 'gack': {   // the game confirms it added these gifts to the squad, so the server stops holding them
        if (!c.p || !Array.isArray(m.ids) || !c.p.gifts) return;
        const ids = new Set(m.ids.slice(0, 50).map(x => clean(x, 40))), n = c.p.gifts.length;
        c.p.gifts = c.p.gifts.filter(g => !ids.has(g.id)); if (!c.p.gifts.length) delete c.p.gifts;
        if ((c.p.gifts ? c.p.gifts.length : 0) !== n) dirty = true; break;
      }
      case 'ping': send(c, { t: 'pong', ts: num(m.ts, 0, 9e15, 0) }); break;
      case 'cancel': leaveAll(c, true); break;
      /* result sent straight to the server by the host (use this if match traffic goes peer-to-peer and never passes through here) */
      case 'over': if (c.role === 'host' && c.match) settleScore(c.match, m.sc, m.pw); break;
      case 'live': if (c.role === 'host' && c.match && !c.match.live && !c.match.done && !c.match.rated) { c.match.live = true; c.match.t0 = Date.now(); } break;   // once per match: a host cannot reset the clock or revive a settled game
      /* a client saw impossible snapshots from its opponent (teleporting, jumping scores). Never punishes on its own (it could be a false report), it only stops the match from being rated. */
      case 'flag': if (c.match && c.match.ranked && c.match.live && !c.match.done && c.role === 'guest') { c.match.flags = (c.match.flags || 0) + 1; console.log('flag', clean(m.why, 40), 'from', c.p && c.p.name); } break;
      case 'r': {
        const p = c.partner, d = m.d; if (!p || !d || typeof d.k !== 'string') return;
        /* clients agree on who hosts (random-number handshake); the first 'hello' tells us who the guest is, after that roles are enforced */
        if (d.k === 'hello' && c.match && !c.match.roles) { c.role = 'guest'; p.role = 'host'; c.match.roles = 1; }
        if (d.k === 'nonce') d.n = +d.n || 0;
        if (HOST_ONLY.has(d.k) ? c.role !== 'host' : GUEST_ONLY.has(d.k) ? c.role !== 'guest' : !EITHER.has(d.k)) return;
        if (d.k === 'rtc' && raw.length > RTC_MAX) return;
        if (d.k === 'hello') { d.i = sanitizeInfo(d.i); if (!d.i) return; }
        if (d.k === 'start') { d.h = sanitizeInfo(d.h); d.g = sanitizeInfo(d.g); if (!d.h || !d.g) return; if (c.match && !c.match.rated) { c.match.live = true; c.match.done = false; c.match.t0 = Date.now(); } }
        if (d.k === 'in') { d.a = clean(d.a, 16); d.d = d.d ? 1 : 0; }
        if (d.k === 'gend') { if (c.match && !c.match.gs) { c.match.gs = [num(d.sc && d.sc[0], 0, 99, 0), num(d.sc && d.sc[1], 0, 99, 0)]; if (c.match.hs) finalize(c.match); } return; }   // server-only message, not relayed
        if (d.k === 'over') settleScore(c.match, d.sc, d.pw);
        send(p, { t: 'r', d }); break;
      }
    }
  });
  ws.on('close', () => { if (c.uid && byUid.get(c.uid) === c) byUid.delete(c.uid); leaveAll(c, true); const n = (ipCount.get(ip) || 1) - 1; if (n <= 0) ipCount.delete(ip); else ipCount.set(ip, n); });
  ws.on('error', () => { });
});

/* drop dead connections (closed tabs, lost wifi) so opponents are told promptly */
setInterval(() => { wss.clients.forEach(ws => { if (ws.isAlive === false) return ws.terminate(); ws.isAlive = false; ws.ping(); }); }, 20000);

server.listen(PORT, () => console.log('Pitch Fury server listening on :' + PORT));
