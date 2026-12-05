'use strict';
/*
 * QUVYXAL — servidor online
 * - Serve o jogo (index.html) e o WebSocket na MESMA porta.
 * - 5 servidores (salas separadas): s1..s5.
 * - Posição dos jogadores, chat, troca de itens, mercado de jogadores,
 *   caixa de entrada (entrega itens/gold mesmo se o jogador estiver offline).
 *
 * Variáveis de ambiente (todas opcionais):
 *   PORT            porta (padrão 3000; o Render define sozinho)
 *   DATA_DIR        pasta onde ficam os dados (padrão ./data). Use um disco persistente!
 *   MAX_PER_ROOM    máximo de jogadores por servidor (padrão 150)
 *   ALLOWED_ORIGINS lista separada por vírgula de sites autorizados (padrão: todos)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const MAX_PER_ROOM = Number(process.env.MAX_PER_ROOM) || 150;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const ROOMS = ['s1', 's2', 's3', 's4', 's5'];
const TICK_MS = 100;          // envio de posições: 10x por segundo
const AOI = 1800;             // só envia jogadores a até 1800 unidades de distância
const MAP_W = 40000, MAP_H = 20000;
const MAX_LISTINGS_PER_PLAYER = 30;
const MAX_INBOX = 1000;
const OFFER_TTL_MS = 60000;

/* ------------------------------------------------------------------ */
/* Persistência simples em arquivos JSON (gravação atômica)            */
/* ------------------------------------------------------------------ */
try { fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (e) { console.warn('Não consegui criar', DATA_DIR, e.message); }
const PLAYERS_FILE = path.join(DATA_DIR, 'players.json');
const MARKET_FILE = path.join(DATA_DIR, 'market.json');

function readJson(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch (e) { return fallback; }
}
function writeJsonAtomic(file, data) {
  try {
    const tmp = file + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(data));
    fs.renameSync(tmp, file);
  } catch (e) { console.warn('Falha ao salvar', file, e.message); }
}

// players[lname] = { name, th (hash do token), inbox:[], seq }
const players = readJson(PLAYERS_FILE, {});
// market: id -> listing
const market = new Map();
for (const l of readJson(MARKET_FILE, [])) if (l && l.id && ROOMS.includes(l.room)) market.set(l.id, l);

let dirtyPlayers = false, dirtyMarket = false, saveTimer = null;
function markDirty(kind, immediate) {
  if (kind === 'players') dirtyPlayers = true; else dirtyMarket = true;
  if (immediate) return flush();
  if (!saveTimer) saveTimer = setTimeout(flush, 1500);
}
function flush() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  if (dirtyPlayers) { dirtyPlayers = false; writeJsonAtomic(PLAYERS_FILE, players); }
  if (dirtyMarket) { dirtyMarket = false; writeJsonAtomic(MARKET_FILE, [...market.values()]); }
}

/* ------------------------------------------------------------------ */
/* Estado em memória                                                   */
/* ------------------------------------------------------------------ */
const rooms = {};
for (const r of ROOMS) rooms[r] = { clients: new Set(), chat: [] };
const online = new Map();              // lname -> client
const ipCount = new Map();
const offers = new Map();              // oid -> { from, toName, items, state, timer }
let nextId = 1;

const hashToken = t => crypto.createHash('sha256').update('quvyxal:' + t).digest('hex');
const lower = s => String(s).toLowerCase();
const roomCount = r => rooms[r].clients.size;

const cleanName = s => String(s || '').replace(/[^\p{L}\p{N}_-]/gu, '').slice(0, 16);
const cleanText = (s, max) => String(s == null ? '' : s).replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
const isInt = (n, a, b) => Number.isSafeInteger(n) && n >= a && n <= b;
const num = (v, a, b, d) => { v = Number(v); return Number.isFinite(v) ? Math.max(a, Math.min(b, v)) : d; };

function send(c, obj) {
  if (c && c.ws.readyState === 1) { try { c.ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj)); } catch (e) { /* ignora */ } }
}
function broadcast(room, obj, except) {
  const s = JSON.stringify(obj);
  for (const c of rooms[room].clients) if (c !== except) send(c, s);
}
const sys = (c, m) => send(c, { t: 'sys', m });

/* ------------------------------------------------------------------ */
/* Caixa de entrada (itens/gold entregues com segurança)               */
/* ------------------------------------------------------------------ */
function addInbox(lname, ev) {
  const pl = players[lname];
  if (!pl) return false;
  if (pl.inbox.length >= MAX_INBOX) return false;
  ev.n = ++pl.seq;
  ev.at = Date.now();
  pl.inbox.push(ev);
  markDirty('players', true);
  const c = online.get(lname);
  if (c && c.joined) send(c, { t: 'inbox', l: [ev] });
  return true;
}
function hasPendingSold(lname, id) {
  const pl = players[lname];
  return !!pl && pl.inbox.some(e => e.k === 'sold' && e.id === id);
}

/* ------------------------------------------------------------------ */
/* Entrar no servidor                                                  */
/* ------------------------------------------------------------------ */
function onJoin(c, m) {
  if (c.joined) return;
  const room = ROOMS.includes(m.room) ? m.room : 's1';
  if (roomCount(room) >= MAX_PER_ROOM) {
    send(c, { t: 'sys', m: '⚠️ Este servidor está lotado. Escolha outro em Configurações > Servidores.' });
    return c.ws.close(4000, 'full');
  }
  const tk = typeof m.tk === 'string' && m.tk.length >= 16 && m.tk.length <= 128 ? m.tk : null;
  const th = tk ? hashToken(tk) : null;

  let name = cleanName(m.name) || ('Heroi' + (100 + Math.floor(Math.random() * 900)));
  const taken = n => {
    const ln = lower(n);
    const o = online.get(ln);
    if (o && !(th && o.th === th)) return true;
    const pl = players[ln];
    if (pl && pl.th !== th) return true;
    if (!th && pl) return true;            // sem token não pode usar nome reservado
    return false;
  };
  let guard = 0;
  while (taken(name) && guard++ < 50) name = cleanName(name).slice(0, 12) + (100 + Math.floor(Math.random() * 900));
  if (taken(name)) return c.ws.close(4002, 'name');

  const ln = lower(name);
  // mesma conta já conectada (outra aba/aparelho): derruba a conexão antiga
  const old = online.get(ln);
  if (old && old !== c) {
    sys(old, '⚠️ Sua conta entrou em outro lugar. Esta conexão foi encerrada.');
    old.kicked = true;
    old.ws.close(4001, 'dup');
    leave(old);
  }

  c.joined = true; c.room = room; c.name = name; c.ln = ln; c.th = th;
  c.st = { x: 20000, y: 10000, c: 'knight', s: '', h: 1, m: 1, l: 1, g: 0, f: '', w: 0 };
  c.lastCount = -1; c.lastSent = 0;
  if (th && !players[ln]) { players[ln] = { name, th, inbox: [], seq: 0, created: Date.now() }; markDirty('players', true); }
  c.account = !!(th && players[ln] && players[ln].th === th);
  c.st.c = cleanText(m.c, 12) || 'knight';
  c.st.s = cleanText(m.s, 30);

  online.set(ln, c);
  rooms[room].clients.add(c);

  send(c, { t: 'welcome', id: c.id, name, room, n: roomCount(room), account: c.account, seq: c.account ? players[ln].seq : 0 });
  for (const h of rooms[room].chat) send(c, { t: 'chat', n: h.n, m: h.m });
  if (c.account) {
    const pl = players[ln];
    if (pl.inbox.length) send(c, { t: 'inbox', l: pl.inbox });
  }
  send(c, { t: 'ready' });
  broadcast(room, { t: 'sys', m: '➡️ ' + name + ' entrou no ' + room.toUpperCase() + '.' }, c);
}

function leave(c) {
  if (!c.room) return;
  rooms[c.room].clients.delete(c);
  if (online.get(c.ln) === c) online.delete(c.ln);
  for (const [oid, o] of offers) {
    if (o.from === c || o.to === c) { clearTimeout(o.timer); offers.delete(oid); if (o.from !== c) sys(o.from, '🤝 ' + c.name + ' saiu; a troca foi cancelada.'); else if (o.to) sys(o.to, '🤝 ' + c.name + ' saiu; a troca foi cancelada.'); }
  }
  const room = c.room;
  c.room = null;
  if (!c.kicked) broadcast(room, { t: 'sys', m: '⬅️ ' + c.name + ' saiu.' });
}

/* ------------------------------------------------------------------ */
/* Posição                                                             */
/* ------------------------------------------------------------------ */
function onState(c, m) {
  const now = Date.now();
  if (now - (c.lastSt || 0) < 40) return;
  c.lastSt = now;
  const s = c.st;
  s.x = Math.round(num(m.x, 0, MAP_W, s.x));
  s.y = Math.round(num(m.y, 0, MAP_H, s.y));
  s.c = cleanText(m.c, 12) || s.c;
  s.s = cleanText(m.s, 30);
  s.m = Math.round(num(m.m, 1, 1e9, s.m));
  s.h = Math.round(num(m.h, 0, s.m, s.h));
  s.l = Math.round(num(m.l, 1, 9999, s.l));
  s.g = m.g ? 1 : 0;
  s.f = ['up', 'left', 'right', 'down'].includes(m.f) ? m.f : '';
  s.w = m.w ? 1 : 0;
}

function tick() {
  for (const r of ROOMS) {
    const list = [...rooms[r].clients].filter(c => c.joined);
    const n = list.length;
    for (const a of list) {
      const out = [];
      for (const b of list) {
        if (a === b || a.st.g !== b.st.g) continue;
        if (Math.abs(a.st.x - b.st.x) > AOI || Math.abs(a.st.y - b.st.y) > AOI) continue;
        const q = b.st;
        out.push({ i: b.id, n: b.name, x: q.x, y: q.y, c: q.c, s: q.s, h: q.h, m: q.m, l: q.l, g: q.g, f: q.f, w: q.w });
      }
      if (!out.length && a.lastSent === 0 && a.lastCount === n) continue;
      a.lastSent = out.length; a.lastCount = n;
      send(a, { t: 'p', n, l: out });
    }
  }
}
setInterval(tick, TICK_MS);

/* ------------------------------------------------------------------ */
/* Chat                                                                */
/* ------------------------------------------------------------------ */
function onChat(c, m) {
  const text = cleanText(m.m, 200);
  if (!text) return;
  const now = Date.now();
  c.chatTimes = (c.chatTimes || []).filter(t => now - t < 6000);
  if (c.chatTimes.length >= 5) return sys(c, '⏳ Calma! Você está enviando mensagens rápido demais.');
  c.chatTimes.push(now);
  const room = rooms[c.room];
  room.chat.push({ n: c.name, m: text });
  if (room.chat.length > 30) room.chat.shift();
  broadcast(c.room, { t: 'chat', n: c.name, m: text }, c);
}

/* ------------------------------------------------------------------ */
/* Troca de itens entre jogadores                                      */
/* ------------------------------------------------------------------ */
function validItems(items) {
  if (!Array.isArray(items) || items.length < 1 || items.length > 5) return null;
  const out = [];
  for (const it of items) {
    if (!it || typeof it !== 'object' || Array.isArray(it)) return null;
    let s; try { s = JSON.stringify(it); } catch (e) { return null; }
    if (s.length > 3000 || typeof it.name !== 'string') return null;
    out.push({ ...it, equipped: false });
  }
  return out;
}
function onOffer(c, m) {
  const oid = typeof m.oid === 'string' && /^[a-z0-9]{4,16}$/.test(m.oid) ? m.oid : null;
  const items = validItems(m.items);
  if (!oid || !items || offers.has(oid)) return sys(c, '🤝 Oferta inválida.');
  const target = online.get(lower(cleanName(m.to)));
  if (!target || target.room !== c.room || target === c) return sys(c, '🤝 "' + cleanText(m.to, 16) + '" não está online neste servidor.');
  let mine = 0; for (const o of offers.values()) if (o.from === c) mine++;
  if (mine >= 3) return sys(c, '🤝 Você já tem ofertas demais pendentes.');
  const o = { from: c, to: target, items, state: 'sent', timer: null };
  o.timer = setTimeout(() => { if (offers.delete(oid)) { sys(c, '🤝 A oferta para ' + target.name + ' expirou.'); } }, OFFER_TTL_MS);
  offers.set(oid, o);
  send(target, { t: 'offer', from: c.name, oid, items });
}
function onAnswer(c, m, yes) {
  const o = offers.get(m.oid);
  if (!o || o.to !== c || o.state !== 'sent') return;
  if (yes) { o.state = 'accepted'; send(o.from, { t: 'accepted', oid: m.oid }); }
  else { clearTimeout(o.timer); offers.delete(m.oid); send(o.from, { t: 'declined', by: c.name }); }
}
function onCancel(c, m) {
  const o = offers.get(m.oid);
  if (!o || o.from !== c) return;
  clearTimeout(o.timer); offers.delete(m.oid);
  sys(o.to, '🤝 ' + c.name + ' cancelou a troca.');
}
function onGive(c, m) {
  const o = offers.get(m.oid);
  if (!o || o.from !== c || o.state !== 'accepted') return;
  clearTimeout(o.timer); offers.delete(m.oid);
  const target = o.to;
  if (target.account && addInbox(target.ln, { k: 'recv', from: c.name, items: o.items })) return;
  send(target, { t: 'receive', from: c.name, items: o.items });
}

/* ------------------------------------------------------------------ */
/* Mercado de jogadores                                                */
/* ------------------------------------------------------------------ */
function publicListing(l) { return { id: l.id, item: l.item, price: l.price, currency: l.currency, seller: l.seller }; }
function marketNotify(room) { broadcast(room, { t: 'mchg' }); }

function onMList(c, m) {
  if (!c.account) return send(c, { t: 'mfail', id: m.id, why: 'Atualize o jogo para usar o mercado online.' });
  const id = typeof m.id === 'string' && /^[\w-]{6,48}$/.test(m.id) ? m.id : null;
  if (!id) return;
  const ex = market.get(id);
  if (ex) return send(c, ex.sl === c.ln ? { t: 'mlisted', id } : { t: 'mfail', id, why: 'Anúncio inválido.' });
  const price = Number(m.price);
  const currency = m.currency === 'gems' ? 'gems' : m.currency === 'gold' ? 'gold' : null;
  const it = m.item;
  let ok = isInt(price, 1, 999999999) && currency && it && typeof it === 'object' && !Array.isArray(it) && typeof it.name === 'string';
  if (ok) { try { ok = JSON.stringify(it).length <= 3000; } catch (e) { ok = false; } }
  if (!ok) return send(c, { t: 'mfail', id, why: 'Anúncio inválido.' });
  let count = 0; for (const l of market.values()) if (l.sl === c.ln) count++;
  if (count >= MAX_LISTINGS_PER_PLAYER) return send(c, { t: 'mfail', id, why: 'Limite de ' + MAX_LISTINGS_PER_PLAYER + ' anúncios atingido.' });
  market.set(id, { id, room: c.room, seller: c.name, sl: c.ln, item: { ...it, equipped: false }, price, currency, at: Date.now() });
  markDirty('market', true);
  send(c, { t: 'mlisted', id });
  marketNotify(c.room);
}
function onMGet(c) {
  const l = [...market.values()].filter(x => x.room === c.room).sort((a, b) => b.at - a.at).slice(0, 500).map(publicListing);
  send(c, { t: 'mkt', l });
}
function onMBuy(c, m) {
  if (!c.account) return send(c, { t: 'mfail', id: m.id, why: 'Atualize o jogo para usar o mercado online.' });
  const l = market.get(m.id);
  if (!l || l.room !== c.room) return send(c, { t: 'mfail', id: m.id, why: 'Este item já foi vendido.' });
  if (l.sl === c.ln) return send(c, { t: 'mfail', id: m.id, why: 'Você não pode comprar o seu próprio item.' });
  if (!players[l.sl]) return send(c, { t: 'mfail', id: m.id, why: 'Anúncio indisponível.' });
  if (!addInbox(c.ln, { k: 'buy', id: l.id, item: l.item, price: l.price, currency: l.currency, seller: l.seller })) return send(c, { t: 'mfail', id: m.id, why: 'Sua caixa de entrada está cheia.' });
  market.delete(l.id);
  addInbox(l.sl, { k: 'sold', id: l.id, name: l.item.name, price: l.price, currency: l.currency, buyer: c.name });
  markDirty('market', true);
  send(c, { t: 'mok', id: l.id });
  marketNotify(l.room);
}
function onMCancel(c, m) {
  const l = market.get(m.id);
  if (l) {
    if (l.sl !== c.ln) return send(c, { t: 'mcancelfail', id: m.id });
    market.delete(l.id); markDirty('market', true);
    send(c, { t: 'mcancelled', id: l.id }); marketNotify(l.room);
    return;
  }
  // não existe no servidor: ou foi vendido (aviso de venda pendente) ou nunca foi enviado
  if (c.account && hasPendingSold(c.ln, m.id)) return send(c, { t: 'mcancelfail', id: m.id });
  send(c, { t: 'mcancelled', id: m.id });
}
function onAck(c, m) {
  if (!c.account) return;
  const n = Number(m.n);
  if (!Number.isSafeInteger(n)) return;
  const pl = players[c.ln];
  const before = pl.inbox.length;
  pl.inbox = pl.inbox.filter(e => e.n > n);
  if (pl.inbox.length !== before) markDirty('players', true);
}

/* ------------------------------------------------------------------ */
/* HTTP: jogo + /status + /healthz                                     */
/* ------------------------------------------------------------------ */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.gif': 'image/gif', '.webp': 'image/webp', '.svg': 'image/svg+xml', '.mp3': 'audio/mpeg', '.ogg': 'audio/ogg', '.ico': 'image/x-icon', '.woff2': 'font/woff2' };
const ROOTS = [path.join(__dirname, 'public'), __dirname];
const BLOCK = new Set(['server.js', 'package.json', 'package-lock.json', 'render.yaml', 'README.md', '.gitignore', 'players.json', 'market.json']);
const gzCache = new Map();

function findFile(rel) {
  for (const root of ROOTS) {
    const f = path.normalize(path.join(root, rel));
    if (!f.startsWith(root + path.sep)) continue;
    if (BLOCK.has(path.basename(f)) || f.startsWith(DATA_DIR + path.sep)) continue;
    try { if (fs.statSync(f).isFile()) return f; } catch (e) { /* tenta o próximo */ }
  }
  return null;
}
function serveFile(req, res, f) {
  const st = fs.statSync(f);
  const etag = '"' + st.size + '-' + Math.floor(st.mtimeMs) + '"';
  const ext = path.extname(f).toLowerCase();
  const headers = { 'Content-Type': MIME[ext] || 'application/octet-stream', ETag: etag, 'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600' };
  if (req.headers['if-none-match'] === etag) { res.writeHead(304, headers); return res.end(); }
  const compressible = ['.html', '.js', '.css', '.json', '.svg'].includes(ext);
  if (compressible && /\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
    let buf = gzCache.get(f + etag);
    if (!buf) { buf = zlib.gzipSync(fs.readFileSync(f), { level: 6 }); gzCache.clear(); gzCache.set(f + etag, buf); }
    res.writeHead(200, { ...headers, 'Content-Encoding': 'gzip', 'Content-Length': buf.length, Vary: 'Accept-Encoding' });
    return res.end(req.method === 'HEAD' ? undefined : buf);
  }
  res.writeHead(200, { ...headers, 'Content-Length': st.size });
  if (req.method === 'HEAD') return res.end();
  fs.createReadStream(f).pipe(res);
}

const server = http.createServer((req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    if (url.pathname === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
    if (url.pathname === '/status') {
      const body = { ok: true, rooms: {} };
      for (const r of ROOMS) body.rooms[r] = { online: roomCount(r), max: MAX_PER_ROOM, listings: [...market.values()].filter(l => l.room === r).length };
      res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
      return res.end(JSON.stringify(body));
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') { res.writeHead(405); return res.end(); }
    let rel = decodeURIComponent(url.pathname).replace(/^\/+/, '');
    if (!rel) rel = 'index.html';
    const f = findFile(rel);
    if (!f) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('Não encontrado. Coloque o jogo em public/index.html (ou index.html na raiz).'); }
    serveFile(req, res, f);
  } catch (e) { res.writeHead(500); res.end('erro'); }
});

/* ------------------------------------------------------------------ */
/* WebSocket                                                           */
/* ------------------------------------------------------------------ */
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024, perMessageDeflate: false });
const ipOf = req => String((req.headers['x-forwarded-for'] || '').split(',')[0] || req.socket.remoteAddress || '').trim();

wss.on('connection', (ws, req) => {
  if (ALLOWED_ORIGINS.length && req.headers.origin && !ALLOWED_ORIGINS.includes(req.headers.origin)) return ws.close(4003, 'origin');
  const ip = ipOf(req);
  const cnt = (ipCount.get(ip) || 0) + 1;
  if (cnt > 10) return ws.close(4004, 'ip');
  ipCount.set(ip, cnt);

  const c = { ws, id: nextId++, ip, joined: false, alive: true, msgTimes: [] };
  ws.on('pong', () => { c.alive = true; });
  const joinTimer = setTimeout(() => { if (!c.joined) ws.close(4005, 'join'); }, 10000);

  ws.on('message', data => {
    const now = Date.now();
    c.msgTimes = c.msgTimes.filter(t => now - t < 1000);
    if (c.msgTimes.push(now) > 60) return ws.close(4006, 'rate');
    let m; try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    try {
      if (m.t === 'join') return onJoin(c, m);
      if (!c.joined || !c.room) return;
      switch (m.t) {
        case 'st': return onState(c, m);
        case 'chat': return onChat(c, m);
        case 'offer': return onOffer(c, m);
        case 'accept': return onAnswer(c, m, true);
        case 'decline': return onAnswer(c, m, false);
        case 'cancel': return onCancel(c, m);
        case 'give': return onGive(c, m);
        case 'mlist': return onMList(c, m);
        case 'mget': return onMGet(c);
        case 'mbuy': return onMBuy(c, m);
        case 'mcancel': return onMCancel(c, m);
        case 'ack': return onAck(c, m);
      }
    } catch (e) { console.warn('erro em', m.t, e); }
  });
  ws.on('close', () => {
    clearTimeout(joinTimer);
    ipCount.set(ip, Math.max(0, (ipCount.get(ip) || 1) - 1));
    leave(c);
  });
  ws.on('error', () => {});
});

// mantém as conexões vivas (o Render derruba conexões ociosas)
setInterval(() => {
  for (const r of ROOMS) for (const c of rooms[r].clients) {
    if (!c.alive) { c.ws.terminate(); continue; }
    c.alive = false; try { c.ws.ping(); } catch (e) { /* ignora */ }
  }
}, 25000);

function shutdown() {
  console.log('Encerrando e salvando dados...');
  flush();
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(PORT, () => {
  console.log('QUVYXAL online na porta ' + PORT + ' | servidores: ' + ROOMS.join(', ') + ' | dados em ' + DATA_DIR);
});
