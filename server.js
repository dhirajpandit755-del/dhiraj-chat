// WhatsApp-style group chat: HTTP + WebSocket, rooms joined by link.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(__dirname, 'data', 'rooms.json');
const HISTORY_LIMIT = 200;
const PUBLIC = path.join(__dirname, 'public');

// ---- persistence ----
let rooms = {}; // id -> { id, name, created, messages: [] }
try { rooms = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); } catch { rooms = {}; }
let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
    fs.writeFileSync(DATA_FILE + '.tmp', JSON.stringify(rooms));
    fs.renameSync(DATA_FILE + '.tmp', DATA_FILE);
  }, 300);
}

const newId = (n = 8) => crypto.randomBytes(n).toString('base64url').slice(0, n);
const clean = (s, max) => String(s ?? '').replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, max);

// ---- HTTP ----
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.ico': 'image/x-icon' };

function sendJson(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (req.method === 'POST' && url.pathname.endsWith('/api/rooms')) {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 10000) req.destroy(); });
    req.on('end', () => {
      let name = 'Chat';
      try { name = clean(JSON.parse(body || '{}').name, 60) || 'Chat'; } catch {}
      const id = newId();
      rooms[id] = { id, name, created: Date.now(), messages: [] };
      save();
      sendJson(res, 200, { id, name });
    });
    return;
  }
  const m = url.pathname.match(/\/api\/rooms\/([\w-]+)$/);
  if (req.method === 'GET' && m) {
    const r = rooms[m[1]];
    return r ? sendJson(res, 200, { id: r.id, name: r.name }) : sendJson(res, 404, { error: 'not_found' });
  }
  if (url.pathname.endsWith('/health')) return sendJson(res, 200, { ok: true });
  // static
  let file = path.basename(url.pathname) || 'index.html';
  if (!path.extname(file)) file = 'index.html';
  const fp = path.join(PUBLIC, file);
  fs.readFile(fp, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(fp)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---- WebSocket ----
const wss = new WebSocketServer({ server });
const members = new Map(); // roomId -> Set<ws>

function broadcast(roomId, msg, except) {
  const set = members.get(roomId); if (!set) return;
  const data = JSON.stringify(msg);
  for (const c of set) if (c !== except && c.readyState === 1) c.send(data);
}
function online(roomId) {
  const set = members.get(roomId) || new Set();
  const seen = new Map();
  for (const c of set) if (c.user) seen.set(c.user.id, c.user.name);
  return [...seen].map(([id, name]) => ({ id, name }));
}
function sysMsg(roomId, text) {
  const room = rooms[roomId];
  const msg = { id: newId(10), type: 'system', text, ts: Date.now() };
  room.messages.push(msg);
  if (room.messages.length > HISTORY_LIMIT) room.messages.splice(0, room.messages.length - HISTORY_LIMIT);
  save();
  broadcast(roomId, { t: 'message', msg });
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let d; try { d = JSON.parse(raw); } catch { return; }
    if (d.t === 'join') {
      const room = rooms[d.room];
      if (!room) return ws.send(JSON.stringify({ t: 'error', error: 'not_found' }));
      const name = clean(d.name, 30);
      if (!name) return;
      const uid = clean(d.uid, 32) || newId();
      room.seen = room.seen || [];
      const firstTime = !room.seen.includes(uid);
      if (firstTime) room.seen.push(uid);
      ws.room = room.id; ws.user = { id: uid, name };
      if (!members.has(room.id)) members.set(room.id, new Set());
      members.get(room.id).add(ws);
      ws.send(JSON.stringify({ t: 'joined', room: { id: room.id, name: room.name }, me: ws.user, history: room.messages, online: online(room.id) }));
      if (firstTime) sysMsg(room.id, `${name} joined`);
      broadcast(room.id, { t: 'online', online: online(room.id) });
      return;
    }
    if (!ws.room) return;
    if (d.t === 'msg') {
      const body = String(d.text ?? '').slice(0, 4000).trim();
      if (!body) return;
      const room = rooms[ws.room];
      const msg = { id: newId(10), cid: clean(d.cid, 20), type: 'text', from: ws.user.id, name: ws.user.name, text: body, ts: Date.now() };
      room.messages.push(msg);
      if (room.messages.length > HISTORY_LIMIT) room.messages.splice(0, room.messages.length - HISTORY_LIMIT);
      save();
      broadcast(ws.room, { t: 'message', msg });
    } else if (d.t === 'typing') {
      broadcast(ws.room, { t: 'typing', user: ws.user, on: !!d.on }, ws);
    }
  });
  ws.on('close', () => {
    if (!ws.room) return;
    const set = members.get(ws.room); set?.delete(ws);
    broadcast(ws.room, { t: 'typing', user: ws.user, on: false });
    broadcast(ws.room, { t: 'online', online: online(ws.room) });
  });
});

// drop dead connections (phones going to sleep, etc.)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 25000);

server.listen(PORT, () => console.log('chat listening on', PORT));
