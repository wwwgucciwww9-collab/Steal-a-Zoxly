'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('./websocket');

const PORT = Number(process.env.PORT || 3000);
const HOST = '0.0.0.0';
const ROOT = path.join(__dirname, 'public');
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'users.json');
const CATALOG_VERSION = 5;
const MAX_BODY = 16 * 1024;
const MAX_PLAYERS = 6;

fs.mkdirSync(DATA_DIR, { recursive: true });
let db = { users: [], took: [] };
try {
  const parsed = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
  if (parsed && Array.isArray(parsed.users)) db = { users: parsed.users, took: Array.isArray(parsed.took) ? parsed.took : [] };
} catch (err) {
  if (fs.existsSync(DB_FILE)) console.error('Файл users.json не прочитан; будет создана новая база:', err.message);
}

const sockets = new Map();
const sessions = new Map();
const players = new Map();
const took = new Set(db.took.filter(x => typeof x === 'string').slice(-4000));
const loginFailures = new Map();
let saveTimer = null;

function saveDbNow() {
  const tmp = DB_FILE + '.tmp';
  const payload = JSON.stringify({ users: db.users, took: Array.from(took).slice(-4000) });
  fs.writeFileSync(tmp, payload, { mode: 0o600 });
  fs.renameSync(tmp, DB_FILE);
}

function saveDb() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      saveDbNow();
    } catch (err) {
      console.error('Не удалось сохранить базу:', err.message);
    }
  }, 1000);
}

function json(res, status, value) {
  const body = JSON.stringify(value);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
    'x-content-type-options': 'nosniff'
  });
  res.end(body);
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (Buffer.byteLength(body) > MAX_BODY) {
        reject(new Error('Слишком большой запрос'));
        req.destroy();
      }
    });
    req.on('end', () => {
      try { resolve(body ? JSON.parse(body) : {}); }
      catch (_) { reject(new Error('Некорректный JSON')); }
    });
    req.on('error', reject);
  });
}

function cleanUsername(value) {
  return String(value || '').trim().toLowerCase();
}
function validUsername(value) {
  // Для русскоязычных игроков разрешены латиница, кириллица, цифры и подчёркивание.
  return /^[a-zа-яё0-9_]{3,16}$/iu.test(value);
}
function cleanNickname(value, fallback) {
  const s = String(value || fallback || 'Игрок').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 16);
  return s || 'Игрок';
}
function defaultProfile(nickname) {
  return { catalogVersion: CATALOG_VERSION, n: cleanNickname(nickname, 'Игрок'), m: 500, inv: [], walk: [], rb: 0, vip: false, x2: false, carpet: false, bat: false };
}
function safeItem(item) {
  if (!item || !Number.isInteger(item.k) || item.k < 0 || item.k > 15) return null;
  const m = Number.isInteger(item.m) && item.m >= 0 && item.m <= 9 ? item.m : 0;
  const t = Array.isArray(item.t) ? item.t.filter(x => Number.isInteger(x) && x >= 0 && x <= 5).slice(0, 6) : [];
  return { u: String(item.u || crypto.randomBytes(5).toString('hex')).slice(0, 32), k: item.k, m, t };
}
function safeWalk(item) {
  if (!item || !Number.isInteger(item.k) || item.k < 0 || item.k > 15) return null;
  const m = Number.isInteger(item.m) && item.m >= 0 && item.m <= 9 ? item.m : 0;
  return { u: String(item.u || crypto.randomBytes(5).toString('hex')).slice(0, 32), k: item.k, m, x: Math.max(0, Math.min(1200, Number(item.x) || 0)), y: Math.max(0, Math.min(1000, Number(item.y) || 0)), pr: Math.max(0, Math.min(1e15, Number(item.pr) || 0)) };
}
function cleanProfile(input, nickname) {
  const p = input && typeof input === 'object' ? input : {};
  // При смене каталога старые индексы существ очищаются, чтобы они не превратились в других существ.
  const sameCatalog = p.catalogVersion === CATALOG_VERSION;
  return {
    catalogVersion: CATALOG_VERSION,
    n: cleanNickname(p.n, nickname),
    m: Math.max(0, Math.min(1e15, Number.isFinite(Number(p.m)) ? Number(p.m) : 500)),
    inv: sameCatalog && Array.isArray(p.inv) ? p.inv.map(safeItem).filter(Boolean).slice(0, 24) : [],
    walk: sameCatalog && Array.isArray(p.walk) ? p.walk.map(safeWalk).filter(Boolean).slice(0, 24) : [],
    rb: Math.max(0, Math.min(50, Number(p.rb) | 0)),
    vip: !!p.vip, x2: !!p.x2, carpet: !!p.carpet, bat: !!p.bat
  };
}
function publicUser(user) {
  return { id: user.id, username: user.username, nickname: user.nickname };
}
function makeSession(user) {
  const token = crypto.randomBytes(32).toString('base64url');
  sessions.set(token, { userId: user.id, expiresAt: Date.now() + 30 * 24 * 60 * 60 * 1000 });
  return token;
}
function authFromRequest(req) {
  const raw = String(req.headers.authorization || '');
  const token = raw.startsWith('Bearer ') ? raw.slice(7) : '';
  const session = sessions.get(token);
  if (!session || session.expiresAt < Date.now()) {
    sessions.delete(token);
    return null;
  }
  return db.users.find(u => u.id === session.userId) || null;
}
function scrypt(password, salt) {
  return new Promise((resolve, reject) => crypto.scrypt(password, salt, 64, { N: 32768, r: 8, p: 1, maxmem: 64 * 1024 * 1024 }, (err, key) => err ? reject(err) : resolve(key)));
}
function limited(ip) {
  const now = Date.now();
  const v = loginFailures.get(ip) || { count: 0, reset: now + 15 * 60 * 1000 };
  if (v.reset < now) { v.count = 0; v.reset = now + 15 * 60 * 1000; }
  if (v.count >= 12) return true;
  loginFailures.set(ip, v);
  return false;
}
function failed(ip) {
  const v = loginFailures.get(ip) || { count: 0, reset: Date.now() + 15 * 60 * 1000 };
  v.count += 1;
  loginFailures.set(ip, v);
}
function clearFailures(ip) { loginFailures.delete(ip); }

const mime = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8',
  '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon'
};

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    if (req.method === 'GET' && url.pathname === '/health') return json(res, 200, { ok: true, players: players.size, maxPlayers: MAX_PLAYERS, catalogVersion: CATALOG_VERSION });

    if (req.method === 'POST' && (url.pathname === '/api/register' || url.pathname === '/api/login')) {
      const ip = req.socket.remoteAddress || 'unknown';
      if (limited(ip)) return json(res, 429, { error: 'Слишком много попыток. Попробуй позже.' });
      const body = await readJson(req);
      const username = cleanUsername(body.username);
      const password = String(body.password || '');
      if (!validUsername(username)) return json(res, 400, { error: 'Логин: 3–16 символов: русские или латинские буквы, цифры и _.' });
      if (password.length < 8 || password.length > 128) return json(res, 400, { error: 'Пароль должен содержать от 8 до 128 символов.' });

      let user;
      if (url.pathname === '/api/register') {
        if (db.users.some(u => u.username === username)) {
          failed(ip);
          return json(res, 409, { error: 'Такой логин уже занят.' });
        }
        const salt = crypto.randomBytes(16).toString('hex');
        const passHash = (await scrypt(password, salt)).toString('hex');
        // Повторная проверка закрывает гонку двух одновременных регистраций одного логина.
        if (db.users.some(u => u.username === username)) {
          failed(ip);
          return json(res, 409, { error: 'Такой логин уже занят.' });
        }
        user = {
          id: 'p_' + crypto.randomBytes(12).toString('hex'), username,
          nickname: cleanNickname(body.nickname, username), salt, passHash,
          profile: defaultProfile(body.nickname || username), createdAt: Date.now()
        };
        db.users.push(user);
        // Подтверждаем запись профиля до отправки успешного ответа, чтобы аккаунт
        // не пропал при мгновенном перезапуске локального сервера.
        try { saveDbNow(); } catch (err) {
          db.users = db.users.filter(u => u.id !== user.id);
          console.error('Не удалось сохранить новый аккаунт:', err.message);
          return json(res, 500, { error: 'Не удалось сохранить аккаунт на диске. Проверь права на папку data.' });
        }
      } else {
        user = db.users.find(u => u.username === username);
        if (!user || !user.salt || !user.passHash) {
          failed(ip);
          return json(res, 401, { error: 'Неверный логин или пароль.' });
        }
        const actual = await scrypt(password, user.salt);
        const expected = Buffer.from(user.passHash, 'hex');
        if (actual.length !== expected.length || !crypto.timingSafeEqual(actual, expected)) {
          failed(ip);
          return json(res, 401, { error: 'Неверный логин или пароль.' });
        }
        user.nickname = cleanNickname(body.nickname, user.nickname || username);
        user.profile = cleanProfile(user.profile, user.nickname);
        saveDb();
      }
      clearFailures(ip);
      const token = makeSession(user);
      return json(res, 200, { token, user: publicUser(user), profile: cleanProfile(user.profile, user.nickname) });
    }

    if (req.method === 'GET' && url.pathname === '/api/me') {
      const user = authFromRequest(req);
      if (!user) return json(res, 401, { error: 'Сессия истекла. Войди снова.' });
      user.profile = cleanProfile(user.profile, user.nickname);
      return json(res, 200, { user: publicUser(user), profile: user.profile });
    }

    if (req.method === 'POST' && url.pathname === '/api/logout') {
      const raw = String(req.headers.authorization || '');
      const token = raw.startsWith('Bearer ') ? raw.slice(7) : '';
      const session = sessions.get(token);
      if (session) sessions.delete(token);
      return json(res, 200, { ok: true });
    }

    let filePath = url.pathname === '/' ? path.join(ROOT, 'index.html') : path.join(ROOT, path.normalize(url.pathname).replace(/^([/\\])+/, ''));
    if (!filePath.startsWith(ROOT)) return json(res, 403, { error: 'Forbidden' });
    fs.readFile(filePath, (err, data) => {
      if (err) return json(res, 404, { error: 'Not found' });
      res.writeHead(200, { 'content-type': mime[path.extname(filePath)] || 'application/octet-stream', 'x-content-type-options': 'nosniff' });
      res.end(data);
    });
  } catch (err) {
    console.error(err);
    if (!res.headersSent) json(res, 400, { error: err.message || 'Ошибка запроса' });
  }
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
function broadcast(payload, exceptId) {
  const text = JSON.stringify(payload);
  for (const [id, socket] of sockets.entries()) {
    if (id === exceptId || socket.readyState !== WebSocket.OPEN) continue;
    socket.send(text);
  }
}
function stateFor(userId) {
  const entry = players.get(userId);
  return entry ? { id: userId, data: entry.data } : null;
}
function sanitizeState(data, user) {
  const src = data && typeof data === 'object' ? data : {};
  const inv = Array.isArray(src.inv) ? src.inv.map(safeItem).filter(Boolean).slice(0, 24) : [];
  const walk = Array.isArray(src.walk) ? src.walk.map(safeWalk).filter(Boolean).slice(0, 24) : [];
  let carry = null;
  if (src.carry && Number.isInteger(src.carry.k) && src.carry.k >= 0 && src.carry.k <= 15) {
    carry = { from: String(src.carry.from || '').slice(0, 64), u: String(src.carry.u || '').slice(0, 32), k: src.carry.k, m: Number.isInteger(src.carry.m) ? Math.max(0, Math.min(9, src.carry.m)) : 0, t: Array.isArray(src.carry.t) ? src.carry.t.filter(x => Number.isInteger(x) && x >= 0 && x <= 5).slice(0, 6) : [] };
  }
  return {
    n: cleanNickname(src.n, user.nickname), x: Math.max(0, Math.min(1200, Number(src.x) || 0)),
    y: Math.max(0, Math.min(1000, Number(src.y) || 0)), m: Math.max(0, Math.min(1e15, Number(src.m) || 0)),
    rb: Math.max(0, Math.min(50, Number(src.rb) | 0)), lock: !!src.lock,
    carry, fl: Math.max(0, Math.min(2, Number(src.fl) | 0)), hide: !!src.hide,
    walk, vip: !!src.vip, x2: !!src.x2, carpet: !!src.carpet, bat: !!src.bat, inv, at: Date.now()
  };
}
const allowedEvents = new Set(['grab', 'ok', 'done', 'caught', 'took', 'rebuy', 'sold', 'hit', 'drop']);

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname !== '/ws') return socket.destroy();
  const token = url.searchParams.get('token') || '';
  const session = sessions.get(token);
  if (!session || session.expiresAt < Date.now()) return socket.destroy();
  const user = db.users.find(u => u.id === session.userId);
  if (!user) return socket.destroy();
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, user));
});

wss.on('connection', (ws, user) => {
  const old = sockets.get(user.id);
  if (!old && sockets.size >= MAX_PLAYERS) {
    ws.close(4002, 'Сервер заполнен');
    return;
  }
  if (old && old.readyState === WebSocket.OPEN) old.close(4001, 'Новый вход в аккаунт');
  sockets.set(user.id, ws);
  const roster = Array.from(players.keys()).filter(id => id !== user.id).map(stateFor).filter(Boolean);
  ws.send(JSON.stringify({ type: 'welcome', id: user.id, players: roster, took: Array.from(took).slice(-4000) }));

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!msg || msg.type !== 'publish' || typeof msg.topic !== 'string') return;

    if (msg.topic === `p/${user.id}`) {
      const state = sanitizeState(msg.data, user);
      players.set(user.id, { data: state, lastSeen: Date.now() });
      user.profile = cleanProfile({ ...state, catalogVersion: CATALOG_VERSION }, user.nickname);
      user.nickname = state.n;
      saveDb();
      broadcast({ type: 'presence', id: user.id, data: state }, user.id);
      return;
    }

    if (msg.topic === 'ev') {
      const incoming = msg.data && typeof msg.data === 'object' ? msg.data : {};
      if (!allowedEvents.has(incoming.a)) return;
      const event = { ...incoming, from: user.id };
      if (typeof event.to === 'string') event.to = event.to.slice(0, 64);
      if (typeof event.u === 'string') event.u = event.u.slice(0, 32);
      if (event.a === 'took' && typeof event.u === 'string') {
        took.add(event.u);
        if (took.size > 4000) took.delete(took.values().next().value);
        saveDb();
      }
      broadcast({ type: 'event', data: event });
    }
  });

  ws.on('close', () => {
    if (sockets.get(user.id) === ws) {
      sockets.delete(user.id);
      players.delete(user.id);
      broadcast({ type: 'leave', id: user.id });
    }
  });
  ws.on('error', () => {});
});

setInterval(() => {
  const now = Date.now();
  for (const [id, entry] of players.entries()) {
    if (now - entry.lastSeen > 12000) {
      players.delete(id);
      const ws = sockets.get(id);
      if (ws && ws.readyState === WebSocket.OPEN) ws.close();
      sockets.delete(id);
      broadcast({ type: 'leave', id });
    }
  }
  for (const [token, session] of sessions.entries()) if (session.expiresAt < now) sessions.delete(token);
}, 5000).unref();

server.listen(PORT, HOST, () => console.log(`Steal a Zoxly multiplayer: http://localhost:${PORT}`));
function shutdown() {
  try { if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; } saveDbNow(); }
  catch (err) { console.error('Ошибка финального сохранения:', err.message); }
  for (const ws of sockets.values()) { try { ws.close(1001, 'Сервер выключается'); } catch (_) {} }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 3000).unref();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
