'use strict';

/**
 * OpenChat WebSocket rendezvous + relay server (Node.js + `ws`), ready for Render.com.
 * - listens on process.env.PORT (|| 3000), 0.0.0.0
 * - WebSocket endpoint on the SAME http server (root /)
 * - serves the built-in PWA web messenger from ./public on GET / (and static files)
 *   -> open https://<service>.onrender.com in a browser; it connects back via WebSocket.
 *
 * Protocol (JSON over WS text frames):
 *   register / heartbeat / watch / check_user -> presence (isOnline + lastSeenUtc)
 *   message / file / voice / delete / FILE_MESSAGE -> forwarded + registered + peers
 *   media (file/voice/FILE_MESSAGE/image) sent to an offline user is queued
 *   server-side and flushed when that user registers again.
 *
 * MULTI-DEVICE: one @username may be connected from several devices at once.
 * Every login/registration gets its own auth token (old tokens stay valid), and
 * incoming packets are fanned out to ALL live sessions of the recipient. A copy
 * of the sender's own outgoing packet is echoed to the sender's OTHER sessions
 * (`selfEcho: true`, `toUser`), so phone and PC share the same conversation view.
 * Presence is online while at least one session is live; AUTH_LOGOUT revokes only
 * the token/session of the device that logged out.
 *
 * Media payload cap: 25 MB (maxPayload) so 20 MB attachments survive base64.
 *
 * Presence rule: a user is online ONLY while at least one WebSocket is open.
 * lastSeenUtc is Unix milliseconds (UTC) or null when the user was never seen.
 * The server never sends human-readable status strings; clients format them.
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 3000;
const HOST = '0.0.0.0';
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------------- static web (PWA) ----------------
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.webmanifest': 'application/manifest+json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.ico': 'image/x-icon',
  '.wav': 'audio/wav',
  '.mp3': 'audio/mpeg',
  '.txt': 'text/plain; charset=utf-8',
};

function serveStatic(req, res) {
  let urlPath;
  try { urlPath = decodeURIComponent((req.url || '/').split('?')[0].split('#')[0]); }
  catch (_) { urlPath = '/'; }

  // map / -> /index.html
  let rel = urlPath === '/' ? 'index.html' : urlPath.replace(/^\/+/, '');

  // service worker at root
  const filePath = path.normalize(path.join(PUBLIC_DIR, rel));

  // prevent path traversal
  if (!filePath.startsWith(PUBLIC_DIR)) { res.statusCode = 403; res.end('forbidden'); return; }

  fs.readFile(filePath, (err, data) => {
    if (err) {
      // SPA fallback: serve index.html for unknown non-file routes
      fs.readFile(path.join(PUBLIC_DIR, 'index.html'), (err2, html) => {
        if (err2) { res.statusCode = 404; res.end('not found'); return; }
        res.statusCode = 200;
        res.setHeader('Content-Type', 'text/html; charset=utf-8');
        res.end(html);
      });
      return;
    }
    res.statusCode = 200;
    res.setHeader('Content-Type', MIME[path.extname(filePath).toLowerCase()] || 'application/octet-stream');
    res.end(data);
  });
}

const server = http.createServer((req, res) => {
  // CORS (harmless for same-origin PWA)
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.method === 'GET' || req.method === 'HEAD') { serveStatic(req, res); return; }
  res.statusCode = 404; res.end('not found');
});

// ---------------- WebSocket on the same http server ----------------
// 25 MB payload cap: base64 inflates bytes ~4/3, so 20 MB files need headroom.
// The default 100 MB (ws) / small app-level limits still choke on big photos.
const MAX_PAYLOAD = 25 * 1024 * 1024;
const wss = new WebSocket.Server({ server, maxPayload: MAX_PAYLOAD });

/**
 * MULTI-DEVICE: normalized @username -> Set<ws> (every open connection).
 * A user may be signed in on a phone and a PC at the same time; each socket is
 * an independent session, each with its own token. Presence is online while at
 * least one socket is live.
 */
const sessions = new Map();
const known = new Set();      // ever-registered usernames (this process)
const lastSeen = new Map();   // normalized username -> Unix ms of last activity / disconnect

/** Add one socket to a user's session set. */
function addSession(name, ws) {
  const u = normUsername(name);
  if (!u || !ws) return;
  let set = sessions.get(u);
  if (!set) { set = new Set(); sessions.set(u, set); }
  set.add(ws);
  ws.username = u;
}
/** Remove one socket; returns true when it was the user's LAST session. */
function dropSession(name, ws) {
  const u = normUsername(name);
  if (!u) return false;
  const set = sessions.get(u);
  if (!set) return false;
  set.delete(ws);
  if (set.size === 0) { sessions.delete(u); return true; }
  return false;
}
/** Live sockets for a username (stale ones are pruned). */
function liveSessions(name) {
  const u = normUsername(name);
  if (!u) return [];
  const set = sessions.get(u);
  if (!set) return [];
  const live = [];
  for (const ws of set) { if (isLive(ws)) live.push(ws); else set.delete(ws); }
  if (set.size === 0) sessions.delete(u);
  return live;
}
function isOnline(name) { return liveSessions(name).length > 0; }
/** Send a packet to EVERY live session of a user; returns true when delivered. */
function sendToUser(name, obj) {
  const live = liveSessions(name);
  for (const ws of live) safeSend(ws, obj);
  return live.length > 0;
}
/** Copy a packet to the sender's OTHER sessions (multi-device sync). */
function echoToOwnSessions(ws, obj) {
  const name = ws && ws.username ? ws.username : '';
  if (!name) return;
  for (const other of liveSessions(name)) {
    if (other === ws) continue;
    safeSend(other, obj);
  }
}

// ================= accounts (registration / login) =================
// Persistent store: users.json next to server.js, written atomically
// (temp file + rename so a crash can't leave a half-written file).
const USERS_FILE = path.join(__dirname, 'users.json');
const accounts = new Map();   // username(lowercase) -> UserRecord

const PBKDF2_ITERATIONS = 100000;
const PBKDF2_KEYLEN = 32;
const PBKDF2_DIGEST = 'sha256';

function makeSalt() { return crypto.randomBytes(16).toString('hex'); }
function makeToken() { return crypto.randomBytes(24).toString('hex'); }

/** PBKDF2 hash; NEVER store plaintext passwords. */
function hashPassword(password, salt) {
  return crypto.pbkdf2Sync(String(password), salt, PBKDF2_ITERATIONS, PBKDF2_KEYLEN, PBKDF2_DIGEST).toString('hex');
}

function safeEqual(a, b) {
  const ba = Buffer.from(String(a == null ? '' : a), 'utf8');
  const bb = Buffer.from(String(b == null ? '' : b), 'utf8');
  if (ba.length !== bb.length) return false;
  try { return crypto.timingSafeEqual(ba, bb); } catch (_) { return false; }
}

// ================= message reactions (max ONE reaction per user per message) =================
const REACTIONS_FILE = path.join(__dirname, 'reactions.json');
const reactionStore = new Map();   // messageId -> { emoji: [username,...], ... }

function loadReactions() {
  try {
    const raw = fs.readFileSync(REACTIONS_FILE, 'utf8');
    const obj = JSON.parse(raw);
    for (const mid of Object.keys(obj || {})) reactionStore.set(mid, obj[mid] || {});
  } catch (_) {}
}
function persistReactions() {
  try {
    const tmp = REACTIONS_FILE + '.tmp';
    const obj = {};
    for (const [mid, reactions] of reactionStore) obj[mid] = reactions;
    fs.writeFileSync(tmp, JSON.stringify(obj), 'utf8');
    fs.renameSync(tmp, REACTIONS_FILE);
  } catch (e) { console.warn('persistReactions failed: ' + (e && e.message)); }
}

function reactionUsernameKey(u) { return normUsername(u); }

/** Apply max-one-per-user reaction. Returns nothing; persists. */
function applyReaction(messageId, emoji, username, action) {
  if (!messageId || !emoji) return;
  const u = reactionUsernameKey(username);
  if (!u) return;

  let reactions = reactionStore.get(messageId);
  if (!reactions) { reactions = {}; reactionStore.set(messageId, reactions); }

  // MAX ONE reaction per user per message: strip my username from EVERY emoji key first
  for (const key of Object.keys(reactions)) {
    const list = reactions[key];
    if (Array.isArray(list)) {
      const filtered = list.filter((x) => reactionUsernameKey(x) !== u);
      if (filtered.length !== list.length) reactions[key] = filtered;
    }
    if (!reactions[key] || reactions[key].length === 0) delete reactions[key];   // drop empty keys
  }

  if (action !== 'remove') {
    if (!Array.isArray(reactions[emoji])) reactions[emoji] = [];
    if (reactions[emoji].indexOf(u) < 0) reactions[emoji].push(u);
  }

  persistReactions();
}
loadReactions();

function loadAccounts() {
  try {
    const raw = fs.readFileSync(USERS_FILE, 'utf8');
    if (!raw) return;
    const arr = JSON.parse(raw);
    const list = Array.isArray(arr) ? arr : (arr && Array.isArray(arr.users) ? arr.users : []);
    for (const rec of list) {
      if (!rec || !rec.username) continue;
      const u = normUsername(rec.username);
      if (!u) continue;
      accounts.set(u, Object.assign({}, rec, { username: u }));
      known.add(u);
      if (typeof rec.lastSeenUtc === 'number' && rec.lastSeenUtc > 0) lastSeen.set(u, rec.lastSeenUtc);
    }
    console.log('accounts loaded: ' + accounts.size + ' from ' + USERS_FILE);
  } catch (_) { /* no file yet / corrupted backup-less read: start empty */ }
}

/** Atomic persist: write users.json.tmp then rename over users.json. */
function persistAccounts() {
  try {
    const tmp = USERS_FILE + '.tmp';
    const data = JSON.stringify(Array.from(accounts.values()), null, 2);
    fs.writeFileSync(tmp, data, 'utf8');
    fs.renameSync(tmp, USERS_FILE);
  } catch (e) { console.warn('persistAccounts failed: ' + (e && e.message)); }
}

/** A legacy @username with no account / no password yet (migration). */
function isLegacyUsername(u) {
  const rec = accounts.get(u);
  if (rec) return !rec.passwordHash || !rec.salt;   // record exists but no password
  return known.has(u);                              // ever-registered presence user, no account row
}

function publicUser(rec) {
  return { username: rec.username, firstName: rec.firstName || '', lastName: rec.lastName || '', bio: rec.bio || '' };
}

// ---------------- per-device tokens ----------------
// Every login/registration creates a NEW token and keeps the old ones valid, so
// signing in on the PC no longer kicks the phone out (and vice versa).
const MAX_DEVICE_TOKENS = 20;

function ensureTokens(rec) {
  if (!rec) return [];
  if (!Array.isArray(rec.tokens)) rec.tokens = [];
  if (rec.authToken && !rec.tokens.some((t) => t && t.token === rec.authToken)) {
    rec.tokens.push({ token: rec.authToken, createdAt: Date.now(), device: 'legacy' });
  }
  return rec.tokens;
}

/** Issue a fresh token for one device; older device tokens stay valid. */
function issueToken(rec, device) {
  const tokens = ensureTokens(rec);
  const token = makeToken();
  tokens.push({ token: token, createdAt: Date.now(), device: String(device || '').slice(0, 60) });
  while (tokens.length > MAX_DEVICE_TOKENS) tokens.shift();
  rec.authToken = token;   // legacy single-token field = newest token
  return token;
}

function tokenValid(rec, token) {
  if (!rec || !token) return false;
  if (rec.authToken && safeEqual(rec.authToken, token)) return true;
  const tokens = Array.isArray(rec.tokens) ? rec.tokens : [];
  return tokens.some((t) => t && t.token && safeEqual(t.token, token));
}

/** Revoke a single device token; other devices keep working. */
function revokeToken(rec, token) {
  if (!rec || !token) return false;
  let removed = false;
  if (Array.isArray(rec.tokens)) {
    const before = rec.tokens.length;
    rec.tokens = rec.tokens.filter((t) => !(t && t.token && safeEqual(t.token, token)));
    removed = rec.tokens.length !== before;
  }
  if (rec.authToken && safeEqual(rec.authToken, token)) {
    rec.authToken = rec.tokens.length ? rec.tokens[rec.tokens.length - 1].token : '';
    removed = true;
  }
  return removed;
}

function authSuccess(rec, token) {
  return {
    type: 'AUTH_SUCCESS',
    user: publicUser(rec),
    authToken: token || rec.authToken,
    devices: Array.isArray(rec.tokens) ? rec.tokens.length : (rec.authToken ? 1 : 0)
  };
}

function authError(ws, code, message) { safeSend(ws, { type: 'AUTH_ERROR', code: code, message: message }); }

/** Register one authorized socket as a session. Existing sessions stay alive. */
function authenticateSocket(ws, rec) {
  // Re-auth on the same socket to a different account: detach the old session.
  if (ws.username && ws.username !== rec.username) {
    const last = dropSession(ws.username, ws);
    if (last) { touchUser(ws.username); sendStatusToWatchers(ws.username); }
  }

  rec.lastSeenUtc = Date.now();
  addSession(rec.username, ws);
  known.add(rec.username);
  touchUser(rec.username);
  persistAccounts();

  ws.profile = {
    id: ws.profile && ws.profile.id ? ws.profile.id : null,
    name: ((rec.firstName || '') + ' ' + (rec.lastName || '')).trim() || ('@' + rec.username),
    first: rec.firstName || '', last: rec.lastName || '', desc: rec.bio || '', username: rec.username
  };

  broadcastPeers();
  sendStatusToWatchers(rec.username);
  flushOfflineQueue(ws);
}

function normUsername(u) {
  if (!u) return '';
  let s = String(u).trim();
  if (s.startsWith('@')) s = s.slice(1);
  return s.toLowerCase();
}

function isValidUsername(u) { return /^[a-zA-Z][a-zA-Z0-9_]{3,23}$/.test(u); }   // 4-24, starts with a letter

function safeSend(ws, obj) { try { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); } catch (_) {} }

/** A user is online ONLY while their socket is open right now. */
function isLive(ws) { return !!ws && ws.readyState === WebSocket.OPEN; }

/** Record activity/disconnect time in UTC milliseconds. */
function touchUser(name) {
  const u = normUsername(name);
  if (!u) return;
  const now = Date.now();
  lastSeen.set(u, now);
  const rec = accounts.get(u);
  if (rec) rec.lastSeenUtc = now;   // persisted on auth / logout / disconnect
}

/** Drop sockets that died without a close event (prevents ghost "online" users). */
function pruneUsers() {
  const removed = [];
  for (const [name, set] of sessions) {
    for (const ws of set) if (!isLive(ws)) set.delete(ws);
    if (set.size === 0) { sessions.delete(name); removed.push(name); }
  }
  return removed;
}

/** Live usernames only (never the historical `known` set). */
function onlineUsernames() {
  pruneUsers();
  return Array.from(sessions.keys());
}

/**
 * Single source of truth for presence packets.
 * The server NEVER sends human-readable strings: only isOnline + lastSeenUtc.
 * Online = at least one live session for the username.
 */
function userStatus(name) {
  const u = normUsername(name);
  const online = isOnline(u);

  const seen = lastSeen.has(u) ? lastSeen.get(u) : null;
  return {
    type: 'user_status',
    username: u,
    exists: known.has(u) || online,
    isOnline: online,
    online,                       // backward compatibility
    lastSeenUtc: online ? (seen || Date.now()) : seen
  };
}

/** ONLINE_LIST payload: both `users` (old clients) and `profiles` (new clients). */
function peersPayload() {
  const names = onlineUsernames();
  return {
    type: 'peers',
    users: names.map((u) => '@' + u),
    profiles: names.map((u) => ({
      username: u,
      isOnline: true,
      lastSeenUtc: lastSeen.get(u) || Date.now()
    }))
  };
}

function broadcastPeers() {
  const msg = peersPayload();
  for (const client of wss.clients) safeSend(client, msg);
}

/** Push an exact status to every client that watches this username. */
function sendStatusToWatchers(name) {
  const u = normUsername(name);
  if (!u) return;
  for (const client of wss.clients) {
    if (client.watch && client.watch.has(u)) safeSend(client, userStatus(u));
  }
}

function removeUser(ws) {
  const name = ws.username;
  if (name) {
    const last = dropSession(name, ws);
    if (last) {
      touchUser(name);
      persistAccounts();
      broadcastPeers();
      sendStatusToWatchers(name);
    }
  }
  ws.username = null;
}

// ---------------- offline media queue ----------------
// File / voice / image packets are too valuable to drop when the recipient is
// away: they are buffered per username and flushed the moment they register.
const offlineQueue = new Map();          // username -> [packet, ...]
const OFFLINE_QUEUE_MAX_ITEMS = 100;     // packets per recipient
const OFFLINE_QUEUE_MAX_BYTES = 200 * 1024 * 1024;  // base64 chars per recipient

function payloadBytes(packet) {
  return packet && typeof packet.data === 'string' ? packet.data.length : 0;
}

function queueOffline(to, packet) {
  let q = offlineQueue.get(to);
  if (!q) { q = []; offlineQueue.set(to, q); }
  q.push(packet);

  let bytes = 0;
  for (const p of q) bytes += payloadBytes(p);
  while (q.length > OFFLINE_QUEUE_MAX_ITEMS || bytes > OFFLINE_QUEUE_MAX_BYTES) {
    const dropped = q.shift();
    if (!dropped) break;
    bytes -= payloadBytes(dropped);
  }
}

function flushOfflineQueue(ws) {
  const name = ws.username;
  if (!name) return;
  const q = offlineQueue.get(name);
  if (!q || !q.length) return;
  offlineQueue.delete(name);
  for (const packet of q) safeSend(ws, packet);
}

/** Media packet types that may be queued for an offline recipient.
 *  group_create is a control packet but must also survive an offline recipient,
 *  otherwise members never learn the group exists until the first message. */
const MEDIA_TYPES = { file: 1, voice: 1, FILE_MESSAGE: 1, file_message: 1, image: 1, group_create: 1 };

/**
 * Normalize every media flavour to the canonical `file` / `voice` shape the
 * shipped clients already understand:
 *   FILE_MESSAGE | file_message | image -> file
 *   dataBase64                         -> data
 *   mediaType / caption                -> kept verbatim (new fields)
 */
function normalizeMedia(msg) {
  const out = Object.assign({}, msg);

  if (out.type === 'FILE_MESSAGE' || out.type === 'file_message' || out.type === 'image') {
    out.type = 'file';
  }
  if (out.data == null && out.dataBase64 != null) out.data = out.dataBase64;
  delete out.dataBase64;

  if (out.type === 'file' && !out.mediaType) {
    out.mediaType = /^image\//i.test(String(out.mime || '')) ? 'image' : 'file';
  }
  return out;
}

wss.on('connection', (ws) => {
  ws.username = null;
  ws.watch = new Set();

  ws.on('message', (data) => {
    let msg; try { msg = JSON.parse(data.toString()); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;
    const type = msg.type;

    // ================= account authorization =================
    // AUTH_REGISTER { username, password, firstName, lastName, bio }
    if (type === 'AUTH_REGISTER' || type === 'auth_register') {
      const username = normUsername(msg.username);
      const password = msg.password != null ? String(msg.password) : '';
      const firstName = String(msg.firstName || '').trim();
      const lastName = String(msg.lastName || '').trim();
      const bio = String(msg.bio || '').trim();

      if (!isValidUsername(username)) { authError(ws, 'INVALID_USERNAME', 'Некорректный @username'); return; }
      if (password.length < 4) { authError(ws, 'WEAK_PASSWORD', 'Пароль должен быть не короче 4 символов'); return; }

      const existingRec = accounts.get(username);
      const legacy = isLegacyUsername(username);
      // a real account (with a password) already owns this name
      if (existingRec && existingRec.passwordHash && existingRec.salt && !legacy) {
        authError(ws, 'USERNAME_TAKEN', 'Этот @username уже занят'); return;
      }

      const salt = makeSalt();
      const rec = {
        username: username,
        firstName: firstName,
        lastName: lastName,
        bio: bio,
        passwordHash: hashPassword(password, salt),
        salt: salt,
        createdAt: (existingRec && existingRec.createdAt) ? existingRec.createdAt : new Date().toISOString(),
        lastSeenUtc: Date.now(),
        tokens: []
      };
      const token = issueToken(rec, msg.device);
      accounts.set(username, rec);
      persistAccounts();

      safeSend(ws, authSuccess(rec, token));
      authenticateSocket(ws, rec);
      return;
    }

    // AUTH_LOGIN { username, password }
    if (type === 'AUTH_LOGIN' || type === 'auth_login') {
      const username = normUsername(msg.username);
      const password = msg.password != null ? String(msg.password) : '';

      if (!isValidUsername(username)) { authError(ws, 'INVALID_USERNAME', 'Некорректный @username'); return; }
      if (!password) { authError(ws, 'INVALID_CREDENTIALS', 'Неверный логин или пароль'); return; }

      const rec = accounts.get(username);

      // ---- migration: legacy @username without a password -> allow setting one now ----
      if (!rec || !rec.passwordHash || !rec.salt) {
        if (isLegacyUsername(username)) {
          const salt = makeSalt();
          const migrated = Object.assign({}, rec || {}, {
            username: username,
            firstName: (rec && rec.firstName) || '',
            lastName: (rec && rec.lastName) || '',
            bio: (rec && rec.bio) || '',
            passwordHash: hashPassword(password, salt),
            salt: salt,
            createdAt: (rec && rec.createdAt) ? rec.createdAt : new Date().toISOString(),
            lastSeenUtc: Date.now(),
            tokens: Array.isArray(rec && rec.tokens) ? rec.tokens : []
          });
          const token = issueToken(migrated, msg.device);
          accounts.set(username, migrated);
          persistAccounts();
          safeSend(ws, authSuccess(migrated, token));
          authenticateSocket(ws, migrated);
          return;
        }
        authError(ws, 'INVALID_CREDENTIALS', 'Неверный логин или пароль'); return;
      }

      const ok = safeEqual(rec.passwordHash, hashPassword(password, rec.salt));
      if (!ok) { authError(ws, 'INVALID_CREDENTIALS', 'Неверный логин или пароль'); return; }

      // Issue a NEW token for this device; other devices keep their own tokens.
      const token = issueToken(rec, msg.device);
      rec.lastSeenUtc = Date.now();
      persistAccounts();
      safeSend(ws, authSuccess(rec, token));
      authenticateSocket(ws, rec);
      return;
    }

    // AUTH_TOKEN { username, authToken }  -> seamless reconnect without password
    if (type === 'AUTH_TOKEN' || type === 'auth_token') {
      const username = normUsername(msg.username);
      const token = msg.authToken != null ? String(msg.authToken) : (msg.token != null ? String(msg.token) : '');

      const rec = accounts.get(username);
      if (!rec || !token || !tokenValid(rec, token)) {
        authError(ws, 'INVALID_TOKEN', 'Сессия истекла, войдите снова'); return;
      }

      rec.lastSeenUtc = Date.now();
      persistAccounts();
      safeSend(ws, authSuccess(rec, token));
      authenticateSocket(ws, rec);
      return;
    }

    // AUTH_LOGOUT { username, authToken } -> revoke THIS device token only
    if (type === 'AUTH_LOGOUT' || type === 'auth_logout') {
      const username = normUsername(msg.username);
      const token = msg.authToken != null ? String(msg.authToken) : '';
      const rec = accounts.get(username);
      if (rec) {
        revokeToken(rec, token);
        persistAccounts();
      }
      removeUser(ws);
      safeSend(ws, { type: 'AUTH_LOGGED_OUT', username: username });
      return;
    }

    if (type === 'register') {
      const name = normUsername(msg.username != null ? msg.username : msg.name);
      if (!name || !isValidUsername(name)) { safeSend(ws, { type: 'error', error: 'invalid_username' }); return; }
      if (ws.username && ws.username !== name) {
        const last = dropSession(ws.username, ws);
        if (last) { touchUser(ws.username); sendStatusToWatchers(ws.username); }
      }
      addSession(name, ws);
      touchUser(name);
      ws.profile = { id: msg.id || null, name: msg.name || ('@' + name), first: msg.first || '', last: msg.last || '', desc: msg.desc || '', username: name };
      // keep the persisted account profile in sync when an edited profile re-registers
      const acct = accounts.get(name);
      if (acct) {
        if (msg.first != null) acct.firstName = String(msg.first);
        if (msg.last != null) acct.lastName = String(msg.last);
        if (msg.desc != null) acct.bio = String(msg.desc);
        persistAccounts();
      }
      safeSend(ws, { type: 'registered', username: name });
      broadcastPeers();
      sendStatusToWatchers(name);
      flushOfflineQueue(ws);
      return;
    }

    if (type === 'check_user') {
      const name = normUsername(msg.username);
      if (!name) return;
      safeSend(ws, Object.assign(userStatus(name), { request: 'check_user' }));
      return;
    }

    // Explicit subscription: client asks for statuses of its contacts only.
    if (type === 'watch') {
      const list = Array.isArray(msg.usernames) ? msg.usernames : [];
      ws.watch = new Set(
        list.map(normUsername).filter(Boolean).slice(0, 500)
      );
      for (const u of ws.watch) safeSend(ws, userStatus(u));
      return;
    }

    // Keeps lastSeen fresh and lets dead connections be detected by the client.
    if (type === 'heartbeat') {
      if (ws.username) {
        touchUser(ws.username);
        safeSend(ws, { type: 'heartbeat_ack', lastSeenUtc: lastSeen.get(ws.username) || Date.now() });
      }
      return;
    }

    if (type === 'message' || type === 'MESSAGE' || type === 'file' || type === 'voice' || type === 'delete' ||
        type === 'FILE_MESSAGE' || type === 'file_message' || type === 'image' || type === 'group_create') {
      if (ws.username) touchUser(ws.username);

      // canonical lowercase kind for forwarding
      const kind = (type === 'MESSAGE') ? 'message' : type;

      const to = normUsername(msg.to);

      // Media gets normalized (FILE_MESSAGE -> file, dataBase64 -> data) and
      // carries caption / mediaType through untouched.
      // linkPreview is passed through untouched; processed ONCE; never a second packet.
      const out = normalizeMedia(Object.assign({}, msg, { type: kind }));
      delete out.to;
      out.from = ws.username ? '@' + ws.username : null;
      if (msg.linkPreview != null) out.linkPreview = msg.linkPreview;
      if (ws.profile) { out.fromName = ws.profile.name; out.first = ws.profile.first; out.last = ws.profile.last; out.desc = ws.profile.desc; out.fromUsername = ws.profile.username; }

      if (!to) {
        safeSend(ws, { type: 'error', error: 'recipient_offline', to: to });
        return;
      }

      // Multi-device sync: the sender's OTHER sessions receive a copy flagged as
      // selfEcho, so the conversation looks identical on phone and PC.
      const echo = Object.assign({}, out, { toUser: to, selfEcho: true });

      let delivered = false;
      if (to === ws.username) {
        // Addressed to self: the echo to my other devices IS the delivery.
        for (const other of liveSessions(to)) {
          if (other === ws) continue;
          safeSend(other, echo);
          delivered = true;
        }
      } else {
        echoToOwnSessions(ws, echo);
        // Fan-out: every live device of the recipient gets its own copy.
        delivered = sendToUser(to, Object.assign({}, out, { toUser: to }));
      }

      if (!delivered) {
        // Media is buffered for the recipient instead of bouncing back;
        // plain text/delete keep the legacy "recipient_offline" error.
        if (MEDIA_TYPES[kind]) {
          queueOffline(to, out);
          safeSend(ws, { type: 'queued', to: to, queued: true });
          return;
        }
        safeSend(ws, { type: 'error', error: 'recipient_offline', to: to });
        return;
      }
      return;
    }

    // ================= MESSAGE_REACTION =================
    // { type:'MESSAGE_REACTION', messageId, emoji, username, action:'add'|'remove', to / groupId }
    if (type === 'MESSAGE_REACTION' || type === 'message_reaction') {
      if (ws.username) touchUser(ws.username);

      const out = Object.assign({}, msg, { type: 'MESSAGE_REACTION' });
      if (!out.username) out.username = ws.username;
      if (out.action !== 'remove') out.action = 'add';

      // MAX ONE reaction per user per message, enforced server-side + persisted
      applyReaction(msg.messageId, msg.emoji, out.username, out.action);
      out.reactions = (reactionStore.get(msg.messageId) || {});

      // recipients: explicit `to` (string or list); app sends one packet per group member
      const targets = new Set();
      if (msg.to) {
        if (Array.isArray(msg.to)) msg.to.forEach((t) => { const n = normUsername(t); if (n) targets.add(n); });
        else { const n = normUsername(msg.to); if (n) targets.add(n); }
      }
      targets.delete(ws.username);

      for (const u of targets) {
        const o = Object.assign({}, out);
        const sent = sendToUser(u, o);
        if (!sent) queueOffline(u, o);   // deliver + offline queue
      }

      // Multi-device sync: reflect the reaction on the sender's other devices too.
      echoToOwnSessions(ws, Object.assign({}, out, { selfEcho: true }));
      return;
    }
  });

  ws.on('close', () => removeUser(ws));
  ws.on('error', () => removeUser(ws));
});

// Periodic ghost cleanup: a socket may die without a close event on flaky mobile networks.
const presenceSweep = setInterval(() => {
  const removed = pruneUsers();
  if (!removed.length) return;
  broadcastPeers();
  for (const name of removed) sendStatusToWatchers(name);
}, 30000);
if (presenceSweep.unref) presenceSweep.unref();

loadAccounts();
server.listen(PORT, HOST, () => { console.log('OpenChat server on ' + HOST + ':' + PORT + ' (WS + PWA at /)'); });

function shutdown() { try { wss.close(); } catch (_) {} try { server.close(); } catch (_) {} process.exit(0); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
