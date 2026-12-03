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
 * Media payload cap: 25 MB (maxPayload) so 20 MB attachments survive base64.
 *
 * Presence rule: a user is online ONLY while their WebSocket is open right now.
 * lastSeenUtc is Unix milliseconds (UTC) or null when the user was never seen.
 * The server never sends human-readable status strings; clients format them.
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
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

/** normalized @username -> ws */
const users = new Map();
const known = new Set();      // ever-registered usernames (this process)
const lastSeen = new Map();   // normalized username -> Unix ms of last activity / disconnect

function normUsername(u) {
  if (!u) return '';
  let s = String(u).trim();
  if (s.startsWith('@')) s = s.slice(1);
  return s.toLowerCase();
}

function isValidUsername(u) { return /^[a-zA-Z][a-zA-Z0-9_]{4,31}$/.test(u); }

function safeSend(ws, obj) { try { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); } catch (_) {} }

/** A user is online ONLY while their socket is open right now. */
function isLive(ws) { return !!ws && ws.readyState === WebSocket.OPEN; }

/** Record activity/disconnect time in UTC milliseconds. */
function touchUser(name) {
  const u = normUsername(name);
  if (!u) return;
  lastSeen.set(u, Date.now());
}

/** Drop sockets that died without a close event (prevents ghost "online" users). */
function pruneUsers() {
  const removed = [];
  for (const [name, ws] of users) {
    if (!isLive(ws)) { users.delete(name); removed.push(name); }
  }
  return removed;
}

/** Live usernames only (never the historical `known` set). */
function onlineUsernames() {
  pruneUsers();
  return Array.from(users.keys());
}

/**
 * Single source of truth for presence packets.
 * The server NEVER sends human-readable strings: only isOnline + lastSeenUtc.
 */
function userStatus(name) {
  const u = normUsername(name);
  const target = users.get(u);
  const online = isLive(target);
  if (!online && target) users.delete(u);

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
  if (name && users.get(name) === ws) {
    users.delete(name);
    touchUser(name);
    broadcastPeers();
    sendStatusToWatchers(name);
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

/** Media packet types that may be queued for an offline recipient. */
const MEDIA_TYPES = { file: 1, voice: 1, FILE_MESSAGE: 1, file_message: 1, image: 1 };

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

    if (type === 'register') {
      const name = normUsername(msg.username != null ? msg.username : msg.name);
      if (!name || !isValidUsername(name)) { safeSend(ws, { type: 'error', error: 'invalid_username' }); return; }
      if (ws.username && users.get(ws.username) === ws) users.delete(ws.username);
      const existing = users.get(name); if (existing && existing !== ws) { try { existing.close(); } catch (_) {} }
      users.set(name, ws); ws.username = name; known.add(name);
      touchUser(name);
      ws.profile = { id: msg.id || null, name: msg.name || ('@' + name), first: msg.first || '', last: msg.last || '', desc: msg.desc || '', username: name };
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

    if (type === 'message' || type === 'file' || type === 'voice' || type === 'delete' ||
        type === 'FILE_MESSAGE' || type === 'file_message' || type === 'image') {
      if (ws.username) touchUser(ws.username);

      const to = normUsername(msg.to);
      const target = users.get(to);

      // Media gets normalized (FILE_MESSAGE -> file, dataBase64 -> data) and
      // carries caption / mediaType through untouched.
      const out = normalizeMedia(Object.assign({}, msg, { type: type }));
      delete out.to;
      out.from = ws.username ? '@' + ws.username : null;
      if (ws.profile) { out.fromName = ws.profile.name; out.first = ws.profile.first; out.last = ws.profile.last; out.desc = ws.profile.desc; out.fromUsername = ws.profile.username; }

      if (!target) {
        // Media is buffered for the recipient instead of bouncing back;
        // plain text/delete keep the legacy "recipient_offline" error.
        if (MEDIA_TYPES[type]) {
          queueOffline(to, out);
          safeSend(ws, { type: 'queued', to: to, queued: true });
          return;
        }
        safeSend(ws, { type: 'error', error: 'recipient_offline', to: to });
        return;
      }

      safeSend(target, out);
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

server.listen(PORT, HOST, () => { console.log('OpenChat server on ' + HOST + ':' + PORT + ' (WS + PWA at /)'); });

function shutdown() { try { wss.close(); } catch (_) {} try { server.close(); } catch (_) {} process.exit(0); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
