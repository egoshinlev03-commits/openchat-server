'use strict';

/**
 * OpenChat WebSocket rendezvous + relay server (Node.js + `ws`).
 * Ready for Render.com: listens on process.env.PORT, 0.0.0.0.
 *
 * Protocol (JSON over WS text frames):
 *   client -> server:
 *     { type:"register", username:"@name", id?, name?, first?, last?, desc? }
 *     { type:"message", to:"@name", id?, text? , replyToId?, replyToSender?, replyToText?, forwardedFrom?, forwardedFromChat? }
 *     { type:"file",    to:"@name", id?, filename, mime, size, data(base64), ... }
 *     { type:"voice",   to:"@name", id?, filename, mime, size, seconds, data(base64), ... }
 *     { type:"delete",  to:"@name", messageId }
 *   server -> client:
 *     { type:"registered", username }
 *     { type:"peers", users:[ "@name", ... ] }
 *     forwarded message/file/voice/delete with `from:"@name"`
 */

const WebSocket = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 3000;
const HOST = '0.0.0.0';

const wss = new WebSocket.Server({ host: HOST, port: PORT });

/** normalized @username -> ws */
const users = new Map();

function normUsername(u) {
  if (!u) return '';
  let s = String(u).trim();
  if (s.startsWith('@')) s = s.slice(1);
  return s.toLowerCase();
}

function isValidUsername(u) {
  // Telegram-style: a-z 0-9 _, start with letter, 5..32
  return /^[a-zA-Z][a-zA-Z0-9_]{4,31}$/.test(u);
}

function safeSend(ws, obj) {
  try {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  } catch (_) { /* ignore */ }
}

function peersList() {
  return Array.from(users.keys()).map((u) => '@' + u);
}

function broadcastPeers() {
  const msg = { type: 'peers', users: peersList() };
  for (const client of wss.clients) safeSend(client, msg);
}

function removeUser(ws) {
  if (ws.username && users.get(ws.username) === ws) {
    users.delete(ws.username);
    broadcastPeers();
  }
  ws.username = null;
}

wss.on('connection', (ws) => {
  ws.username = null;

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;

    const type = msg.type;

    // ---- registration ----
    if (type === 'register') {
      const name = normUsername(msg.username != null ? msg.username : msg.name);
      if (!name || !isValidUsername(name)) {
        safeSend(ws, { type: 'error', error: 'invalid_username', message: 'invalid @username' });
        return;
      }

      // free previous name on this socket
      if (ws.username && users.get(ws.username) === ws) users.delete(ws.username);

      // kick an existing connection with same username
      const existing = users.get(name);
      if (existing && existing !== ws) { try { existing.close(); } catch (_) {} }

      users.set(name, ws);
      ws.username = name;

      // profile passthrough (stored on socket for forwarding)
      ws.profile = {
        id: msg.id || null,
        name: msg.name || ('@' + name),
        first: msg.first || '',
        last: msg.last || '',
        desc: msg.desc || '',
        username: name,
      };

      safeSend(ws, { type: 'registered', username: name });
      broadcastPeers();
      return;
    }

    // ---- personal relay ----
    if (type === 'message' || type === 'file' || type === 'voice' || type === 'delete') {
      const to = normUsername(msg.to);
      const target = users.get(to);
      if (!target) { safeSend(ws, { type: 'error', error: 'recipient_offline', to }); return; }

      const out = Object.assign({}, msg);
      delete out.to;
      out.from = ws.username ? '@' + ws.username : null;
      // sender profile
      if (ws.profile) {
        out.fromName = ws.profile.name;
        out.first = ws.profile.first;
        out.last = ws.profile.last;
        out.desc = ws.profile.desc;
        out.fromUsername = ws.profile.username;
      }
      safeSend(target, out);
      return;
    }
  });

  ws.on('close', () => removeUser(ws));
  ws.on('error', () => removeUser(ws));
});

wss.on('listening', () => {
  // eslint-disable-next-line no-console
  console.log('OpenChat WS server listening on ' + HOST + ':' + PORT);
});

// graceful shutdown
function shutdown() {
  try { wss.close(); } catch (_) {}
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
