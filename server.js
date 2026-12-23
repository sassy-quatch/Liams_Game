'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const MAX_TOTAL_CLIENTS = 60;
const MAX_ROOM_CLIENTS = 20;
const HEARTBEAT_MS = 15000;
const MAX_PAYLOAD = 2048;

const INDEX_PATH = path.join(__dirname, 'index.html');
let indexHtmlCache = null;

function loadIndex() {
  try {
    indexHtmlCache = fs.readFileSync(INDEX_PATH);
  } catch (err) {
    console.error('Failed to read index.html:', err.message);
  }
}
loadIndex();

// Utility validators
const isVec3 = a =>
  Array.isArray(a) &&
  a.length === 3 &&
  Number.isFinite(a[0]) &&
  Number.isFinite(a[1]) &&
  Number.isFinite(a[2]) &&
  Math.abs(a[0]) < 1000 &&
  Math.abs(a[1]) < 1000 &&
  Math.abs(a[2]) < 1000;

const sanitizeRoom = r => {
  if (typeof r !== 'string') return 'PUBLIC';
  const cleaned = r.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 12);
  return cleaned.length ? cleaned : 'PUBLIC';
};

const sanitizeName = n => {
  if (typeof n !== 'string') return 'MONKE';
  const cleaned = n.toUpperCase().replace(/[^A-Z0-9_-]/g, '').slice(0, 12);
  return cleaned.length ? cleaned : 'MONKE';
};

const sanitizeColor = c => {
  if (typeof c !== 'string') return '#8d5a3b';
  return /^#[0-9a-fA-F]{6}$/.test(c) ? c : '#8d5a3b';
};

const ALLOWED_POWERS = new Set(['', 'speed', 'jump', 'magnet', 'feather']);
const sanitizePower = p => (typeof p === 'string' && ALLOWED_POWERS.has(p) ? p : '');

const rooms = new Map(); // roomCode -> Set<WebSocket>

function getRoomSet(room) {
  let set = rooms.get(room);
  if (!set) {
    set = new Set();
    rooms.set(room, set);
  }
  return set;
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    try {
      ws.send(JSON.stringify(obj));
    } catch {}
  }
}

function broadcastRoom(room, obj, exclude = null) {
  const set = rooms.get(room);
  if (!set) return;
  const payload = JSON.stringify(obj);
  for (const client of set) {
    if (client !== exclude && client.readyState === 1) {
      try {
        client.send(payload);
      } catch {}
    }
  }
}

function removeFromRoom(ws) {
  if (!ws.room) return;
  const oldRoom = ws.room;
  const set = rooms.get(oldRoom);
  if (set) {
    set.delete(ws);
    if (set.size === 0) {
      rooms.delete(oldRoom);
    } else {
      broadcastRoom(oldRoom, { id: ws.clientId, gone: true });
      broadcastRoom(oldRoom, { type: 'room_count', room: oldRoom, count: set.size });
    }
  }
  ws.room = null;
}

function joinRoom(ws, desiredRoom) {
  const targetRoom = sanitizeRoom(desiredRoom);
  if (ws.room === targetRoom) {
    const set = getRoomSet(targetRoom);
    sendJson(ws, { type: 'room_ack', room: targetRoom, count: set.size, id: ws.clientId });
    return true;
  }

  const targetSet = getRoomSet(targetRoom);
  if (targetSet.size >= MAX_ROOM_CLIENTS) {
    sendJson(ws, { type: 'room_full', room: targetRoom, max: MAX_ROOM_CLIENTS });
    return false;
  }

  removeFromRoom(ws);
  ws.room = targetRoom;
  targetSet.add(ws);

  sendJson(ws, { type: 'room_ack', room: targetRoom, count: targetSet.size, id: ws.clientId });
  broadcastRoom(targetRoom, { type: 'room_count', room: targetRoom, count: targetSet.size });
  return true;
}

const server = http.createServer((req, res) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  const urlPath = (req.url || '/').split('?')[0];

  if (urlPath === '/health') {
    let totalPlayers = 0;
    for (const s of rooms.values()) totalPlayers += s.size;
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, players: totalPlayers }));
    return;
  }

  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-cache'
  });

  if (indexHtmlCache) {
    res.end(indexHtmlCache);
  } else {
    fs.createReadStream(INDEX_PATH).pipe(res);
  }
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD });
let nextId = 1;

wss.on('connection', ws => {
  if (wss.clients.size > MAX_TOTAL_CLIENTS) {
    try { ws.close(1013, 'Server full'); } catch {}
    return;
  }

  ws.clientId = nextId++;
  ws.isAlive = true;
  ws.room = null;
  ws.playerName = 'MONKE';
  ws.playerColor = '#8d5a3b';

  joinRoom(ws, 'PUBLIC');

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', raw => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'join') {
      if (msg.name) ws.playerName = sanitizeName(msg.name);
      if (msg.col) ws.playerColor = sanitizeColor(msg.col);
      joinRoom(ws, msg.room);
      return;
    }

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong', t: Number.isFinite(msg.t) ? msg.t : 0 });
      return;
    }

    // Standard pose broadcast
    if (!ws.room) return;
    const { h, l, r, yaw, pitch, gripL, gripR, col, name, power, summit } = msg;
    if (!isVec3(h) || !isVec3(l) || !isVec3(r)) return;

    if (col) ws.playerColor = sanitizeColor(col);
    if (name) ws.playerName = sanitizeName(name);

    broadcastRoom(
      ws.room,
      {
        id: ws.clientId,
        h: [round2(h[0]), round2(h[1]), round2(h[2])],
        l: [round2(l[0]), round2(l[1]), round2(l[2])],
        r: [round2(r[0]), round2(r[1]), round2(r[2])],
        yaw: Number.isFinite(yaw) ? round2(yaw) : 0,
        pitch: Number.isFinite(pitch) ? round2(pitch) : 0,
        gripL: Boolean(gripL),
        gripR: Boolean(gripR),
        col: ws.playerColor,
        name: ws.playerName,
        power: sanitizePower(power),
        summit: Boolean(summit)
      },
      ws
    );
  });

  ws.on('error', () => {});
  ws.on('close', () => {
    removeFromRoom(ws);
  });
});

function round2(n) {
  return Math.round(n * 100) / 100;
}

const heartbeatInterval = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      try { ws.terminate(); } catch {}
      removeFromRoom(ws);
      continue;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, HEARTBEAT_MS);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

if (require.main === module) {
  server.listen(PORT, () => {
    console.log(`Summit Scramble v2.0 running on port ${PORT}`);
  });
}

module.exports = { server, wss, sanitizeRoom, sanitizeName, sanitizeColor, sanitizePower, isVec3 };
