/* AnaChat Zero-Dependency Realtime Relay Server (RFC 6455 WebSocket + HTTP)
 * Works locally (Termux/LAN) AND globally across states/countries (Render/Railway/VPS HTTPS -> WSS).
 */
'use strict';

const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = Number(process.env.PORT || 8080);
const DATA_DIR = path.join(__dirname, 'data');
const DIR_FILE = path.join(DATA_DIR, 'directory.json');
const QUEUE_FILE = path.join(DATA_DIR, 'queue.json');
const MAX_QUEUE_PER_ROOM = 150;
const MAX_FRAME_BYTES = 2 * 1024 * 1024; // 2 MB

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

function readJson(file, fallback) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch (_) { return fallback; }
}
function writeJson(file, data) {
  try { fs.writeFileSync(file, JSON.stringify(data), 'utf8'); } catch (_) {}
}

let directoryStore = readJson(DIR_FILE, { directory: [], policies: {}, updatedAt: 0 });
let offlineQueues = readJson(QUEUE_FILE, {}); // { [room]: [pkt, ...] }
const rooms = new Map(); // room -> Set<client>

function getRoom(name) {
  const key = String(name || 'couple').trim() || 'couple';
  if (!rooms.has(key)) rooms.set(key, new Set());
  return { key, set: rooms.get(key) };
}

function encodeWsFrame(str, opcode = 0x1) {
  const payload = Buffer.from(str, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function sendJson(client, obj) {
  if (!client || client.closed || !client.socket.writable) return false;
  try {
    client.socket.write(encodeWsFrame(JSON.stringify(obj), 0x1));
    return true;
  } catch (_) {
    return false;
  }
}

function broadcastRoom(roomKey, pkt, excludeClient) {
  const set = rooms.get(roomKey);
  let delivered = 0;
  if (set) {
    for (const c of set) {
      if (c !== excludeClient && !c.closed) {
        if (sendJson(c, pkt)) delivered++;
      }
    }
  }
  return delivered;
}

function queuePacket(roomKey, pkt) {
  if (!offlineQueues[roomKey]) offlineQueues[roomKey] = [];
  offlineQueues[roomKey].push(pkt);
  if (offlineQueues[roomKey].length > MAX_QUEUE_PER_ROOM) {
    offlineQueues[roomKey].splice(0, offlineQueues[roomKey].length - MAX_QUEUE_PER_ROOM);
  }
  writeJson(QUEUE_FILE, offlineQueues);
}

function flushQueueToClient(client) {
  const q = offlineQueues[client.room];
  if (!q || !q.length) return;
  const remaining = [];
  for (const pkt of q) {
    if (pkt.senderId && pkt.senderId === client.senderId) {
      remaining.push(pkt);
      continue;
    }
    sendJson(client, pkt);
  }
  offlineQueues[client.room] = remaining;
  writeJson(QUEUE_FILE, offlineQueues);
}

function handlePacket(client, raw) {
  let pkt;
  try { pkt = JSON.parse(raw); } catch (_) { return; }
  if (!pkt || typeof pkt !== 'object') return;

  const targetRoom = String(pkt.room || client.room || 'couple').trim() || 'couple';
  if (targetRoom !== client.room) {
    const oldSet = rooms.get(client.room);
    if (oldSet) oldSet.delete(client);
    client.room = targetRoom;
    getRoom(targetRoom).set.add(client);
  }
  if (pkt.senderId) client.senderId = pkt.senderId;

  // Handshake: joins room, pushes latest Admin directory + queued offline messages
  if (pkt.type === 'hello') {
    client.role = pkt.client || 'user';
    sendJson(client, { type: 'server_ack', room: client.room, peers: getRoom(client.room).set.size, ts: Date.now() });
    if (directoryStore.directory && directoryStore.directory.length) {
      sendJson(client, { type: 'admin_dir_sync', room: client.room, directory: directoryStore.directory, policies: directoryStore.policies });
    }
    if (client.role === 'user') flushQueueToClient(client);
    return;
  }

  // Relay ping check
  if (pkt.type === 'ping') {
    sendJson(client, { type: 'pong', room: client.room, peers: getRoom(client.room).set.size, ts: Date.now() });
    return;
  }

  // Admin directory sync -> persist on server + live broadcast to all connected clients
  if (pkt.type === 'admin_dir_sync' && Array.isArray(pkt.directory)) {
    directoryStore = { directory: pkt.directory, policies: pkt.policies || {}, updatedAt: Date.now() };
    writeJson(DIR_FILE, directoryStore);
    for (const [, set] of rooms) {
      for (const c of set) {
        if (c !== client && !c.closed) sendJson(c, pkt);
      }
    }
    sendJson(client, { type: 'server_ack', synced: pkt.directory.length, ts: Date.now() });
    return;
  }

  // Admin broadcast -> send to every connected room
  if (pkt.type === 'admin_broadcast') {
    for (const [rk] of rooms) broadcastRoom(rk, pkt, client);
    return;
  }

  // Realtime messages, typing, acks, seen, reactions, stories, heartbeats, WebRTC signaling
  const delivered = broadcastRoom(client.room, pkt, client);
  const persistTypes = new Set(['msg', 'story', 'heartbeat', 'react']);
  if (delivered === 0 && persistTypes.has(pkt.type)) {
    queuePacket(client.room, pkt);
  }
}

function attachWsDecoder(client) {
  let buf = Buffer.alloc(0);
  let fragChunks = [];

  client.socket.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const b0 = buf[0];
      const b1 = buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;

      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        const big = buf.readBigUInt64BE(2);
        if (big > BigInt(MAX_FRAME_BYTES)) { client.socket.destroy(); return; }
        len = Number(big);
        offset = 10;
      }
      if (len > MAX_FRAME_BYTES) { client.socket.destroy(); return; }

      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + len) return;

      const mask = masked ? buf.subarray(offset, offset + 4) : null;
      const payload = Buffer.from(buf.subarray(offset + maskLen, offset + maskLen + len));
      if (masked && mask) {
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      }
      buf = buf.subarray(offset + maskLen + len);

      if (opcode === 0x8) { client.closed = true; client.socket.end(); return; } // Close
      if (opcode === 0x9) { try { client.socket.write(encodeWsFrame(payload.toString('utf8'), 0xa)); } catch (_) {} continue; } // Ping -> Pong
      if (opcode === 0xa) continue; // Pong

      if (opcode === 0x1 || opcode === 0x0) {
        fragChunks.push(payload);
        if (fin) {
          const full = Buffer.concat(fragChunks).toString('utf8');
          fragChunks = [];
          handlePacket(client, full);
        }
      }
    }
  });

  const cleanup = () => {
    client.closed = true;
    const set = rooms.get(client.room);
    if (set) {
      set.delete(client);
      if (set.size === 0) rooms.delete(client.room);
    }
  };
  client.socket.on('close', cleanup);
  client.socket.on('error', cleanup);
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json');
  if (req.url === '/health' || req.url === '/') {
    let clients = 0;
    for (const [, set] of rooms) clients += set.size;
    res.writeHead(200);
    res.end(JSON.stringify({
      ok: true,
      service: 'AnaChat Realtime Relay',
      rooms: rooms.size,
      clients,
      directoryCount: (directoryStore.directory || []).length,
      queuedRooms: Object.keys(offlineQueues).filter((k) => offlineQueues[k].length > 0).length
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ ok: false }));
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0C85B11').digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  const client = { socket, room: 'couple', senderId: '', role: 'user', closed: false };
  getRoom('couple').set.add(client);
  attachWsDecoder(client);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`AnaChat Relay listening on ws://0.0.0.0:${PORT} (health: http://0.0.0.0:${PORT}/health)`);
});
