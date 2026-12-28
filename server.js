/* AnaChat Zero-Dependency Stateless Realtime Relay Server (RFC 6455 WebSocket + HTTP)
 * Pure pass-through relay: stores ZERO user data, ZERO messages, ZERO files, ZERO backups.
 * Works locally (Termux/LAN) AND globally across states/countries (Render/Railway/VPS HTTPS -> WSS).
 */
'use strict';

const http = require('http');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 8080);
const MAX_FRAME_BYTES = 2 * 1024 * 1024; // 2 MB

// Only active connected WebSocket handles live in memory (no disk storage, no message queues)
const rooms = new Map(); // room -> Set<client>

function getRoom(name) {
  const key = String(name || 'anachat-prod').trim() || 'anachat-prod';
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

function broadcastAll(pkt, excludeClient) {
  let delivered = 0;
  for (const [, set] of rooms) {
    for (const c of set) {
      if (c !== excludeClient && !c.closed) {
        if (sendJson(c, pkt)) delivered++;
      }
    }
  }
  return delivered;
}

function handlePacket(client, raw) {
  let pkt;
  try { pkt = JSON.parse(raw); } catch (_) { return; }
  if (!pkt || typeof pkt !== 'object') return;

  const targetRoom = String(pkt.room || client.room || 'anachat-prod').trim() || 'anachat-prod';
  if (targetRoom !== client.room) {
    const oldSet = rooms.get(client.room);
    if (oldSet) {
      oldSet.delete(client);
      if (oldSet.size === 0) rooms.delete(client.room);
    }
    client.room = targetRoom;
    getRoom(targetRoom).set.add(client);
  }
  if (pkt.senderId) client.senderId = pkt.senderId;

  // Handshake: joins room (no stored directory or offline queue pushed)
  if (pkt.type === 'hello') {
    client.role = pkt.client || 'user';
    sendJson(client, {
      type: 'server_ack',
      mode: 'stateless-relay',
      storage: 'none',
      room: client.room,
      peers: getRoom(client.room).set.size,
      ts: Date.now()
    });
    return;
  }

  // Relay health ping
  if (pkt.type === 'ping') {
    sendJson(client, { type: 'pong', room: client.room, peers: getRoom(client.room).set.size, ts: Date.now() });
    return;
  }

  // Live Admin directory sync -> pure pass-through only (nothing stored on server)
  if (pkt.type === 'admin_dir_sync' && Array.isArray(pkt.directory)) {
    const delivered = broadcastAll(pkt, client);
    sendJson(client, { type: 'server_ack', synced: pkt.directory.length, delivered, storage: 'none', ts: Date.now() });
    return;
  }

  // Live user signup announcement -> pure pass-through to connected Admin/peers (nothing stored on server)
  if (pkt.type === 'user_register' && pkt.user && pkt.user.handle) {
    broadcastAll(pkt, client);
    return;
  }

  // Live Admin broadcast -> pure pass-through to all connected rooms
  if (pkt.type === 'admin_broadcast') {
    broadcastAll(pkt, client);
    return;
  }

  // Realtime messages, typing, acks, seen, reactions, stories, heartbeats, WebRTC signaling
  // Zero queueing, zero disk writes — only forwarded to currently connected peers in the room.
  broadcastRoom(client.room, pkt, client);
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
  client.socket.on('end', cleanup);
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
      service: 'AnaChat Stateless Relay',
      mode: 'stateless-relay',
      storage: 'none',
      rooms: rooms.size,
      clients
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ ok: false }));
});

server.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  // Official RFC 6455 Magic GUID: 258EAFA5-E914-47DA-95CA-C5AB0DC85B11 (36 chars)
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.setNoDelay(true);
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  const client = { socket, room: 'anachat-prod', senderId: '', role: 'user', closed: false };
  getRoom('anachat-prod').set.add(client);
  attachWsDecoder(client);
  if (head && head.length) socket.emit('data', head);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`AnaChat Stateless Relay listening on ws://0.0.0.0:${PORT} (storage: none, health: /health)`);
});
