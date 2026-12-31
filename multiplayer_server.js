const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const clients = new Map(); // ws socket -> player state
let zoneRadius = 900;

const server = http.createServer((req, res) => {
  const filePath = path.join(__dirname, req.url === '/' ? 'ar_drone_combat.html' : req.url);
  if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
    const ext = path.extname(filePath);
    const mime = ext === '.html' ? 'text/html' : ext === '.js' ? 'application/javascript' : 'text/plain';
    res.writeHead(200, { 'Content-Type': mime });
    fs.createReadStream(filePath).pipe(res);
  } else {
    res.writeHead(404);
    res.end('Not found');
  }
});

// Minimal zero-dependency RFC6455 WebSocket handler
function sendWS(socket, obj) {
  if (socket.destroyed) return;
  const payload = Buffer.from(JSON.stringify(obj));
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x81, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  socket.write(Buffer.concat([header, payload]));
}

function broadcast(obj) {
  for (const socket of clients.keys()) sendWS(socket, obj);
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  const player = { id: null, name: 'PLAYER', x: 0, y: 110, z: 320, hp: 100, shieldWall: 0 };
  clients.set(socket, player);

  let buf = Buffer.alloc(0);
  socket.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const opcode = buf[0] & 0x0f;
      if (opcode === 8) { socket.end(); return; }
      const masked = (buf[1] & 0x80) !== 0;
      let len = buf[1] & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        len = Number(buf.readBigUInt64BE(2));
        offset = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + len) return;
      const payload = Buffer.alloc(len);
      if (masked) {
        const mask = buf.slice(offset, offset + 4);
        offset += 4;
        for (let i = 0; i < len; i++) payload[i] = buf[offset + i] ^ mask[i % 4];
      } else {
        buf.copy(payload, 0, offset, offset + len);
      }
      buf = buf.slice(offset + len);

      try {
        const msg = JSON.parse(payload.toString('utf8'));
        if (msg.type === 'join') {
          player.id = msg.id;
          player.name = msg.name || 'PLAYER';
          player.hp = 100;
        } else if (msg.type === 'move') {
          player.x = msg.x; player.y = msg.y; player.z = msg.z;
          player.hp = msg.hp; player.shieldWall = msg.shieldWall || 0;
        } else if (msg.type === 'hit') {
          for (const [sock, p] of clients.entries()) {
            if (p.id === msg.targetId) {
              sendWS(sock, { type: 'hit', targetId: msg.targetId, fromName: msg.fromName, dmg: msg.dmg });
              p.hp = Math.max(0, p.hp - msg.dmg);
              if (p.hp <= 0) {
                broadcast({ type: 'kill', killer: msg.fromName, victim: p.name, victimId: p.id });
                p.hp = 100;
              }
            }
          }
        }
      } catch (e) {}
    }
  });

  socket.on('close', () => clients.delete(socket));
  socket.on('error', () => clients.delete(socket));
});

// Broadcast real-time room state at ~15 Hz
setInterval(() => {
  if (clients.size === 0) { zoneRadius = 900; return; }
  zoneRadius = Math.max(180, zoneRadius - 0.8);
  const players = [...clients.values()].filter(p => p.id);
  broadcast({ type: 'state', alive: players.length, zoneRadius, players });
}, 66);

server.listen(PORT, () => {
  console.log(`AR Drone Royale 3D multiplayer server running at http://localhost:${PORT}`);
});
