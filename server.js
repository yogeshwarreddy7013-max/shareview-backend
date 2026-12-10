import express from 'express';
import http from 'http';
import cors from 'cors';
import { WebSocketServer } from 'ws';

const app = express();
app.use(cors());
app.get('/health', (_req, res) => res.json({ ok: true, service: 'shareview-signaling' }));
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const rooms = new Map();

function send(ws, message) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(message));
}
function roomFor(code) {
  let room = rooms.get(code);
  if (!room) { room = new Map(); rooms.set(code, room); }
  return room;
}
function leave(ws) {
  if (!ws.roomCode || !ws.clientId) return;
  const room = rooms.get(ws.roomCode);
  if (!room) return;
  room.delete(ws.clientId);
  for (const peer of room.values()) send(peer.ws, { type: 'peer-left', peerId: ws.clientId });
  if (!room.size) rooms.delete(ws.roomCode);
  ws.roomCode = null; ws.clientId = null;
}

wss.on('connection', ws => {
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return send(ws, { type: 'error', message: 'Invalid message' }); }
    if (msg.type === 'join') {
      if (!/^[a-z0-9]{4,12}$/i.test(msg.roomCode || '')) return send(ws, { type: 'error', message: 'Invalid room code' });
      leave(ws);
      const room = roomFor(msg.roomCode.toLowerCase());
      const clientId = String(msg.clientId || crypto.randomUUID());
      ws.roomCode = msg.roomCode.toLowerCase(); ws.clientId = clientId;
      const peers = [...room.keys()]; room.set(clientId, { ws });
      send(ws, { type: 'joined', roomCode: ws.roomCode, clientId, peers });
      for (const [id, peer] of room) if (id !== clientId) send(peer.ws, { type: 'peer-joined', peerId: clientId });
      return;
    }
    if (!ws.roomCode || !ws.clientId) return send(ws, { type: 'error', message: 'Join a room first' });
    const room = rooms.get(ws.roomCode);
    if (msg.type === 'signal' && room?.has(msg.to)) send(room.get(msg.to).ws, { type: 'signal', from: ws.clientId, data: msg.data });
  });
  ws.on('close', () => leave(ws));
});

const port = process.env.PORT || 10000;
server.listen(port, '0.0.0.0', () => console.log(`ShareView signaling server listening on ${port}`));