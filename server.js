'use strict';
const http = require('node:http');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');
const tunnel = require('./tunnel');
const coopRelay = require('./coop_relay');

const PORT = process.env.PORT || 3000;
const MAX_CLIENTS = 500;
const MAX_ROOMS = 250;
const MAX_MESSAGE = 2048;
const MAX_BUFFERED = 64 * 1024;
const MAX_PER_SECOND = 60;
const MAX_COORD = 10000;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true }));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Granny WebSocket relay is running.\n');
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE, perMessageDeflate: false });

function send(ws, message) {
  if (ws.readyState !== WebSocket.OPEN) return;
  if (ws.bufferedAmount > MAX_BUFFERED) return ws.terminate();
  ws.send(JSON.stringify(message), err => { if (err) ws.terminate(); });
}
function error(ws, code, message) { send(ws, { type: 'error', error: code, message }); }
function codeForRoom() {
  for (let attempt = 0; attempt < 50; attempt++) {
    let code = '';
    for (let i = 0; i < 6; i++) code += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(code)) return code;
  }
  return null;
}
function leave(ws, reason = 'left') {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.players.delete(ws.id);
  if (room.hostId === ws.id) {
    rooms.delete(room.code);
    for (const peer of room.players.values()) {
      peer.room = null;
      send(peer, { type: 'room_closed', reason: 'host_left' });
    }
    room.players.clear();
  } else {
    for (const peer of room.players.values()) send(peer, { type: 'player_left', playerId: ws.id, reason });
  }
}
function validPose(data) {
  const p = data.position;
  return p && typeof p === 'object' && !Array.isArray(p) &&
    ['x', 'y', 'z'].every(k => typeof p[k] === 'number' && Number.isFinite(p[k]) && Math.abs(p[k]) <= MAX_COORD) &&
    typeof data.yaw === 'number' && Number.isFinite(data.yaw) && Math.abs(data.yaw) <= 100000;
}
wss.on('connection', (ws, req) => {
  if (wss.clients.size > MAX_CLIENTS) return ws.close(1013, 'Server full');
  if (req.url === '/tunnel') return tunnel.onConnection(ws);
  if (req.url === '/coop-v1') return coopRelay.onConnection(ws);
  if (req.url !== '/') return ws.close(1008, 'Unknown path');
  ws.id = crypto.randomUUID(); ws.room = null; ws.lastPose = null;
  ws.alive = true; ws.windowAt = Date.now(); ws.messagesInWindow = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws, 'disconnected'));
  send(ws, { type: 'connected', playerId: ws.id });
  ws.on('message', (raw, isBinary) => {
    const now = Date.now();
    if (now - ws.windowAt >= 1000) { ws.windowAt = now; ws.messagesInWindow = 0; }
    if (++ws.messagesInWindow > MAX_PER_SECOND) return ws.close(1008, 'Rate limit');
    if (isBinary) return error(ws, 'bad_message', 'Only JSON text is accepted');
    let data;
    try { data = JSON.parse(raw.toString('utf8')); } catch { return error(ws, 'bad_json', 'Invalid JSON'); }
    if (!data || typeof data !== 'object' || Array.isArray(data) || typeof data.type !== 'string') return error(ws, 'bad_message', 'Invalid message');
    if (data.type === 'create') {
      if (ws.room) return error(ws, 'already_in_room', 'Leave your current room first');
      if (rooms.size >= MAX_ROOMS) return error(ws, 'server_full', 'Too many rooms');
      const code = codeForRoom();
      if (!code) return error(ws, 'server_full', 'Could not allocate a room');
      const room = { code, hostId: ws.id, players: new Map([[ws.id, ws]]) };
      ws.room = room; ws.lastPose = null; rooms.set(code, room);
      return send(ws, { type: 'created', code, playerId: ws.id, host: true });
    }
    if (data.type === 'join') {
      if (ws.room) return error(ws, 'already_in_room', 'Leave your current room first');
      const code = typeof data.code === 'string' ? data.code.trim().toUpperCase() : '';
      if (!/^[A-HJ-NP-Z2-9]{6}$/.test(code)) return error(ws, 'invalid_code', 'Invalid room code');
      const room = rooms.get(code);
      if (!room) return error(ws, 'room_not_found', 'Room not found');
      if (room.players.size >= 2) return error(ws, 'room_full', 'Room is full');
      ws.room = room; ws.lastPose = null;
      const peers = [...room.players.values()];
      room.players.set(ws.id, ws);
      send(ws, { type: 'joined', code, playerId: ws.id, host: false, hostId: room.hostId });
      for (const peer of peers) {
        send(peer, { type: 'player_joined', playerId: ws.id });
        send(ws, { type: 'player_joined', playerId: peer.id });
        if (peer.lastPose) send(ws, peer.lastPose);
      }
      return;
    }
    if (data.type === 'leave') { leave(ws); return send(ws, { type: 'left' }); }
    if (data.type === 'pose') {
      if (!ws.room) return error(ws, 'not_in_room', 'Join a room first');
      if (!validPose(data)) return error(ws, 'invalid_pose', 'Invalid coordinates or yaw');
      const pose = { type: 'pose', playerId: ws.id,
        position: { x: data.position.x, y: data.position.y, z: data.position.z }, yaw: data.yaw };
      ws.lastPose = pose;
      for (const peer of ws.room.players.values()) if (peer !== ws) send(peer, pose);
      return;
    }
    error(ws, 'unknown_type', 'Unknown message type');
  });
});
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; ws.ping();
  }
}, 30000);
heartbeat.unref();
server.listen(PORT, '0.0.0.0', () => console.log(`WebSocket relay listening on ${PORT}`));
