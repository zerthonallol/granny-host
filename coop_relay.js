'use strict';
// Experimental structured relay; isolated from the existing two-peer tunnel.
// No AI simulation: only the room host may publish authoritative Granny state.
const crypto = require('node:crypto');
const { WebSocket } = require('ws');
const rooms = new Map();
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_ROOMS = 250, MAX_PLAYERS = 4, MAX_BUFFERED = 65536, MAX_COORD = 10000;
const finite = (v, limit) => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) <= limit;
const validPosition = p => p && typeof p === 'object' && !Array.isArray(p) && ['x','y','z'].every(k => finite(p[k],MAX_COORD));
const validSeq = n => Number.isSafeInteger(n) && n >= 0;
function send(ws, msg) { if(ws.readyState !== WebSocket.OPEN) return; if(ws.bufferedAmount > MAX_BUFFERED) return ws.terminate(); ws.send(JSON.stringify(msg), err => { if(err) ws.terminate(); }); }
function broadcast(room, msg, except) { for(const ws of room.players.values()) if(ws!==except) send(ws,msg); }
function reject(ws, code) { send(ws,{type:'error',code}); }
function newCode() { for(let k=0;k<50;k++){ let code=''; for(let j=0;j<6;j++) code+=alphabet[crypto.randomInt(alphabet.length)]; if(!rooms.has(code)) return code; } return null; }
function leave(ws) {
 const room=ws.room; if(!room) return; ws.room=null; ws.pose=null; ws.poseSeq=-1; room.players.delete(ws.id);
 if(ws.id===room.hostId){ rooms.delete(room.code); for(const p of room.players.values()){p.room=null;p.pose=null;p.poseSeq=-1;send(p,{type:'room_closed',reason:'host_left'});} room.players.clear(); }
 else { if(room.granny && room.granny.targetId===ws.id) room.granny=null; broadcast(room,{type:'player_left',playerId:ws.id}); }
}
function onConnection(ws) {
 ws.id=crypto.randomUUID();ws.room=null;ws.pose=null;ws.poseSeq=-1;ws.alive=true;ws.rateStart=Date.now();ws.rateCount=0;
 ws.on('error',()=>{});ws.on('pong',()=>{ws.alive=true});ws.on('close',()=>leave(ws));
 send(ws,{type:'connected',protocol:'coop-v1',playerId:ws.id});
 ws.on('message',(raw,binary)=>{
  const now=Date.now(); if(now-ws.rateStart>=1000){ws.rateStart=now;ws.rateCount=0;} if(++ws.rateCount>60)return ws.close(1008,'Rate limit');
  if(binary)return reject(ws,'invalid_message');let m;try{m=JSON.parse(raw.toString('utf8'));}catch{return reject(ws,'invalid_json');}
  if(!m||typeof m!=='object'||Array.isArray(m)||typeof m.type!=='string')return reject(ws,'invalid_message');
  if(m.type==='create'){
   if(ws.room)return reject(ws,'already_in_room');if(rooms.size>=MAX_ROOMS)return reject(ws,'server_full');const code=newCode();if(!code)return reject(ws,'server_full');
   const r={code,hostId:ws.id,players:new Map([[ws.id,ws]]),granny:null,grannySeq:-1};rooms.set(code,r);ws.room=r;ws.pose=null;ws.poseSeq=-1;return send(ws,{type:'created',code,playerId:ws.id,maxPlayers:MAX_PLAYERS});
  }
  if(m.type==='join'){
   if(ws.room)return reject(ws,'already_in_room');const code=typeof m.code==='string'?m.code.trim().toUpperCase():'';if(!/^[A-HJ-NP-Z2-9]{6}$/.test(code))return reject(ws,'invalid_code');const r=rooms.get(code);if(!r)return reject(ws,'room_not_found');if(r.players.size>=MAX_PLAYERS)return reject(ws,'room_full');
   ws.room=r;ws.pose=null;ws.poseSeq=-1;send(ws,{type:'joined',code,playerId:ws.id,hostId:r.hostId,maxPlayers:MAX_PLAYERS});
   for(const peer of r.players.values()){send(peer,{type:'player_joined',playerId:ws.id});send(ws,{type:'player_joined',playerId:peer.id});if(peer.pose)send(ws,peer.pose);}
   r.players.set(ws.id,ws);if(r.granny)send(ws,r.granny);return;
  }
  if(m.type==='leave'){leave(ws);return send(ws,{type:'left'});}
  const r=ws.room;if(!r)return reject(ws,'not_in_room');
  if(m.type==='pose'){
   if(!validSeq(m.seq)||m.seq<=ws.poseSeq||!validPosition(m.position)||!finite(m.yaw,100000))return reject(ws,'invalid_pose');
   ws.poseSeq=m.seq;ws.pose={type:'pose',playerId:ws.id,seq:m.seq,position:{x:m.position.x,y:m.position.y,z:m.position.z},yaw:m.yaw};return broadcast(r,ws.pose,ws);
  }
  if(m.type==='granny'){
   if(ws.id!==r.hostId)return reject(ws,'host_only');
   if(!validSeq(m.seq)||m.seq<=r.grannySeq||!validPosition(m.position)||!finite(m.yaw,100000)||typeof m.targetId!=='string'||(m.targetId!==''&&!r.players.has(m.targetId))||typeof m.state!=='string'||!['idle','chase','attack','disabled'].includes(m.state))return reject(ws,'invalid_granny');
   r.grannySeq=m.seq;r.granny={type:'granny',seq:m.seq,position:{x:m.position.x,y:m.position.y,z:m.position.z},yaw:m.yaw,targetId:m.targetId,state:m.state};return broadcast(r,r.granny,ws);
  }
  return reject(ws,'unknown_type');
 });
}
module.exports={onConnection};
