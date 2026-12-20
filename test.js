'use strict';
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { WebSocket } = require('ws');
const net = require('node:net');
const http = require('node:http');
function freePort() { return new Promise((resolve, reject) => {
  const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); s.on('error', reject);
}); }
function connect(port) { return new Promise((resolve, reject) => {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`); ws.on('error', reject);
  ws.queue = []; ws.waiters = []; ws.on('message', data => {
    const m = JSON.parse(data); const i = ws.waiters.findIndex(w => w.type === m.type);
    if (i < 0) ws.queue.push(m); else ws.waiters.splice(i, 1)[0].resolve(m);
  });
  ws.on('open', () => resolve(ws));
}); }
function take(ws, type) { const i = ws.queue.findIndex(m => m.type === type);
  if (i >= 0) return Promise.resolve(ws.queue.splice(i,1)[0]);
  return new Promise((resolve, reject) => { const w = {type, resolve: m => {clearTimeout(timer); resolve(m);}}; const timer = setTimeout(() => { const ix=ws.waiters.indexOf(w); if(ix>=0)ws.waiters.splice(ix,1);reject(new Error(`timeout: ${type}`));}, 3000); ws.waiters.push(w); });
}
function send(ws, obj) { ws.send(JSON.stringify(obj)); }
function health(port) { return new Promise((resolve,reject) => http.get(`http://127.0.0.1:${port}/health`,r=>{let s='';r.on('data',c=>s+=c);r.on('end',()=>resolve(JSON.parse(s)));}).on('error',reject)); }
(async()=>{
 const port=await freePort(); const server=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:String(port)},stdio:['ignore','pipe','inherit']});
 const clients=[];
 try {
  await new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(Error('server timeout')),5000);server.stdout.once('data',()=>{clearTimeout(timer);resolve();});server.once('exit',()=>reject(Error('server exited')));});
  assert.equal((await health(port)).ok,true);
  const a=await connect(port),b=await connect(port),c=await connect(port); clients.push(a,b,c);
  const [ac,bc]=await Promise.all([take(a,'connected'),take(b,'connected'),take(c,'connected')]);
  send(a,{type:'create'});const room=await take(a,'created'); assert.equal(room.code.length,6);
  send(a,{type:'pose',playerId:'spoof',position:{x:1,y:2,z:3},yaw:45});
  send(b,{type:'join',code:room.code.toLowerCase()}); const joined=await take(b,'joined');assert.equal(joined.hostId,ac.playerId);
  assert.equal((await take(a,'player_joined')).playerId,bc.playerId);
  assert.equal((await take(b,'player_joined')).playerId,ac.playerId);
  const initial=await take(b,'pose');assert.equal(initial.playerId,ac.playerId);assert.equal(initial.position.x,1);
  send(c,{type:'join',code:room.code});assert.equal((await take(c,'error')).error,'room_full');
  send(b,{type:'pose',position:{x:1e20,y:0,z:0},yaw:0});assert.equal((await take(b,'error')).error,'invalid_pose');
  send(b,{type:'pose',playerId:'forged',position:{x:7,y:8,z:9},yaw:90});assert.equal((await take(a,'pose')).playerId,bc.playerId);
  send(b,{type:'leave'});assert.equal((await take(a,'player_left')).playerId,bc.playerId);await take(b,'left');
  send(b,{type:'join',code:room.code});await take(b,'joined');await take(a,'player_joined');
  send(a,{type:'leave'});assert.equal((await take(b,'room_closed')).reason,'host_left');await take(a,'left');
  send(c,{type:'join',code:room.code});assert.equal((await take(c,'error')).error,'room_not_found');
  console.log('PASS health, rooms, position relay, identity, late join, limits and disconnect');
 } finally { for(const c of clients)c.terminate();server.kill(); }
})().catch(e=>{console.error(e);process.exitCode=1;});
