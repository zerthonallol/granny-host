'use strict';
// Experimental two-peer byte tunnel. This does not implement gameplay sync.
const crypto = require('node:crypto');
const { WebSocket } = require('ws');
const rooms = new Map();
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_BUFFERED = 64 * 1024, MAX_TUNNEL_ROOMS = 200;
const LIST_PAGE_SIZE=8, MAX_PASSWORD_BYTES=64, MAX_NAME_BYTES=48, MAX_KDF=8;
let kdfRunning=0;
function passwordOK(p){return typeof p==='string' && Buffer.byteLength(p,'utf8')<=MAX_PASSWORD_BYTES && !/[\u0000-\u001f\u007f]/u.test(p);}
function roomName(n){if(typeof n!=='string')return null;const v=n.trim();return v && Buffer.byteLength(v,'utf8')<=MAX_NAME_BYTES && !/[\u0000-\u001f\u007f]/u.test(v)?v:null;}
function derive(password,salt,cb){if(kdfRunning>=MAX_KDF){cb(null,null);return;}kdfRunning++;crypto.scrypt(password,salt,32,(err,key)=>{kdfRunning--;cb(err,key)});}

// Bound both fragmentation and byte volume without rejecting ordinary TCP bursts.
const MAX_FRAMES_PER_SECOND = 1024, MAX_CONTROL_PER_SECOND = 60;
const BYTE_RATE = 256 * 1024, BYTE_BURST = 512 * 1024;
function send(ws, object) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(object), e => { if (e) ws.terminate(); }); }
function code() {
  for (let tries=0; tries<50; tries++) { let c='';for(let i=0;i<8;i++)c+=alphabet[crypto.randomInt(alphabet.length)];if(!rooms.has(c))return c; }
  return null;
}
function leave(ws) {
  const r=ws.tunnel;if(!r)return;ws.tunnel=null;rooms.delete(r.code);
  // Stream state cannot be resumed safely after either side disconnects.
  for(const peer of [r.host,r.guest])if(peer&&peer!==ws&&peer.tunnel===r){peer.tunnel=null;send(peer,{type:'closed',reason:'peer_left'});}
}
function onConnection(ws) {
  ws.alive=true;ws.tunnel=null;ws.pending=false;let intervalAt=Date.now(),count=0,controls=0, attempts=0,attemptsAt=Date.now();
  let tokenAt=intervalAt,tokens=BYTE_BURST;
  ws.on('pong',()=>{ws.alive=true;});ws.on('error',()=>{});ws.on('close',()=>leave(ws));
  send(ws,{type:'connected',protocol:'tunnel-v1'});
  ws.on('message',(raw,binary)=>{
    const now=Date.now();if(now-intervalAt>=1000){intervalAt=now;count=0;controls=0;}
    if(++count>MAX_FRAMES_PER_SECOND||(!binary&&++controls>MAX_CONTROL_PER_SECOND))return ws.close(1008,'rate limit');
    tokens=Math.min(BYTE_BURST,tokens+Math.max(0,now-tokenAt)*BYTE_RATE/1000);tokenAt=now;
    if(raw.length>tokens)return ws.close(1008,'byte rate limit');tokens-=raw.length;
    if(binary){
      const r=ws.tunnel;if(!r||!r.guest)return ws.close(1008,'not paired');
      const target=r.host===ws?r.guest:r.host;
      if(!target||target.readyState!==WebSocket.OPEN||target.bufferedAmount>MAX_BUFFERED){ws.close(1013,'peer unavailable');if(target)target.terminate();return;}
      target.send(raw,{binary:true},err=>{if(err)target.terminate();});return;
    }
    let obj;try{obj=JSON.parse(raw.toString('utf8'));}catch{return ws.close(1007,'bad JSON');}
    if(!obj||typeof obj!=='object'||Array.isArray(obj))return ws.close(1008,'bad request');
    if(ws.pending)return send(ws,{type:'error',error:'busy'});
    if(obj.type==='list'){
      if(ws.tunnel)return send(ws,{type:'error',error:'already_in_room'});
      const page=obj.page===undefined?0:obj.page;
      if(!Number.isSafeInteger(page)||page<0||page>MAX_TUNNEL_ROOMS)return send(ws,{type:'error',error:'invalid_page'});
      const entries=[...rooms.values()].filter(r=>r.name&&!r.guest).map(r=>({code:r.code,name:r.name,locked:!!r.passwordHash,players:1,maxPlayers:2}));
      return send(ws,{type:'list',page,rooms:entries.slice(page*LIST_PAGE_SIZE,(page+1)*LIST_PAGE_SIZE),more:(page+1)*LIST_PAGE_SIZE<entries.length});
    }
    if(obj.type==='create'){
      if(ws.tunnel)return send(ws,{type:'error',error:'already_in_room'});
      if(rooms.size>=MAX_TUNNEL_ROOMS)return send(ws,{type:'error',error:'server_full'});
      const named=obj.name!==undefined;
      const name=named?roomName(obj.name):null;
      const password=obj.password===undefined?'':obj.password;
      if((named&&!name)||!passwordOK(password)||(!named&&password))return send(ws,{type:'error',error:'invalid_room'});
      function finish(salt,hash){
       ws.pending=false;if(ws.readyState!==WebSocket.OPEN||ws.tunnel)return;
       if(rooms.size>=MAX_TUNNEL_ROOMS)return send(ws,{type:'error',error:'server_full'});
       const c=code();if(!c)return send(ws,{type:'error',error:'server_full'});
       const r={code:c,host:ws,guest:null,name,passwordSalt:salt,passwordHash:hash};ws.tunnel=r;rooms.set(c,r);send(ws,{type:'created',code:c});
      }
      if(!password)return finish(null,null);
      ws.pending=true;const salt=crypto.randomBytes(16);return derive(password,salt,(err,key)=>{if(err||!key){ws.pending=false;return send(ws,{type:'error',error:'server_busy'});}finish(salt,key)});
    }
    if(obj.type==='join'){
      if(ws.tunnel)return send(ws,{type:'error',error:'already_in_room'});
      const c=typeof obj.code==='string'?obj.code.trim().toUpperCase():'';
      if(!/^[A-HJ-NP-Z2-9]{8}$/.test(c))return send(ws,{type:'error',error:'invalid_code'});
      const r=rooms.get(c);if(!r)return send(ws,{type:'error',error:'room_not_found'});
      if(r.guest)return send(ws,{type:'error',error:'room_full'});
      const password=obj.password===undefined?'':obj.password;
      if(!passwordOK(password))return send(ws,{type:'error',error:'invalid_password'});
      function pair(){
       ws.pending=false;if(ws.readyState!==WebSocket.OPEN||ws.tunnel)return;
       if(rooms.get(c)!==r||r.host.readyState!==WebSocket.OPEN)return send(ws,{type:'error',error:'room_not_found'});
       if(r.guest)return send(ws,{type:'error',error:'room_full'});
       r.guest=ws;ws.tunnel=r;send(ws,{type:'paired',role:'guest'});send(r.host,{type:'paired',role:'host'});
      }
      if(!r.passwordHash)return pair();
      if(now-attemptsAt>=60000){attempts=0;attemptsAt=now;}
      if(++attempts>5)return send(ws,{type:'error',error:'too_many_attempts'});
      ws.pending=true;return derive(password,r.passwordSalt,(err,key)=>{
       if(err||!key){ws.pending=false;return send(ws,{type:'error',error:'server_busy'});}
       if(!crypto.timingSafeEqual(key,r.passwordHash)){ws.pending=false;return send(ws,{type:'error',error:'wrong_password'});}
       pair();
      });
    }
    if(obj.type==='leave'){leave(ws);return send(ws,{type:'left'});}
    send(ws,{type:'error',error:'unknown_type'});
  });
}
module.exports={onConnection};
