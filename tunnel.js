'use strict';
// Experimental two-peer byte tunnel. This does not implement gameplay sync.
const crypto = require('node:crypto');
const { WebSocket } = require('ws');
const rooms = new Map();
const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const MAX_BUFFERED = 64 * 1024, MAX_TUNNEL_ROOMS = 200;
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
  ws.alive=true;ws.tunnel=null;let intervalAt=Date.now(),count=0,controls=0;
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
    if(obj.type==='create'){
      if(ws.tunnel)return send(ws,{type:'error',error:'already_in_room'});
      if(rooms.size>=MAX_TUNNEL_ROOMS)return send(ws,{type:'error',error:'server_full'});
      const c=code();if(!c)return send(ws,{type:'error',error:'server_full'});
      const r={code:c,host:ws,guest:null};ws.tunnel=r;rooms.set(c,r);return send(ws,{type:'created',code:c});
    }
    if(obj.type==='join'){
      if(ws.tunnel)return send(ws,{type:'error',error:'already_in_room'});
      const c=typeof obj.code==='string'?obj.code.trim().toUpperCase():'';
      if(!/^[A-HJ-NP-Z2-9]{8}$/.test(c))return send(ws,{type:'error',error:'invalid_code'});
      const r=rooms.get(c);if(!r)return send(ws,{type:'error',error:'room_not_found'});
      if(r.guest)return send(ws,{type:'error',error:'room_full'});
      r.guest=ws;ws.tunnel=r;send(ws,{type:'paired',role:'guest'});send(r.host,{type:'paired',role:'host'});return;
    }
    if(obj.type==='leave'){leave(ws);return send(ws,{type:'left'});}
    send(ws,{type:'error',error:'unknown_type'});
  });
}
module.exports={onConnection};
