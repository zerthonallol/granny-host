'use strict';
const assert=require('node:assert/strict');const {spawn}=require('node:child_process');const WebSocket=require('ws');const http=require('node:http');
const port=32000+Math.floor(Math.random()*20000);const server=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:String(port)},stdio:['ignore','pipe','inherit']});
const connections=[];
function connect(){return new Promise((resolve,reject)=>{const ws=new WebSocket(`ws://127.0.0.1:${port}/coop-v1`);connections.push(ws);ws.queue=[];ws.wait=[];ws.on('message',raw=>{const m=JSON.parse(raw);if(ws.wait.length)ws.wait.shift()(m);else ws.queue.push(m)});ws.on('error',reject);ws.on('open',()=>resolve(ws));});}
function next(ws){if(ws.queue.length)return Promise.resolve(ws.queue.shift());return new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(Error('message timeout')),3000);ws.wait.push(m=>{clearTimeout(timer);resolve(m)});});}
async function expect(ws,type){const m=await next(ws);assert.equal(m.type,type,JSON.stringify(m));return m;}
const send=(ws,m)=>ws.send(JSON.stringify(m));const pos={x:1,y:2,z:3};
(async()=>{await new Promise((resolve,reject)=>{server.stdout.once('data',resolve);server.once('exit',code=>reject(Error('server exited '+code)));setTimeout(()=>reject(Error('startup timeout')),5000).unref()});
 const host=await connect();const hostId=(await expect(host,'connected')).playerId;send(host,{type:'create'});const room=await expect(host,'created');assert.equal(room.maxPlayers,4);
 const peers=[];for(let i=0;i<3;i++){const p=await connect();const id=(await expect(p,'connected')).playerId;send(p,{type:'join',code:room.code});const joined=await expect(p,'joined');assert.equal(joined.hostId,hostId);await expect(host,'player_joined');for(const old of peers)await expect(old.ws,'player_joined');for(let n=0;n<i+1;n++)await expect(p,'player_joined');peers.push({ws:p,id});}
 const fifth=await connect();await expect(fifth,'connected');send(fifth,{type:'join',code:room.code});assert.equal((await expect(fifth,'error')).code,'room_full');
 send(peers[0].ws,{type:'pose',seq:1,position:pos,yaw:5});const pose=await expect(host,'pose');assert.equal(pose.playerId,peers[0].id);await expect(peers[1].ws,'pose');await expect(peers[2].ws,'pose');
 send(peers[0].ws,{type:'granny',seq:1,position:pos,yaw:0,targetId:hostId,state:'attack'});assert.equal((await expect(peers[0].ws,'error')).code,'host_only');
 send(host,{type:'granny',seq:1,position:pos,yaw:25,targetId:peers[2].id,state:'chase'});for(const p of peers){const g=await expect(p.ws,'granny');assert.equal(g.targetId,peers[2].id)}
 send(host,{type:'granny',seq:1,position:pos,yaw:25,targetId:peers[2].id,state:'chase'});assert.equal((await expect(host,'error')).code,'invalid_granny');
 send(host,{type:'granny',seq:2,position:pos,yaw:25,targetId:'not-in-room',state:'attack'});assert.equal((await expect(host,'error')).code,'invalid_granny');
 send(peers[1].ws,{type:'leave'});await expect(peers[1].ws,'left');await expect(host,'player_left');await expect(peers[0].ws,'player_left');await expect(peers[2].ws,'player_left');
 send(fifth,{type:'join',code:room.code});await expect(fifth,'joined');await expect(host,'player_joined');await expect(peers[0].ws,'player_joined');await expect(peers[2].ws,'player_joined');for(let n=0;n<3;n++){await expect(fifth,'player_joined');if(n===1)await expect(fifth,'pose');}assert.equal((await expect(fifth,'granny')).seq,1);
 send(host,{type:'leave'});await expect(host,'left');for(const p of [peers[0].ws,peers[2].ws,fifth])assert.equal((await expect(p,'room_closed')).reason,'host_left');
 console.log('PASS coop-v1: four peers, pose broadcast, host-only Granny snapshots, sequence validation, late join, room closure (local WebSocket)');
})().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>{for(const ws of connections)ws.terminate();server.kill()});
