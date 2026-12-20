'use strict';
// Local protocol regression only: no Unity, Android, or TLS.
const assert = require('node:assert/strict');
const net = require('node:net');
const { spawn } = require('node:child_process');
const { WebSocket } = require('ws');
const wait = (condition, ms=5000) => new Promise((resolve,reject) => {
  const end=Date.now()+ms; const poll=()=>condition()?resolve():Date.now()>end?reject(Error('timeout')):setTimeout(poll,5); poll();
});
(async()=>{
 const probe=net.createServer(); await new Promise(r=>probe.listen(0,'127.0.0.1',r)); const port=probe.address().port; await new Promise(r=>probe.close(r));
 const server=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:String(port)},stdio:['ignore','pipe','inherit']});
 const sockets=[];
 try {
  await new Promise((resolve,reject)=>{server.stdout.once('data',resolve);server.once('exit',()=>reject(Error('server exited')));});
  function connect(){return new Promise((resolve,reject)=>{const w=new WebSocket(`ws://127.0.0.1:${port}/tunnel`);sockets.push(w);w.on('error',reject);w.messages=[];w.on('message',(d,b)=>w.messages.push(b?Buffer.from(d):JSON.parse(d)));w.once('open',()=>resolve(w));});}
  const h=await connect(),g=await connect();
  await wait(()=>h.messages.length&&g.messages.length);
  h.send(JSON.stringify({type:'create'}));await wait(()=>h.messages.some(m=>m.type==='created'));
  const room=h.messages.find(m=>m.type==='created').code;
  g.send(JSON.stringify({type:'join',code:room}));await wait(()=>h.messages.some(m=>m.type==='paired')&&g.messages.some(m=>m.type==='paired'));
  // 300 separate one-byte TCP fragments used to exceed the 200-frame limit.
  for(let i=0;i<300;i++)h.send(Buffer.from([i%256]));
  await wait(()=>g.messages.filter(Buffer.isBuffer).length===300);
  assert.deepEqual(Buffer.concat(g.messages.filter(Buffer.isBuffer)),Buffer.from(Array.from({length:300},(_,i)=>i%256)));
  assert.equal(h.readyState,WebSocket.OPEN);
  // Control messages retain a stricter limit even while data bursts are supported.
  let closed;h.on('close',(code)=>{closed=code;});
  for(let i=0;i<65;i++)h.send(JSON.stringify({type:'nonsense'}));
  await wait(()=>closed!==undefined);assert.equal(closed,1008);
  await wait(()=>g.messages.some(m=>m.type==='closed'));
  console.log('PASS tunnel burst integrity, control flood rejection and peer teardown');
 } finally {for(const w of sockets)w.terminate();server.kill();}
})().catch(e=>{console.error(e);process.exitCode=1;});
