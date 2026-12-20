'use strict';
const assert=require('node:assert/strict'),net=require('node:net'),{spawn}=require('node:child_process'),{WebSocket}=require('ws');
function freeport(){return new Promise(r=>{const s=net.createServer().listen(0,'127.0.0.1',()=>{const p=s.address().port;s.close(()=>r(p));});});}
function connect(port){return new Promise((resolve,reject)=>{const w=new WebSocket(`ws://127.0.0.1:${port}/tunnel`);w.queue=[];w.waiters=[];w.on('error',reject);w.on('message',(d,b)=>{const m=b?Buffer.from(d):JSON.parse(d.toString());const i=w.waiters.findIndex(x=>x.check(m));if(i<0)w.queue.push(m);else w.waiters.splice(i,1)[0].resolve(m);});w.on('open',()=>resolve(w));});}
function receive(w,check){const i=w.queue.findIndex(check);if(i>=0)return Promise.resolve(w.queue.splice(i,1)[0]);return new Promise((resolve,reject)=>{const waiter={check,resolve:m=>{clearTimeout(t);resolve(m);}};const t=setTimeout(()=>reject(Error('message timeout')),3000);w.waiters.push(waiter);});}
const kind=x=>m=>!Buffer.isBuffer(m)&&m.type===x;
(async()=>{const port=await freeport();const srv=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:port},stdio:['ignore','pipe','inherit']});let clients=[];
 try{
  await new Promise(r=>srv.stdout.once('data',r));const [h,g,x]=await Promise.all([connect(port),connect(port),connect(port)]);clients=[h,g,x];
  await Promise.all(clients.map(c=>receive(c,kind('connected'))));h.send(JSON.stringify({type:'create'}));const room=await receive(h,kind('created'));assert.equal(room.code.length,8);
  x.send(JSON.stringify({type:'join',code:'bad'}));assert.equal((await receive(x,kind('error'))).error,'invalid_code');
  g.send(JSON.stringify({type:'join',code:room.code.toLowerCase()}));assert.equal((await receive(h,kind('paired'))).role,'host');assert.equal((await receive(g,kind('paired'))).role,'guest');
  x.send(JSON.stringify({type:'join',code:room.code}));assert.equal((await receive(x,kind('error'))).error,'room_full');
  const a=Buffer.from([0,1,2,255,10]);h.send(a);assert.deepEqual(await receive(g,Buffer.isBuffer),a);
  const b=Buffer.from('JOIN CODE\n');g.send(b);assert.deepEqual(await receive(h,Buffer.isBuffer),b);
  h.terminate();assert.equal((await receive(g,kind('closed'))).reason,'peer_left');
  x.send(JSON.stringify({type:'join',code:room.code}));assert.equal((await receive(x,kind('error'))).error,'room_not_found');
  console.log('PASS tunnel: validation, 2-player limit, binary integrity and room teardown');
 }finally{for(const c of clients)c.terminate();srv.kill();}
})().catch(e=>{console.error(e);process.exitCode=1;});
