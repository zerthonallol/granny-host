'use strict';
// Deterministic tests of token refill and abuse limits using mock sockets.
const assert=require('node:assert/strict');
const {EventEmitter}=require('node:events');
const {WebSocket}=require('ws');
const {onConnection}=require('./tunnel');
class Socket extends EventEmitter {
 constructor(){super();this.readyState=WebSocket.OPEN;this.bufferedAmount=0;this.out=[];this.closed=null;}
 send(data,opts,cb){this.out.push(data);const done=typeof opts==='function'?opts:cb;if(done)done();}
 close(code,reason){this.closed={code,reason};}
 terminate(){this.closed={code:1006};}
 msg(data,binary=false){this.emit('message',Buffer.from(data),binary);}
 control(obj){this.msg(JSON.stringify(obj));}
}
const original=Date.now;let now=100000;Date.now=()=>now;
function pair(){const a=new Socket(),b=new Socket();onConnection(a);onConnection(b);a.control({type:'create'});const created=a.out.map(x=>{try{return JSON.parse(x)}catch{return null}}).find(x=>x&&x.type==='created');b.control({type:'join',code:created.code});return [a,b];}
try {
 let [a,b]=pair();const frame=Buffer.alloc(2048,42);
 for(let i=0;i<255;i++)a.msg(frame,true);
 assert.equal(a.closed,null);now+=1000;a.msg(frame,true);assert.equal(a.closed,null,'tokens refill over time');
 a.emit('close');b.emit('close');
 [a,b]=pair();for(let i=0;i<257;i++)a.msg(frame,true);
 assert.equal(a.closed.reason,'byte rate limit');a.emit('close');b.emit('close');
 [a,b]=pair();for(let i=0;i<1024;i++)a.msg(Buffer.from([1]),true);
 // create is also counted in the one-second frame budget.
 assert.equal(a.closed.reason,'rate limit');a.emit('close');b.emit('close');
 console.log('PASS tunnel byte bucket/refill and frame limits (mock sockets)');
}finally{Date.now=original;}
