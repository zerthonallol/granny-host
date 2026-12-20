'use strict';
const assert=require('node:assert/strict');const net=require('node:net');const {spawn}=require('node:child_process');const {WebSocket}=require('ws');
function freeport(){return new Promise(r=>{const s=net.createServer().listen(0,'127.0.0.1',()=>{const p=s.address().port;s.close(()=>r(p))})})}
function connect(port){return new Promise((resolve,reject)=>{const w=new WebSocket(`ws://127.0.0.1:${port}/tunnel`);w.q=[];w.wait=[];w.on('error',reject);w.on('message',(d,b)=>{const m=b?Buffer.from(d):JSON.parse(d.toString());const i=w.wait.findIndex(x=>x.fn(m));if(i<0)w.q.push(m);else w.wait.splice(i,1)[0].resolve(m)});w.on('open',()=>resolve(w))})}
function recv(w,fn){let i=w.q.findIndex(fn);if(i>=0)return Promise.resolve(w.q.splice(i,1)[0]);return new Promise((resolve,reject)=>{const t=setTimeout(()=>reject(Error('timeout')),5000);w.wait.push({fn,resolve:m=>{clearTimeout(t);resolve(m)}})})}
const type=t=>x=>!Buffer.isBuffer(x)&&x.type===t;const send=(w,x)=>w.send(JSON.stringify(x));
(async()=>{const p=await freeport(),s=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:p}}),all=[];try{
 await new Promise(r=>s.stdout.once('data',r));const make=async()=>{let w=await connect(p);all.push(w);await recv(w,type('connected'));return w};
 const host=await make(),guest=await make(),browse=await make(),privateHost=await make();
 send(privateHost,{type:'create'});const privateCode=(await recv(privateHost,type('created'))).code;
 send(host,{type:'create',name:'Дом Granny',password:'unique-password'});const code=(await recv(host,type('created'))).code;
 send(browse,{type:'list'});let list=await recv(browse,type('list'));assert.equal(list.rooms.length,1);assert.deepEqual(list.rooms[0],{code,name:'Дом Granny',locked:true,players:1,maxPlayers:2});assert(!JSON.stringify(list).includes('unique-password'));assert(!JSON.stringify(list).includes(privateCode));
 send(guest,{type:'join',code,password:'wrong'});assert.equal((await recv(guest,type('error'))).error,'wrong_password');
 send(guest,{type:'join',code,password:'unique-password'});assert.equal((await recv(guest,type('paired'))).role,'guest');assert.equal((await recv(host,type('paired'))).role,'host');
 send(browse,{type:'list'});list=await recv(browse,type('list'));assert.equal(list.rooms.length,0);
 host.send(Buffer.from('abc'));assert.equal((await recv(guest,Buffer.isBuffer)).toString(),'abc');
 guest.close();await recv(host,type('closed'));send(browse,{type:'list'});assert.equal((await recv(browse,type('list'))).rooms.length,0);
 const many=[];for(let i=0;i<10;i++){let w=await make();many.push(w);send(w,{type:'create',name:'Комната '+i});await recv(w,type('created'))}
 send(browse,{type:'list',page:0});let one=await recv(browse,type('list'));send(browse,{type:'list',page:1});let two=await recv(browse,type('list'));assert.equal(one.rooms.length,8);assert.equal(one.more,true);assert.equal(two.rooms.length,2);assert.equal(two.more,false);
 send(browse,{type:'list',page:-1});assert.equal((await recv(browse,type('error'))).error,'invalid_page');
 console.log('PASS server list: name, password, wrong password, private legacy room, join, binary relay, removal and pagination');
 }finally{for(const w of all)w.terminate();s.kill()}})().catch(e=>{console.error(e);process.exitCode=1});
