'use strict';
const test=require('node:test'), assert=require('node:assert/strict'), DB=require('better-sqlite3');
const {ContactPool}=require('../Plugin/ContactUser/pool');
const bindings=new Map(['win','mac','ios'].map(device=>[device,{tool:'TopicSponsor',agents:['a']}]));
const node=device=>({serverId:device,connected:true,capabilities:{contactDeviceId:device},tools:['TopicSponsor']});
const event=(deviceId,eventId)=>({kind:'human_send',deviceId,eventId});
const message=id=>({maid:'a',topic_name:'t',initial_message:'m',delivery_id:id});
const ack=a=>({contact_delivery_id:a.contact_delivery_id,topic_id:'local-topic'});
test('human receipt order survives replays; ignore automation; skip offline; repeated call joins one write',async t=>{
  const db=new DB(':memory:');t.after(()=>db.close());const ordered=[];
  const pool=new ContactPool({db,bindings,nodes:()=>['win','mac'].map(node),invoke:async(ep,a)=>{ordered.push(ep.serverId);return ack(a);}});
  for(const e of [event('win','1'),event('mac','2'),event('ios','3'),event('win','1'),{...event('win','4'),kind:'heartbeat'},event('unbound','5')])pool.observe(e);
  const [a,b]=await Promise.all([pool.send(message('first')),pool.send(message('first'))]);
  assert.deepEqual(ordered,['mac']);assert.equal(a.state,'delivered');assert.deepEqual(a,b);
  await assert.rejects(pool.send({...message('first'),initial_message:'other'}));await assert.rejects(pool.send({...message('bad'),maid:'unbound'}));
});
test('restart and lost ACK: only original endpoint queried; queue survives all devices offline',async t=>{
  const fs=require('node:fs'), path=require('node:path');
  const dir=fs.mkdtempSync(path.join(require('node:os').tmpdir(),'contact-restart-')),file=path.join(dir,'pool.sqlite');
  let db=new DB(file); t.after(()=>{db.close();fs.rmSync(dir,{recursive:true,force:true});});let online=[],calls=[];
  const opts={db,bindings,nodes:()=>online.map(node),invoke:async(ep,a)=>{calls.push([ep.serverId,!!a.contact_receipt_only]);if(!a.contact_receipt_only)throw Error('lost ACK');return {details:ack(a)};}};
  let pool=new ContactPool(opts);pool.observe(event('mac','m'));pool.observe(event('ios','i'));
  assert.equal((await pool.send(message('two'))).state,'queued');
  db.close();db=new DB(file);pool=new ContactPool({...opts,db});online=['ios','mac'];await pool.drain();assert.equal(pool.row('two').state,'unknown');
  online=['mac'];await pool.drain();assert.deepEqual(calls,[['ios',false]]);
  online=['ios','mac'];await pool.drain();assert.deepEqual(calls,[['ios',false],['ios',true]]);assert.equal(pool.row('two').state,'delivered');
});
test('known non-write failures advance; malformed ACK or refusal to approve never creates a second copy',async t=>{
  const db=new DB(':memory:');t.after(()=>db.close());
  const pool=new ContactPool({db,bindings,nodes:()=>['ios','mac','win'].map(node),invoke:async(ep,a)=>{
    if(ep.serverId==='ios')throw Object.assign(Error('not sent'),{contactNotSent:true});
    if(ep.serverId==='mac')return {contact_delivery_id:a.contact_delivery_id,contact_unavailable:true};
    return ack(a);}});
  ['win','mac','ios'].forEach(d=>pool.observe(event(d,'1')));
  assert.equal((await pool.send(message('three'))).device,'win');
  pool.invoke=async()=>({success:true});assert.equal((await pool.send(message('four'))).state,'unknown');
  pool.invoke=async()=>{throw Error('approval denied')};assert.equal((await pool.send(message('five'))).device,'ios');
});
