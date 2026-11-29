'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),DB=require('better-sqlite3');
const {ContactPool}=require('../Plugin/ContactUser/pool'),Shared=require('../Plugin/ContactUser/shared');
function lab(){
 const db=new DB(':memory:'),online=new Set(['m','w']),hits=[],bindings=new Map(['m','w'].map(d=>[d,{tool:'TopicSponsor',agents:['agent']}]));
 const pool=new ContactPool({db,bindings,nodes:()=>[...online].map(d=>({connected:true,serverId:d,tools:['TopicSponsor'],capabilities:{contactDeviceId:d,sharedTopics:1}})),invoke:async(ep,a)=>{
  hits.push([ep.serverId,a]);if(a.command==='DescribeSharedTopic')return {};
  if(a.command==='NotifySharedTopic')return {delivery_id:a.delivery_id,notified:true};
  return {topic_id:a.topic_id,message_id:a.message_id};
 }});let shared=new Shared(pool);
 const human=(d,id)=>{let e={kind:'human_send',deviceId:d,eventId:id,conversation:{topic:'work',title:'论文',maid:'agent',text:'hello',replyId:id+'reply'}};pool.observe(e);return shared.human(e);};
 return {pool,db,online,hits,shared,human};
}
test('one canonical greeting per business ID; both replicas, one alert; unknown topic cannot manufacture an existing target',async()=>{
 const {shared,hits,human,db}=lab();human('m','a')({completed:true,aiText:'reply'});human('w','b')();await shared.wake();
 assert.ok(hits.some(([d,a])=>d==='w' && a.message_id==='areply'));
 assert.deepEqual(shared.list('agent').map(t=>[t.topic_id,t.topic_name]),[['work','论文']]);
 assert.throws(()=>shared.list('not bound'));
 const input={maid:'agent',topic_id:'work',initial_message:'hello',delivery_id:'once'};
 const [first,again]=await Promise.all([shared.send(input),shared.send(input)]);
 assert.deepEqual(first,again);assert.equal(first.topic_id,'work');assert.equal(first.device,'w');
 assert.equal(hits.filter(([,a])=>a.command==='NotifySharedTopic').length,1);
 assert.equal(hits.filter(([,a])=>a.command==='ApplySharedMessage'&&a.message_id===first.message_id).length,2);
 await assert.rejects(shared.send({...input,initial_message:'different'}));
 await assert.rejects(shared.send({...input,delivery_id:'bad',topic_id:'missing',topic_name:'invented'}));
 db.close();
});
test('offline target only catches up silently after restart; same ID never creates a second topic',async()=>{
 const {pool,shared,hits,human,online,db}=lab();human('m','a');human('w','b');await shared.wake();online.clear();
 const a={maid:'agent',topic_name:'新的',initial_message:'body',delivery_id:'test'};
 assert.equal((await shared.send(a)).state,'queued');online.add('m');
 const restored=new Shared(pool);await restored.wake();assert.equal(restored.status('test').device,'m');
 online.add('w');await restored.wake();const r=await restored.send(a);assert.equal(r.state,'delivered');
 assert.equal(hits.filter(([,e])=>e.command==='NotifySharedTopic').length,1);
 assert.equal(hits.filter(([d,e])=>d==='w'&&e.message_id===r.message_id).length,1);db.close();
});
test('lost alert acknowledgment never moves the alert to another device',async()=>{
 const {pool,shared,human,online,db}=lab();human('m','a');human('w','b');await shared.wake();
 const prior=pool.invoke;let attempts=0;pool.invoke=(ep,a)=>{if(a.command==='NotifySharedTopic'&&!a.receipt_only){attempts++;throw Error('lost ACK')}return prior(ep,a)};
 assert.equal((await shared.send({maid:'agent',topic_name:'uncertain',initial_message:'body',delivery_id:'lost'})).state,'unknown');
 online.delete('w');await shared.wake();assert.equal(shared.status('lost').state,'unknown');online.add('w');await shared.wake();assert.equal(shared.status('lost').state,'delivered');assert.equal(attempts,1);db.close();
});
test('an acknowledged pre-upgrade greeting is not broadcast again',async()=>{
 const {shared,pool,db,hits}=lab();
 db.prepare('INSERT INTO delivery VALUES(?,?,?,?,?,?,?)').run('old','agent','original','hi','delivered','w','old-topic');
 const r=await shared.send({delivery_id:'old',maid:'agent',topic_name:'original',initial_message:'hi'});
 assert.equal(r.topic_id,'old-topic');assert.equal(r.device,'w');assert.equal(hits.length,0);assert.deepEqual(shared.list('agent'),[]);db.close();
});
test('shared stream survives origin close, late peers get prefix, retries reuse the reply',async()=>{
 const {shared,db,pool}=lab(),{EventEmitter}=require('node:events');
 const response=()=>Object.assign(new EventEmitter(),{setHeader(){},flushHeaders(){},write(s){this.body+=s;return true;},end(s=''){this.body+=s;},body:''});
 const e={kind:'human_send',deviceId:'m',eventId:'user7',conversation:{sharedStream:1,replyId:'assistant7',topic:'work',maid:'agent',text:'hello'}};
 const source=response(),frames=[];
 pool.sendStream=(id,f)=>{frames.push([id,f]);return true;};
 const nodes=pool.nodes;pool.nodes=()=>nodes().map(n=>({...n,capabilities:{...n.capabilities,sharedStreams:1}}));
 const finish=shared.human(e),turn=shared.stream(e,source);
 turn.response.flushHeaders();turn.append('一');source.destroyed=true;source.emit('close');
 turn.append('二');shared.resubscribe('w');
 assert.deepEqual(frames.filter(([id])=>id==='w').map(([,f])=>[f.offset,f.body]),[[0,'一二']]);
 const retry=response();assert.equal(shared.stream(e,retry).handled,true);assert.match(retry.body,/一二/);
 turn.append('三');turn.response.write('three');assert.match(retry.body,/three/);
 assert.equal(shared.stream({...e,deviceId:'not-bound'},source),undefined);
 finish({completed:true,aiText:'一二三',sharedStream:true});turn.close();await shared.wake();
 const after=response();assert.equal(shared.stream(e,after).handled,true);assert.match(after.body,/一二三/);
 assert.equal(db.prepare("SELECT count(*) n FROM shared_event WHERE role='assistant'").get().n,1);
 db.close();
});

test('bound deletion wins against offline replay, delayed reply, old target and restart; no collateral deletion',async()=>{
 const {pool,shared,human,online,db}=lab();const nodes=pool.nodes;pool.nodes=()=>nodes().map(n=>({...n,capabilities:{...n.capabilities,sharedDeletes:1}}));
 const sent=[];pool.control=(...args)=>sent.push(args);
 const end=human('m','doomed');await shared.wake();
 const before=shared.list('agent')[0].topic_id;
 await shared.send({maid:'agent',topic_name:'neighbor',initial_message:'keep',delivery_id:'keep'});
 const deleteTopic={maid:'agent',topic:before};online.delete('w');
 shared.peerDelete('unbound',deleteTopic);shared.peerDelete('m',{...deleteTopic,maid:'other'});assert.equal(shared.removed('agent',before),false);
 shared.peerDelete('m',deleteTopic);shared.peerDelete('m',deleteTopic);end({completed:true,aiText:'late reply'});await shared.wake();
 assert.equal(shared.list('agent').length,1);assert.equal(shared.status('keep').state,'delivered');
 assert.equal(db.prepare('SELECT count(*) n FROM shared_event WHERE topic=? AND body!=?').get(before,'').n,0);
 await assert.rejects(shared.send({maid:'agent',topic_id:before,initial_message:'old target',delivery_id:'old'}),/已删除/);
 const restored=new Shared(pool);online.add('w');await restored.wake();assert.ok(sent.some(([d,t])=>d==='w'&&t==='shared_topic_removed'));
 restored.peerDelete('w',deleteTopic,true);sent.length=0;await restored.wake();assert.deepEqual(sent,[]);db.close();
});

test('retry of a new-topic heartbeat after removal cannot create a replacement topic',async()=>{
 const {pool,shared,human,db}=lab();const nodes=pool.nodes;pool.nodes=()=>nodes().map(n=>({...n,capabilities:{...n.capabilities,sharedDeletes:1}}));
 human('m','seed');await shared.wake();const request={maid:'agent',topic_name:'new',initial_message:'hello',delivery_id:'retry-stable'};
 const first=await shared.send(request);shared.peerDelete('m',{maid:'agent',topic:first.topic_id});await shared.wake();
 const replay=await shared.send(request);assert.equal(replay.state,'deleted');assert.equal(replay.topic_id,first.topic_id);
 assert.ok(!shared.list('agent').some(x=>x.topic_name==='new'));db.close();
});

test('tombstone survives a closed SQLite connection and is replayed to a returning desktop',async t=>{
 const fs=require('node:fs'),os=require('node:os'),path=require('node:path');
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'contact-delete-'));t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
 const file=path.join(dir,'contact.sqlite'),frames=[],online=new Set(['phone']);
 function open(){const db=new DB(file),pool=new ContactPool({db,bindings:new Map(['phone','mac'].map(d=>[d,{tool:'TopicSponsor',agents:['lab']}])),nodes:()=>[...online].map(d=>({connected:true,serverId:d,tools:['TopicSponsor'],capabilities:{contactDeviceId:d,sharedTopics:1,sharedDeletes:1}})),invoke:async()=>{throw Error('unexpected historic message')}});
  pool.control=(...args)=>frames.push(args);return new Shared(pool);}
 let s=open();s.add('lab','old','Old','msg-old','user','old body');s.peerDelete('phone',{maid:'lab',topic:'old'});await s.wake();s.db.close();
 s=open();online.add('mac');await s.wake();assert.deepEqual(s.list('lab'),[]);assert.ok(frames.some(([p,k])=>p==='mac'&&k==='shared_topic_removed'));
 s.peerDelete('mac',{maid:'lab',topic:'old'},true);s.db.close();
});
