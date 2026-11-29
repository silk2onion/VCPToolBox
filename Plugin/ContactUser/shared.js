'use strict';
// The journal is the conversation; the alert is only a pointer into it.
const {randomUUID}=require('node:crypto');
const {idOK}=require('./pool');
class SharedTopics {
 constructor(pool){
  this.live=new Map(); this.pool=pool; this.db=pool.db; this.dirty=false; this.job=null;
  this.db.exec(`CREATE TABLE IF NOT EXISTS shared_topic(maid TEXT,topic TEXT,title TEXT NOT NULL,PRIMARY KEY(maid,topic));
  CREATE TABLE IF NOT EXISTS shared_event(seq INTEGER PRIMARY KEY, mid TEXT UNIQUE NOT NULL,maid TEXT NOT NULL,topic TEXT NOT NULL,role TEXT NOT NULL,body TEXT NOT NULL,at INTEGER NOT NULL,origin TEXT);
  CREATE TABLE IF NOT EXISTS shared_cursor(device TEXT,maid TEXT,seq INTEGER NOT NULL,PRIMARY KEY(device,maid));
  CREATE TABLE IF NOT EXISTS shared_alert(id TEXT PRIMARY KEY,mid TEXT UNIQUE NOT NULL,requested_topic TEXT,title TEXT,body TEXT,state TEXT NOT NULL,device TEXT);
  CREATE TABLE IF NOT EXISTS shared_removed(maid TEXT,topic TEXT,PRIMARY KEY(maid,topic));
  CREATE TABLE IF NOT EXISTS shared_removed_seen(maid TEXT,topic TEXT,device TEXT,PRIMARY KEY(maid,topic,device));
  CREATE INDEX IF NOT EXISTS shared_feed ON shared_event(maid,seq);`);
  if(!this.db.prepare('PRAGMA table_info(shared_event)').all().some(c=>c.name==='local_mid'))
   this.db.exec('ALTER TABLE shared_event ADD COLUMN local_mid TEXT');
 }
 one(sql,...args){return this.db.prepare(sql).get(...args)}
 removed(maid,topic){return !!this.one('SELECT 1 FROM shared_removed WHERE maid=? AND topic=?',maid,topic)}
 peerDelete(peer,{maid,topic},receipt=false){
  if(!idOK(topic)||typeof maid!=='string')return;
  const node=this.pool.nodes().find(n=>n.serverId===peer),device=node?.capabilities?.contactDeviceId;
  if(node?.capabilities?.sharedDeletes!==1||this.endpoint(device,maid)?.serverId!==peer)return;
  if(receipt&&!this.removed(maid,topic))return;
  if(!receipt&&!this.removed(maid,topic)&&!this.one('SELECT 1 FROM shared_topic WHERE maid=? AND topic=?',maid,topic)){this.pool.control?.(peer,'shared_delete_received',{maid,topic,known:false});return;}
  this.db.transaction(()=>{
   if(!receipt&&!this.removed(maid,topic)){
    this.db.prepare('INSERT INTO shared_removed VALUES(?,?)').run(maid,topic);
    this.db.prepare("UPDATE shared_alert SET state='deleted',title=NULL,body='' WHERE mid IN (SELECT mid FROM shared_event WHERE maid=? AND topic=?)").run(maid,topic);
    // Preserve sequence high-water marks while removing the conversation and its text.
    this.db.prepare("UPDATE shared_event SET body='',role='deleted' WHERE maid=? AND topic=?").run(maid,topic);
    this.db.prepare('DELETE FROM shared_topic WHERE maid=? AND topic=?').run(maid,topic);
    for(const s of this.live.values())if(s.scope.itemId===maid&&s.scope.topicId===topic)s.deleted=true;
   }
   this.db.prepare('INSERT OR IGNORE INTO shared_removed_seen VALUES(?,?,?)').run(maid,topic,device);
  })();
  if(!receipt){this.pool.control?.(peer,'shared_delete_received',{maid,topic});this.wake().catch(e=>console.warn('[shared delete]',e.message));}
 }
 add(maid,topic,title,mid,role,body,origin=null,localId=null){
  if(this.removed(maid,topic))return;
  this.db.prepare('INSERT OR IGNORE INTO shared_topic VALUES(?,?,?)').run(maid,topic,title);
  this.db.prepare('INSERT OR IGNORE INTO shared_event(mid,maid,topic,role,body,at,origin,local_mid) VALUES(?,?,?,?,?,?,?,?)').run(mid,maid,topic,role,body,Date.now(),origin,localId);
 }
 stream(e,res){
  const t=e?.conversation;
  if(t?.sharedStream!==1 || !idOK(t.replyId)||!idOK(e.eventId)||!idOK(t.topic)||typeof t.text!=='string'||e.kind!=='human_send'||!this.pool.bindings.get(e.deviceId)?.agents.includes(t.maid))return;
  if(this.removed(t.maid,t.topic)){res.status(410).send('Shared topic deleted');return {handled:true};}
  const key='turn:'+e.deviceId+':'+e.eventId, prior=this.live.get(key);
  const completed=this.one('SELECT body,maid,topic,local_mid FROM shared_event WHERE mid=?',key+':reply');
  const {TurnResponse,replay}=require('./liveStream');
  if(prior||completed){
   if((prior?.scope.itemId??completed.maid)!==t.maid||(prior?.scope.topicId??completed.topic)!==t.topic||(prior?.id??completed.local_mid)!==t.replyId)
    res.status(409).send('Conflicting shared turn identity');
   else if(completed)replay(res,completed.body);
   else if(prior.res.writableEnded)replay(res,prior.text);
   else prior.res.attach(res,prior.text);
   return {handled:true};
  }
  const state={res:new TurnResponse(res),id:t.replyId,scope:{itemId:t.maid,itemType:'agent',topicId:t.topic},chunks:[],length:0,sent:new Map(),get text(){return this.chunks.join('');}};
  this.live.set(key,state);
  const flush=(end=false)=>{clearTimeout(state.timer);state.timer=null;
   if(state.deleted)return;
   const nodes=this.pool.nodes();
   for(const [device,binding] of this.pool.bindings){
    if(!binding.agents.includes(t.maid)||(device===e.deviceId&&!res.destroyed))continue;
    const peers=nodes.filter(n=>n.connected && n.capabilities?.contactDeviceId===device && n.tools.includes(binding.tool));
    if(peers.length!==1 || peers[0].capabilities?.sharedStreams!==1)continue;
    const peer=peers[0].serverId, cursor=state.sent.get(peer);
    if(!end && (cursor?.offset||0)===state.length)continue;
    const frame={kind:end?'streamEnd':'stream',scope:state.scope,id:state.id,offset:cursor?.offset||0,
     body:end?'':state.chunks.slice(cursor?.index||0).join('')};
    if(this.pool.sendStream?.(peer,frame))state.sent.set(peer,{offset:state.length,index:state.chunks.length});
   }
  };
  state.flush=flush;
  return {response:state.res,append:delta=>{if(typeof delta==='string'&&delta){state.chunks.push(delta);state.length+=delta.length;if(!state.timer)state.timer=setTimeout(flush,150);}},
   close:()=>{this.live.delete(key);flush(true);if(!state.res.writableEnded)state.res.end();}};
 }
 resubscribe(peer){for(const state of this.live.values()){state.sent.delete(peer);state.flush();}}
 human(e){const t=e?.conversation;if(!t||!this.pool.bindings.get(e.deviceId)?.agents.includes(t.maid)||!idOK(t.topic)||!idOK(e.eventId)||e.kind!=='human_send'||typeof t.text!=='string')return;
  // Journal keys deduplicate the source turn; replicas preserve the original message IDs.
  const key='turn:'+e.deviceId+':'+e.eventId;
  const add=(suffix,role,body,localId,origin=e.deviceId)=>this.db.transaction(()=>this.add(t.maid,t.topic,(typeof t.title==='string'&&t.title)||t.topic,key+suffix,role,body,origin,localId))();
  add(':user','user',t.text,e.eventId);this.wake();return outcome=>{if(outcome?.completed && typeof outcome.aiText==='string' && outcome.aiText){add(':reply','assistant',outcome.aiText,idOK(t.replyId)?t.replyId:null,outcome.sharedStream?null:e.deviceId);this.wake();}};
 }
 list(maid){
  if(![...this.pool.bindings.values()].some(b=>b.agents.includes(maid)))throw Error('该 Agent 没有已绑定设备');
  return this.db.prepare('SELECT t.topic topic_id,t.title topic_name,MAX(e.seq) last_seq FROM shared_topic t JOIN shared_event e USING(maid,topic) WHERE t.maid=? GROUP BY t.topic,t.title ORDER BY last_seq DESC').all(maid);
 }
 async send(a){
  const {maid,topic_id,topic_name,initial_message,delivery_id}=a;
  if(!idOK(delivery_id)||!maid||!initial_message?.trim()||(!topic_id&&!topic_name?.trim())||(topic_id&&!idOK(topic_id)))throw Error('提供 delivery_id、maid、initial_message 和 topic_id 或 topic_name');
  if(![...this.pool.bindings.values()].some(b=>b.agents.includes(maid)))throw Error('该 Agent 没有已绑定设备');
  const legacy=this.pool.row(delivery_id);
  if(legacy){
   if(legacy.maid!==maid||legacy.title!==topic_name||legacy.body!==initial_message||topic_id)throw Error('既有投递 ID 已用于另一条消息');
   return this.pool.run(delivery_id);
  }
  let title=topic_name?.trim()||null;
  if(topic_id&&this.removed(maid,topic_id))throw Error('共享话题已删除');
  if(topic_id&&!this.one('SELECT 1 FROM shared_topic WHERE maid=? AND topic=?',maid,topic_id)){
   title=null;
   for(const d of this.pool.bindings.keys()){let ep=this.endpoint(d,maid);if(!ep)continue;
    const r=await this.call(ep,{command:'DescribeSharedTopic',maid,topic_id});if(r?.topic_id===topic_id&&r.topic_name){title=r.topic_name;break;}}
   if(!title)throw Error('未找到该 Agent 的已有话题；请使用真实 topic_id');
  }
  this.db.transaction(()=>{
   if(topic_id&&this.removed(maid,topic_id))throw Error('共享话题已删除');
   const prior=this.one('SELECT a.*,e.maid FROM shared_alert a JOIN shared_event e USING(mid) WHERE id=?',delivery_id);
   if(prior){if(prior.state==='deleted' && prior.maid===maid)return;if(prior.maid!==maid||prior.requested_topic!==(topic_id||null)||prior.body!==initial_message||(!topic_id&&prior.title!==title))throw Error('delivery_id 已由另一条问候使用');return;}
   const topic=topic_id||'topic_'+randomUUID(),mid='contact_'+randomUUID();
   this.add(maid,topic,title||topic,mid,'assistant',initial_message);
   this.db.prepare('INSERT INTO shared_alert VALUES(?,?,?,?,?,?,NULL)').run(delivery_id,mid,topic_id||null,title,initial_message,'queued');
  })();await this.wake();return this.status(delivery_id);
 }
 status(id){return this.one('SELECT a.id delivery_id,a.state,a.device,e.topic topic_id,e.mid message_id FROM shared_alert a JOIN shared_event e USING(mid) WHERE a.id=?',id)}
 endpoint(device,maid){const ep=this.pool.endpoint(device,maid);return ep&&this.pool.nodes().some(n=>n.serverId===ep.serverId&&n.capabilities?.sharedTopics===1)?ep:null}
 async call(ep,args){const r=await this.pool.invoke(ep,args);return r?.details??r;}
 wake(){this.dirty=true;if(!this.job)this.job=Promise.resolve().then(async()=>{while(this.dirty&&!this.pool.stopping){this.dirty=false;await this.flush();}}).finally(()=>{this.job=null});return this.job}
 async mirror(device,maid,ep){let seq=this.one('SELECT seq FROM shared_cursor WHERE device=? AND maid=?',device,maid)?.seq||0;
  for(;;){const rows=this.db.prepare('SELECT e.*,t.title FROM shared_event e JOIN shared_topic t USING(maid,topic) WHERE e.maid=? AND e.seq>? ORDER BY seq LIMIT 64').all(maid,seq);if(!rows.length)break;
   for(const e of rows){if(e.origin!==device&&!this.removed(maid,e.topic)){const r=await this.call(ep,{command:'ApplySharedMessage',maid,topic_id:e.topic,topic_name:e.title,message_id:e.local_mid||e.mid,reconcile:e.origin===null&&!!e.local_mid&&e.role==='assistant',role:e.role,message:e.body,created_at:e.at});
    if(r?.message_id!==(e.local_mid||e.mid)||r?.topic_id!==e.topic)return;}
    seq=e.seq;this.db.prepare('INSERT INTO shared_cursor VALUES(?,?,?) ON CONFLICT(device,maid) DO UPDATE SET seq=excluded.seq').run(device,maid,seq);}
  }
 }
 async flush(){
  const tasks=[];for(const [d,b] of this.pool.bindings)for(const m of new Set(b.agents)){const ep=this.endpoint(d,m);if(ep)tasks.push(this.mirror(d,m,ep).catch(e=>console.warn('[shared topics] mirror:',e.message)));}
  await Promise.all(tasks);
  for(const [d,b] of this.pool.bindings)for(const maid of b.agents){
   const ep=this.endpoint(d,maid);if(!ep||!this.pool.control)continue;
   for(const r of this.db.prepare('SELECT topic FROM shared_removed r WHERE maid=? AND NOT EXISTS(SELECT 1 FROM shared_removed_seen s WHERE s.maid=r.maid AND s.topic=r.topic AND s.device=?)').all(maid,d))this.pool.control(ep.serverId,'shared_topic_removed',{maid,topic:r.topic});
  }
  const pending=this.db.prepare("SELECT a.*,e.maid,e.topic,e.seq,t.title topic_name FROM shared_alert a JOIN shared_event e USING(mid) JOIN shared_topic t USING(maid,topic) WHERE state IN ('queued','unknown') ORDER BY e.seq").all();
  for(const a of pending){const targets=a.state==='unknown'?[{device:a.device}]:this.db.prepare('SELECT device FROM recent ORDER BY seq DESC').all();
   for(const {device} of targets){if(this.removed(a.maid,a.topic))break;const ep=this.endpoint(device,a.maid);if(!ep)continue;
    if((this.one('SELECT seq FROM shared_cursor WHERE device=? AND maid=?',device,a.maid)?.seq||0)<a.seq)continue;
    this.db.prepare("UPDATE shared_alert SET state='unknown',device=? WHERE id=?").run(device,a.id);
    try{const r=await this.call(ep,{command:'NotifySharedTopic',maid:a.maid,topic_id:a.topic,topic_name:a.topic_name,message:a.body,message_id:a.mid,delivery_id:a.id,receipt_only:a.state==='unknown'});
     if(r?.delivery_id===a.id&&r.notified===true)this.db.prepare("UPDATE shared_alert SET state='delivered' WHERE id=?").run(a.id);
    }catch(e){if(a.state!=='unknown'&&e.contactNotSent){this.db.prepare("UPDATE shared_alert SET state='queued',device=NULL WHERE id=?").run(a.id);continue;}}
    break;}
  }
 }
}
module.exports=SharedTopics;
