'use strict';
const path=require('node:path'),fs=require('node:fs');
const {ContactPool,idOK}=require('./pool');
let pool, shared;
const runScope = new (require('node:async_hooks').AsyncLocalStorage)();
function inRun(id,fn){ return idOK(id) ? runScope.run(id,fn) : fn(); }
function beginTurn(e){return shared?.human(e);}
function initialize(config,{pluginManager:manager}) {
    const parsed=JSON.parse(config.CONTACT_DEVICE_BINDINGS || '{}');
    if (!parsed || typeof parsed!=='object' || Array.isArray(parsed)) throw Error('CONTACT_DEVICE_BINDINGS 需要 JSON 对象');
    const bindings=new Map(Object.entries(parsed));
    if (!bindings.size) return;
    for(const [id,b] of bindings) if(!idOK(id) || !/^(Win|Mac)?TopicSponsor$|^MobileTopicSponsor_[A-Za-z0-9]+$/.test(b?.tool) || !Array.isArray(b.agents) || !b.agents.every(x=>typeof x==='string'&&x.trim())) throw Error('无效的设备绑定：'+id);
    const privateDir=path.join(config.PROJECT_BASE_PATH,'AppData','ContactUser');
    fs.mkdirSync(privateDir,{recursive:true,mode:0o700});
    const db=new (require('better-sqlite3'))(path.join(privateDir,'contact.sqlite'));
    pool=new ContactPool({db,bindings,nodes:()=>manager.webSocketServer?.getDistributedServerSnapshot() || [],
      invoke:(ep,args)=>manager.processToolCall(ep.tool,args,null,null,{contactServerId:ep.serverId})});
    if(String(config.CONTACT_SHARED_TOPICS).toLowerCase() === "true") shared=new (require("./shared"))(pool);
    if(shared) pool.control=(peer,type,data)=>manager.webSocketServer?.sendSharedControl(peer,type,data);
    if(shared) pool.sendStream=(peer,frame)=>manager.webSocketServer?.sendSharedStream(peer,frame);
    wake();
}
let scheduled=false;
function wake(){
    if(shared)for(const run of shared.live.values())run.flush();
    shared?.wake().catch(e=>console.warn("[shared topics]",e.message));
    if (!pool || scheduled) return;
    scheduled=true;
    setImmediate(()=>{scheduled=false;pool?.drain().catch(e=>console.warn('[ContactUser]',e.message));});
}
function observe(event){if(pool && event){try{if(pool.observe(event) && (shared || pool.db.prepare("SELECT 1 FROM delivery WHERE state='queued' LIMIT 1").get())) wake();}catch(e){console.warn('[ContactUser] activity not recorded:',e.message);}}}
async function processToolCall(args) {
    if (!pool) throw Error('尚未配置 CONTACT_DEVICE_BINDINGS');
    if(shared && args.command==='ListTopics') return {topics:shared.list(args.maid)};
    if(shared) {
        const id=runScope.getStore() || args.delivery_id || require('node:crypto').randomUUID();
        if(!idOK(id))throw Error('共享推送需要稳定的 delivery_id；同一次重试复用该 ID');
        return shared.send({...args,delivery_id:id});
    }
    const id = args.delivery_id ?? require('node:crypto').randomUUID();
    const completion = pool.send({...args, delivery_id:id});
    // Remote approval can outlive the outer tool call. Return its durable ID instead of asking the model to resubmit.
    let timer;
    try {
        return await Promise.race([completion, new Promise(resolve => {
            timer = setTimeout(() => resolve({delivery_id:id,state:'awaiting_receipt'}), 1500);
        })]);
    } finally { clearTimeout(timer); }
}
async function shutdown() {
    const closing=pool;
    pool=null;
    if (closing) {
        closing.stopping=true;
        await shared?.job; shared=null;
        await Promise.allSettled(closing.flight.values());
        closing.db.close();
    }
}
module.exports={initialize,wake,peerDelete:(peer,data,ack)=>shared?.peerDelete(peer,data,ack),observe,inRun,beginTurn,resubscribe:peer=>shared?.resubscribe(peer),openStream:(e,res)=>shared?.stream(e,res),processToolCall,shutdown};
