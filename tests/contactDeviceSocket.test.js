'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),{once}=require('node:events');
const http=require('node:http'),WS=require('ws'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const manager=require('../Plugin'),hub=require('../WebSocketServer'),contact=require('../Plugin/ContactUser');
const {randomUUID}=require('node:crypto');
const manifest=require('../Plugin/ContactUser/plugin-manifest.json');
test('heartbeat tool -> PluginManager -> exact socket even with colliding TopicSponsor names -> durable receipt',async t=>{
 const socketKey=randomUUID();
 t.after(()=>manager.toolApprovalManager.shutdown());
 t.after(()=>require('../modules/toolCallRecordStore').shutdown());
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'contact-e2e-')),server=http.createServer(),sockets=[];
 t.after(async()=>{sockets.forEach(ws=>ws.terminate());await hub.shutdown();await new Promise(r=>server.close(r));await contact.shutdown();fs.rmSync(dir,{recursive:true,force:true});});
 manager.buildVCPDescription=()=>{};
 manager.plugins.set('ContactUser',manifest);manager.serviceModules.set('ContactUser',{manifest,module:contact});
 manager.webSocketServer=hub;hub.setPluginManager(manager);hub.initialize(server,{vcpKey:socketKey,heartbeatEnabled:false});
 server.listen(0,'127.0.0.1');await once(server,'listening');
 const binding={tool:'TopicSponsor',agents:['a']};
 contact.initialize({PROJECT_BASE_PATH:dir,CONTACT_DEVICE_BINDINGS:JSON.stringify({mac:binding,win:binding})},{pluginManager:manager});
 const hits=[];
 for(const device of ['mac','win']){
    const ws=new WS('ws://127.0.0.1:'+server.address().port+'/vcp-distributed-server/VCP_Key='+socketKey);sockets.push(ws);await once(ws,'message');
    ws.on('message',buf=>{const m=JSON.parse(buf);if(m.type!=='execute_tool')return;hits.push(device);
        ws.send(JSON.stringify({type:'tool_result',data:{requestId:m.data.requestId,status:'success',result:{topic_id:'t',contact_delivery_id:m.data.toolArgs.contact_delivery_id}}}));});
    const registered=once(manager,'tools_changed');ws.send(JSON.stringify({type:'register_tools',data:{serverName:'desktop',capabilities:{contactDeviceId:device},tools:[{...manifest,name:'TopicSponsor'}]}}));await registered;
 }
 contact.observe({kind:'human_send',deviceId:'win',eventId:'message'});
 const reply=await manager.processToolCall('ContactUser',{maid:'a',topic_name:'test',initial_message:'hello',delivery_id:'fixture'});
 assert.equal(reply.state,'delivered');assert.equal(reply.device,'win');assert.deepEqual(hits,['win']);
});
