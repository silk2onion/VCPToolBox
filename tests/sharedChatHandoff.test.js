'use strict';
const {test}=require('node:test'), assert=require('node:assert/strict');
const {once}=require('node:events'), http=require('node:http'), {randomUUID}=require('node:crypto');
const {mkdtempSync,rmSync}=require('node:fs'), {tmpdir}=require('node:os'), {join}=require('node:path');
const Handler=require('../modules/chatCompletionHandler'), contact=require('../Plugin/ContactUser');
test('chat admission: detach HTTP, finish once and replay the original reply', {timeout:10000}, async t=>{
 const dir=mkdtempSync(join(tmpdir(),'shared-handoff-')); let calls=0, upstream;
 const model=http.createServer(async(req,res)=>{
   let text=''; for await(const chunk of req) text+=chunk;
   calls++;assert.equal(JSON.parse(text).vcpchatExtensions,undefined);
   upstream=res;res.writeHead(200,{'Content-Type':'text/event-stream'});res.write('data: {"choices":[{"delta":{"content":"first"}}]}\n\n');
 });
 const listen=async s=>{s.listen(0,'127.0.0.1');await once(s,'listening');return 'http://127.0.0.1:'+s.address().port;};
 const modelURL=await listen(model);
 const manager={messagePreprocessors:new Map(),getServiceModule:n=>n==='ContactUser'?contact:undefined,webSocketServer:{getDistributedServerSnapshot:()=>[]}};
 contact.initialize({PROJECT_BASE_PATH:dir,CONTACT_SHARED_TOPICS:true,CONTACT_DEVICE_BINDINGS:JSON.stringify({desk:{tool:'TopicSponsor',agents:['Agent']}})},{pluginManager:manager});
 const handler=new Handler({activeRequests:new Map(),detectors:[],superDetectors:[],cachedEmojiLists:new Map(),pluginManager:manager,apiUrl:modelURL,apiKey:randomUUID(),apiRetries:1,
  modelRedirectHandler:{redirectModelForBackend:m=>m},writeDebugLog:async()=>{},handleDiaryFromAIResponse:async()=>{},webSocketServer:{}});
 let finished;const done=new Promise(r=>{finished=r;});
 const app=http.createServer(async(req,res)=>{
   let input='';for await(const c of req)input+=c;req.body=JSON.parse(input);req.ip='127.0.0.1';
   res.status=n=>{res.statusCode=n;return res;};res.json=value=>res.end(JSON.stringify(value));
   try {await handler.handle(req,res);} finally {finished();}
 });
 const url=await listen(app);
 t.after(async()=>{model.closeAllConnections();app.closeAllConnections();model.close();app.close();await contact.shutdown();rmSync(dir,{recursive:true,force:true});});
 const body=JSON.stringify({model:'fixture',messages:[{role:'user',content:'hello'}],stream:true,vcpchatExtensions:{contactActivity:{
   kind:'human_send',deviceId:'desk',eventId:'user-event',conversation:{maid:'Agent',topic:'topic',title:'Topic',text:'hello',replyId:'one-reply',sharedStream:1}}}});
 const abort=new AbortController();const start=await fetch(url,{method:'POST',body,signal:abort.signal});
 const reader=start.body.getReader();const {value}=await reader.read();assert.match(Buffer.from(value).toString(),/first/);
 abort.abort();upstream.end('data: {"choices":[{"delta":{"content":" second"}}]}\n\ndata: [DONE]\n\n');await done;
 const replay=await fetch(url,{method:'POST',body});assert.match(await replay.text(),/first second/);assert.equal(calls,1);
});
