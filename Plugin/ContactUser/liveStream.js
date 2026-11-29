'use strict';
const { Writable } = require('node:stream');
const token = content => 'data: '+JSON.stringify({choices:[{index:0,delta:{content},finish_reason:null}]})+'\n\n';

// The generation owns this response. HTTP connections are only subscribers.
class TurnResponse extends Writable {
 constructor(origin) {
  super({autoDestroy:false,decodeStrings:false});
  this.clients=new Set(); this.headers={}; this.statusCode=200; this.sent=false;
  this.attach(origin,'');
 }
 get headersSent(){return this.sent;}
 setHeader(k,v){this.headers[k.toLowerCase()]=v;return this;}
 getHeader(k){return this.headers[k.toLowerCase()];}
 getHeaders(){return {...this.headers};}
 status(n){this.statusCode=n;return this;}
 json(v){this.setHeader('content-type','application/json');return this.send(JSON.stringify(v));}
 send(v){this.end(v);return this;}
 prepare(r){if(!r.headersSent){r.statusCode=this.statusCode;for(const [k,v] of Object.entries(this.headers))r.setHeader(k,v);}}
 flushHeaders(){this.sent=true;for(const r of this.clients){this.prepare(r);r.flushHeaders();}}
 attach(r,prefix){
  if(r.destroyed)return;
  this.clients.add(r);r.once('close',()=>this.clients.delete(r));
  if(this.sent){this.prepare(r);r.flushHeaders();if(prefix)r.write(token(prefix));}
 }
 _write(chunk,encoding,done){
  this.sent=true;
  const waits=[];
  for(const r of this.clients){if(r.destroyed||r.writableEnded)continue;
   this.prepare(r);
   if(!r.write(chunk))waits.push(new Promise(resolve=>{
    const ready=()=>{r.off('drain',ready);r.off('close',ready);resolve();};
    r.once('drain',ready);r.once('close',ready);
   }));
  }
  if(waits.length)Promise.all(waits).then(()=>done(),done);else done();
 }
 _final(done){for(const r of this.clients){if(!r.destroyed&&!r.writableEnded){this.prepare(r);r.end();}}done();}
}
function replay(res,body){res.setHeader('Content-Type','text/event-stream');res.end(token(body)+'data: [DONE]\n\n');}
module.exports={TurnResponse,replay};
