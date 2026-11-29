const test = require('node:test'), assert = require('node:assert/strict');
const observe = require('../modules/sharedReplyOutput');
test('split frames mirror tool receipts and text in order and commit the original once', () => {
    const wire=[], deltas=[], finals=[];
    const out=observe({write(x){wire.push(x);return true;},end(){}},t=>deltas.push(t),t=>finals.push(t));
    const frame=t=>'data: '+JSON.stringify({choices:[{delta:{content:t}}]})+'\n\n';
    const payload=frame('hi')+frame('工具回执')+frame('🙂')+'data: [DONE]\n\n';
    for(let i=0;i<payload.length;i+=5)out.write(payload.slice(i,i+5));
    out.end('data: [DONE]\n\n');
    assert.equal(wire.join(''),payload); assert.deepEqual(deltas,['hi','工具回执','🙂']);
    assert.deepEqual(finals,['hi工具回执🙂']);
});
test('partial and failed streams are not marked complete',()=>{
    for(const last of ['','data: {"error":"interrupted"}\n\ndata: [DONE]\n\n']){
        const finals=[];const out=observe({write(){},end(){}},null,t=>finals.push(t));
        out.end('data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'+last);
        assert.deepEqual(finals,[]);
    }
});
