'use strict';
const {randomUUID} = require('node:crypto');
const idOK = s => typeof s === 'string' && /^[A-Za-z0-9_-]{1,160}$/.test(s);
class ContactPool {
    constructor({db, bindings, nodes, invoke}) {
        Object.assign(this,{db, bindings, nodes, invoke});
        this.flight = new Map();
        db.exec(`CREATE TABLE IF NOT EXISTS activity(seq INTEGER PRIMARY KEY, device TEXT NOT NULL, event TEXT NOT NULL, UNIQUE(device,event));
            CREATE TABLE IF NOT EXISTS recent(device TEXT PRIMARY KEY, seq INTEGER NOT NULL);
            CREATE TRIGGER IF NOT EXISTS rank_human_send AFTER INSERT ON activity BEGIN
              INSERT INTO recent(device,seq) VALUES(new.device,new.seq) ON CONFLICT(device) DO UPDATE SET seq=excluded.seq;
            END;
            CREATE TABLE IF NOT EXISTS delivery(id TEXT PRIMARY KEY, maid TEXT NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
              state TEXT NOT NULL DEFAULT 'queued', device TEXT, topic TEXT);
            CREATE INDEX IF NOT EXISTS contact_work ON delivery(state);`);
    }
    observe(e) {
        if (e?.kind !== 'human_send' || !idOK(e.deviceId) || !idOK(e.eventId) || !this.bindings.has(e.deviceId)) return;
        return this.db.prepare('INSERT OR IGNORE INTO activity(device,event) VALUES(?,?)').run(e.deviceId,e.eventId).changes > 0;
    }
    async send({maid,topic_name,initial_message,delivery_id}) {
        const id=delivery_id ?? randomUUID();
        if (!idOK(id) || ![maid,topic_name,initial_message].every(v=>typeof v==='string' && v.trim())) throw Error('需要 maid、topic_name、initial_message 和有效的投递 ID');
        if (![...this.bindings.values()].some(b=>b.agents.includes(maid))) throw Error('该 Agent 没有绑定的主动联系设备');
        this.db.prepare('INSERT OR IGNORE INTO delivery(id,maid,title,body) VALUES(?,?,?,?)').run(id,maid,topic_name,initial_message);
        const row=this.row(id);
        if (row.maid!==maid || row.title!==topic_name || row.body!==initial_message) throw Error('投递 ID 已被不同消息使用');
        return this.run(id);
    }
    row(id) { return this.db.prepare('SELECT * FROM delivery WHERE id=?').get(id); }
    run(id) {
        if (!this.flight.has(id)) this.flight.set(id,Promise.resolve().then(()=>this.attempt(id)).finally(()=>this.flight.delete(id)));
        return this.flight.get(id);
    }
    async drain() {
        for (const {id} of this.db.prepare("SELECT id FROM delivery WHERE state!='delivered' ORDER BY rowid").all()) {
            if (this.stopping) break;
            await this.run(id);
        }
    }
    endpoint(device,maid) {
        const b=this.bindings.get(device);
        if (!b?.agents.includes(maid)) return null;
        const matches=this.nodes().filter(n=>n.connected && n.capabilities?.contactDeviceId===device && n.tools.includes(b.tool));
        return matches.length===1 ? {serverId:matches[0].serverId, tool:b.tool} : null;
    }
    async attempt(id) {
        const row=this.row(id);
        const response=()=>{const r=this.row(id);return {delivery_id:id,state:r.state,device:r.device,topic_id:r.topic};};
        if (row.state==='delivered') return response();
        // An ambiguous write may only be queried on its original device. Never replay the write.
        const probe=row.state==='unknown';
        const order=probe ? [{device:row.device}] : this.db.prepare('SELECT device FROM recent ORDER BY seq DESC').all();
        for (const {device} of order) {
            const endpoint=this.endpoint(device,row.maid);
            if (!endpoint) continue;
            this.db.prepare("UPDATE delivery SET state='unknown',device=? WHERE id=?").run(device,id);
            let result;
            try {
                result=await this.invoke(endpoint,{command:'CreateTopic',maid:row.maid,topic_name:row.title,initial_message:row.body,
                    contact_delivery_id:id,...(probe?{contact_receipt_only:true}:{})});
            } catch (err) {
                if (!probe && err.contactNotSent===true) {
                    this.db.prepare("UPDATE delivery SET state='queued',device=NULL WHERE id=?").run(id);
                    continue;
                }
                return response();
            }
            const ack=result?.details ?? result;
            if (!probe && ack?.contact_delivery_id===id && ack.contact_unavailable===true) {
                this.db.prepare("UPDATE delivery SET state='queued',device=NULL WHERE id=?").run(id);
                continue;
            }
            if (ack?.contact_delivery_id===id && typeof ack.topic_id==='string' && ack.topic_id)
                this.db.prepare("UPDATE delivery SET state='delivered',topic=? WHERE id=?").run(ack.topic_id,id);
            return response();
        }
        return response();
    }
}
module.exports={ContactPool,idOK};
