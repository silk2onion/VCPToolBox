'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { TriviumDB } = require('triviumdb');
const { defaultTool, sdkVersion } = require('../modules/tdbStartupMigration');

assert.equal(require('triviumdb/package.json').version, sdkVersion);
const protocol = JSON.parse(execFileSync(defaultTool, ['--protocol'], { encoding: 'utf8', timeout: 10000 }));
assert.equal(protocol.tool, 'tdb-migrate-2');
assert.equal(protocol.protocol, 1);
assert.equal(protocol.target_format, 15);
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vcp-tdb-smoke-'));
let db;
try {
    const file = path.join(dir, 'smoke.tdb');
    const opts = { dim: 2, dtype: 'f32', storageMode: 'mmap' };
    db = new TriviumDB(file, opts);
    const id = db.insert([1, 0], { check: 'round-trip' });
    db.flush();
    db.close();
    db = new TriviumDB(file, opts);
    assert.deepEqual(db.getPayload(id), { check: 'round-trip' });
    console.log(`TriviumDB ${sdkVersion}: write/reopen/read OK; migrator protocol 1, format 15`);
} finally {
    try { db?.close(); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
}
