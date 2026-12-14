// The driver-matrix battery for the Node.js driver (3.6 to 7.x). Same checks as py_probe.py; see there for the output format.
// Usage: node node_probe.js <directory with node_modules/mongodb>. Environment: DM_DB, DM_CERTS, DM_APP, DM_HOST.
'use strict';
const path = require('path');
const fs = require('fs');
const dir = path.resolve(process.argv[2]);
const mongodb = require(path.join(dir, 'node_modules', 'mongodb'));
const VERSION = JSON.parse(fs.readFileSync(path.join(dir, 'node_modules', 'mongodb', 'package.json'))).version;
const MAJOR = parseInt(VERSION.split('.')[0], 10);
const MINOR = parseInt(VERSION.split('.')[1], 10);
const { MongoClient, GridFSBucket } = mongodb;

const HOST = process.env.DM_HOST || '127.0.0.1';
const DB = process.env.DM_DB;
const CERTS = process.env.DM_CERTS;
const APP = process.env.DM_APP || 'dm-node';
const CONTROL = !!process.env.DM_CONTROL; // control run: straight to the primary of the replica set (no proxy)
const URI = {
  plain: CONTROL ? `mongodb://${HOST}:27020/${DB}?directConnection=true&retryWrites=true&appName=${APP}` : `mongodb://${HOST}:27016/${DB}?retryWrites=true&appName=${APP}`,
  auth: `mongodb://app-0007:pw-app-0007@${HOST}:27017/${DB}?authSource=admin&appName=${APP}`,
  tls: `mongodb://${HOST}:27018/${DB}?tls=true&tlsCAFile=${CERTS}/ca.pem&appName=${APP}`,
  mtls: `mongodb://${HOST}:27019/${DB}?tls=true&tlsCAFile=${CERTS}/ca.pem&tlsCertificateKeyFile=${CERTS}/client.pem&appName=${APP}`,
};
const FAST = { serverSelectionTimeoutMS: 4000, connectTimeoutMS: 4000 };
if (MAJOR < 4) { FAST.useUnifiedTopology = true; FAST.useNewUrlParser = true; }

class Skip extends Error {}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const emit = (check, status, ms, detail = '') => console.log(JSON.stringify({ check, status, ms, detail: String(detail).slice(0, 300) }));
const must = (c, m) => { if (!c) throw new Error('assertion: ' + (typeof m === 'string' ? m : JSON.stringify(m))); };
const withTimeout = (p, ms, what) => Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error('timeout: ' + what)), ms))]);
const opened = [];
function mk(base, extra) { // adds URI options; one that is already there is replaced (driver 6 and later refuse a repeated option)
  const [head, q = ''] = base.split('?');
  const m = new Map();
  for (const kv of (q + extra).split('&').filter(Boolean)) { const i = kv.indexOf('='); m.set(kv.slice(0, i), kv.slice(i + 1)); }
  if (MAJOR < 4) for (const k of ['tls', 'tlsCAFile', 'tlsCertificateKeyFile']) m.delete(k); // 3.x: given as options (tlsOpts)
  return head + '?' + [...m].map(([k, v]) => k + '=' + v).join('&');
}
function tlsOpts(kind) { // the 3.x drivers take their TLS settings as options (the tls* URI options came in 3.6)
  if (MAJOR >= 4 || (kind !== 'tls' && kind !== 'mtls')) return {};
  const o = { ssl: true, sslValidate: true, sslCA: [fs.readFileSync(`${CERTS}/ca.pem`)] };
  if (kind === 'mtls') { o.sslCert = fs.readFileSync(`${CERTS}/client-cert.pem`); o.sslKey = fs.readFileSync(`${CERTS}/client-key.pem`); }
  return o;
}
async function newClient(kind = 'plain', extra = '', opts = {}) {
  const c = new MongoClient(mk(URI[kind], extra), { ...FAST, ...tlsOpts(kind), ...opts });
  await c.connect();
  opened.push(c);
  return c;
}
const PROXY_ONLY = /^(refused\.|auth\.|tls\.|connect\.hello_is_mongos|secondary_reads\.|uri\.two_hosts)/;
let abortCurrent = null; // an exception thrown inside a driver callback (not in our code) ends the current check, not the whole run
process.on('uncaughtException', (e) => {
  if (abortCurrent) abortCurrent(e);
  else { console.log(JSON.stringify({ driver: 'node mongodb ' + VERSION, error: String(e && e.stack) })); process.exit(0); }
});
async function run(check, fn, refused = false) {
  if (CONTROL && PROXY_ONLY.test(check)) return;
  const t = Date.now();
  try {
    const d = await Promise.race([fn(), new Promise((_, rej) => { abortCurrent = (e) => rej(new Error('uncaught exception in the driver: ' + (e && e.message))); })]);
    emit(check, refused ? 'fail' : 'pass', Date.now() - t, refused ? 'was expected to be refused, but worked' : d || '');
  } catch (e) {
    if (e instanceof Skip) return emit(check, 'skip', 0, e.message);
    emit(check, refused ? 'refused' : 'fail', Date.now() - t, `${e && e.name}: ${e && e.message}`);
  } finally { abortCurrent = null; }
}
const val = (r) => (r && r.value !== undefined && r.ok !== undefined ? r.value : r); // findOneAnd*: 3.x-5.x wrap the document
const upId = (r) => (r.upsertedId && r.upsertedId._id !== undefined ? r.upsertedId._id : r.upsertedId);
const after = MAJOR < 4 ? { returnOriginal: false } : { returnDocument: 'after' };

(async () => {
  let c, db, server = '?';
  try {
    c = await newClient();
    db = c.db(DB);
    await db.admin().command({ ping: 1 });
    server = (await db.admin().command({ buildInfo: 1 })).version;
  } catch (e) {
    emit('connect.ping', 'fail', 0, `${e.name}: ${e.message}`);
    console.log(JSON.stringify({ driver: 'node mongodb ' + VERSION, server: 'unreachable' }));
    process.exit(0);
  }
  await run('connect.ping', async () => { await db.admin().command({ ping: 1 }); });
  await run('connect.hello_is_mongos', async () => {
    const h = await db.admin().command({ hello: 1 });
    must(h.msg === 'isdbgrid', 'hello.msg=' + h.msg);
    must(h.maxWireVersion >= 6, 'maxWireVersion');
    must(h.setName === undefined, 'the proxy must not look like a replica set member');
    return 'maxWireVersion=' + h.maxWireVersion;
  });
  await run('connect.buildinfo', async () => must((await db.admin().command({ buildInfo: 1 })).version === server, 'version'));

  // ------------------------------------------------------------ CRUD
  const col = db.collection('crud');
  await col.drop().catch(() => {});
  await run('crud.insert', async () => {
    const r = await col.insertOne({ _id: 1, k: 'a', n: 1 });
    must(r.insertedId === 1, 'insertedId');
    const m = [];
    for (let i = 2; i < 2002; i++) m.push({ _id: i, k: 'b', n: i });
    const r2 = await col.insertMany(m);
    must(r2.insertedCount === 2000, 'insertedCount');
  });
  await run('crud.find_count_distinct', async () => {
    must((await col.findOne({ _id: 5 })).n === 5, 'findOne');
    const r = await col.find({ k: 'b' }, { projection: { n: 1, _id: 0 } }).sort({ n: -1 }).skip(3).limit(5).toArray();
    must(JSON.stringify(r.map((d) => d.n)) === '[1998,1997,1996,1995,1994]', r);
    must((await col.countDocuments({ k: 'b' })) === 2000, 'countDocuments');
    must((await col.estimatedDocumentCount()) === 2001, 'estimatedDocumentCount');
    must(JSON.stringify((await col.distinct('k')).sort()) === '["a","b"]', 'distinct');
  });
  await run('crud.update_replace_delete', async () => {
    must((await col.updateOne({ _id: 1 }, { $set: { z: 1 } })).modifiedCount === 1, 'updateOne');
    must((await col.updateMany({ k: 'b', n: { $lte: 100 } }, { $inc: { n: 1000 } })).modifiedCount === 99, 'updateMany');
    must((await col.replaceOne({ _id: 2 }, { _id: 2, k: 'r' })).modifiedCount === 1, 'replaceOne');
    must(upId(await col.updateOne({ _id: 5000 }, { $set: { k: 'u' } }, { upsert: true })) === 5000, 'upsert');
    must(val(await col.findOneAndUpdate({ _id: 3 }, { $set: { f: 1 } }, after)).f === 1, 'findOneAndUpdate');
    must(val(await col.findOneAndReplace({ _id: 4 }, { k: 'fr' })).k === 'b', 'findOneAndReplace');
    must(val(await col.findOneAndDelete({ _id: 6 }))._id === 6, 'findOneAndDelete');
    must((await col.deleteOne({ _id: 7 })).deletedCount === 1, 'deleteOne');
    must((await col.deleteMany({ k: 'u' })).deletedCount === 1, 'deleteMany');
  });

  await run('bulk.ordered_and_unordered', async () => {
    const c2 = db.collection('bulk');
    await c2.drop().catch(() => {});
    const r = await c2.bulkWrite([{ insertOne: { document: { _id: 1 } } }, { updateOne: { filter: { _id: 1 }, update: { $set: { a: 1 } } } },
      { replaceOne: { filter: { _id: 1 }, replacement: { b: 1 } } }, { insertOne: { document: { _id: 2 } } }, { deleteOne: { filter: { _id: 2 } } }]);
    must(r.insertedCount === 2 && r.deletedCount === 1, 'bulk counts');
    let err;
    try { await c2.bulkWrite([{ insertOne: { document: { _id: 10 } } }, { insertOne: { document: { _id: 1 } } }, { insertOne: { document: { _id: 11 } } }]); } catch (e) { err = e; }
    must(err && err.code === 11000, 'ordered duplicate: ' + (err && err.code));
    must((await c2.countDocuments({ _id: 11 })) === 0, 'ordered bulk went on after an error');
    err = null;
    try { await c2.bulkWrite([{ insertOne: { document: { _id: 1 } } }, { insertOne: { document: { _id: 12 } } }], { ordered: false }); } catch (e) { err = e; }
    must(err && err.code === 11000, 'unordered duplicate');
    must((await c2.countDocuments({ _id: 12 })) === 1, 'unordered bulk stopped');
  });

  await run('cursor.getmore_and_close', async () => {
    const total = await col.countDocuments({});
    let n = 0;
    const cur = col.find({}).sort({ _id: 1 }).batchSize(7);
    while (await cur.hasNext()) { await cur.next(); n++; }
    must(n === total, 'read ' + n);
    const cur2 = col.find({}).batchSize(5);
    await cur2.next();
    await cur2.close();
    const r = await col.aggregate([{ $match: {} }, { $sort: { _id: 1 } }], { batchSize: 11 }).toArray();
    must(r.length === total, 'aggregate batches');
    must((await col.find({}).batchSize(3).limit(100).toArray()).length === 100, 'limit with small batches');
  });
  await run('aggregate.group_out_lookup', async () => {
    const r = await col.aggregate([{ $group: { _id: '$k', n: { $sum: 1 } } }, { $sort: { _id: 1 } }]).toArray();
    must(r.length >= 2, r);
    await col.aggregate([{ $match: { _id: { $lte: 10 } } }, { $out: 'agg_out' }]).toArray();
    must((await db.collection('agg_out').countDocuments({})) > 0, '$out');
    const j = await col.aggregate([{ $match: { _id: 1 } }, { $lookup: { from: 'agg_out', localField: '_id', foreignField: '_id', as: 'j' } }]).toArray();
    must(j.length === 1, '$lookup');
  });
  await run('index.create_unique_dupkey', async () => {
    const ix = db.collection('ix');
    await ix.drop().catch(() => {});
    await ix.insertOne({ a: 1 });
    const name = await ix.createIndex({ a: 1 }, { unique: true });
    must((await ix.listIndexes().toArray()).some((i) => i.name === name), 'listIndexes');
    let err;
    try { await ix.insertOne({ a: 1 }); } catch (e) { err = e; }
    must(err && err.code === 11000, 'duplicate key: ' + (err && err.code));
    await ix.dropIndex(name);
    must((await ix.listIndexes().toArray()).length === 1, 'dropIndex');
  });
  await run('errors.codes_pass_through', async () => {
    let e1, e2, e3;
    try { await db.command({ noSuchCommand: 1 }); } catch (e) { e1 = e; }
    must(e1 && e1.code === 59, 'CommandNotFound: ' + (e1 && e1.code));
    try { await col.find({ $badOperator: 1 }).toArray(); } catch (e) { e2 = e; }
    must(e2 && (e2.code === 2 || e2.code === 15), 'BadValue: ' + (e2 && e2.code));
    try { await col.find({ $where: 'sleep(300) || true' }, { maxTimeMS: 50 }).toArray(); } catch (e) { e3 = e; }
    must(e3 && e3.code === 50, 'MaxTimeMSExpired: ' + (e3 && e3.code));
  });
  await run('writeconcern.majority_and_w0', async () => {
    await db.collection('wc').drop().catch(() => {});
    const wc = db.collection('wc', { writeConcern: { w: 'majority', j: true } });
    await wc.insertOne({ x: 1 });
    await db.collection('wc', { writeConcern: { w: 0 } }).insertOne({ x: 2 });
    for (let i = 0; i < 50 && (await wc.countDocuments({ x: 2 })) !== 1; i++) await sleep(100);
    must((await wc.countDocuments({ x: 2 })) === 1, 'the unacknowledged write did not arrive');
  });

  // ------------------------------------------------------------ sessions, transactions, retries
  await run('txn.commit_abort_callback', async () => {
    const a = db.collection('txa'), b = db.collection('txb');
    await a.drop().catch(() => {}); await b.drop().catch(() => {});
    await a.insertOne({ _id: 0 }); await b.insertOne({ _id: 0 });
    const s = c.startSession();
    try {
      s.startTransaction({ readConcern: { level: 'snapshot' }, writeConcern: { w: 'majority' } });
      await a.insertOne({ _id: 1 }, { session: s });
      await b.insertOne({ _id: 1 }, { session: s });
      must((await a.countDocuments({ _id: 1 }, { session: s })) === 1, 'read in transaction');
      await s.commitTransaction();
      must((await a.countDocuments({ _id: 1 })) === 1 && (await b.countDocuments({ _id: 1 })) === 1, 'commit');
      s.startTransaction();
      await a.insertOne({ _id: 2 }, { session: s });
      await s.abortTransaction();
      must((await a.countDocuments({ _id: 2 })) === 0, 'abort');
      await s.withTransaction(async () => {
        await a.insertOne({ _id: 3 }, { session: s });
        await b.updateOne({ _id: 1 }, { $set: { x: 1 } }, { session: s });
      });
      must((await a.countDocuments({ _id: 3 })) === 1, 'withTransaction');
    } finally { await s.endSession(); }
  });
  await run('session.causal_secondary_preferred', async () => {
    await db.collection('causal').drop().catch(() => {});
    const s = c.startSession({ causalConsistency: true });
    try {
      const c3 = db.collection('causal', { readPreference: 'secondaryPreferred', readConcern: { level: 'majority' }, writeConcern: { w: 'majority' } });
      await c3.insertOne({ _id: 1 }, { session: s });
      must((await c3.findOne({ _id: 1 }, { session: s })) !== null, 'read your writes');
    } finally { await s.endSession(); }
  });
  const retry = (spec) => async () => {
    const c4 = db.collection('retry');
    await c4.drop().catch(() => {});
    await c4.insertOne({ _id: 0 });
    await db.admin().command({ configureFailPoint: 'failCommand', mode: { times: 1 }, data: spec });
    try { await c4.insertOne({ _id: 1 }); } finally { await db.admin().command({ configureFailPoint: 'failCommand', mode: 'off' }); }
    must((await c4.countDocuments({ _id: 1 })) === 1, 'the retried insert was not stored once');
  };
  await run('retry.write_after_error_6', retry({ failCommands: ['insert'], errorCode: 6, errorLabels: ['RetryableWriteError'] }));
  await run('retry.write_after_connection_closed', retry({ failCommands: ['insert'], closeConnection: true }));

  await run('changestream.watch_resume', async () => {
    const cs = db.collection('cs');
    await cs.drop().catch(() => {});
    await cs.insertOne({ _id: 0 });
    const collect = async (opts, writes, n) => { // events through the emitter: works from 3.x to 7.x, and starts the stream at once
      const evs = []; let err;
      const st = cs.watch([], { maxAwaitTimeMS: 500, ...opts });
      st.on('change', (e) => evs.push(e));
      st.on('error', (e) => { err = e; });
      try {
        await sleep(1000);
        await writes();
        for (let i = 0; i < 150 && evs.length < n && !err; i++) await sleep(100);
      } finally { await st.close().catch(() => {}); }
      must(!err, err && err.message);
      must(evs.length >= n, 'got ' + evs.length + ' of ' + n + ' events');
      return evs;
    };
    const evs = await collect({ fullDocument: 'updateLookup' }, async () => { await cs.insertOne({ _id: 1, v: 1 }); await cs.updateOne({ _id: 1 }, { $set: { v: 2 } }); }, 2);
    must(evs[0].operationType === 'insert' && evs[1].operationType === 'update', evs.map((e) => e.operationType));
    must(evs[1].fullDocument && evs[1].fullDocument.v === 2, 'updateLookup');
    const e2 = await collect({ resumeAfter: evs[1]._id }, async () => { await cs.insertOne({ _id: 2 }); }, 1);
    must(e2[0].documentKey._id === 2, 'resume');
  });
  await run('gridfs.1mb_roundtrip', async () => {
    const b = new GridFSBucket(db, { bucketName: 'fs' });
    const data = require('crypto').randomBytes(1024 * 1024 + 123);
    const id = await new Promise((res, rej) => { const u = b.openUploadStream('f.bin'); u.on('error', rej); u.on('finish', () => res(u.id)); u.end(data); });
    const got = await new Promise((res, rej) => { const parts = []; const d = b.openDownloadStream(id); d.on('data', (x) => parts.push(x)); d.on('error', rej); d.on('end', () => res(Buffer.concat(parts))); });
    must(Buffer.compare(got, data) === 0, 'download differs');
    await b.delete(id);
  });
  await run('large.10mb_doc_and_60mb_batch', async () => {
    const big = db.collection('big');
    await big.drop().catch(() => {});
    await big.insertOne({ _id: 1, p: 'x'.repeat(10 * 1024 * 1024) });
    must((await big.findOne({ _id: 1 })).p.length === 10 * 1024 * 1024, '10 MB document');
    const docs = [];
    for (let i = 0; i < 60; i++) docs.push({ _id: 100 + i, p: 'y'.repeat(1024 * 1024) });
    await big.insertMany(docs);
    must((await big.countDocuments({})) === 61, 'big batch');
    must((await big.find({}).batchSize(20).toArray()).length === 61, 'big cursor');
  });
  await run('concurrency.32_workers', async () => {
    const cc = await newClient('plain', '', { maxPoolSize: 50 });
    const cl = cc.db(DB).collection('conc');
    await cl.drop().catch(() => {});
    await Promise.all(Array.from({ length: 32 }, async (_, i) => {
      for (let j = 0; j < 100; j++) { await cl.insertOne({ t: i, j }); await cl.findOne({ t: i, j }); }
    }));
    must((await cl.countDocuments({})) === 3200, 'count');
    await cc.close();
  });

  // ------------------------------------------------------------ secondary reads (the runner counts what the proxy sent where)
  await run('secondary_reads.uri_collection_preferred', async () => {
    await db.collection('sec').drop().catch(() => {});
    await db.collection('sec', { writeConcern: { w: 'majority' } }).insertOne({ _id: 1 });
    const cu = await newClient('plain', '&readPreference=secondary');
    const sets = [[cu.db(DB).collection('sec'), 'sec-uri'], [db.collection('sec', { readPreference: 'secondary' }), 'sec-coll'],
      [db.collection('sec', { readPreference: 'secondaryPreferred' }), 'sec-pref'], [db.collection('sec'), 'sec-primary']];
    for (const [cl, cm] of sets) for (let i = 0; i < 20; i++) await cl.find({ _id: 1 }, { comment: cm }).toArray();
  });

  // ------------------------------------------------------------ URI options
  const withUri = (kind, extra = '', opts = {}) => async () => {
    const cl = await newClient(kind, extra, opts);
    await cl.db(DB).admin().command({ ping: 1 });
    await cl.db(DB).collection('opt').insertOne({ kind: kind + extra });
    must((await cl.db(DB).collection('opt').countDocuments({ kind: kind + extra })) >= 1, 'read back');
    await cl.close();
  };
  await run('uri.directConnection', withUri('plain', '&directConnection=true'));
  await run('uri.two_hosts', async () => {
    const cl = new MongoClient(`mongodb://${HOST}:27016,localhost:27016/${DB}?retryWrites=true&appName=${APP}`, FAST);
    await cl.connect();
    await cl.db(DB).collection('opt').insertOne({ m: 1 });
    await cl.close();
  });
  await run('uri.compressors_zlib', withUri('plain', '&compressors=zlib'));
  await run('uri.serverApi_v1', async () => {
    if (MAJOR < 4 && MINOR < 7) throw new Skip('driver has no serverApi option');
    const cl = new MongoClient(URI.plain, { ...FAST, serverApi: { version: '1' } });
    await cl.connect();
    await cl.db(DB).collection('opt').insertOne({ api: 1 });
    await cl.db(DB).collection('opt').findOne({ api: 1 });
    await cl.close();
  });
  await run('uri.readConcern_writeConcern_retry_options', withUri('plain', '&retryWrites=true&retryReads=true&w=majority&readConcernLevel=majority&maxPoolSize=5&minPoolSize=1&maxIdleTimeMS=60000'));
  await run('refused.replicaSet_in_uri', withUri('plain', '&replicaSet=rs0'), true);
  await run('refused.loadBalanced_true', withUri('plain', '&loadBalanced=true'), true);

  // ------------------------------------------------------------ authentication and TLS
  await run('auth.scram_sha256_explicit', withUri('auth', '&authMechanism=SCRAM-SHA-256'));
  await run('auth.default_mechanism_negotiated', withUri('auth'));
  await run('auth.wrong_password_rejected', async () => {
    const cl = new MongoClient(URI.auth.replace('pw-app-0007', 'wrong'), FAST);
    let err;
    try { await cl.connect(); await cl.db(DB).admin().command({ ping: 1 }); } catch (e) { err = e; }
    await cl.close().catch(() => {});
    must(err, 'login with a wrong password worked'); // old drivers report a failed login as a selection timeout
  });
  await run('auth.no_login_is_unauthorized', async () => {
    const cl = new MongoClient(`mongodb://${HOST}:27017/${DB}?appName=${APP}`, FAST);
    let err;
    try { await cl.connect(); await cl.db(DB).collection('x').insertOne({ a: 1 }); } catch (e) { err = e; }
    await cl.close().catch(() => {});
    must(err && err.code === 13, 'unauthorized: ' + (err && (err.code || err.message)));
  });
  await run('auth.scram_sha1_refused', withUri('auth', '&authMechanism=SCRAM-SHA-1'), true);
  await run('tls.server_tls', withUri('tls'));
  await run('tls.client_certificate', withUri('mtls'));
  await run('refused.mtls_without_client_certificate', async () => {
    const cl = new MongoClient(`mongodb://${HOST}:27019/${DB}?tls=true&tlsCAFile=${CERTS}/ca.pem&appName=${APP}`, FAST);
    try { await cl.connect(); await cl.db(DB).admin().command({ ping: 1 }); } finally { await cl.close().catch(() => {}); }
  }, true);

  console.log(JSON.stringify({ driver: 'node mongodb ' + VERSION, server, app: APP, node: process.version }));
  for (const x of opened) await x.close().catch(() => {});
  await c.close().catch(() => {});
  process.exit(0);
})().catch((e) => { console.log(JSON.stringify({ driver: 'node mongodb ' + VERSION, error: String(e && e.stack) })); process.exit(0); });
