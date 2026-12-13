// The driver-matrix battery for the MongoDB shells (the legacy `mongo` shell 4.4/5.0 and `mongosh`): a reduced version of py_probe.py.
// run.py puts a header in front of this file (var DM = {kind, db, app}) and starts the shell on the URI of the kind with the TLS flags.
// Plain ES5, because the legacy shell is old.
var T0;
function emit(check, status, ms, detail) {
  print(JSON.stringify({check: check, status: status, ms: ms, detail: String(detail || '').substring(0, 300)}));
}
function must(c, m) { if (!c) throw new Error('assertion: ' + m); }
function run(check, fn) {
  var t = new Date().getTime();
  try { fn(); emit(check, 'pass', new Date().getTime() - t, ''); }
  catch (e) { emit(check, 'fail', new Date().getTime() - t, (e && e.name) + ': ' + (e && e.message)); }
}
var d = db.getSiblingDB(DM.db);
var admin = db.getSiblingDB('admin');
var server = '?';
try { admin.runCommand({ping: 1}); server = admin.runCommand({buildInfo: 1}).version; } catch (e) { emit('connect.ping', 'fail', 0, e); }

run('connect.ping', function () { must(admin.runCommand({ping: 1}).ok == 1, 'ping'); });
if (DM.kind == 'plain') {
  if (DM.control) { /* the checks that need the proxy are not run */ }
  run('crud.insert', function () {
    d.crud.drop();
    d.crud.insertOne({_id: 1, k: 'a', n: 1});
    var docs = [];
    for (var i = 2; i < 2002; i++) docs.push({_id: i, k: 'b', n: i});
    var r = d.crud.insertMany(docs);
    must(Object.keys(r.insertedIds).length == 2000, 'insertMany');
    must(d.crud.countDocuments({}) == 2001, 'count');
  });
  run('crud.find_count_distinct', function () {
    must(d.crud.findOne({_id: 5}).n == 5, 'findOne');
    var r = d.crud.find({k: 'b'}, {n: 1, _id: 0}).sort({n: -1}).skip(3).limit(5).toArray();
    must(r.map(function (x) { return x.n; }).join(',') == '1998,1997,1996,1995,1994', 'sorted page');
    must(d.crud.countDocuments({k: 'b'}) == 2000, 'countDocuments');
    must(d.crud.distinct('k').sort().join(',') == 'a,b', 'distinct');
  });
  run('crud.update_replace_delete', function () {
    must(d.crud.updateOne({_id: 1}, {$set: {z: 1}}).modifiedCount == 1, 'updateOne');
    must(d.crud.updateMany({k: 'b', n: {$lte: 100}}, {$inc: {n: 1000}}).modifiedCount == 99, 'updateMany');
    must(d.crud.replaceOne({_id: 2}, {_id: 2, k: 'r'}).modifiedCount == 1, 'replaceOne');
    must(d.crud.findOneAndUpdate({_id: 3}, {$set: {f: 1}}, {returnNewDocument: true}).f == 1, 'findOneAndUpdate');
    must(d.crud.deleteOne({_id: 7}).deletedCount == 1, 'deleteOne');
    must(d.crud.deleteMany({k: 'r'}).deletedCount == 1, 'deleteMany');
  });
  run('bulk.ordered_and_unordered', function () {
    d.bulk.drop();
    d.bulk.insertOne({_id: 1});
    var caught = false;
    try { d.bulk.bulkWrite([{insertOne: {document: {_id: 10}}}, {insertOne: {document: {_id: 1}}}, {insertOne: {document: {_id: 11}}}]); }
    catch (e) { caught = String(e).indexOf('E11000') >= 0 || e.code == 11000; }
    must(caught, 'duplicate key in ordered bulk');
    must(d.bulk.countDocuments({_id: 11}) == 0, 'ordered bulk went on after an error');
  });
  run('cursor.getmore_and_close', function () {
    var n = 0, c = d.crud.find({}).sort({_id: 1}).batchSize(7);
    while (c.hasNext()) { c.next(); n++; }
    must(n == d.crud.countDocuments({}), 'read ' + n);
    must(d.crud.aggregate([{$sort: {_id: 1}}], {cursor: {batchSize: 11}}).toArray().length == n, 'aggregate batches');
  });
  run('aggregate.group_out_lookup', function () {
    must(d.crud.aggregate([{$group: {_id: '$k', n: {$sum: 1}}}]).toArray().length >= 2, 'group');
    d.crud.aggregate([{$match: {_id: {$lte: 10}}}, {$out: 'agg_out'}]).toArray();
    must(d.agg_out.countDocuments({}) > 0, '$out');
    must(d.crud.aggregate([{$match: {_id: 1}}, {$lookup: {from: 'agg_out', localField: '_id', foreignField: '_id', as: 'j'}}]).toArray().length == 1, '$lookup');
  });
  run('index.create_unique_dupkey', function () {
    d.ix.drop();
    d.ix.insertOne({a: 1});
    d.ix.createIndex({a: 1}, {unique: true});
    must(d.ix.getIndexes().length == 2, 'getIndexes');
    var code = null;
    try { d.ix.insertOne({a: 1}); } catch (e) { code = e.code; }
    must(code == 11000, 'duplicate key code ' + code);
  });
  run('errors.codes_pass_through', function () {
    var code = null;
    try { code = d.runCommand({noSuchCommand: 1}).code; } catch (e) { code = e.code; } // mongosh throws, the legacy shell returns the reply
    must(code == 59, 'CommandNotFound ' + code);
    code = null;
    try { d.crud.find({$badOperator: 1}).toArray(); } catch (e) { code = e.code; }
    must(code == 2 || code == 15, 'BadValue ' + code);
    code = null;
    try { d.crud.find({$where: 'sleep(300) || true'}).maxTimeMS(50).toArray(); } catch (e) { code = e.code; }
    must(code == 50, 'MaxTimeMSExpired ' + code);
  });
  run('txn.commit_abort_callback', function () {
    d.txa.drop(); d.txa.insertOne({_id: 0});
    var s = db.getMongo().startSession();
    var sd = s.getDatabase(DM.db);
    s.startTransaction({readConcern: {level: 'snapshot'}, writeConcern: {w: 'majority'}});
    sd.txa.insertOne({_id: 1});
    s.commitTransaction();
    must(d.txa.countDocuments({_id: 1}) == 1, 'commit');
    s.startTransaction();
    sd.txa.insertOne({_id: 2});
    s.abortTransaction();
    must(d.txa.countDocuments({_id: 2}) == 0, 'abort');
    s.endSession();
  });
  run('retry.write_after_error_6', function () {
    d.retry.drop(); d.retry.insertOne({_id: 0});
    admin.runCommand({configureFailPoint: 'failCommand', mode: {times: 1}, data: {failCommands: ['insert'], errorCode: 6, errorLabels: ['RetryableWriteError']}});
    try { d.retry.insertOne({_id: 1}); } finally { admin.runCommand({configureFailPoint: 'failCommand', mode: 'off'}); }
    must(d.retry.countDocuments({_id: 1}) == 1, 'the retried insert was not stored once');
  });
  run('changestream.watch_resume', function () {
    d.cs.drop(); d.cs.insertOne({_id: 0});
    var cs = d.cs.watch([], {fullDocument: 'updateLookup', maxAwaitTimeMS: 500});
    var modern = typeof cs.tryNext === 'function'; // mongosh; the legacy shell has hasNext/next only
    if (modern) cs.tryNext();
    d.cs.insertOne({_id: 1, v: 1});
    d.cs.updateOne({_id: 1}, {$set: {v: 2}});
    var evs = [], end = new Date().getTime() + 15000;
    while (evs.length < 2 && new Date().getTime() < end) {
      if (modern) { var e = cs.tryNext(); if (e) evs.push(e); }
      else if (cs.hasNext()) evs.push(cs.next());
    }
    must(evs.length == 2 && evs[0].operationType == 'insert' && evs[1].operationType == 'update', 'events ' + evs.length);
    must(evs[1].fullDocument.v == 2, 'updateLookup');
    cs.close();
  });
  if (!DM.control) run('secondary_reads.uri_collection_preferred', function () {
    d.sec.drop();
    d.sec.insertOne({_id: 1}, {writeConcern: {w: 'majority'}});
    db.getMongo().setReadPref('secondary');
    for (var i = 0; i < 20; i++) d.sec.find({_id: 1}).comment('sec-shell').toArray();
    db.getMongo().setReadPref('primary');
  });
} else {
  // the other kinds: one write and one read through that kind of listener
  var name = DM.kind == 'auth' ? 'auth.scram_sha256_default' : (DM.kind == 'tls' ? 'tls.server_tls' : 'tls.client_certificate');
  run(name, function () {
    d.opt.insertOne({kind: DM.kind});
    must(d.opt.countDocuments({kind: DM.kind}) >= 1, 'read back');
  });
}
print(JSON.stringify({driver: DM.driver, server: server, app: DM.app}));
