const path = process.argv[2]; const port = process.argv[3], app = process.argv[4];
const { MongoClient } = require(path + '/node_modules/mongodb');
const ver = require(path + '/node_modules/mongodb/package.json').version;
async function rejected() { const st = await (await fetch('http://127.0.0.1:9100/status')).json(); const a = st.apps.find(x => x.app === app); return (a && a.throttle && a.throttle.rejected) || 0; }
(async () => {
  const c = new MongoClient(`mongodb://127.0.0.1:${port}/?appName=${app}`, { serverSelectionTimeoutMS: 5000 });
  await c.connect(); await c.db('admin').command({ ping: 1 });
  const col = c.db('probe').collection('t'); await col.findOne({});
  const ops = {
    insert_one: () => col.insertOne({ x: 1 }), find_one: () => col.findOne({ x: 1 }),
    update_one: () => col.updateOne({ x: 1 }, { $set: { y: 1 } }), aggregate: () => col.aggregate([{ $match: {} }]).toArray(),
    count: () => col.countDocuments({}),
  };
  const out = { driver: 'node ' + ver, ops: {} };
  for (const [name, fn] of Object.entries(ops)) {
    const before = await rejected(); const t = Date.now(); let res;
    try { await fn(); res = 'OK (no error raised)'; }
    catch (e) { res = `${e.constructor.name} code=${e.code} labels=${JSON.stringify([...(e.errorLabelSet || [])].sort())}`; }
    await new Promise(r => setTimeout(r, 200));
    out.ops[name] = { result: res, proxy_refusals: (await rejected()) - before, ms: Date.now() - t };
  }
  console.log(JSON.stringify(out)); await c.close();
})();
