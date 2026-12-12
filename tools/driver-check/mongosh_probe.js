// Run with: mongosh --quiet "mongodb://127.0.0.1:27016/?appName=<limited app>" --file mongosh_probe.js
// Prints what mongosh does with a refusal; the proxy's /status shows how many insert and find commands it received.
const col = db.getSiblingDB('probe').t;
try { col.findOne({}); } catch (e) { print('warm-up refused: ' + e.code); }
for (const [name, fn] of Object.entries({ insertOne: () => col.insertOne({ x: 1 }), find: () => col.findOne({ x: 2 }) })) {
  try { fn(); print(name + ': NO ERROR'); } catch (e) { print(name + ': ' + e.name + ' code=' + e.code + ' labels=' + JSON.stringify(e.errorLabels || [])); }
}
