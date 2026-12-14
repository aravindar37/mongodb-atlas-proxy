import sys, json, time, urllib.request, pymongo
from pymongo.errors import PyMongoError
port, app = sys.argv[1], sys.argv[2]
def rejected():
    st = json.load(urllib.request.urlopen("http://127.0.0.1:9100/status"))
    for a in st["apps"]:
        if a["app"] == app: return (a.get("throttle") or {}).get("rejected", 0)
    return 0
c = pymongo.MongoClient(f"mongodb://127.0.0.1:{port}/?appName={app}", serverSelectionTimeoutMS=5000)
c.admin.command("ping")
db = c["probe"]; col = db["t"]
col.find_one({})  # takes the one token of the burst; everything after is refused
ops = {
 "insert_one": lambda: col.insert_one({"x": 1}),
 "find_one": lambda: col.find_one({"x": 1}),
 "update_one": lambda: col.update_one({"x": 1}, {"$set": {"y": 1}}),
 "aggregate": lambda: list(col.aggregate([{"$match": {}}])),
 "count": lambda: col.count_documents({}),
}
out = {"driver": "pymongo " + pymongo.version, "ops": {}}
for name, fn in ops.items():
    before = rejected(); t = time.time()
    try:
        r = fn(); res = "OK (no error raised)" + (f", inserted_id={r.inserted_id}" if name=="insert_one" else "")
    except PyMongoError as e:
        d = getattr(e, "details", None) or {}
        res = f"{type(e).__name__} code={getattr(e,'code',None)} labels={sorted(getattr(e,'_error_labels',[]))}"
    time.sleep(0.2)
    out["ops"][name] = {"result": res, "proxy_refusals": rejected() - before, "ms": round((time.time() - t) * 1000)}
print(json.dumps(out))
