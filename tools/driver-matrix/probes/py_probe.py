#!/usr/bin/env python3
"""The driver-matrix battery for pymongo. Prints one JSON line per check:
  {"check": "crud.insert_many", "status": "pass|fail|refused|skip", "ms": 12, "detail": "..."}
and a last line {"driver": "pymongo 4.9.2", "server": "8.0.40", ...}. Environment: DM_DB (scratch database), DM_CERTS (directory of
certs.sh), DM_HOST (default 127.0.0.1). Status "refused" means the proxy or the driver refused as the README documents."""
import io, json, os, re, sys, threading, time
import pymongo
from pymongo import MongoClient, InsertOne, UpdateOne, UpdateMany, DeleteOne, ReplaceOne, ReadPreference, ASCENDING
from pymongo.errors import (BulkWriteError, DuplicateKeyError, OperationFailure, ExecutionTimeout, PyMongoError,
                            ServerSelectionTimeoutError, ConfigurationError)
from pymongo.write_concern import WriteConcern
from pymongo.read_concern import ReadConcern

HOST = os.environ.get("DM_HOST", "127.0.0.1")
DB = os.environ["DM_DB"]
CERTS = os.environ["DM_CERTS"]
APP = os.environ.get("DM_APP", "dm-pymongo")
CONTROL = bool(os.environ.get("DM_CONTROL"))  # control run: straight to the primary of the replica set (no proxy)
URI = {
    "plain": (f"mongodb://{HOST}:27020/{DB}?directConnection=true&retryWrites=true&appName={APP}" if CONTROL else f"mongodb://{HOST}:27016/{DB}?retryWrites=true&appName={APP}"),
    "auth": f"mongodb://app-0007:pw-app-0007@{HOST}:27017/{DB}?authSource=admin&appName={APP}",
    "tls": f"mongodb://{HOST}:27018/{DB}?tls=true&tlsCAFile={CERTS}/ca.pem&appName={APP}",
    "mtls": f"mongodb://{HOST}:27019/{DB}?tls=true&tlsCAFile={CERTS}/ca.pem&tlsCertificateKeyFile={CERTS}/client.pem&appName={APP}",
}
FAST = {"serverSelectionTimeoutMS": 4000, "connectTimeoutMS": 4000}
out = []


def emit(check, status, ms, detail=""):
    print(json.dumps({"check": check, "status": status, "ms": ms, "detail": str(detail)[:300]}), flush=True)


PROXY_ONLY = re.compile(r"^(refused\.|auth\.|tls\.|connect\.hello_is_mongos|secondary_reads\.|uri\.two_hosts)")


def run(check, fn, refused=False):
    """A check passes when fn returns; refused=True: it must fail, as documented, and then its status is 'refused'."""
    if CONTROL and PROXY_ONLY.match(check):
        return
    t = time.time()
    try:
        d = fn()
        if refused:
            emit(check, "fail", int((time.time() - t) * 1000), "was expected to be refused, but worked")
        else:
            emit(check, "pass", int((time.time() - t) * 1000), d or "")
    except SkipCheck as e:
        emit(check, "skip", 0, e)
    except Exception as e:  # noqa
        ms = int((time.time() - t) * 1000)
        emit(check, "refused" if refused else "fail", ms, f"{type(e).__name__}: {e}")


class SkipCheck(Exception):
    pass


def must(cond, msg):
    if not cond:
        raise AssertionError(msg)


OLD_TLS = pymongo.version_tuple < (3, 9)  # before 3.9 the TLS settings are the ssl_* keyword options


def tls_kw(kind):
    if not OLD_TLS or kind not in ("tls", "mtls"):
        return {}
    kw = {"ssl": True, "ssl_ca_certs": f"{CERTS}/ca.pem"}
    if kind == "mtls":
        kw["ssl_certfile"] = f"{CERTS}/client.pem"
    return kw


def strip_tls(u):
    head, _, q = u.partition("?")
    keep = [kv for kv in q.split("&") if kv and kv.split("=")[0] not in ("tls", "tlsCAFile", "tlsCertificateKeyFile")]
    return head + "?" + "&".join(keep)


def client(kind="plain", extra="", **kw):
    u = URI[kind] + extra
    if OLD_TLS and kind in ("tls", "mtls"):
        u = strip_tls(u)
    return MongoClient(u, **{**FAST, **tls_kw(kind), **kw})


c = client()
db = c[DB]
server = "?"
try:
    c.admin.command("ping")
    server = c.admin.command("buildInfo")["version"]
except Exception as e:  # noqa
    emit("connect.ping", "fail", 0, f"{type(e).__name__}: {e}")
    print(json.dumps({"driver": "pymongo " + pymongo.version, "server": "unreachable"}))
    sys.exit(0)


def t_handshake():
    h = c.admin.command("hello")
    must(h.get("msg") == "isdbgrid", f"hello.msg={h.get('msg')}")
    must(h.get("maxWireVersion", 0) >= 6, "maxWireVersion")
    must("setName" not in h, "the proxy must not look like a replica set member")
    return f"maxWireVersion={h['maxWireVersion']}"


def t_buildinfo():
    must(c.admin.command("buildInfo")["version"] == server, "version")


run("connect.ping", lambda: c.admin.command("ping"))
run("connect.hello_is_mongos", t_handshake)
run("connect.buildinfo", t_buildinfo)

# ---------------------------------------------------------------- CRUD
col = db["crud"]
col.drop()


def t_insert():
    r = col.insert_one({"_id": 1, "k": "a", "n": 1})
    must(r.inserted_id == 1, "inserted_id")
    r = col.insert_many([{"_id": i, "k": "b", "n": i} for i in range(2, 2002)])
    must(len(r.inserted_ids) == 2000, "inserted_ids")


def t_find():
    must(col.find_one({"_id": 5})["n"] == 5, "find_one")
    r = list(col.find({"k": "b"}, {"n": 1, "_id": 0}).sort("n", -1).skip(3).limit(5))
    must([d["n"] for d in r] == [1998, 1997, 1996, 1995, 1994], r)
    must(col.count_documents({"k": "b"}) == 2000, "count_documents")
    must(col.estimated_document_count() == 2001, "estimated_document_count")
    must(sorted(col.distinct("k")) == ["a", "b"], "distinct")


def t_update_delete():
    must(col.update_one({"_id": 1}, {"$set": {"z": 1}}).modified_count == 1, "update_one")
    must(col.update_many({"k": "b", "n": {"$lte": 100}}, {"$inc": {"n": 1000}}).modified_count == 99, "update_many")
    must(col.replace_one({"_id": 2}, {"_id": 2, "k": "r"}).modified_count == 1, "replace_one")
    r = col.update_one({"_id": 5000}, {"$set": {"k": "u"}}, upsert=True)
    must(r.upserted_id == 5000, "upsert")
    must(col.find_one_and_update({"_id": 3}, {"$set": {"f": 1}}, return_document=True)["f"] == 1, "find_one_and_update")
    must(col.find_one_and_replace({"_id": 4}, {"k": "fr"})["k"] == "b", "find_one_and_replace")
    must(col.find_one_and_delete({"_id": 6})["_id"] == 6, "find_one_and_delete")
    must(col.delete_one({"_id": 7}).deleted_count == 1, "delete_one")
    must(col.delete_many({"k": "u"}).deleted_count == 1, "delete_many")


run("crud.insert", t_insert)
run("crud.find_count_distinct", t_find)
run("crud.update_replace_delete", t_update_delete)


def t_bulk():
    col2 = db["bulk"]
    col2.drop()
    r = col2.bulk_write([InsertOne({"_id": 1}), UpdateOne({"_id": 1}, {"$set": {"a": 1}}), ReplaceOne({"_id": 1}, {"b": 1}),
                         InsertOne({"_id": 2}), DeleteOne({"_id": 2})])
    must(r.inserted_count == 2 and r.deleted_count == 1, "bulk counts")
    try:  # ordered: stops at the duplicate
        col2.bulk_write([InsertOne({"_id": 10}), InsertOne({"_id": 1}), InsertOne({"_id": 11})])
        raise AssertionError("no error")
    except BulkWriteError as e:
        w = e.details["writeErrors"]
        must(len(w) == 1 and w[0]["index"] == 1 and w[0]["code"] == 11000, w)
    must(col2.count_documents({"_id": 11}) == 0, "ordered bulk went on after an error")
    try:  # unordered: carries on
        col2.bulk_write([InsertOne({"_id": 1}), InsertOne({"_id": 12})], ordered=False)
    except BulkWriteError as e:
        must(e.details["nInserted"] == 1, e.details)
    must(col2.count_documents({"_id": 12}) == 1, "unordered bulk stopped")


run("bulk.ordered_and_unordered", t_bulk)


def t_cursor():
    cur = col.find({}, batch_size=7).sort("_id", 1)
    n = sum(1 for _ in cur)
    must(n == col.count_documents({}), f"read {n}")
    cur = col.find({}, batch_size=5)
    next(cur)
    cur.close()  # killCursors
    r = list(col.aggregate([{"$match": {}}, {"$sort": {"_id": 1}}], batchSize=11))
    must(len(r) == col.count_documents({}), "aggregate batches")
    cur = col.find({}).batch_size(3)
    must(len([d for d in cur.limit(100)]) == 100, "limit with small batches")


def t_agg():
    r = list(col.aggregate([{"$group": {"_id": "$k", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]))
    must(len(r) >= 2, r)
    list(db["crud"].aggregate([{"$match": {"_id": {"$lte": 10}}}, {"$out": "agg_out"}]))
    must(db["agg_out"].count_documents({}) > 0, "$out")
    r = list(col.aggregate([{"$match": {"_id": 1}}, {"$lookup": {"from": "agg_out", "localField": "_id", "foreignField": "_id", "as": "j"}}]))
    must(len(r) == 1, "$lookup")


run("cursor.getmore_and_close", t_cursor)
run("aggregate.group_out_lookup", t_agg)


def t_index():
    ix = db["ix"]
    ix.drop()
    ix.insert_one({"a": 1})
    name = ix.create_index([("a", ASCENDING)], unique=True)
    must(any(i["name"] == name for i in ix.list_indexes()), "list_indexes")
    try:
        ix.insert_one({"a": 1})
        raise AssertionError("no duplicate key error")
    except DuplicateKeyError as e:
        must(e.code == 11000, e.code)
    ix.drop_index(name)
    must(len(list(ix.list_indexes())) == 1, "drop_index")
    must(db.list_collection_names().count("ix") == 1, "list_collection_names")


def t_errors():
    try:
        db.command({"noSuchCommand": 1})
        raise AssertionError("no error")
    except OperationFailure as e:
        must(e.code == 59, e.code)
    try:
        list(col.find({"$badOperator": 1}))
        raise AssertionError("no error")
    except OperationFailure as e:
        must(e.code in (2, 15), e.code)
    try:
        list(col.find({"$where": "sleep(300) || true"}, max_time_ms=50))
        raise AssertionError("no error")
    except ExecutionTimeout as e:
        must(e.code == 50, e.code)


run("index.create_unique_dupkey", t_index)
run("errors.codes_pass_through", t_errors)


def t_writeconcern():
    db["wc"].drop()
    wc = db["wc"].with_options(write_concern=WriteConcern(w="majority", j=True, wtimeout=5000))
    wc.insert_one({"x": 1})
    un = db["wc"].with_options(write_concern=WriteConcern(w=0))
    un.insert_one({"x": 2})  # unacknowledged
    for _ in range(50):
        if db["wc"].count_documents({"x": 2}) == 1:
            break
        time.sleep(0.1)
    must(db["wc"].count_documents({"x": 2}) == 1, "the unacknowledged write did not arrive")
    db["wc"].with_options(read_concern=ReadConcern("majority")).find_one({"x": 1})


run("writeconcern.majority_and_w0", t_writeconcern)


# ---------------------------------------------------------------- sessions, transactions, retries
def t_txn():
    a, b = db["txa"], db["txb"]
    a.drop(); b.drop()
    a.insert_one({"_id": 0}); b.insert_one({"_id": 0})  # collections must exist (4.2)
    with c.start_session() as s:
        with s.start_transaction(read_concern=ReadConcern("snapshot"), write_concern=WriteConcern("majority")):
            a.insert_one({"_id": 1}, session=s)
            b.insert_one({"_id": 1}, session=s)
            must(a.count_documents({"_id": 1}, session=s) == 1, "read in transaction")
        must(a.count_documents({"_id": 1}) == 1 and b.count_documents({"_id": 1}) == 1, "commit")
        with s.start_transaction():
            a.insert_one({"_id": 2}, session=s)
            s.abort_transaction()
        must(a.count_documents({"_id": 2}) == 0, "abort")

        def body(s2):
            a.insert_one({"_id": 3}, session=s2)
            b.update_one({"_id": 1}, {"$set": {"x": 1}}, session=s2)
        s.with_transaction(body)
        must(a.count_documents({"_id": 3}) == 1, "with_transaction")


def t_causal():
    db["causal"].drop()
    with c.start_session(causal_consistency=True) as s:
        col3 = db["causal"].with_options(read_preference=ReadPreference.SECONDARY_PREFERRED, read_concern=ReadConcern("majority"),
                                         write_concern=WriteConcern("majority"))
        col3.insert_one({"_id": 1}, session=s)
        must(col3.find_one({"_id": 1}, session=s) is not None, "read your writes")


def t_retry_failpoint(spec, label):
    def f():
        col4 = db["retry"]
        col4.drop()
        col4.insert_one({"_id": 0})
        c.admin.command("configureFailPoint", "failCommand", mode={"times": 1}, data=spec)
        try:
            col4.insert_one({"_id": 1})
        finally:
            c.admin.command("configureFailPoint", "failCommand", mode="off")
        must(col4.count_documents({"_id": 1}) == 1, "the retried insert was not stored once")
    return f


run("txn.commit_abort_callback", t_txn)
run("session.causal_secondary_preferred", t_causal)
run("retry.write_after_error_6", t_retry_failpoint({"failCommands": ["insert"], "errorCode": 6, "errorLabels": ["RetryableWriteError"]}, "e6"))
run("retry.write_after_connection_closed", t_retry_failpoint({"failCommands": ["insert"], "closeConnection": True}, "close"))


def t_change_stream():
    cs_col = db["cs"]
    cs_col.drop(); cs_col.insert_one({"_id": 0})
    with cs_col.watch(full_document="updateLookup", max_await_time_ms=500) as st:
        cs_col.insert_one({"_id": 1, "v": 1})
        cs_col.update_one({"_id": 1}, {"$set": {"v": 2}})
        evs = []
        t = time.time()
        while len(evs) < 2 and time.time() - t < 15:
            e = st.try_next()
            if e:
                evs.append(e)
        must([e["operationType"] for e in evs] == ["insert", "update"], [e.get("operationType") for e in evs])
        must(evs[1]["fullDocument"]["v"] == 2, "updateLookup")
        tok = st.resume_token
    with cs_col.watch(resume_after=tok, max_await_time_ms=500) as st2:
        cs_col.insert_one({"_id": 2})
        e = None
        t = time.time()
        while e is None and time.time() - t < 15:
            e = st2.try_next()
        must(e and e["documentKey"]["_id"] == 2, "resume")


def t_gridfs():
    import gridfs
    b = gridfs.GridFSBucket(db, bucket_name="fs")
    data = os.urandom(1024 * 1024 + 123)
    fid = b.upload_from_stream("f.bin", data)
    o = io.BytesIO()
    b.download_to_stream(fid, o)
    must(o.getvalue() == data, "download differs")
    b.delete(fid)


def t_large():
    big = db["big"]
    big.drop()
    big.insert_one({"_id": 1, "p": "x" * (10 * 1024 * 1024)})
    must(len(big.find_one({"_id": 1})["p"]) == 10 * 1024 * 1024, "10 MB document")
    big.insert_many([{"_id": 100 + i, "p": "y" * (1024 * 1024)} for i in range(60)])  # about 60 MB: several batches
    must(big.count_documents({}) == 61, "big batch")
    must(sum(1 for _ in big.find({}, batch_size=20)) == 61, "big cursor")


def t_concurrency():
    errs = []
    cc = client(maxPoolSize=50)
    cl = cc[DB]["conc"]
    cl.drop()

    def w(i):
        try:
            for j in range(100):
                cl.insert_one({"t": i, "j": j})
                cl.find_one({"t": i, "j": j})
        except Exception as e:  # noqa
            errs.append(repr(e))
    ts = [threading.Thread(target=w, args=(i,)) for i in range(32)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    must(not errs, errs[:2])
    must(cl.count_documents({}) == 3200, "count")
    cc.close()


run("changestream.watch_resume", t_change_stream)
run("gridfs.1mb_roundtrip", t_gridfs)
run("large.10mb_doc_and_60mb_batch", t_large)
run("concurrency.32_threads", t_concurrency)


# ---------------------------------------------------------------- secondary reads (the runner counts what each member served)
def t_secondary():
    db["sec"].drop()
    db["sec"].with_options(write_concern=WriteConcern("majority")).insert_one({"_id": 1})
    for cl, cm in ((client(extra="&readPreference=secondary")[DB]["sec"], "sec-uri"),
                   (db["sec"].with_options(read_preference=ReadPreference.SECONDARY), "sec-coll"),
                   (db["sec"].with_options(read_preference=ReadPreference.SECONDARY_PREFERRED), "sec-pref"),
                   (db["sec"], "sec-primary")):
        for _ in range(20):
            list(cl.find({"_id": 1}, comment=cm))


run("secondary_reads.uri_collection_preferred", t_secondary)


# ---------------------------------------------------------------- URI options
def with_uri(kind, extra="", ok=lambda cl: cl.admin.command("ping"), **kw):
    def f():
        cl = client(kind, extra, **kw)
        try:
            ok(cl)
            cl[DB]["opt"].insert_one({"kind": kind + extra})
            must(cl[DB]["opt"].count_documents({"kind": kind + extra}) >= 1, "read back")
        finally:
            cl.close()
    return f


def opt_direct():
    return with_uri("plain", "&directConnection=true")()


def opt_multi():
    cl = MongoClient(f"mongodb://{HOST}:27016,localhost:27016/{DB}?appName={APP}", **FAST)
    cl.admin.command("ping"); cl[DB]["opt"].insert_one({"m": 1}); cl.close()


def opt_compress(z):
    def f():
        with_uri("plain", f"&compressors={z}")()
    return f


def opt_serverapi():
    try:
        from pymongo.server_api import ServerApi
    except ImportError:
        raise SkipCheck("driver has no serverApi option")
    cl = MongoClient(URI["plain"], server_api=ServerApi("1"), **FAST)
    cl[DB]["opt"].insert_one({"api": 1}); cl[DB]["opt"].find_one({"api": 1}); cl.close()


run("uri.directConnection", opt_direct)
run("uri.two_hosts", opt_multi)
run("uri.compressors_zlib", opt_compress("zlib"))
run("uri.serverApi_v1", opt_serverapi)
run("uri.readConcern_writeConcern_retry_options", with_uri("plain", "&retryWrites=true&retryReads=true&w=majority&readConcernLevel=majority&maxPoolSize=5&minPoolSize=1&maxIdleTimeMS=60000"))

# documented to fail
run("refused.replicaSet_in_uri", with_uri("plain", "&replicaSet=rs0"), refused=True)
run("refused.loadBalanced_true", with_uri("plain", "&loadBalanced=true"), refused=True)

# ---------------------------------------------------------------- authentication and TLS
run("auth.scram_sha256_explicit", with_uri("auth", "&authMechanism=SCRAM-SHA-256"))
run("auth.default_mechanism_negotiated", with_uri("auth"))


def t_wrongpw():
    cl = MongoClient(URI["auth"].replace("pw-app-0007", "wrong"), **FAST)
    try:
        cl.admin.command("ping")
        raise AssertionError("login with a wrong password worked")
    except OperationFailure as e:
        must(e.code == 18, e.code)
    except ServerSelectionTimeoutError as e:
        raise AssertionError("no login error: " + str(e))
    finally:
        cl.close()


def t_noauth_refused():
    cl = MongoClient(f"mongodb://{HOST}:27017/{DB}?appName={APP}", **FAST)
    try:
        cl[DB]["x"].insert_one({"a": 1})
        raise AssertionError("an unauthenticated write was accepted")
    except OperationFailure as e:
        must(e.code == 13, e.code)
    finally:
        cl.close()


run("auth.wrong_password_rejected", t_wrongpw)
run("auth.no_login_is_unauthorized", t_noauth_refused)
run("auth.scram_sha1_refused", with_uri("auth", "&authMechanism=SCRAM-SHA-1"), refused=True)
run("tls.server_tls", with_uri("tls"))
run("tls.client_certificate", with_uri("mtls"))


def t_mtls_nocert():
    cl = MongoClient(f"mongodb://{HOST}:27019/{DB}?tls=true&tlsCAFile={CERTS}/ca.pem&appName={APP}", **FAST)
    try:
        cl.admin.command("ping")
        raise AssertionError("connected without a client certificate")
    finally:
        cl.close()


run("refused.mtls_without_client_certificate", t_mtls_nocert, refused=True)

print(json.dumps({"driver": "pymongo " + pymongo.version, "server": server, "app": APP, "python": sys.version.split()[0]}), flush=True)
