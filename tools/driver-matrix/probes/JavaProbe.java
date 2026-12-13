// The driver-matrix battery for the MongoDB Java sync driver (3.12 to 5.x). Same checks as py_probe.py; see there for the output
// format. Written to compile against every version in install.py (only API that exists in all of them, serverApi through reflection).
// Environment: DM_DB, DM_CERTS, DM_APP, DM_HOST, DM_DRIVER_VERSION, DM_CONTROL.
import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.client.gridfs.GridFSBucket;
import com.mongodb.client.gridfs.GridFSBuckets;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.model.*;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import com.mongodb.client.result.*;
import org.bson.*;
import org.bson.types.ObjectId;

import javax.net.ssl.*;
import java.io.*;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateFactory;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

public class JavaProbe {
    static final String HOST = env("DM_HOST", "127.0.0.1");
    static final String DB = System.getenv("DM_DB");
    static final String CERTS = System.getenv("DM_CERTS");
    static final String APP = env("DM_APP", "dm-java");
    static final boolean CONTROL = System.getenv("DM_CONTROL") != null && !System.getenv("DM_CONTROL").isEmpty();
    static final String VERSION = env("DM_DRIVER_VERSION", "?");
    static final String TO = "serverSelectionTimeoutMS=4000&connectTimeoutMS=4000&retryWrites=true&appName=" + APP;
    static final Pattern PROXY_ONLY = Pattern.compile("^(refused\\.|auth\\.|tls\\.|connect\\.hello_is_mongos|secondary_reads\\.|uri\\.two_hosts).*");
    static final List<MongoClient> opened = new ArrayList<>();

    static String env(String k, String d) { String v = System.getenv(k); return v == null || v.isEmpty() ? d : v; }

    static String uri(String kind, String extra) {
        switch (kind) {
            case "plain": return CONTROL ? "mongodb://" + HOST + ":27020/" + DB + "?directConnection=true&" + TO + extra
                                         : "mongodb://" + HOST + ":27016/" + DB + "?" + TO + extra;
            case "auth": return "mongodb://app-0007:pw-app-0007@" + HOST + ":27017/" + DB + "?authSource=admin&" + TO + extra;
            case "tls": return "mongodb://" + HOST + ":27018/" + DB + "?tls=true&" + TO + extra;
            default: return "mongodb://" + HOST + ":27019/" + DB + "?tls=true&" + TO + extra;
        }
    }

    interface Body { String run() throws Exception; }
    static class Skip extends RuntimeException { Skip(String m) { super(m); } }

    static String esc(String s) {
        StringBuilder b = new StringBuilder();
        for (char c : s.toCharArray()) {
            if (c == '"' || c == '\\') b.append('\\').append(c);
            else if (c == '\n' || c == '\r' || c == '\t') b.append(' ');
            else if (c < 32) b.append(' ');
            else b.append(c);
        }
        return b.toString();
    }

    static void emit(String check, String status, long ms, String detail) {
        if (detail == null) detail = "";
        int lim = Integer.parseInt(env("DM_DETAIL", "300"));
        if (detail.length() > lim) detail = detail.substring(0, lim);
        System.out.println("{\"check\": \"" + check + "\", \"status\": \"" + status + "\", \"ms\": " + ms + ", \"detail\": \"" + esc(detail) + "\"}");
        System.out.flush();
    }

    static void run(String check, Body fn, boolean refused) {
        if (CONTROL && PROXY_ONLY.matcher(check).matches()) return;
        long t = System.currentTimeMillis();
        try {
            String d = fn.run();
            emit(check, refused ? "fail" : "pass", System.currentTimeMillis() - t, refused ? "was expected to be refused, but worked" : d);
        } catch (Skip s) {
            emit(check, "skip", 0, s.getMessage());
        } catch (Throwable e) {
            StringBuilder m = new StringBuilder(e.getClass().getSimpleName() + ": " + e.getMessage());
            for (Throwable c = e.getCause(); c != null && m.length() < 1200; c = c.getCause()) m.append(" | cause ").append(c.getClass().getSimpleName()).append(": ").append(c.getMessage());
            emit(check, refused ? "refused" : "fail", System.currentTimeMillis() - t, m.toString());
        }
    }

    static void run(String check, Body fn) { run(check, fn, false); }
    static void must(boolean c, String m) { if (!c) throw new AssertionError("assertion: " + m); }
    static int code(Throwable e) { return e instanceof MongoException ? ((MongoException) e).getCode() : -1; }

    static MongoClient client(String kind, String extra) {
        MongoClient c = MongoClients.create(settings(kind, extra, null));
        opened.add(c);
        return c;
    }

    static MongoClientSettings settings(String kind, String extra, SSLContext ctx) {
        MongoClientSettings.Builder b = MongoClientSettings.builder().applyConnectionString(new ConnectionString(uri(kind, extra)));
        if (kind.equals("tls") || kind.equals("mtls")) {
            try { final SSLContext sc = ctx != null ? ctx : sslContext(kind.equals("mtls")); b.applyToSslSettings(s -> s.enabled(true).context(sc)); }
            catch (Exception e) { throw new RuntimeException(e); }
        }
        return b.build();
    }

    static SSLContext sslContext(boolean clientCert) throws Exception {
        KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
        ts.load(null, null);
        try (InputStream in = new FileInputStream(CERTS + "/ca.pem")) { ts.setCertificateEntry("ca", CertificateFactory.getInstance("X.509").generateCertificate(in)); }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        KeyManager[] kms = null;
        if (clientCert) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (InputStream in = new FileInputStream(CERTS + "/client.p12")) { ks.load(in, "changeit".toCharArray()); }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, "changeit".toCharArray());
            kms = kmf.getKeyManagers();
        }
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kms, tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    static Document cmd(MongoDatabase d, String json) { return d.runCommand(Document.parse(json)); }

    public static void main(String[] args) throws Exception {
        MongoClient c = client("plain", "");
        MongoDatabase db = c.getDatabase(DB);
        MongoDatabase admin = c.getDatabase("admin");
        String server = "?";
        try {
            admin.runCommand(new Document("ping", 1));
            server = admin.runCommand(new Document("buildInfo", 1)).getString("version");
        } catch (Throwable e) {
            emit("connect.ping", "fail", 0, e.getClass().getSimpleName() + ": " + e.getMessage());
            System.out.println("{\"driver\": \"java " + VERSION + "\", \"server\": \"unreachable\"}");
            System.exit(0);
        }
        final String serverVersion = server;
        run("connect.ping", () -> { admin.runCommand(new Document("ping", 1)); return ""; });
        run("connect.hello_is_mongos", () -> {
            Document h = admin.runCommand(new Document("hello", 1));
            must("isdbgrid".equals(h.getString("msg")), "hello.msg=" + h.getString("msg"));
            must(h.getInteger("maxWireVersion") >= 6, "maxWireVersion");
            must(!h.containsKey("setName"), "the proxy must not look like a replica set member");
            return "maxWireVersion=" + h.getInteger("maxWireVersion");
        });
        run("connect.buildinfo", () -> { must(serverVersion.equals(admin.runCommand(new Document("buildInfo", 1)).getString("version")), "version"); return ""; });

        // ------------------------------------------------------------ CRUD
        MongoCollection<Document> col = db.getCollection("crud");
        col.drop();
        run("crud.insert", () -> {
            col.insertOne(new Document("_id", 1).append("k", "a").append("n", 1));
            List<Document> m = new ArrayList<>();
            for (int i = 2; i < 2002; i++) m.add(new Document("_id", i).append("k", "b").append("n", i));
            col.insertMany(m);
            return "";
        });
        run("crud.find_count_distinct", () -> {
            must(col.find(Filters.eq("_id", 5)).first().getInteger("n") == 5, "find first");
            List<Document> r = col.find(Filters.eq("k", "b")).projection(Projections.fields(Projections.include("n"), Projections.excludeId()))
                .sort(Sorts.descending("n")).skip(3).limit(5).into(new ArrayList<>());
            StringBuilder sb = new StringBuilder();
            for (Document d : r) sb.append(d.getInteger("n")).append(',');
            must(sb.toString().equals("1998,1997,1996,1995,1994,"), sb.toString());
            must(col.countDocuments(Filters.eq("k", "b")) == 2000, "countDocuments");
            must(col.estimatedDocumentCount() == 2001, "estimatedDocumentCount");
            List<String> d = col.distinct("k", String.class).into(new ArrayList<>());
            Collections.sort(d);
            must(d.equals(Arrays.asList("a", "b")), "distinct " + d);
            return "";
        });
        run("crud.update_replace_delete", () -> {
            must(col.updateOne(Filters.eq("_id", 1), Updates.set("z", 1)).getModifiedCount() == 1, "updateOne");
            must(col.updateMany(Filters.and(Filters.eq("k", "b"), Filters.lte("n", 100)), Updates.inc("n", 1000)).getModifiedCount() == 99, "updateMany");
            must(col.replaceOne(Filters.eq("_id", 2), new Document("_id", 2).append("k", "r")).getModifiedCount() == 1, "replaceOne");
            UpdateResult up = col.updateOne(Filters.eq("_id", 5000), Updates.set("k", "u"), new UpdateOptions().upsert(true));
            must(up.getUpsertedId() != null && up.getUpsertedId().asInt32().getValue() == 5000, "upsert");
            must(col.findOneAndUpdate(Filters.eq("_id", 3), Updates.set("f", 1), new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)).getInteger("f") == 1, "findOneAndUpdate");
            must(col.findOneAndReplace(Filters.eq("_id", 4), new Document("k", "fr")).getString("k").equals("b"), "findOneAndReplace");
            must(col.findOneAndDelete(Filters.eq("_id", 6)).getInteger("_id") == 6, "findOneAndDelete");
            must(col.deleteOne(Filters.eq("_id", 7)).getDeletedCount() == 1, "deleteOne");
            must(col.deleteMany(Filters.eq("k", "u")).getDeletedCount() == 1, "deleteMany");
            return "";
        });
        run("bulk.ordered_and_unordered", () -> {
            MongoCollection<Document> c2 = db.getCollection("bulk");
            c2.drop();
            BulkWriteResult r = c2.bulkWrite(Arrays.asList(new InsertOneModel<>(new Document("_id", 1)),
                new UpdateOneModel<Document>(Filters.eq("_id", 1), Updates.set("a", 1)), new ReplaceOneModel<>(Filters.eq("_id", 1), new Document("_id", 1).append("b", 1)),
                new InsertOneModel<>(new Document("_id", 2)), new DeleteOneModel<Document>(Filters.eq("_id", 2))));
            must(r.getInsertedCount() == 2 && r.getDeletedCount() == 1, "bulk counts");
            try {
                c2.bulkWrite(Arrays.asList(new InsertOneModel<>(new Document("_id", 10)), new InsertOneModel<>(new Document("_id", 1)), new InsertOneModel<>(new Document("_id", 11))));
                throw new AssertionError("no error");
            } catch (MongoBulkWriteException e) {
                must(e.getWriteErrors().size() == 1 && e.getWriteErrors().get(0).getIndex() == 1 && e.getWriteErrors().get(0).getCode() == 11000, "write errors " + e.getWriteErrors());
            }
            must(c2.countDocuments(Filters.eq("_id", 11)) == 0, "ordered bulk went on after an error");
            try {
                c2.bulkWrite(Arrays.asList(new InsertOneModel<>(new Document("_id", 1)), new InsertOneModel<>(new Document("_id", 12))), new BulkWriteOptions().ordered(false));
            } catch (MongoBulkWriteException e) {
                must(e.getWriteResult().getInsertedCount() == 1, "unordered inserted " + e.getWriteResult().getInsertedCount());
            }
            must(c2.countDocuments(Filters.eq("_id", 12)) == 1, "unordered bulk stopped");
            return "";
        });
        run("cursor.getmore_and_close", () -> {
            long total = col.countDocuments();
            int n = 0;
            try (MongoCursor<Document> cur = col.find().sort(Sorts.ascending("_id")).batchSize(7).iterator()) { while (cur.hasNext()) { cur.next(); n++; } }
            must(n == total, "read " + n);
            try (MongoCursor<Document> cur2 = col.find().batchSize(5).iterator()) { cur2.next(); } // close = killCursors
            must(col.aggregate(Arrays.asList(Aggregates.match(new Document()), Aggregates.sort(Sorts.ascending("_id")))).batchSize(11).into(new ArrayList<>()).size() == total, "aggregate batches");
            must(col.find().batchSize(3).limit(100).into(new ArrayList<>()).size() == 100, "limit with small batches");
            return "";
        });
        run("aggregate.group_out_lookup", () -> {
            List<Document> r = col.aggregate(Arrays.asList(Aggregates.group("$k", Accumulators.sum("n", 1)), Aggregates.sort(Sorts.ascending("_id")))).into(new ArrayList<>());
            must(r.size() >= 2, "group");
            col.aggregate(Arrays.asList(Aggregates.match(Filters.lte("_id", 10)), Aggregates.out("agg_out"))).toCollection();
            must(db.getCollection("agg_out").countDocuments() > 0, "$out");
            List<Document> j = col.aggregate(Arrays.asList(Aggregates.match(Filters.eq("_id", 1)), Aggregates.lookup("agg_out", "_id", "_id", "j"))).into(new ArrayList<>());
            must(j.size() == 1, "$lookup");
            return "";
        });
        run("index.create_unique_dupkey", () -> {
            MongoCollection<Document> ix = db.getCollection("ix");
            ix.drop();
            ix.insertOne(new Document("a", 1));
            String name = ix.createIndex(Indexes.ascending("a"), new IndexOptions().unique(true));
            boolean found = false;
            for (Document i : ix.listIndexes()) if (name.equals(i.getString("name"))) found = true;
            must(found, "listIndexes");
            try { ix.insertOne(new Document("a", 1)); throw new AssertionError("no duplicate key error"); }
            catch (MongoWriteException e) { must(e.getCode() == 11000, "code " + e.getCode()); }
            ix.dropIndex(name);
            must(ix.listIndexes().into(new ArrayList<>()).size() == 1, "dropIndex");
            return "";
        });
        run("errors.codes_pass_through", () -> {
            try { db.runCommand(new Document("noSuchCommand", 1)); throw new AssertionError("no error"); }
            catch (MongoCommandException e) { must(e.getErrorCode() == 59, "CommandNotFound " + e.getErrorCode()); }
            try { col.find(new Document("$badOperator", 1)).into(new ArrayList<>()); throw new AssertionError("no error"); }
            catch (MongoException e) { must(code(e) == 2 || code(e) == 15, "BadValue " + code(e)); }
            try { col.find(Document.parse("{$where: 'sleep(300) || true'}")).maxTime(50, TimeUnit.MILLISECONDS).into(new ArrayList<>()); throw new AssertionError("no error"); }
            catch (MongoException e) { must(code(e) == 50, "MaxTimeMSExpired " + code(e) + " " + e.getClass().getSimpleName()); }
            return "";
        });
        run("writeconcern.majority_and_w0", () -> {
            MongoCollection<Document> base = db.getCollection("wc");
            base.drop();
            MongoCollection<Document> wc = base.withWriteConcern(WriteConcern.MAJORITY.withJournal(true).withWTimeout(5, TimeUnit.SECONDS));
            wc.insertOne(new Document("x", 1));
            base.withWriteConcern(WriteConcern.UNACKNOWLEDGED).insertOne(new Document("x", 2));
            for (int i = 0; i < 50 && wc.countDocuments(Filters.eq("x", 2)) != 1; i++) Thread.sleep(100);
            must(wc.countDocuments(Filters.eq("x", 2)) == 1, "the unacknowledged write did not arrive");
            return "";
        });

        // ------------------------------------------------------------ sessions, transactions, retries
        run("txn.commit_abort_callback", () -> {
            MongoCollection<Document> a = db.getCollection("txa"), b = db.getCollection("txb");
            a.drop(); b.drop();
            a.insertOne(new Document("_id", 0)); b.insertOne(new Document("_id", 0));
            try (ClientSession s = c.startSession()) {
                s.startTransaction(TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build());
                a.insertOne(s, new Document("_id", 1));
                b.insertOne(s, new Document("_id", 1));
                must(a.countDocuments(s, Filters.eq("_id", 1)) == 1, "read in transaction");
                s.commitTransaction();
                must(a.countDocuments(Filters.eq("_id", 1)) == 1 && b.countDocuments(Filters.eq("_id", 1)) == 1, "commit");
                s.startTransaction();
                a.insertOne(s, new Document("_id", 2));
                s.abortTransaction();
                must(a.countDocuments(Filters.eq("_id", 2)) == 0, "abort");
                s.withTransaction(() -> {
                    a.insertOne(s, new Document("_id", 3));
                    b.updateOne(s, Filters.eq("_id", 1), Updates.set("x", 1));
                    return "ok";
                });
                must(a.countDocuments(Filters.eq("_id", 3)) == 1, "withTransaction");
            }
            return "";
        });
        run("session.causal_secondary_preferred", () -> {
            db.getCollection("causal").drop();
            try (ClientSession s = c.startSession(ClientSessionOptions.builder().causallyConsistent(true).build())) {
                MongoCollection<Document> c3 = db.getCollection("causal").withReadPreference(ReadPreference.secondaryPreferred())
                    .withReadConcern(ReadConcern.MAJORITY).withWriteConcern(WriteConcern.MAJORITY);
                c3.insertOne(s, new Document("_id", 1));
                must(c3.find(s, Filters.eq("_id", 1)).first() != null, "read your writes");
            }
            return "";
        });
        run("retry.write_after_error_6", retry(db, admin, "{configureFailPoint: 'failCommand', mode: {times: 1}, data: {failCommands: ['insert'], errorCode: 6, errorLabels: ['RetryableWriteError']}}"));
        run("retry.write_after_connection_closed", retry(db, admin, "{configureFailPoint: 'failCommand', mode: {times: 1}, data: {failCommands: ['insert'], closeConnection: true}}"));

        run("changestream.watch_resume", () -> {
            MongoCollection<Document> cs = db.getCollection("cs");
            cs.drop();
            cs.insertOne(new Document("_id", 0));
            BsonDocument tok;
            try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> st = cs.watch().fullDocument(FullDocument.UPDATE_LOOKUP).maxAwaitTime(500, TimeUnit.MILLISECONDS).cursor()) {
                cs.insertOne(new Document("_id", 1).append("v", 1));
                cs.updateOne(Filters.eq("_id", 1), Updates.set("v", 2));
                List<ChangeStreamDocument<Document>> evs = new ArrayList<>();
                long end = System.currentTimeMillis() + 15000;
                while (evs.size() < 2 && System.currentTimeMillis() < end) { ChangeStreamDocument<Document> e = st.tryNext(); if (e != null) evs.add(e); }
                must(evs.size() == 2, "got " + evs.size() + " events");
                must(evs.get(0).getOperationType().getValue().equals("insert") && evs.get(1).getOperationType().getValue().equals("update"), "operation types");
                must(evs.get(1).getFullDocument() != null && evs.get(1).getFullDocument().getInteger("v") == 2, "updateLookup");
                tok = st.getResumeToken();
            }
            try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> st2 = cs.watch().resumeAfter(tok).maxAwaitTime(500, TimeUnit.MILLISECONDS).cursor()) {
                cs.insertOne(new Document("_id", 2));
                ChangeStreamDocument<Document> e = null;
                long end = System.currentTimeMillis() + 15000;
                while (e == null && System.currentTimeMillis() < end) e = st2.tryNext();
                must(e != null && e.getDocumentKey().getInt32("_id").getValue() == 2, "resume");
            }
            return "";
        });
        run("gridfs.1mb_roundtrip", () -> {
            GridFSBucket b = GridFSBuckets.create(db, "fs");
            byte[] data = new byte[1024 * 1024 + 123];
            new Random(7).nextBytes(data);
            ObjectId id = b.uploadFromStream("f.bin", new ByteArrayInputStream(data));
            ByteArrayOutputStream o = new ByteArrayOutputStream();
            b.downloadToStream(id, o);
            must(Arrays.equals(o.toByteArray(), data), "download differs");
            b.delete(id);
            return "";
        });
        run("large.10mb_doc_and_60mb_batch", () -> {
            MongoCollection<Document> big = db.getCollection("big");
            big.drop();
            big.insertOne(new Document("_id", 1).append("p", rep('x', 10 * 1024 * 1024)));
            must(big.find(Filters.eq("_id", 1)).first().getString("p").length() == 10 * 1024 * 1024, "10 MB document");
            List<Document> docs = new ArrayList<>();
            for (int i = 0; i < 60; i++) docs.add(new Document("_id", 100 + i).append("p", rep('y', 1024 * 1024)));
            big.insertMany(docs);
            must(big.countDocuments() == 61, "big batch");
            must(big.find().batchSize(20).into(new ArrayList<>()).size() == 61, "big cursor");
            return "";
        });
        run("concurrency.32_threads", () -> {
            MongoClient cc = MongoClients.create(settings("plain", "&maxPoolSize=50", null));
            MongoCollection<Document> cl = cc.getDatabase(DB).getCollection("conc");
            cl.drop();
            ExecutorService ex = Executors.newFixedThreadPool(32);
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                final int t = i;
                fs.add(ex.submit(() -> { for (int j = 0; j < 100; j++) { cl.insertOne(new Document("t", t).append("j", j)); cl.find(Filters.and(Filters.eq("t", t), Filters.eq("j", j))).first(); } }));
            }
            for (Future<?> f : fs) f.get();
            ex.shutdown();
            must(cl.countDocuments() == 3200, "count");
            cc.close();
            return "";
        });

        // ------------------------------------------------------------ secondary reads (the runner counts what the proxy sent where)
        run("secondary_reads.uri_collection_preferred", () -> {
            db.getCollection("sec").drop();
            db.getCollection("sec").withWriteConcern(WriteConcern.MAJORITY).insertOne(new Document("_id", 1));
            MongoCollection<Document> viaUri = client("plain", "&readPreference=secondary").getDatabase(DB).getCollection("sec");
            Object[][] sets = {{viaUri, "sec-uri"}, {db.getCollection("sec").withReadPreference(ReadPreference.secondary()), "sec-coll"},
                {db.getCollection("sec").withReadPreference(ReadPreference.secondaryPreferred()), "sec-pref"}, {db.getCollection("sec"), "sec-primary"}};
            for (Object[] s : sets) {
                @SuppressWarnings("unchecked") MongoCollection<Document> cl = (MongoCollection<Document>) s[0];
                for (int i = 0; i < 20; i++) cl.find(Filters.eq("_id", 1)).comment((String) s[1]).into(new ArrayList<>());
            }
            return "";
        });

        // ------------------------------------------------------------ URI options
        run("uri.directConnection", withUri("plain", "&directConnection=true"));
        run("uri.two_hosts", () -> {
            MongoClient cl = MongoClients.create("mongodb://" + HOST + ":27016,localhost:27016/" + DB + "?" + TO);
            opened.add(cl);
            cl.getDatabase(DB).getCollection("opt").insertOne(new Document("m", 1));
            return "";
        });
        run("uri.compressors_zlib", withUri("plain", "&compressors=zlib"));
        run("uri.serverApi_v1", () -> {
            Class<?> sa, sv;
            try { sa = Class.forName("com.mongodb.ServerApi"); sv = Class.forName("com.mongodb.ServerApiVersion"); } catch (ClassNotFoundException e) { throw new Skip("driver has no serverApi option"); }
            Object builder = sa.getMethod("builder").invoke(null);
            builder.getClass().getMethod("version", sv).invoke(builder, sv.getField("V1").get(null));
            Object api = builder.getClass().getMethod("build").invoke(builder);
            MongoClientSettings.Builder sb = MongoClientSettings.builder().applyConnectionString(new ConnectionString(uri("plain", "")));
            sb.getClass().getMethod("serverApi", sa).invoke(sb, api);
            MongoClient cl = MongoClients.create(sb.build());
            opened.add(cl);
            cl.getDatabase(DB).getCollection("opt").insertOne(new Document("api", 1));
            cl.getDatabase(DB).getCollection("opt").find(Filters.eq("api", 1)).first();
            return "";
        });
        run("uri.readConcern_writeConcern_retry_options", withUri("plain", "&retryReads=true&w=majority&readConcernLevel=majority&maxPoolSize=5&minPoolSize=1&maxIdleTimeMS=60000"));
        run("refused.replicaSet_in_uri", withUri("plain", "&replicaSet=rs0"), true);
        run("refused.loadBalanced_true", withUri("plain", "&loadBalanced=true"), true);

        // ------------------------------------------------------------ authentication and TLS
        run("auth.scram_sha256_explicit", withUri("auth", "&authMechanism=SCRAM-SHA-256"));
        run("auth.default_mechanism_negotiated", withUri("auth", ""));
        run("auth.wrong_password_rejected", () -> {
            MongoClient cl = MongoClients.create(uri("auth", "").replace("pw-app-0007", "wrong"));
            try { cl.getDatabase("admin").runCommand(new Document("ping", 1)); throw new AssertionError("login with a wrong password worked"); }
            catch (MongoSecurityException e) { return ""; }
            catch (MongoException e) { must(code(e) == 18 || String.valueOf(e.getMessage()).toLowerCase().contains("auth"), "login error: " + e); return ""; }
            finally { cl.close(); }
        });
        run("auth.no_login_is_unauthorized", () -> {
            MongoClient cl = MongoClients.create("mongodb://" + HOST + ":27017/" + DB + "?" + TO);
            try { cl.getDatabase(DB).getCollection("x").insertOne(new Document("a", 1)); throw new AssertionError("an unauthenticated write was accepted"); }
            catch (MongoException e) { must(code(e) == 13, "unauthorized " + e); return ""; }
            finally { cl.close(); }
        });
        run("auth.scram_sha1_refused", withUri("auth", "&authMechanism=SCRAM-SHA-1"), true);
        run("tls.server_tls", withUri("tls", ""));
        run("tls.client_certificate", withUri("mtls", ""));
        run("refused.mtls_without_client_certificate", () -> {
            MongoClient cl = MongoClients.create(settings("mtls", "", sslContext(false)));
            opened.add(cl);
            cl.getDatabase("admin").runCommand(new Document("ping", 1));
            return "";
        }, true);

        System.out.println("{\"driver\": \"java " + VERSION + "\", \"server\": \"" + server + "\", \"app\": \"" + APP + "\", \"java\": \"" + System.getProperty("java.version") + "\"}");
        for (MongoClient x : opened) try { x.close(); } catch (Throwable ignored) { }
        c.close();
        System.exit(0);
    }

    static String rep(char ch, int n) { char[] a = new char[n]; Arrays.fill(a, ch); return new String(a); }

    static Body withUri(String kind, String extra) {
        return () -> {
            MongoClient cl = client(kind, extra);
            cl.getDatabase("admin").runCommand(new Document("ping", 1));
            MongoCollection<Document> o = cl.getDatabase(DB).getCollection("opt");
            o.insertOne(new Document("kind", kind + extra));
            must(o.countDocuments(Filters.eq("kind", kind + extra)) >= 1, "read back");
            return "";
        };
    }

    static Body retry(MongoDatabase db, MongoDatabase admin, String failpoint) {
        return () -> {
            MongoCollection<Document> c4 = db.getCollection("retry");
            c4.drop();
            c4.insertOne(new Document("_id", 0));
            cmd(admin, failpoint);
            try { c4.insertOne(new Document("_id", 1)); } finally { cmd(admin, "{configureFailPoint: 'failCommand', mode: 'off'}"); }
            must(c4.countDocuments(Filters.eq("_id", 1)) == 1, "the retried insert was not stored once");
            return "";
        };
    }
}
