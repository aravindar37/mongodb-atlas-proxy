//go:build ignore

// The driver-matrix battery for the MongoDB Go driver v1 (1.8 to 1.17). Same checks as py_probe.py; see there for the output format.
// Built by install.py once per driver version (go get go.mongodb.org/mongo-driver@vX). Environment: DM_DB, DM_CERTS, DM_APP,
// DM_HOST, DM_CONTROL.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/gridfs"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

var (
	host    = envd("DM_HOST", "127.0.0.1")
	dbName  = os.Getenv("DM_DB")
	certs   = os.Getenv("DM_CERTS")
	app     = envd("DM_APP", "dm-go")
	control = os.Getenv("DM_CONTROL") != ""
	opened  []*mongo.Client
	ctx     = context.Background()
)

const fast = "serverSelectionTimeoutMS=4000&connectTimeoutMS=4000&retryWrites=true"

var proxyOnly = regexp.MustCompile(`^(refused\.|auth\.|tls\.|connect\.hello_is_mongos|secondary_reads\.|uri\.two_hosts)`)

func envd(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func uri(kind, extra string) string {
	switch kind {
	case "plain":
		if control {
			return fmt.Sprintf("mongodb://%s:27020/%s?directConnection=true&%s&appName=%s%s", host, dbName, fast, app, extra)
		}
		return fmt.Sprintf("mongodb://%s:27016/%s?%s&appName=%s%s", host, dbName, fast, app, extra)
	case "auth":
		return fmt.Sprintf("mongodb://app-0007:pw-app-0007@%s:27017/%s?authSource=admin&%s&appName=%s%s", host, dbName, fast, app, extra)
	case "tls":
		return fmt.Sprintf("mongodb://%s:27018/%s?tls=true&tlsCAFile=%s/ca.pem&%s&appName=%s%s", host, dbName, certs, fast, app, extra)
	}
	return fmt.Sprintf("mongodb://%s:27019/%s?tls=true&tlsCAFile=%s/ca.pem&tlsCertificateKeyFile=%s/client.pem&%s&appName=%s%s", host, dbName, certs, certs, fast, app, extra)
}

type skip struct{ why string }

func (s skip) Error() string { return s.why }

func emit(check, status string, ms int64, detail string) {
	if len(detail) > 300 {
		detail = detail[:300]
	}
	b, _ := json.Marshal(map[string]any{"check": check, "status": status, "ms": ms, "detail": detail})
	fmt.Println(string(b))
}

func run(check string, fn func() error, refused ...bool) {
	if control && proxyOnly.MatchString(check) {
		return
	}
	exp := len(refused) > 0 && refused[0]
	t := time.Now()
	err := fn()
	ms := time.Since(t).Milliseconds()
	var sk skip
	switch {
	case errors.As(err, &sk):
		emit(check, "skip", 0, sk.why)
	case exp && err == nil:
		emit(check, "fail", ms, "was expected to be refused, but worked")
	case exp:
		emit(check, "refused", ms, err.Error())
	case err != nil:
		emit(check, "fail", ms, err.Error())
	default:
		emit(check, "pass", ms, "")
	}
}

func must(c bool, f string, a ...any) error {
	if !c {
		return fmt.Errorf("assertion: "+f, a...)
	}
	return nil
}

func first(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

func connect(u string) (*mongo.Client, error) {
	c, err := mongo.Connect(ctx, options.Client().ApplyURI(u))
	if err == nil {
		opened = append(opened, c)
	}
	return c, err
}

func code(err error) int {
	var ce mongo.CommandError
	if errors.As(err, &ce) {
		return int(ce.Code)
	}
	var we mongo.WriteException
	if errors.As(err, &we) {
		if len(we.WriteErrors) > 0 {
			return we.WriteErrors[0].Code
		}
		if we.WriteConcernError != nil {
			return we.WriteConcernError.Code
		}
	}
	var be mongo.BulkWriteException
	if errors.As(err, &be) && len(be.WriteErrors) > 0 {
		return be.WriteErrors[0].Code
	}
	return -1
}

func driverVersion() string {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if strings.HasPrefix(d.Path, "go.mongodb.org/mongo-driver") {
				return d.Version
			}
		}
	}
	return "?"
}

func main() {
	cl, err := connect(uri("plain", ""))
	if err != nil {
		emit("connect.ping", "fail", 0, err.Error())
		fmt.Printf("{\"driver\": \"go %s\", \"server\": \"unreachable\"}\n", driverVersion())
		return
	}
	db := cl.Database(dbName)
	admin := cl.Database("admin")
	var bi bson.M
	pctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	if err := admin.RunCommand(pctx, bson.D{{Key: "ping", Value: 1}}).Err(); err != nil {
		cancel()
		emit("connect.ping", "fail", 0, err.Error())
		fmt.Printf("{\"driver\": \"go %s\", \"server\": \"unreachable\"}\n", driverVersion())
		return
	}
	cancel()
	_ = admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&bi)
	server, _ := bi["version"].(string)

	run("connect.ping", func() error { return admin.RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err() })
	run("connect.hello_is_mongos", func() error {
		var h bson.M
		if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h); err != nil {
			return err
		}
		_, hasSet := h["setName"]
		return first(must(h["msg"] == "isdbgrid", "hello.msg=%v", h["msg"]), must(!hasSet, "the proxy must not look like a replica set member"))
	})
	run("connect.buildinfo", func() error {
		var b bson.M
		if err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&b); err != nil {
			return err
		}
		return must(b["version"] == server, "version")
	})

	// ------------------------------------------------------------ CRUD
	col := db.Collection("crud")
	_ = col.Drop(ctx)
	run("crud.insert", func() error {
		if _, err := col.InsertOne(ctx, bson.M{"_id": 1, "k": "a", "n": 1}); err != nil {
			return err
		}
		docs := make([]any, 0, 2000)
		for i := 2; i < 2002; i++ {
			docs = append(docs, bson.M{"_id": i, "k": "b", "n": i})
		}
		r, err := col.InsertMany(ctx, docs)
		if err != nil {
			return err
		}
		return must(len(r.InsertedIDs) == 2000, "inserted %d", len(r.InsertedIDs))
	})
	run("crud.find_count_distinct", func() error {
		var d bson.M
		if err := col.FindOne(ctx, bson.M{"_id": 5}).Decode(&d); err != nil {
			return err
		}
		cur, err := col.Find(ctx, bson.M{"k": "b"}, options.Find().SetProjection(bson.M{"n": 1, "_id": 0}).SetSort(bson.D{{Key: "n", Value: -1}}).SetSkip(3).SetLimit(5))
		if err != nil {
			return err
		}
		var r []bson.M
		if err := cur.All(ctx, &r); err != nil {
			return err
		}
		var ns []string
		for _, x := range r {
			ns = append(ns, fmt.Sprint(x["n"]))
		}
		if e := must(strings.Join(ns, ",") == "1998,1997,1996,1995,1994", "sorted page %v", ns); e != nil {
			return e
		}
		n, err := col.CountDocuments(ctx, bson.M{"k": "b"})
		if err != nil || n != 2000 {
			return fmt.Errorf("CountDocuments %d %v", n, err)
		}
		n, err = col.EstimatedDocumentCount(ctx)
		if err != nil || n != 2001 {
			return fmt.Errorf("EstimatedDocumentCount %d %v", n, err)
		}
		dv, err := col.Distinct(ctx, "k", bson.M{})
		if err != nil {
			return err
		}
		var ks []string
		for _, x := range dv {
			ks = append(ks, fmt.Sprint(x))
		}
		sort.Strings(ks)
		return must(strings.Join(ks, ",") == "a,b", "distinct %v", ks)
	})
	run("crud.update_replace_delete", func() error {
		r, err := col.UpdateOne(ctx, bson.M{"_id": 1}, bson.M{"$set": bson.M{"z": 1}})
		if err != nil || r.ModifiedCount != 1 {
			return fmt.Errorf("UpdateOne %v %v", r, err)
		}
		r, err = col.UpdateMany(ctx, bson.M{"k": "b", "n": bson.M{"$lte": 100}}, bson.M{"$inc": bson.M{"n": 1000}})
		if err != nil || r.ModifiedCount != 99 {
			return fmt.Errorf("UpdateMany %v %v", r, err)
		}
		r, err = col.ReplaceOne(ctx, bson.M{"_id": 2}, bson.M{"_id": 2, "k": "r"})
		if err != nil || r.ModifiedCount != 1 {
			return fmt.Errorf("ReplaceOne %v %v", r, err)
		}
		r, err = col.UpdateOne(ctx, bson.M{"_id": 5000}, bson.M{"$set": bson.M{"k": "u"}}, options.Update().SetUpsert(true))
		if err != nil || fmt.Sprint(r.UpsertedID) != "5000" {
			return fmt.Errorf("upsert %v %v", r, err)
		}
		var d bson.M
		if err := col.FindOneAndUpdate(ctx, bson.M{"_id": 3}, bson.M{"$set": bson.M{"f": 1}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&d); err != nil || fmt.Sprint(d["f"]) != "1" {
			return fmt.Errorf("FindOneAndUpdate %v %v", d, err)
		}
		d = nil
		if err := col.FindOneAndReplace(ctx, bson.M{"_id": 4}, bson.M{"k": "fr"}).Decode(&d); err != nil || d["k"] != "b" {
			return fmt.Errorf("FindOneAndReplace %v %v", d, err)
		}
		d = nil
		if err := col.FindOneAndDelete(ctx, bson.M{"_id": 6}).Decode(&d); err != nil || fmt.Sprint(d["_id"]) != "6" {
			return fmt.Errorf("FindOneAndDelete %v %v", d, err)
		}
		dr, err := col.DeleteOne(ctx, bson.M{"_id": 7})
		if err != nil || dr.DeletedCount != 1 {
			return fmt.Errorf("DeleteOne %v %v", dr, err)
		}
		dr, err = col.DeleteMany(ctx, bson.M{"k": "u"})
		if err != nil || dr.DeletedCount != 1 {
			return fmt.Errorf("DeleteMany %v %v", dr, err)
		}
		return nil
	})
	run("bulk.ordered_and_unordered", func() error {
		c2 := db.Collection("bulk")
		_ = c2.Drop(ctx)
		r, err := c2.BulkWrite(ctx, []mongo.WriteModel{
			mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 1}),
			mongo.NewUpdateOneModel().SetFilter(bson.M{"_id": 1}).SetUpdate(bson.M{"$set": bson.M{"a": 1}}),
			mongo.NewReplaceOneModel().SetFilter(bson.M{"_id": 1}).SetReplacement(bson.M{"_id": 1, "b": 1}),
			mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 2}),
			mongo.NewDeleteOneModel().SetFilter(bson.M{"_id": 2})})
		if err != nil || r.InsertedCount != 2 || r.DeletedCount != 1 {
			return fmt.Errorf("bulk counts %v %v", r, err)
		}
		_, err = c2.BulkWrite(ctx, []mongo.WriteModel{mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 10}), mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 1}), mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 11})})
		var be mongo.BulkWriteException
		if !errors.As(err, &be) || len(be.WriteErrors) != 1 || be.WriteErrors[0].Index != 1 || be.WriteErrors[0].Code != 11000 {
			return fmt.Errorf("ordered bulk error %v", err)
		}
		if n, _ := c2.CountDocuments(ctx, bson.M{"_id": 11}); n != 0 {
			return errors.New("ordered bulk went on after an error")
		}
		_, err = c2.BulkWrite(ctx, []mongo.WriteModel{mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 1}), mongo.NewInsertOneModel().SetDocument(bson.M{"_id": 12})}, options.BulkWrite().SetOrdered(false))
		if !errors.As(err, &be) {
			return fmt.Errorf("unordered bulk error %v", err)
		}
		if n, _ := c2.CountDocuments(ctx, bson.M{"_id": 12}); n != 1 {
			return errors.New("unordered bulk stopped")
		}
		return nil
	})
	run("cursor.getmore_and_close", func() error {
		total, _ := col.CountDocuments(ctx, bson.M{})
		cur, err := col.Find(ctx, bson.M{}, options.Find().SetBatchSize(7).SetSort(bson.D{{Key: "_id", Value: 1}}))
		if err != nil {
			return err
		}
		var n int64
		for cur.Next(ctx) {
			n++
		}
		if cur.Err() != nil || n != total {
			return fmt.Errorf("read %d of %d: %v", n, total, cur.Err())
		}
		cur2, err := col.Find(ctx, bson.M{}, options.Find().SetBatchSize(5))
		if err != nil {
			return err
		}
		cur2.Next(ctx)
		if err := cur2.Close(ctx); err != nil { // killCursors
			return err
		}
		ac, err := col.Aggregate(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.M{}}}, {{Key: "$sort", Value: bson.M{"_id": 1}}}}, options.Aggregate().SetBatchSize(11))
		if err != nil {
			return err
		}
		var r []bson.M
		if err := ac.All(ctx, &r); err != nil || int64(len(r)) != total {
			return fmt.Errorf("aggregate batches %d %v", len(r), err)
		}
		lc, err := col.Find(ctx, bson.M{}, options.Find().SetBatchSize(3).SetLimit(100))
		if err != nil {
			return err
		}
		r = nil
		if err := lc.All(ctx, &r); err != nil || len(r) != 100 {
			return fmt.Errorf("limit with small batches %d %v", len(r), err)
		}
		return nil
	})
	run("aggregate.group_out_lookup", func() error {
		cur, err := col.Aggregate(ctx, mongo.Pipeline{{{Key: "$group", Value: bson.M{"_id": "$k", "n": bson.M{"$sum": 1}}}}, {{Key: "$sort", Value: bson.M{"_id": 1}}}})
		if err != nil {
			return err
		}
		var r []bson.M
		if err := cur.All(ctx, &r); err != nil || len(r) < 2 {
			return fmt.Errorf("group %v %v", r, err)
		}
		cur, err = col.Aggregate(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.M{"_id": bson.M{"$lte": 10}}}}, {{Key: "$out", Value: "agg_out"}}})
		if err != nil {
			return err
		}
		_ = cur.All(ctx, &r)
		if n, _ := db.Collection("agg_out").CountDocuments(ctx, bson.M{}); n == 0 {
			return errors.New("$out wrote nothing")
		}
		cur, err = col.Aggregate(ctx, mongo.Pipeline{{{Key: "$match", Value: bson.M{"_id": 1}}}, {{Key: "$lookup", Value: bson.M{"from": "agg_out", "localField": "_id", "foreignField": "_id", "as": "j"}}}})
		if err != nil {
			return err
		}
		r = nil
		if err := cur.All(ctx, &r); err != nil || len(r) != 1 {
			return fmt.Errorf("$lookup %v %v", r, err)
		}
		return nil
	})
	run("index.create_unique_dupkey", func() error {
		ix := db.Collection("ix")
		_ = ix.Drop(ctx)
		if _, err := ix.InsertOne(ctx, bson.M{"a": 1}); err != nil {
			return err
		}
		name, err := ix.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "a", Value: 1}}, Options: options.Index().SetUnique(true)})
		if err != nil {
			return err
		}
		lc, err := ix.Indexes().List(ctx)
		if err != nil {
			return err
		}
		var idx []bson.M
		if err := lc.All(ctx, &idx); err != nil || len(idx) != 2 {
			return fmt.Errorf("list %v %v", idx, err)
		}
		_, err = ix.InsertOne(ctx, bson.M{"a": 1})
		if !mongo.IsDuplicateKeyError(err) || code(err) != 11000 {
			return fmt.Errorf("duplicate key: %v", err)
		}
		if _, err := ix.Indexes().DropOne(ctx, name); err != nil {
			return err
		}
		return nil
	})
	run("errors.codes_pass_through", func() error {
		err := db.RunCommand(ctx, bson.D{{Key: "noSuchCommand", Value: 1}}).Err()
		if code(err) != 59 {
			return fmt.Errorf("CommandNotFound: %v", err)
		}
		cur, err := col.Find(ctx, bson.M{"$badOperator": 1})
		if err == nil {
			err = cur.Err()
			if err == nil {
				for cur.Next(ctx) {
				}
				err = cur.Err()
			}
		}
		if c := code(err); c != 2 && c != 15 {
			return fmt.Errorf("BadValue: %v", err)
		}
		cur, err = col.Find(ctx, bson.M{"$where": "sleep(300) || true"}, options.Find().SetMaxTime(50*time.Millisecond))
		if err == nil {
			for cur.Next(ctx) {
			}
			err = cur.Err()
		}
		if code(err) != 50 {
			return fmt.Errorf("MaxTimeMSExpired: %v", err)
		}
		return nil
	})
	run("writeconcern.majority_and_w0", func() error {
		base := db.Collection("wc")
		_ = base.Drop(ctx)
		wc := db.Collection("wc", options.Collection().SetWriteConcern(writeconcern.New(writeconcern.WMajority(), writeconcern.J(true))))
		if _, err := wc.InsertOne(ctx, bson.M{"x": 1}); err != nil {
			return err
		}
		if _, err := db.Collection("wc", options.Collection().SetWriteConcern(writeconcern.New(writeconcern.W(0)))).InsertOne(ctx, bson.M{"x": 2}); err != nil && !errors.Is(err, mongo.ErrUnacknowledgedWrite) { // the Go driver reports "no reply" as an error
			return err
		}
		for i := 0; i < 50; i++ {
			if n, _ := wc.CountDocuments(ctx, bson.M{"x": 2}); n == 1 {
				return nil
			}
			time.Sleep(100 * time.Millisecond)
		}
		return errors.New("the unacknowledged write did not arrive")
	})

	// ------------------------------------------------------------ sessions, transactions, retries
	run("txn.commit_abort_callback", func() error {
		a, b := db.Collection("txa"), db.Collection("txb")
		_ = a.Drop(ctx)
		_ = b.Drop(ctx)
		_, _ = a.InsertOne(ctx, bson.M{"_id": 0})
		_, _ = b.InsertOne(ctx, bson.M{"_id": 0})
		s, err := cl.StartSession()
		if err != nil {
			return err
		}
		defer s.EndSession(ctx)
		to := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.New(writeconcern.WMajority()))
		if err := mongo.WithSession(ctx, s, func(sc mongo.SessionContext) error {
			if err := s.StartTransaction(to); err != nil {
				return err
			}
			if _, err := a.InsertOne(sc, bson.M{"_id": 1}); err != nil {
				return err
			}
			if _, err := b.InsertOne(sc, bson.M{"_id": 1}); err != nil {
				return err
			}
			if n, err := a.CountDocuments(sc, bson.M{"_id": 1}); err != nil || n != 1 {
				return fmt.Errorf("read in transaction %d %v", n, err)
			}
			if err := s.CommitTransaction(sc); err != nil {
				return err
			}
			if err := s.StartTransaction(); err != nil {
				return err
			}
			if _, err := a.InsertOne(sc, bson.M{"_id": 2}); err != nil {
				return err
			}
			return s.AbortTransaction(sc)
		}); err != nil {
			return err
		}
		if n, _ := a.CountDocuments(ctx, bson.M{"_id": 1}); n != 1 {
			return errors.New("commit")
		}
		if n, _ := a.CountDocuments(ctx, bson.M{"_id": 2}); n != 0 {
			return errors.New("abort")
		}
		if _, err := s.WithTransaction(ctx, func(sc mongo.SessionContext) (any, error) {
			if _, err := a.InsertOne(sc, bson.M{"_id": 3}); err != nil {
				return nil, err
			}
			return nil, nil
		}); err != nil {
			return err
		}
		if n, _ := a.CountDocuments(ctx, bson.M{"_id": 3}); n != 1 {
			return errors.New("WithTransaction")
		}
		return nil
	})
	run("session.causal_secondary_preferred", func() error {
		_ = db.Collection("causal").Drop(ctx)
		s, err := cl.StartSession(options.Session().SetCausalConsistency(true))
		if err != nil {
			return err
		}
		defer s.EndSession(ctx)
		c3 := db.Collection("causal", options.Collection().SetReadPreference(readpref.SecondaryPreferred()).SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.New(writeconcern.WMajority())))
		return mongo.WithSession(ctx, s, func(sc mongo.SessionContext) error {
			if _, err := c3.InsertOne(sc, bson.M{"_id": 1}); err != nil {
				return err
			}
			return c3.FindOne(sc, bson.M{"_id": 1}).Err()
		})
	})
	retry := func(spec bson.M) func() error {
		return func() error {
			c4 := db.Collection("retry")
			_ = c4.Drop(ctx)
			_, _ = c4.InsertOne(ctx, bson.M{"_id": 0})
			if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: spec}}).Err(); err != nil {
				return err
			}
			_, ierr := c4.InsertOne(ctx, bson.M{"_id": 1})
			_ = admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
			if ierr != nil {
				return ierr
			}
			if n, _ := c4.CountDocuments(ctx, bson.M{"_id": 1}); n != 1 {
				return fmt.Errorf("the retried insert was stored %d times", n)
			}
			return nil
		}
	}
	run("retry.write_after_error_6", retry(bson.M{"failCommands": bson.A{"insert"}, "errorCode": 6, "errorLabels": bson.A{"RetryableWriteError"}}))
	run("retry.write_after_connection_closed", retry(bson.M{"failCommands": bson.A{"insert"}, "closeConnection": true}))

	run("changestream.watch_resume", func() error {
		cs := db.Collection("cs")
		_ = cs.Drop(ctx)
		_, _ = cs.InsertOne(ctx, bson.M{"_id": 0})
		st, err := cs.Watch(ctx, mongo.Pipeline{}, options.ChangeStream().SetFullDocument(options.UpdateLookup).SetMaxAwaitTime(500*time.Millisecond))
		if err != nil {
			return err
		}
		_, _ = cs.InsertOne(ctx, bson.M{"_id": 1, "v": 1})
		_, _ = cs.UpdateOne(ctx, bson.M{"_id": 1}, bson.M{"$set": bson.M{"v": 2}})
		var evs []bson.M
		end := time.Now().Add(15 * time.Second)
		for len(evs) < 2 && time.Now().Before(end) {
			if st.TryNext(ctx) {
				var e bson.M
				if err := st.Decode(&e); err != nil {
					return err
				}
				evs = append(evs, e)
			} else if st.Err() != nil {
				return st.Err()
			}
		}
		if len(evs) != 2 || evs[0]["operationType"] != "insert" || evs[1]["operationType"] != "update" {
			return fmt.Errorf("events %v", evs)
		}
		if fd, _ := evs[1]["fullDocument"].(bson.M); fd == nil || fmt.Sprint(fd["v"]) != "2" {
			return errors.New("updateLookup")
		}
		tok := st.ResumeToken()
		_ = st.Close(ctx)
		st2, err := cs.Watch(ctx, mongo.Pipeline{}, options.ChangeStream().SetResumeAfter(tok).SetMaxAwaitTime(500*time.Millisecond))
		if err != nil {
			return err
		}
		defer st2.Close(ctx)
		_, _ = cs.InsertOne(ctx, bson.M{"_id": 2})
		for time.Now().Before(end) {
			if st2.TryNext(ctx) {
				var e bson.M
				_ = st2.Decode(&e)
				if dk, _ := e["documentKey"].(bson.M); dk != nil && fmt.Sprint(dk["_id"]) == "2" {
					return nil
				}
				return fmt.Errorf("resume: %v", e)
			}
		}
		return errors.New("resume: no event")
	})
	run("gridfs.1mb_roundtrip", func() error {
		b, err := gridfs.NewBucket(db)
		if err != nil {
			return err
		}
		data := make([]byte, 1024*1024+123)
		_, _ = rand.Read(data)
		id, err := b.UploadFromStream("f.bin", bytes.NewReader(data))
		if err != nil {
			return err
		}
		var o bytes.Buffer
		if _, err := b.DownloadToStream(id, &o); err != nil {
			return err
		}
		if !bytes.Equal(o.Bytes(), data) {
			return errors.New("download differs")
		}
		return b.Delete(id)
	})
	run("large.10mb_doc_and_60mb_batch", func() error {
		big := db.Collection("big")
		_ = big.Drop(ctx)
		if _, err := big.InsertOne(ctx, bson.M{"_id": 1, "p": strings.Repeat("x", 10*1024*1024)}); err != nil {
			return err
		}
		var d bson.M
		if err := big.FindOne(ctx, bson.M{"_id": 1}).Decode(&d); err != nil || len(d["p"].(string)) != 10*1024*1024 {
			return fmt.Errorf("10 MB document %v", err)
		}
		docs := make([]any, 0, 60)
		for i := 0; i < 60; i++ {
			docs = append(docs, bson.M{"_id": 100 + i, "p": strings.Repeat("y", 1024*1024)})
		}
		if _, err := big.InsertMany(ctx, docs); err != nil {
			return err
		}
		cur, err := big.Find(ctx, bson.M{}, options.Find().SetBatchSize(20))
		if err != nil {
			return err
		}
		n := 0
		for cur.Next(ctx) {
			n++
		}
		return first(cur.Err(), must(n == 61, "big cursor %d", n))
	})
	run("concurrency.32_goroutines", func() error {
		cc, err := connect(uri("plain", "&maxPoolSize=50"))
		if err != nil {
			return err
		}
		cl2 := cc.Database(dbName).Collection("conc")
		_ = cl2.Drop(ctx)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var errs []error
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					if _, err := cl2.InsertOne(ctx, bson.M{"t": i, "j": j}); err != nil {
						mu.Lock()
						errs = append(errs, err)
						mu.Unlock()
						return
					}
					if err := cl2.FindOne(ctx, bson.M{"t": i, "j": j}).Err(); err != nil {
						mu.Lock()
						errs = append(errs, err)
						mu.Unlock()
						return
					}
				}
			}(i)
		}
		wg.Wait()
		if len(errs) > 0 {
			return errs[0]
		}
		n, _ := cl2.CountDocuments(ctx, bson.M{})
		return must(n == 3200, "count %d", n)
	})

	// ------------------------------------------------------------ secondary reads (the runner counts what the proxy sent where)
	run("secondary_reads.uri_collection_preferred", func() error {
		_ = db.Collection("sec").Drop(ctx)
		if _, err := db.Collection("sec", options.Collection().SetWriteConcern(writeconcern.New(writeconcern.WMajority()))).InsertOne(ctx, bson.M{"_id": 1}); err != nil {
			return err
		}
		cu, err := connect(uri("plain", "&readPreference=secondary"))
		if err != nil {
			return err
		}
		sets := []struct {
			c  *mongo.Collection
			cm string
		}{{cu.Database(dbName).Collection("sec"), "sec-uri"},
			{db.Collection("sec", options.Collection().SetReadPreference(readpref.Secondary())), "sec-coll"},
			{db.Collection("sec", options.Collection().SetReadPreference(readpref.SecondaryPreferred())), "sec-pref"},
			{db.Collection("sec"), "sec-primary"}}
		for _, s := range sets {
			for i := 0; i < 20; i++ {
				cur, err := s.c.Find(ctx, bson.M{"_id": 1}, options.Find().SetComment(s.cm))
				if err != nil {
					return err
				}
				var r []bson.M
				if err := cur.All(ctx, &r); err != nil {
					return err
				}
			}
		}
		return nil
	})

	// ------------------------------------------------------------ URI options
	withURI := func(kind, extra string) func() error {
		return func() error {
			c, err := connect(uri(kind, extra))
			if err != nil {
				return err
			}
			pc, cancel := context.WithTimeout(ctx, 6*time.Second)
			defer cancel()
			if err := c.Database("admin").RunCommand(pc, bson.D{{Key: "ping", Value: 1}}).Err(); err != nil {
				return err
			}
			o := c.Database(dbName).Collection("opt")
			if _, err := o.InsertOne(pc, bson.M{"kind": kind + extra}); err != nil {
				return err
			}
			n, err := o.CountDocuments(pc, bson.M{"kind": kind + extra})
			return first(err, must(n >= 1, "read back"))
		}
	}
	run("uri.directConnection", withURI("plain", "&directConnection=true"))
	run("uri.two_hosts", func() error {
		c, err := connect(fmt.Sprintf("mongodb://%s:27016,localhost:27016/%s?%s&appName=%s", host, dbName, fast, app))
		if err != nil {
			return err
		}
		_, err = c.Database(dbName).Collection("opt").InsertOne(ctx, bson.M{"m": 1})
		return err
	})
	run("uri.compressors_zlib", withURI("plain", "&compressors=zlib"))
	run("uri.serverApi_v1", func() error {
		c, err := mongo.Connect(ctx, options.Client().ApplyURI(uri("plain", "")).SetServerAPIOptions(options.ServerAPI(options.ServerAPIVersion1)))
		if err != nil {
			return err
		}
		opened = append(opened, c)
		o := c.Database(dbName).Collection("opt")
		if _, err := o.InsertOne(ctx, bson.M{"api": 1}); err != nil {
			return err
		}
		return o.FindOne(ctx, bson.M{"api": 1}).Err()
	})
	run("uri.readConcern_writeConcern_retry_options", withURI("plain", "&retryReads=true&w=majority&readConcernLevel=majority&maxPoolSize=5&minPoolSize=1&maxIdleTimeMS=60000"))
	run("refused.replicaSet_in_uri", withURI("plain", "&replicaSet=rs0"), true)
	run("refused.loadBalanced_true", withURI("plain", "&loadBalanced=true"), true)

	// ------------------------------------------------------------ authentication and TLS
	run("auth.scram_sha256_explicit", withURI("auth", "&authMechanism=SCRAM-SHA-256"))
	run("auth.default_mechanism_negotiated", withURI("auth", ""))
	run("auth.wrong_password_rejected", func() error {
		c, err := connect(strings.Replace(uri("auth", ""), "pw-app-0007", "wrong", 1))
		if err != nil {
			return nil // a login error at connect time is a rejection
		}
		pc, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		err = c.Database("admin").RunCommand(pc, bson.D{{Key: "ping", Value: 1}}).Err()
		if err == nil {
			return errors.New("login with a wrong password worked")
		}
		return must(code(err) == 18 || strings.Contains(strings.ToLower(err.Error()), "auth"), "login error: %v", err)
	})
	run("auth.no_login_is_unauthorized", func() error {
		c, err := connect(fmt.Sprintf("mongodb://%s:27017/%s?%s&appName=%s", host, dbName, fast, app))
		if err != nil {
			return err
		}
		_, err = c.Database(dbName).Collection("x").InsertOne(ctx, bson.M{"a": 1})
		if err == nil {
			return errors.New("an unauthenticated write was accepted")
		}
		return must(code(err) == 13, "unauthorized: %v", err)
	})
	run("auth.scram_sha1_refused", withURI("auth", "&authMechanism=SCRAM-SHA-1"), true)
	run("tls.server_tls", withURI("tls", ""))
	run("tls.client_certificate", withURI("mtls", ""))
	run("refused.mtls_without_client_certificate", func() error {
		u := fmt.Sprintf("mongodb://%s:27019/%s?tls=true&tlsCAFile=%s/ca.pem&%s&appName=%s", host, dbName, certs, fast, app)
		c, err := connect(u)
		if err != nil {
			return err
		}
		pc, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		return c.Database("admin").RunCommand(pc, bson.D{{Key: "ping", Value: 1}}).Err()
	}, true)

	b, _ := json.Marshal(map[string]any{"driver": "go " + driverVersion(), "server": server, "app": app})
	fmt.Println(string(b))
	for _, c := range opened {
		_ = c.Disconnect(ctx)
	}
}
