// Copyright 2026 the mongodb-atlas-proxy authors.
// Licensed under the Apache License, Version 2.0; see the LICENSE file in the root of this repository.

package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

// withSess runs f inside a client session; the session is ended afterwards, which aborts a transaction left open.
func withSess(e *Env, f func(sc mongo.SessionContext, s mongo.Session) error, so ...*options.SessionOptions) error {
	s, err := e.C.StartSession(so...)
	if err != nil {
		return err
	}
	defer s.EndSession(e.Ctx)
	return mongo.WithSession(e.Ctx, s, func(sc mongo.SessionContext) error { return f(sc, s) })
}

func txn(id, name string, f func(e *Env) (any, error)) {
	add(Case{ID: id, Area: "transaction", Name: name, ReplSet: true, Run: f})
}

func init() {
	txn("H01", "commit: inserts, update and delete across two collections", func(e *Env) (any, error) {
		_ = e.Seed("a", 5)
		_ = e.Seed("b", 5)
		out := bson.A{}
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			if err := s.StartTransaction(); err != nil {
				return err
			}
			out = append(out, res(e.Coll("a").InsertOne(sc, D("_id", 100))))
			out = append(out, res(e.Coll("b").UpdateOne(sc, D("_id", 1), D("$set", D("t", true)))))
			out = append(out, res(e.Coll("a").DeleteOne(sc, D("_id", 2))))
			n, _ := e.Coll("a").CountDocuments(sc, D())
			out = append(out, D("countInside", n))
			return s.CommitTransaction(sc)
		})
		return D("steps", out, "commit", ErrInfo(err)), nil
	})
	txn("H02", "abort leaves no trace", func(e *Env) (any, error) {
		_ = e.Seed("a", 5)
		out := bson.A{}
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			out = append(out, res(e.Coll("a").InsertOne(sc, D("_id", 100))))
			out = append(out, res(e.Coll("a").UpdateMany(sc, D(), D("$set", D("t", 1)))))
			return s.AbortTransaction(sc)
		})
		n, _ := e.Coll("a").CountDocuments(e.Ctx, D("t", 1))
		return D("steps", out, "abort", ErrInfo(err), "updatedAfterAbort", n), nil
	})
	txn("H03", "an error inside a transaction aborts it", func(e *Env) (any, error) {
		_ = e.Seed("a", 5)
		out := bson.A{}
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			out = append(out, res(e.Coll("a").InsertOne(sc, D("_id", 200))))
			out = append(out, res(e.Coll("a").InsertOne(sc, D("_id", 1)))) // duplicate key
			out = append(out, res(e.Coll("a").InsertOne(sc, D("_id", 201))))
			return s.CommitTransaction(sc)
		})
		return D("steps", out, "commit", ErrInfo(err)), nil
	})
	txn("H04", "isolation: not visible outside before the commit, visible after", func(e *Env) (any, error) {
		_ = e.Seed("a", 3)
		var before, during, after int64
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			before, _ = e.Coll("a").CountDocuments(e.Ctx, D())
			_ = s.StartTransaction()
			_, _ = e.Coll("a").InsertOne(sc, D("_id", 50))
			during, _ = e.Coll("a").CountDocuments(e.Ctx, D()) // outside the transaction
			inside, _ := e.Coll("a").CountDocuments(sc, D())
			if inside != 4 {
				return fmt.Errorf("read-your-writes failed: %d", inside)
			}
			err := s.CommitTransaction(sc)
			after, _ = e.Coll("a").CountDocuments(e.Ctx, D())
			return err
		})
		return D("before", before, "outsideDuring", during, "after", after, "err", ErrInfo(err)), nil
	})
	txn("H05", "two transactions write the same document: WriteConflict", func(e *Env) (any, error) {
		_ = e.Seed("a", 3)
		s1, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s1.EndSession(e.Ctx)
		s2, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s2.EndSession(e.Ctx)
		sc1, sc2 := mongo.NewSessionContext(e.Ctx, s1), mongo.NewSessionContext(e.Ctx, s2)
		_ = s1.StartTransaction()
		_ = s2.StartTransaction()
		r1 := res(e.Coll("a").UpdateOne(sc1, D("_id", 1), D("$set", D("by", "first"))))
		r2 := res(e.Coll("a").UpdateOne(sc2, D("_id", 1), D("$set", D("by", "second"))))
		c1 := s1.CommitTransaction(sc1)
		c2 := s2.AbortTransaction(sc2)
		return D("first", r1, "second", r2, "commit1", ErrInfo(c1), "abort2", ErrInfo(c2)), nil
	})
	txn("H06", "WithTransaction retries after a transient WriteConflict", func(e *Env) (any, error) {
		_ = e.Seed("a", 3)
		holder, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer holder.EndSession(e.Ctx)
		hc := mongo.NewSessionContext(e.Ctx, holder)
		_ = holder.StartTransaction()
		if _, err := e.Coll("a").UpdateOne(hc, D("_id", 1), D("$set", D("held", true))); err != nil {
			return nil, err
		}
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s.EndSession(e.Ctx)
		attempts := 0
		_, werr := s.WithTransaction(e.Ctx, func(sc mongo.SessionContext) (any, error) {
			attempts++
			if attempts == 2 {
				_ = holder.AbortTransaction(e.Ctx) // release the document for the retry
			}
			return e.Coll("a").UpdateOne(sc, D("_id", 1), D("$inc", D("n", 1)))
		})
		return D("attempts", attempts, "err", ErrInfo(werr)), nil
	})
	txn("H07", "bulkWrite inside a transaction", func(e *Env) (any, error) {
		_ = e.Seed("a", 10)
		var r any
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			r = res(e.Coll("a").BulkWrite(sc, []mongo.WriteModel{ins(D("_id", 300)), upd(D("_id", 1), D("$set", D("x", 1))), mongo.NewDeleteManyModel().SetFilter(D("grp", 0))}))
			return s.CommitTransaction(sc)
		})
		return D("bulk", r, "commit", ErrInfo(err)), nil
	})
	txn("H08", "a cursor with getMore inside a transaction", func(e *Env) (any, error) {
		_ = e.Seed("a", 10)
		var docs bson.A
		var ferr error
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			cur, err := e.Coll("a").Find(sc, D(), options.Find().SetBatchSize(2).SetSort(D("_id", 1)))
			docs, ferr = All(sc, cur, err)
			return s.CommitTransaction(sc)
		})
		return D("n", len(docs), "digest", digest(ids(docs)), "find", ErrInfo(ferr), "commit", ErrInfo(err)), nil
	})
	txn("H09", "aggregate with $lookup inside a transaction", func(e *Env) (any, error) {
		_ = e.Seed("a", 6)
		_ = e.Seed("b", 6)
		var docs bson.A
		var aerr error
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			_, _ = e.Coll("b").UpdateOne(sc, D("_id", 2), D("$set", D("inTxn", true)))
			cur, err := e.Coll("a").Aggregate(sc, mongo.Pipeline{D("$match", D("_id", D("$lt", 4))), D("$lookup", D("from", "b", "localField", "_id", "foreignField", "_id", "as", "b")), D("$sort", D("_id", 1)), D("$project", D("b.inTxn", 1))})
			docs, aerr = All(sc, cur, err)
			return s.CommitTransaction(sc)
		})
		return D("docs", docs, "agg", ErrInfo(aerr), "commit", ErrInfo(err)), nil
	})
	txn("H10", "commitTransaction sent twice", func(e *Env) (any, error) {
		_ = e.Seed("a", 2)
		var c1, c2 error
		_ = withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			_, _ = e.Coll("a").InsertOne(sc, D("_id", 9))
			c1 = s.CommitTransaction(sc)
			c2 = s.CommitTransaction(sc)
			return nil
		})
		return D("first", ErrInfo(c1), "second", ErrInfo(c2)), nil
	})
	txn("H11", "snapshot read concern and majority write concern", func(e *Env) (any, error) {
		_ = e.Seed("a", 4)
		var n int64
		to := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority())
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			if err := s.StartTransaction(to); err != nil {
				return err
			}
			_, _ = e.Coll("a").InsertOne(sc, D("_id", 77))
			n, _ = e.Coll("a").CountDocuments(sc, D())
			return s.CommitTransaction(sc)
		})
		return D("countInside", n, "err", ErrInfo(err)), nil
	})
	txn("H12", "10,000 inserts in one transaction", func(e *Env) (any, error) {
		_ = e.Seed("a", 1)
		docs := make([]any, 10000)
		for i := range docs {
			docs[i] = D("_id", 1000+i, "v", i)
		}
		var ierr error
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			_, ierr = e.Coll("a").InsertMany(sc, docs)
			return s.CommitTransaction(sc)
		})
		return D("insert", ErrInfo(ierr), "commit", ErrInfo(err)), nil
	})
	txn("H13", "20 concurrent transactions on different documents", func(e *Env) (any, error) {
		_ = e.Seed("a", 20)
		var wg sync.WaitGroup
		var ok, bad atomic.Int64
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
					_ = s.StartTransaction()
					if _, err := e.Coll("a").UpdateOne(sc, D("_id", i), D("$set", D("txn", i))); err != nil {
						return err
					}
					return s.CommitTransaction(sc)
				})
				if err == nil {
					ok.Add(1)
				} else {
					bad.Add(1)
				}
			}(i)
		}
		wg.Wait()
		return D("committed", ok.Load(), "failed", bad.Load()), nil
	})
	txn("H14", "a transaction left open is aborted when the session ends", func(e *Env) (any, error) {
		_ = e.Seed("a", 3)
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		sc := mongo.NewSessionContext(e.Ctx, s)
		_ = s.StartTransaction()
		_, _ = e.Coll("a").InsertOne(sc, D("_id", 60))
		s.EndSession(e.Ctx)
		time.Sleep(300 * time.Millisecond)
		n, _ := e.Coll("a").CountDocuments(e.Ctx, D())
		// the abandoned transaction must not block a writer on the same document
		r := res(e.Coll("a").InsertOne(e.Ctx, D("_id", 60)))
		return D("countAfterEnd", n, "insertSameId", r), nil
	})
	txn("H15", "a transaction creates a collection implicitly", func(e *Env) (any, error) {
		_ = e.Seed("a", 1)
		var r any
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			r = res(e.Coll("created_in_txn").InsertOne(sc, D("_id", 1)))
			return s.CommitTransaction(sc)
		})
		return D("insert", r, "commit", ErrInfo(err)), nil
	})
	txn("H16", "distinct is not allowed in a transaction", func(e *Env) (any, error) {
		_ = e.Seed("a", 5)
		var derr error
		_ = withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			_, derr = e.Coll("a").Distinct(sc, "grp", D())
			_ = s.AbortTransaction(sc)
			return nil
		})
		return ErrInfo(derr), nil
	})
	txn("H17", "one session runs a commit, an abort and a commit", func(e *Env) (any, error) {
		_ = e.Seed("a", 1)
		out := bson.A{}
		_ = withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			for i, commit := range []bool{true, false, true} {
				_ = s.StartTransaction()
				_, _ = e.Coll("a").InsertOne(sc, D("_id", 10+i))
				if commit {
					out = append(out, ErrInfo(s.CommitTransaction(sc)))
				} else {
					out = append(out, ErrInfo(s.AbortTransaction(sc)))
				}
			}
			return nil
		})
		return out, nil
	})
	txn("H18", "a transaction cannot use a secondary read preference", func(e *Env) (any, error) {
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s.EndSession(e.Ctx)
		return ErrInfo(s.StartTransaction(options.Transaction().SetReadPreference(readpref.Secondary()))), nil
	})
	txn("H19", "200 statements in one transaction see their own writes", func(e *Env) (any, error) {
		_, _ = e.Coll("a").InsertOne(e.Ctx, D("_id", 1, "n", 0))
		var final bson.D
		err := withSess(e, func(sc mongo.SessionContext, s mongo.Session) error {
			_ = s.StartTransaction()
			for i := 0; i < 200; i++ {
				if _, err := e.Coll("a").UpdateOne(sc, D("_id", 1), D("$inc", D("n", 1))); err != nil {
					return err
				}
			}
			_ = e.Coll("a").FindOne(sc, D("_id", 1)).Decode(&final)
			return s.CommitTransaction(sc)
		})
		return D("insideValue", final, "commit", ErrInfo(err)), nil
	})
	add(Case{ID: "H20", Area: "transaction", Name: "a retried retryable write (same lsid and txnNumber) is applied once", ReplSet: true, Run: func(e *Env) (any, error) {
		s, err := e.C.StartSession()
		if err != nil {
			return nil, err
		}
		defer s.EndSession(e.Ctx)
		sc := mongo.NewSessionContext(e.Ctx, s)
		cmd := D("insert", "c", "documents", A(D("_id", 1, "v", 1)), "ordered", true, "txnNumber", int64(1), "stmtIds", A(0))
		var first, second bson.D
		e1 := e.DB.RunCommand(sc, cmd).Decode(&first)
		e2 := e.DB.RunCommand(sc, cmd).Decode(&second)
		n, _ := e.Coll("c").CountDocuments(e.Ctx, D())
		return D("first", Pick(first, "ok", "n"), "second", Pick(second, "ok", "n", "retriedStmtIds"), "errors", A(ErrInfo(e1), ErrInfo(e2)), "documents", n), nil
	}})
}
