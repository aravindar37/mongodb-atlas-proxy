# MongoDB API compatibility test report

Does an application get the same answers, the same errors and the same data through the proxy (`mongodb-atlas-proxy`, built on top of [mongobetween](https://github.com/coinbase/mongobetween)) as it gets from MongoDB directly? 157 cases run once on each path, on identical data, and compared field by field.

* Server: MongoDB Atlas 8.0.40, 3-node replica set
* Suite: `tests/compat/` (Go, driver 1.14.0)
* The same report as an interactive page, with the test code of every case: [compatibility-report.html](compatibility-report.html)

## Summary

On MongoDB Atlas 8.0.40 (3 nodes), through the proxy, 156 of 157 cases give the same answers, errors and data as a direct connection. No case failed. 1 documented difference remains.

### Results

| | ✓ PASS | ◆ KNOWN | ▲ WARN | ✕ FAIL | ! ERROR | – SKIP |
|---|---:|---:|---:|---:|---:|---:|
| MongoDB Atlas 8.0.40, 3-node replica set, through the proxy | 156 | 1 | · | · | · | · |

Counts are cases.

### What the statuses mean

* **✓ PASS**: identical result, error and database state
* **◆ KNOWN**: different, and the case carries a written reason (a documented gap)
* **▲ WARN**: identical except for the text of an error message
* **✕ FAIL**: different, with no documented reason
* **! ERROR**: the case itself failed on both sides (a problem with the test or the server)
* **– SKIP**: the server is too old, or lacks a replica set or enough members

Timings in the case details are a by-product of the run, not a performance measurement.

## Differences found

| Case | What | Status | Reason or detail |
|---|---|---|---|
| I07 | a secondary read preference is served by a secondary | KNOWN | the proxy answers this hello probe as the primary, so the probe cannot show which member serves a read; routing of reads to secondaries is covered by the replica set tests of the proxy |

Held up: multi-document transactions (commit, abort, write conflicts and retries, 20 at once, 10,000 inserts in one), bulk writes of 45,000 operations with partial failure, cursors with thousands of `getMore` calls and 40 open at once, change streams with resume, tailable cursors, unacknowledged writes, 60 MB messages, retryable write replay, GridFS and every BSON type.

## Coverage by area

Each cell shows the number of cases per status, in the order ✓ PASS, ◆ KNOWN, ▲ WARN, ✕ FAIL, ! ERROR, – SKIP; zero counts are left out.

| Area | Cases | Result |
|---|---:|---|
| Admin and server commands (A01–A16) | 16 | ✓16 |
| Insert (B01–B35) | 10 | ✓10 |
| Find (B09–B33) | 12 | ✓12 |
| Update and replace (B20–B29) | 6 | ✓6 |
| Delete (B25) | 1 | ✓1 |
| findAndModify (B26–B28) | 3 | ✓3 |
| Read and write concerns (B30–B32) | 3 | ✓3 |
| bulkWrite (C01–C07) | 7 | ✓7 |
| Aggregation (D01–D17) | 17 | ✓17 |
| Cursors and getMore (E01–E09) | 9 | ✓9 |
| Indexes (F01–F09) | 9 | ✓9 |
| Collections, views and databases (G01–G10) | 10 | ✓10 |
| Multi-document transactions (H01–H20) | 20 | ✓20 |
| Sessions and read preference (I01–I07) | 7 | ✓6 ◆1 |
| BSON types (J01–J08) | 8 | ✓8 |
| Protocol and large messages (K01–K06) | 6 | ✓6 |
| Concurrency (L01–L04) | 4 | ✓4 |
| GridFS (M01) | 1 | ✓1 |
| Features gated by wire version (W01–W08) | 8 | ✓8 |

## All 157 test cases

Each case is one Go function, run once on a direct client and once on a proxy client against separate scratch databases. The source column gives the file and line of the test code.

### Admin and server commands (16)

Server commands that every driver and tool uses: handshake, build and server info, listing databases and collections, explain, validate, sessions.

| ID | Case | Result | Source |
|---|---|:-:|---|
| A01 | ping | ✓ | `cases_admin.go:15` |
| A02 | hello: limits and wire versions | ✓ | `cases_admin.go:20` |
| A03 | isMaster (legacy handshake command): limits and wire versions | ✓ | `cases_admin.go:24` |
| A04 | buildInfo | ✓ | `cases_admin.go:28` |
| A05 | listDatabases with filter | ✓ | `cases_admin.go:32` |
| A06 | listCollections: collections, view, capped | ✓ | `cases_admin.go:39` |
| A07 | dbStats | ✓ | `cases_admin.go:64` |
| A08 | $collStats count | ✓ | `cases_admin.go:71` |
| A09 | getParameter featureCompatibilityVersion | ✓ | `cases_admin.go:78` |
| A10 | serverStatus | ✓ | `cases_admin.go:82` |
| A11 | unknown command returns CommandNotFound | ✓ | `cases_admin.go:86` |
| A12 | whatsmyuri | ✓ | `cases_admin.go:90` |
| A13 | explain find (queryPlanner) | ✓ | `cases_admin.go:94` |
| A14 | validate collection | ✓ | `cases_admin.go:101` |
| A15 | listCommands returns the same command set | ✓ | `cases_admin.go:108` |
| A16 | endSessions and killAllSessions are accepted | ✓ | `cases_admin.go:123` |

### Insert (10)

insertOne / insertMany: explicit and generated ids, ordered and unordered batches with errors, batches that must be split (150,000 documents), very large documents, unusual field names.

| ID | Case | Result | Source |
|---|---|:-:|---|
| B01 | insertOne with an explicit _id | ✓ | `cases_crud.go:20` |
| B02 | insertOne without _id (server-side id generated by the driver) | ✓ | `cases_crud.go:23` |
| B03 | insertMany 1,000 documents | ✓ | `cases_crud.go:26` |
| B04 | insertMany ordered stops at the duplicate key | ✓ | `cases_crud.go:34` |
| B05 | insertMany unordered reports every duplicate and inserts the rest | ✓ | `cases_crud.go:38` |
| B06 | insertMany 150,000 documents (the driver splits the batch at 100,000) | ✓ | `cases_crud.go:42` |
| B07 | 15 MB document round trip | ✓ | `cases_crud.go:54` |
| B08 | 17 MB document is rejected | ✓ | `cases_crud.go:64` |
| B34 | field names containing dots and dollar signs | ✓ | `cases_crud.go:264` |
| B35 | documents nested 100 levels deep are accepted, 101 are rejected | ✓ | `cases_crud.go:271` |

### Find (12)

find / findOne / count / distinct with every option: projection, sort, skip, limit, batchSize, hint, collation, min/max, comment, maxTime, allowDiskUse, negative limit, very large $in.

| ID | Case | Result | Source |
|---|---|:-:|---|
| B09 | find with filter, projection, sort, skip and limit | ✓ | `cases_crud.go:69` |
| B10 | find with batchSize 7 over 100 documents (getMore) | ✓ | `cases_crud.go:75` |
| B11 | find with a negative limit returns a single batch | ✓ | `cases_crud.go:81` |
| B12 | findOne with sort, and no match | ✓ | `cases_crud.go:86` |
| B13 | find with hint | ✓ | `cases_crud.go:92` |
| B14 | find with a case-insensitive collation | ✓ | `cases_crud.go:103` |
| B15 | find with min and max index bounds | ✓ | `cases_crud.go:108` |
| B16 | find options: comment, maxTime, allowDiskUse, noCursorTimeout, readConcern | ✓ | `cases_crud.go:114` |
| B17 | count command (legacy) with query, skip and limit | ✓ | `cases_crud.go:120` |
| B18 | countDocuments with filter, skip and limit; estimatedDocumentCount | ✓ | `cases_crud.go:125` |
| B19 | distinct with filter and collation | ✓ | `cases_crud.go:132` |
| B33 | filter with a 10,000-element $in | ✓ | `cases_crud.go:254` |

### Update and replace (6)

updateOne / updateMany / replaceOne: every update operator, arrayFilters and positional operators, pipeline updates, upserts, hint and collation.

| ID | Case | Result | Source |
|---|---|:-:|---|
| B20 | update operators in sequence on one document | ✓ | `cases_crud.go:138` |
| B21 | updateMany with arrayFilters and positional operators | ✓ | `cases_crud.go:158` |
| B22 | update with an aggregation pipeline | ✓ | `cases_crud.go:167` |
| B23 | upsert inserts once, then matches | ✓ | `cases_crud.go:173` |
| B24 | replaceOne | ✓ | `cases_crud.go:180` |
| B29 | update with hint and collation | ✓ | `cases_crud.go:216` |

### Delete (1)

deleteOne / deleteMany, with collation.

| ID | Case | Result | Source |
|---|---|:-:|---|
| B25 | deleteOne and deleteMany, with collation | ✓ | `cases_crud.go:187` |

### findAndModify (3)

findOneAndUpdate / Replace / Delete: before and after documents, sort, projection, upsert.

| ID | Case | Result | Source |
|---|---|:-:|---|
| B26 | findOneAndUpdate: return before and after, sort, projection | ✓ | `cases_crud.go:196` |
| B27 | findOneAndReplace and findOneAndDelete | ✓ | `cases_crud.go:204` |
| B28 | findOneAndUpdate with upsert | ✓ | `cases_crud.go:210` |

### Read and write concerns (3)

Write concerns (w:1, majority, journaled, wtimeout), an unsatisfiable w, and unacknowledged writes (w:0, the OP_MSG moreToCome flag).

| ID | Case | Result | Source |
|---|---|:-:|---|
| B30 | write concerns: w:1, majority, journaled | ✓ | `cases_crud.go:222` |
| B31 | unsatisfiable write concern (w:5) is reported the same way | ✓ | `cases_crud.go:230` |
| B32 | unacknowledged writes (w:0) are applied and return no reply | ✓ | `cases_crud.go:234` |

### bulkWrite (7)

collection.bulkWrite: ordered and unordered, mixed operation types, partial failure, upserts, 45,000 operations, per-operation options, and the server 8.0 multi-namespace bulkWrite command.

| ID | Case | Result | Source |
|---|---|:-:|---|
| C01 | ordered bulk of inserts, updates, replace and deletes | ✓ | `cases_bulk_agg.go:20` |
| C02 | unordered bulk keeps going after a duplicate key | ✓ | `cases_bulk_agg.go:32` |
| C03 | ordered bulk stops at the first error | ✓ | `cases_bulk_agg.go:38` |
| C04 | bulk of 45,000 mixed operations | ✓ | `cases_bulk_agg.go:44` |
| C05 | bulk upserts report the upserted ids | ✓ | `cases_bulk_agg.go:57` |
| C06 | bulk models with arrayFilters, collation and hint | ✓ | `cases_bulk_agg.go:66` |
| C07 | bulkWrite command across namespaces (server 8.0+) | ✓ | `cases_bulk_agg.go:76` |

### Aggregation (17)

Aggregation stages and options: $group, $lookup, $facet, $bucket, $out, $merge, $unionWith, $graphLookup, $setWindowFields, large results with getMore, collation, hint, explain, views.

| ID | Case | Result | Source |
|---|---|:-:|---|
| D01 | $match, $group, $sort, $limit | ✓ | `cases_bulk_agg.go:97` |
| D02 | $project, $addFields, $unwind | ✓ | `cases_bulk_agg.go:100` |
| D03 | $lookup (localField and pipeline forms) | ✓ | `cases_bulk_agg.go:103` |
| D04 | $facet | ✓ | `cases_bulk_agg.go:109` |
| D05 | $bucket and $bucketAuto | ✓ | `cases_bulk_agg.go:112` |
| D06 | $count and $sortByCount | ✓ | `cases_bulk_agg.go:116` |
| D07 | $out writes a collection | ✓ | `cases_bulk_agg.go:119` |
| D08 | $merge with whenMatched and whenNotMatched | ✓ | `cases_bulk_agg.go:125` |
| D09 | $unionWith | ✓ | `cases_bulk_agg.go:133` |
| D10 | $graphLookup over a tree | ✓ | `cases_bulk_agg.go:136` |
| D11 | $setWindowFields (running total, rank) | ✓ | `cases_bulk_agg.go:143` |
| D12 | 20,000 results with batchSize 500 and allowDiskUse (getMore) | ✓ | `cases_bulk_agg.go:147` |
| D13 | aggregate with collation | ✓ | `cases_bulk_agg.go:159` |
| D14 | aggregate with hint and explain | ✓ | `cases_bulk_agg.go:162` |
| D15 | aggregate on a view | ✓ | `cases_bulk_agg.go:170` |
| D16 | expressions: $expr, $cond, $switch, $dateFromParts, $regexMatch | ✓ | `cases_bulk_agg.go:178` |
| D17 | $indexStats lists index names | ✓ | `cases_bulk_agg.go:185` |

### Cursors and getMore (9)

Cursor behaviour: batches, getMore, killCursors, unknown cursor ids, 40 cursors at once, tailable/awaitData cursors, change streams (collection and database level, resume).

| ID | Case | Result | Source |
|---|---|:-:|---|
| E01 | 1,000 documents in batches of 13 | ✓ | `cases_cursor_index_ddl.go:20` |
| E02 | killCursors, then getMore on the killed cursor | ✓ | `cases_cursor_index_ddl.go:26` |
| E03 | getMore with a cursor id that never existed | ✓ | `cases_cursor_index_ddl.go:37` |
| E04 | 40 cursors open at once on one client | ✓ | `cases_cursor_index_ddl.go:42` |
| E05 | find with limit larger than batchSize (getMore with a remaining limit) | ✓ | `cases_cursor_index_ddl.go:62` |
| E06 | tailable awaitData cursor on a capped collection | ✓ | `cases_cursor_index_ddl.go:68` |
| E07 | change stream: insert, update, replace, delete | ✓ | `cases_cursor_index_ddl.go:96` |
| E08 | change stream: resumeAfter a saved token, with a pipeline | ✓ | `cases_cursor_index_ddl.go:109` |
| E09 | change stream on the database sees two collections | ✓ | `cases_cursor_index_ddl.go:132` |

### Indexes (9)

createIndexes of every index type, conflicts, unique build failure, dropIndex, collMod (hide, TTL), plan selection, text and geospatial queries, listIndexes batches.

| ID | Case | Result | Source |
|---|---|:-:|---|
| F01 | createIndexes: compound, unique, partial, sparse, TTL, hashed, text, 2dsphere, wildcard, collation | ✓ | `cases_cursor_index_ddl.go:144` |
| F02 | conflicting index definitions are rejected | ✓ | `cases_cursor_index_ddl.go:162` |
| F03 | unique index build fails on duplicate data | ✓ | `cases_cursor_index_ddl.go:170` |
| F04 | dropIndex, dropIndexes, and dropping _id | ✓ | `cases_cursor_index_ddl.go:175` |
| F05 | hide an index and change a TTL with collMod | ✓ | `cases_cursor_index_ddl.go:184` |
| F06 | queries use the index they should (explain plan stages) | ✓ | `cases_cursor_index_ddl.go:192` |
| F07 | text search | ✓ | `cases_cursor_index_ddl.go:204` |
| F08 | geospatial queries on a 2dsphere index | ✓ | `cases_cursor_index_ddl.go:212` |
| F09 | listIndexes with a small batch size (getMore) | ✓ | `cases_cursor_index_ddl.go:226` |

### Collections, views and databases (10)

Collection and database management: validators, capped collections, views, rename, drop, dropDatabase, time series, default collation, clustered collections, unusual names.

| ID | Case | Result | Source |
|---|---|:-:|---|
| G01 | validators: reject, bypass, collMod | ✓ | `cases_cursor_index_ddl.go:244` |
| G02 | capped collection evicts the oldest documents | ✓ | `cases_cursor_index_ddl.go:258` |
| G03 | views: query, write attempt, collMod, drop | ✓ | `cases_cursor_index_ddl.go:272` |
| G04 | renameCollection with dropTarget | ✓ | `cases_cursor_index_ddl.go:286` |
| G05 | drop a collection, drop it again, create an existing one | ✓ | `cases_cursor_index_ddl.go:296` |
| G06 | dropDatabase, then use the database again | ✓ | `cases_cursor_index_ddl.go:304` |
| G07 | time series collection | ✓ | `cases_cursor_index_ddl.go:312` |
| G08 | collection with a default collation | ✓ | `cases_cursor_index_ddl.go:329` |
| G09 | clustered collection | ✓ | `cases_cursor_index_ddl.go:337` |
| G10 | collection names with dots, unicode and at the length limit | ✓ | `cases_cursor_index_ddl.go:345` |

### Multi-document transactions (20)

Multi-document transactions: commit, abort, errors, isolation, write conflicts and retries, bulkWrite, cursors, $lookup, snapshot and majority concerns, 10,000-insert transactions, 20 concurrent transactions, abandoned transactions, retryable writes.

| ID | Case | Result | Source |
|---|---|:-:|---|
| H01 | commit: inserts, update and delete across two collections | ✓ | `cases_txn.go:35` |
| H02 | abort leaves no trace | ✓ | `cases_txn.go:52` |
| H03 | an error inside a transaction aborts it | ✓ | `cases_txn.go:64` |
| H04 | isolation: not visible outside before the commit, visible after | ✓ | `cases_txn.go:76` |
| H05 | two transactions write the same document: WriteConflict | ✓ | `cases_txn.go:94` |
| H06 | WithTransaction retries after a transient WriteConflict | ✓ | `cases_txn.go:115` |
| H07 | bulkWrite inside a transaction | ✓ | `cases_txn.go:142` |
| H08 | a cursor with getMore inside a transaction | ✓ | `cases_txn.go:152` |
| H09 | aggregate with $lookup inside a transaction | ✓ | `cases_txn.go:164` |
| H10 | commitTransaction sent twice | ✓ | `cases_txn.go:178` |
| H11 | snapshot read concern and majority write concern | ✓ | `cases_txn.go:190` |
| H12 | 10,000 inserts in one transaction | ✓ | `cases_txn.go:204` |
| H13 | 20 concurrent transactions on different documents | ✓ | `cases_txn.go:218` |
| H14 | a transaction left open is aborted when the session ends | ✓ | `cases_txn.go:243` |
| H15 | a transaction creates a collection implicitly | ✓ | `cases_txn.go:259` |
| H16 | distinct is not allowed in a transaction | ✓ | `cases_txn.go:269` |
| H17 | one session runs a commit, an abort and a commit | ✓ | `cases_txn.go:280` |
| H18 | a transaction cannot use a secondary read preference | ✓ | `cases_txn.go:297` |
| H19 | 200 statements in one transaction see their own writes | ✓ | `cases_txn.go:305` |
| H20 | a retried retryable write (same lsid and txnNumber) is applied once | ✓ | `cases_txn.go:320` |

### Sessions and read preference (7)

Sessions and concerns: explicit sessions, read preference modes, read concern levels, retryWrites on and off, 200 sessions in a row, causal consistency, secondary reads.

| ID | Case | Result | Source |
|---|---|:-:|---|
| I01 | 100 operations in one explicit session; cluster time advances | ✓ | `cases_misc.go:30` |
| I02 | read preference modes on find (data replicated to every member first) | ✓ | `cases_misc.go:45` |
| I03 | read concern levels on find | ✓ | `cases_misc.go:77` |
| I04 | client with retryWrites on and off | ✓ | `cases_misc.go:89` |
| I05 | 200 sessions started and ended in a row | ✓ | `cases_misc.go:104` |
| I06 | causal consistency: read your write with secondaryPreferred | ✓ | `cases_misc.go:120` |
| I07 | a secondary read preference is served by a secondary | ◆ | `cases_misc.go:63` |

### BSON types (8)

Every BSON type, cross-type sort order, numeric promotion, unicode and locale sorting, field order, a 100,000-element array, null/missing/empty values.

| ID | Case | Result | Source |
|---|---|:-:|---|
| J01 | every BSON type survives a round trip | ✓ | `cases_misc.go:144` |
| J02 | sort order across BSON types | ✓ | `cases_misc.go:165` |
| J03 | numeric expressions: overflow to long, decimal, conversions | ✓ | `cases_misc.go:183` |
| J04 | unicode strings, regex and locale-aware sort | ✓ | `cases_misc.go:192` |
| J05 | field order is preserved | ✓ | `cases_misc.go:208` |
| J06 | a document with a 100,000-element array | ✓ | `cases_misc.go:213` |
| J07 | null, missing, empty values and $exists / $type queries | ✓ | `cases_misc.go:225` |
| J08 | numeric widths are kept (int32, int64, double) | ✓ | `cases_misc.go:235` |

### Protocol and large messages (6)

Connection and wire behaviour: compression, Stable API, 150 concurrent goroutines, 60 MB through message-size limits, unrecognized fields, malformed operators.

| ID | Case | Result | Source |
|---|---|:-:|---|
| K01 | client with snappy, zlib and zstd compression enabled | ✓ | `cases_misc.go:246` |
| K02 | Stable API v1 strict: allowed and disallowed commands | ✓ | `cases_misc.go:262` |
| K03 | 150 goroutines on a pool of 200 connections | ✓ | `cases_misc.go:279` |
| K04 | 60 MB written and read back in 1 MB documents (messages split at the size limit) | ✓ | `cases_misc.go:303` |
| K05 | a command with an unrecognized field | ✓ | `cases_misc.go:324` |
| K06 | malformed operators return the server's error | ✓ | `cases_misc.go:330` |

### Concurrency (4)

Many clients at once: 5,000 increments on one document, writers against readers, bank transfers in transactions, slow cursors against writers.

| ID | Case | Result | Source |
|---|---|:-:|---|
| L01 | 100 goroutines increment one counter 50 times each | ✓ | `cases_misc.go:340` |
| L02 | writers insert while readers scan with cursors | ✓ | `cases_misc.go:358` |
| L03 | bank transfers in transactions keep the total constant | ✓ | `cases_misc.go:390` |
| L04 | 50 slow cursors while 20 writers update the same collection | ✓ | `cases_misc.go:431` |

### GridFS (1)

GridFS upload, download, ranged read, list and delete.

| ID | Case | Result | Source |
|---|---|:-:|---|
| M01 | GridFS upload, download, list, delete (5 MB and a custom chunk size) | ✓ | `cases_misc.go:473` |

### Features gated by wire version (8)

Features a driver only enables when the server reports a high enough wire version: hint on delete / findAndModify, let variables, snapshot sessions, pre/post images, $documents.

| ID | Case | Result | Source |
|---|---|:-:|---|
| W01 | deleteMany and deleteOne with hint (wire version 9) | ✓ | `cases_wire.go:21` |
| W02 | findOneAndUpdate / findOneAndDelete with hint (wire version 9) | ✓ | `cases_wire.go:28` |
| W03 | find and aggregate with let variables (wire version 13) | ✓ | `cases_wire.go:35` |
| W04 | update and delete with let variables (wire version 13) | ✓ | `cases_wire.go:43` |
| W05 | snapshot session reads a consistent view (wire version 13) | ✓ | `cases_wire.go:49` |
| W06 | change stream with fullDocumentBeforeChange and expanded events (wire version 17) | ✓ | `cases_wire.go:65` |
| W07 | db.aggregate with $documents (wire version 14) | ✓ | `cases_wire.go:78` |
| W08 | aggregate with readConcern snapshot outside a transaction | ✓ | `cases_wire.go:82` |

Legend: ✓ PASS, ◆ KNOWN, ▲ WARN, ✕ FAIL, ! ERROR, – SKIP.

## Cases that are not a plain PASS

### I07: a secondary read preference is served by a secondary

**Documented difference:** the proxy answers this hello probe as the primary, so the probe cannot show which member serves a read; routing of reads to secondaries is covered by the replica set tests of the proxy

◆ KNOWN: result[1].servedByPrimary: false (direct) != true (proxy) (known difference: the proxy answers this hello probe as the primary, so the probe cannot show which member serves a read; routing of reads to secondaries is covered by the replica set tests of the proxy)

## Method

1. A case is a Go function that makes MongoDB calls through the official driver and returns what an application would observe.
2. The harness runs it twice with the same inputs: on a client connected to the server, and on a client connected to the proxy. Each side uses its own scratch database (`pc<run>_<case>_d` and `_p`), dropped before and after. The server behind both sides is the same, so any difference comes from the proxy.
3. Results and the final state of the database (documents, indexes, options, views) become ordered BSON trees. Values that change on every run are normalised: generated ids are numbered by first appearance, database names become `<db>`, and cursor ids, session ids, timestamps and transaction numbers are masked.
4. The trees are compared field by field, in order, and the first difference is printed with its path. A difference only in an error message is a WARN.

Checks on the harness itself:

* **Controls that must fail:** two cases built to differ (one in a returned value, one only in database state) both report FAIL (`-selftest`).
* **Noise floor:** run with the same server on both sides, every runnable case must PASS.

### Environment

| Server | Purpose |
|---|---|
| MongoDB Atlas 8.0.40, 3 nodes | The real target, through the proxy. The scratch databases of the run are dropped afterwards. |

## Not covered, and why

| Area | Reason |
|---|---|
| Authentication and TLS between application and proxy | Not part of this suite; the unit and integration tests and the driver matrix cover them. |
| Sharded clusters | Atlas M10 is a replica set. |
| Client-side field level encryption, Queryable Encryption | Needs a key vault and libmongocrypt. |
| Atlas Search and Vector Search | Needs Atlas and a search index. |
| `mapReduce`, `$where`, `$function`, `$accumulator` | Server-side JavaScript: deprecated and often disabled. |
| `maxTimeMS` expiry, TTL expiry, `transactionLifetimeLimitSeconds` | Needs a long or failure-injected run. |
| Failover or a proxy restart during a cursor, transaction or change stream | Needs fault injection; belongs in a resilience test. |
| Wire compression in use | The proxy's handshake reply does not offer it, so drivers do not use it (K01 shows the client still works). |
| Exhaust cursors and streaming `hello` | Not used by current drivers against a server that answers like the proxy does. |
| Performance overhead | Measured separately; see the test results. |

A run adds load to the cluster: about 150,000 inserted documents, one 60 MB write and about 150 connections, all in scratch databases.

## Reproduce

```
# a local server and proxy
cd tests/compat
COMPAT_DIRECT_URI='mongodb://localhost:27117/?replicaSet=rs0' go run . -proxy mongodb://127.0.0.1:27116/

# options: -only <regexp>  -skip <regexp>  -list  -v  -report file.json  -keep  -selftest  -catalog file.json

# Atlas, through a running proxy (the URI is read from the environment, never from a command line)
ATLAS_URI='mongodb+srv://...' bash run_atlas.sh mongodb://proxy-host:27016/

# rebuild both reports
go run . -catalog report/catalog.json && python3 report/gen_report.py
```

Files: [test-plan.md](test-plan.md) (the plan), [`tests/compat/`](../../tests/compat/) (the suite), [`tests/compat/results/`](../../tests/compat/results/) (the raw results behind the reports).

_Generated from `results/*.json`, the case catalogue and the test sources by `report/gen_report.py`._
