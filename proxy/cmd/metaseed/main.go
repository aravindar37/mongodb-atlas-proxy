// metaseed fills the metadata store (see package metadata) with settings and users, or shows what it holds. It is
// idempotent: documents are replaced by _id. The connection string and the users' password come from the environment, so
// that neither is on a command line:
//
//	META_URI=mongodb+srv://... META_USER_PASSWORD=... metaseed -proxies proxy-1,proxy-2 -apps 500
//	META_URI=... metaseed -show
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/proxy/metadata"
)

func main() {
	dbName := flag.String("db", metadata.DefaultDB, "database of the metadata store")
	proxies := flag.String("proxies", "proxy-1,proxy-2", "proxy ids that get a settings document of their own (empty: only the default)")
	apps := flag.Int("apps", 0, "create users app-0001 .. app-NNNN (password from META_USER_PASSWORD), each with the database app_NNNN; the last number is -from + apps - 1")
	from := flag.Int("from", 1, "number of the first user created by -apps")
	userPrefix := flag.String("user-prefix", "app-", "user names are this prefix and the number")
	dbPrefix := flag.String("db-prefix", "app_", "database names are this prefix and the number")
	digits := flag.Int("digits", 4, "digits of the number in the names")
	workers := flag.Int("workers", 8, "parallel workers hashing passwords for -apps")
	defaults := flag.String("default", "", "JSON file with the settings of the default document (default: observe-mode throttle, latency telemetry)")
	version := flag.Int64("version", 1, "version written into the settings documents")
	disable := flag.String("disable", "", "set disabled=true on this user (it cannot log in at the next read) and exit")
	enable := flag.String("enable", "", "remove disabled from this user and exit")
	show := flag.Bool("show", false, "print the settings documents and the list of users, then exit")
	flag.Parse()

	uri := os.Getenv("META_URI")
	if uri == "" {
		fmt.Fprintln(os.Stderr, "META_URI is not set")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri).SetAppName("metaseed"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	defer func() { _ = client.Disconnect(ctx) }()
	db := client.Database(*dbName)

	if *disable != "" || *enable != "" {
		users := db.Collection(metadata.UsersCollection)
		if *disable != "" {
			r, err := users.UpdateOne(ctx, bson.D{{Key: "_id", Value: *disable}}, bson.D{{Key: "$set", Value: bson.D{{Key: "disabled", Value: true}}}})
			must(err)
			fmt.Println("disabled", *disable, "matched", r.MatchedCount)
		}
		if *enable != "" {
			r, err := users.UpdateOne(ctx, bson.D{{Key: "_id", Value: *enable}}, bson.D{{Key: "$unset", Value: bson.D{{Key: "disabled", Value: ""}}}})
			must(err)
			fmt.Println("enabled", *enable, "matched", r.MatchedCount)
		}
		return
	}

	if *show {
		cur, err := db.Collection(metadata.SettingsCollection).Find(ctx, bson.D{})
		must(err)
		var docs []bson.Raw
		must(cur.All(ctx, &docs))
		for _, d := range docs {
			fmt.Println(d.String())
		}
		n, err := db.Collection(metadata.UsersCollection).CountDocuments(ctx, bson.D{})
		must(err)
		fmt.Printf("%d users\n", n)
		return
	}

	settings := bson.M{
		"throttle":  bson.M{"enabled": true, "enforce": false, "default": bson.M{"ops_per_sec": 100, "burst": 200, "mode": "reject"}},
		"Telemetry": bson.M{"Enabled": true, "Level": "latency"},
	}
	if *defaults != "" {
		b, err := os.ReadFile(*defaults)
		must(err)
		var m map[string]any
		must(json.Unmarshal(b, &m))
		settings = bson.M(m)
	}
	set := db.Collection(metadata.SettingsCollection)
	upsert := func(c *mongo.Collection, id string, doc bson.M) {
		doc["_id"] = id
		_, err := c.ReplaceOne(ctx, bson.D{{Key: "_id", Value: id}}, doc, options.Replace().SetUpsert(true))
		must(err)
	}
	def := bson.M{"version": *version, "updatedAt": time.Now().UTC(), "comment": "shared defaults"}
	for k, v := range settings {
		def[k] = v
	}
	upsert(set, metadata.DefaultID, def)
	fmt.Println("settings: default")
	for _, id := range strings.Split(*proxies, ",") {
		if id = strings.TrimSpace(id); id != "" {
			upsert(set, id, bson.M{"version": *version, "updatedAt": time.Now().UTC(), "comment": "no overrides: takes the defaults"})
			fmt.Println("settings:", id)
		}
	}

	if *apps > 0 {
		pw := os.Getenv("META_USER_PASSWORD")
		if pw == "" {
			fmt.Fprintln(os.Stderr, "META_USER_PASSWORD is not set")
			os.Exit(2)
		}
		users := db.Collection(metadata.UsersCollection)
		last := *from + *apps - 1
		jobs := make(chan [2]int)
		var wg sync.WaitGroup
		var done atomic.Int64
		for w := 0; w < *workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for r := range jobs {
					var models []mongo.WriteModel
					for i := r[0]; i <= r[1]; i++ {
						name, dbn := fmt.Sprintf("%s%0*d", *userPrefix, *digits, i), fmt.Sprintf("%s%0*d", *dbPrefix, *digits, i)
						e, err := auth.NewEntry(pw, 0, []string{dbn})
						must(err)
						models = append(models, mongo.NewReplaceOneModel().SetFilter(bson.D{{Key: "_id", Value: name}}).SetUpsert(true).SetReplacement(
							bson.M{"_id": name, "iterations": e.Iterations, "salt": e.Salt, "storedKey": e.StoredKey, "serverKey": e.ServerKey, "databases": e.Databases}))
					}
					_, err := users.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
					must(err)
					if n := done.Add(int64(len(models))); n%2000 < int64(len(models)) {
						fmt.Printf("  %d users written\n", n)
					}
				}
			}()
		}
		for lo := *from; lo <= last; lo += 250 {
			hi := lo + 249
			if hi > last {
				hi = last
			}
			jobs <- [2]int{lo, hi}
		}
		close(jobs)
		wg.Wait()
		fmt.Printf("users: %d (%s%0*d .. %s%0*d)\n", *apps, *userPrefix, *digits, *from, *userPrefix, *digits, last)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
