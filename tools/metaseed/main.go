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
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/aravindar37/mongodb-atlas-proxy/auth"
	"github.com/aravindar37/mongodb-atlas-proxy/metadata"
)

func main() {
	dbName := flag.String("db", metadata.DefaultDB, "database of the metadata store")
	proxies := flag.String("proxies", "proxy-1,proxy-2", "proxy ids that get a settings document of their own (empty: only the default)")
	apps := flag.Int("apps", 0, "create users app-0001 .. app-NNNN (password from META_USER_PASSWORD), each with the database app_NNNN")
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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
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
		for i := 1; i <= *apps; i++ {
			name, dbn := fmt.Sprintf("app-%04d", i), fmt.Sprintf("app_%04d", i)
			e, err := auth.NewEntry(pw, 0, []string{dbn})
			must(err)
			upsert(users, name, bson.M{"iterations": e.Iterations, "salt": e.Salt, "storedKey": e.StoredKey, "serverKey": e.ServerKey, "databases": e.Databases})
		}
		fmt.Printf("users: %d (app-0001 .. app-%04d)\n", *apps, *apps)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
