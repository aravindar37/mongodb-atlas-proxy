package mongo

import (
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/x/mongo/driver"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/lruttl"
)

// on a 64-bit machine, 1 million cursors uses around 480mb of memory
const maxCursors = 1024 * 1024

// one day expiry
const cursorExpiry = 24 * time.Hour

type cursorCache struct {
	c *lruttl.Cache
}

func newCursorCache() *cursorCache {
	return &cursorCache{
		c: lruttl.New(maxCursors, cursorExpiry),
	}
}

func (c *cursorCache) count() int {
	return c.c.Len()
}

func (c *cursorCache) peek(cursorID int64, db, collection string) (server driver.Server, ok bool) {

	v, ok := c.c.Peek(buildKey(cursorID, db, collection))
	if !ok {
		return
	}
	return v.(driver.Server), true
}

func (c *cursorCache) add(cursorID int64, db, collection string, server driver.Server) {
	c.c.Add(buildKey(cursorID, db, collection), server)
}

func (c *cursorCache) remove(cursorID int64, db, collection string) {
	c.c.Remove(buildKey(cursorID, db, collection))
}

// buildKey names a cursor. Cursor ids are only unique on one server, and with reads on secondaries a cluster has several;
// two apps may also use the same collection name, so the database is part of the key.
func buildKey(cursorID int64, db, collection string) string {
	return fmt.Sprintf("%d-%s.%s", cursorID, db, collection)
}
