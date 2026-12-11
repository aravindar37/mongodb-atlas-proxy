// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package proxy

import (
	"fmt"
	"io"
	"net"
	"regexp"
	"runtime/debug"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/mongo"
	"github.com/aravindar37/mongodb-atlas-proxy/telemetry"
)

const unknownApp = "_unknown"

// Telemetry is what a proxy needs to attribute requests to applications and record them. A nil *Telemetry turns
// everything off.
type Telemetry struct {
	Rec *telemetry.Recorder

	// DBPattern maps a database name to an application when the client did not send an appName, for example
	// ^app_(\d+)$ with template app-$1. Optional.
	DBPattern  *regexp.Regexp
	DBTemplate string

	// StatsdAppTag adds an app:<name> tag to the existing StatsD metrics.
	StatsdAppTag bool
}

type connection struct {
	log    *zap.Logger
	statsd *statsd.Client

	address string
	conn    net.Conn
	kill    chan interface{}
	buffer  []byte

	mongoLookup MongoLookup
	dynamic     *Dynamic

	tel     *Telemetry
	cluster string
	appName string
	app     *telemetry.App
}

func handleConnection(log *zap.Logger, sd *statsd.Client, address string, conn net.Conn, mongoLookup MongoLookup, dynamic *Dynamic, kill chan interface{}, tel *Telemetry, cluster string) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("Connection crashed", zap.String("panic", fmt.Sprintf("%v", r)), zap.String("stack", string(debug.Stack())))
		}
	}()

	c := connection{
		log:    log,
		statsd: sd,

		address: address,
		conn:    conn,
		kill:    kill,

		mongoLookup: mongoLookup,
		dynamic:     dynamic,

		tel:     tel,
		cluster: cluster,
	}
	defer c.releaseApp()
	c.processMessages()
}

func (c *connection) processMessages() {
	for {
		err := c.handleMessage()
		if err != nil {
			if err != io.EOF {
				select {
				case <-c.kill:
					// ignore errors from force shutdown
				default:
					c.log.Error("Error handling message", zap.Error(err))
				}
			}
			return
		}
	}
}

func (c *connection) handleMessage() (err error) {
	var tags []string

	// The clock starts when the request arrives, not when we start waiting for it, so client idle time between
	// requests is not counted.
	var wm []byte
	var t0 time.Time
	if wm, t0, err = c.readWireMessage(); err != nil {
		return
	}
	reqBytes := len(wm)

	defer func() {
		tags := append(tags, fmt.Sprintf("success:%v", err == nil))
		_ = c.statsd.Timing("handle_message", time.Since(t0), tags, 1)
	}()

	var op mongo.Operation
	if op, err = mongo.Decode(wm); err != nil {
		return
	}

	isMaster := op.IsIsMaster()
	command, collection := op.CommandAndCollection()
	unacknowledged := op.Unacknowledged()

	// Telemetry: classify the request and work out which app it belongs to. A handshake is always looked at (it carries
	// the appName); other requests only while telemetry is collecting.
	var info mongo.RequestInfo
	tracking := false
	if c.tel != nil && (isMaster || c.tel.Rec.Enabled()) {
		info = mongo.Classify(op)
		c.identify(info)
		tracking = c.tel.Rec.Enabled()
	}

	tags = append(
		tags,
		fmt.Sprintf("request_op_code:%v", op.OpCode()),
		fmt.Sprintf("is_master:%v", isMaster),
		fmt.Sprintf("command:%s", string(command)),
		fmt.Sprintf("collection:%s", collection),
		fmt.Sprintf("unacknowledged:%v", unacknowledged),
	)
	if c.tel != nil && c.tel.StatsdAppTag && c.appName != "" {
		tags = append(tags, "app:"+c.appName)
	}
	c.log.Debug(
		"Request",
		zap.Int32("op_code", int32(op.OpCode())),
		zap.Bool("is_master", isMaster),
		zap.String("command", string(command)),
		zap.String("collection", collection),
		zap.Int("request_size", reqBytes),
	)

	req := &mongo.Message{
		Wm: wm,
		Op: op,
	}
	var res *mongo.Message
	if tracking {
		if c.app == nil {
			c.setApp(unknownApp)
		}
		began := c.tel.Rec.Begin(c.app)
		defer func() { c.finish(info, req, res, began, isMaster, err, t0, reqBytes) }()
	}
	if res, err = c.roundTrip(req, isMaster, tags); err != nil {
		return
	}

	if unacknowledged {
		c.log.Debug("Unacknowledged request")
		return
	}

	tags = append(
		tags,
		fmt.Sprintf("response_op_code:%v", res.Op.OpCode()),
	)

	if _, err = c.conn.Write(res.Wm); err != nil {
		return
	}

	c.log.Debug(
		"Response",
		zap.Int32("op_code", int32(res.Op.OpCode())),
		zap.Int("response_size", len(res.Wm)),
	)
	return
}

// identify attaches the connection to an app: the appName of a handshake wins, then the database name pattern.
func (c *connection) identify(info mongo.RequestInfo) {
	if info.AppName != "" {
		c.setApp(info.AppName)
		return
	}
	if (c.appName == "" || c.appName == unknownApp) && c.tel.DBPattern != nil && info.DB != "" {
		if m := c.tel.DBPattern.FindStringSubmatchIndex(info.DB); m != nil {
			c.setApp(string(c.tel.DBPattern.ExpandString(nil, c.tel.DBTemplate, info.DB, m)))
		}
	}
}

func (c *connection) setApp(name string) {
	if c.app != nil && c.appName == name {
		return
	}
	if c.app != nil {
		c.app.ConnClose()
	}
	c.appName = name
	c.app = c.tel.Rec.App(c.cluster, name)
	c.app.ConnOpen()
}

func (c *connection) releaseApp() {
	if c.app != nil {
		c.app.ConnClose()
		c.app = nil
	}
}

// finish hands a completed request to telemetry.
func (c *connection) finish(info mongo.RequestInfo, req, res *mongo.Message, began, local bool, err error, t0 time.Time, reqBytes int) {
	o := telemetry.Obs{
		Command: info.Command, Class: string(info.Class), DB: info.DB, Collection: info.Collection,
		OK: err == nil && !req.Meta.Failed, ErrCode: req.Meta.ErrCode,
		Total: time.Since(t0), Upstream: req.Meta.Upstream, Wait: req.Meta.Wait, Role: req.Meta.Role,
		BytesIn: reqBytes, Docs: info.Docs,
	}
	if local { // the proxy answered an isMaster itself
		o.Role, o.Upstream, o.Wait = "local", 0, 0
	}
	if err != nil && o.ErrCode == 0 {
		o.ErrCode = -1
	}
	if res != nil {
		o.BytesOut = len(res.Wm)
	}
	c.tel.Rec.Finish(c.app, began, o)
}

// readWireMessage reads one message and returns when its first bytes arrived.
func (c *connection) readWireMessage() ([]byte, time.Time, error) {
	var sizeBuf [4]byte

	_, err := io.ReadFull(c.conn, sizeBuf[:])
	if err != nil {
		return nil, time.Time{}, err
	}
	arrived := time.Now()

	// read the length as an int32
	size := (int32(sizeBuf[0])) | (int32(sizeBuf[1]) << 8) | (int32(sizeBuf[2]) << 16) | (int32(sizeBuf[3]) << 24)
	if int(size) > cap(c.buffer) {
		c.buffer = make([]byte, 0, size)
	}

	buffer := c.buffer[:size]
	copy(buffer, sizeBuf[:])

	_, err = io.ReadFull(c.conn, buffer[4:])
	if err != nil {
		return nil, time.Time{}, err
	}

	return buffer, arrived, nil
}

func (c *connection) roundTrip(msg *mongo.Message, isMaster bool, tags []string) (*mongo.Message, error) {
	dynamic := c.dynamic.ForAddress(c.address)
	if dynamic.DisableWrites {
		command, _ := msg.Op.CommandAndCollection()
		if mongo.IsWrite(command) {
			return nil, fmt.Errorf("writes are disabled for address: %s", c.address)
		}
	}

	redirectTo := dynamic.RedirectTo
	if redirectTo == "" {
		redirectTo = c.address
	}
	client := c.mongoLookup(redirectTo)
	if client == nil {
		return nil, fmt.Errorf("mongo client not found for address: %s", c.address)
	}

	if isMaster {
		c.log.Debug("Non-proxied ismaster response", zap.Int32("request_id", msg.Op.RequestID()))
		return mongo.IsMasterResponse(msg.Op, client.Description())
	}

	return client.RoundTrip(msg, tags)
}
