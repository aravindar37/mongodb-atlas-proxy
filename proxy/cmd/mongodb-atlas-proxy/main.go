// This file is derived from mongobetween (https://github.com/coinbase/mongobetween), licensed under the Apache
// License, Version 2.0. It has been modified by the mongodb-atlas-proxy authors; see NOTICE for a summary of the changes.

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/aravindar37/mongodb-atlas-proxy/proxy/config"
)

func main() {
	// "hash-password" turns a password into a users-file entry for -auth-users; it does not start the proxy
	if len(os.Args) > 1 && os.Args[1] == "hash-password" {
		os.Exit(config.RunHashPassword(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}
	c := config.ParseFlags()
	run(c)
}

func run(config *config.Config) {
	proxies, err := config.Proxies(config.Logger())
	log := config.Logger()

	if err != nil {
		log.Fatal("Startup error", zap.Error(err))
	}

	stopTelemetry, err := config.StartTelemetry(log)
	if err != nil {
		log.Fatal("Startup error", zap.Error(err))
	}

	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		stopTelemetry() // writes the last telemetry window
	}()

	for _, p := range proxies {
		p := p
		wg.Add(1)
		go func() {
			err := p.Run()
			if err != nil {
				log.Error("Error", zap.Error(err))
			}
			wg.Done()
		}()
	}

	shutdown := func() {
		for _, p := range proxies {
			p.Shutdown()
		}
	}
	kill := func() {
		for _, p := range proxies {
			p.Kill()
		}
	}
	shutdownOnSignal(log, shutdown, kill)
	reloadOnSignal(log, config.Reload)

	log.Info("Running")
}

// reloadOnSignal reads the configuration sources again (the dynamic file or URL, the users file, the metadata store) every
// time the process gets SIGHUP.
func reloadOnSignal(log *zap.Logger, reload func(context.Context) (map[string]string, error)) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGHUP)
	go func() {
		for range c {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			res, err := reload(ctx)
			cancel()
			if err != nil {
				log.Error("Reload on SIGHUP", zap.Any("sources", res), zap.Error(err))
			} else {
				log.Info("Reload on SIGHUP", zap.Any("sources", res))
			}
		}
	}()
}

func shutdownOnSignal(log *zap.Logger, shutdownFunc func(), killFunc func()) {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	go func() {
		shutdownAttempted := false
		for sig := range c {
			log.Info("Signal", zap.String("signal", sig.String()))

			if !shutdownAttempted {
				log.Info("Shutting down")
				go shutdownFunc()
				shutdownAttempted = true

				if sig == os.Interrupt {
					time.AfterFunc(1*time.Second, func() {
						fmt.Println("Ctrl-C again to kill incoming connections")
					})
				}
			} else if sig == os.Interrupt {
				log.Warn("Terminating")
				_ = log.Sync() // #nosec
				killFunc()
			}
		}
	}()
}
