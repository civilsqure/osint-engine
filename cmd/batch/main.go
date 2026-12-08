package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"osint-engine/internal/config"
	"osint-engine/internal/control"
	"osint-engine/internal/modules"
	"osint-engine/internal/plugin"
	redisconsumer "osint-engine/internal/redis"
	"osint-engine/internal/worker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	redisOpts := &goredis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	}
	if cfg.RedisTLS {
		redisOpts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	rdb := goredis.NewClient(redisOpts)
	defer rdb.Close()

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		pingCancel()
		logger.Error("failed to connect to redis", "addr", cfg.RedisAddr, "error", err)
		os.Exit(1)
	}
	pingCancel()

	pool := worker.NewPool(cfg.WorkerCount, cfg.JobTimeout, logger)

	for _, mod := range []worker.Module{
		modules.NewEchoModule(logger),
		modules.NewHTTPFetchModule(cfg.HTTPTimeout, logger),
	} {
		if err := pool.RegisterModule(mod); err != nil {
			logger.Error("failed to register built-in module", "module", mod.Name(), "error", err)
			os.Exit(1)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pluginStore := plugin.NewRedisStore(rdb, cfg.PluginsKey)
	pluginMgr := plugin.NewManager(pool, pluginStore, cfg.HTTPTimeout, logger)
	if err := pluginMgr.Restore(ctx); err != nil {
		logger.Error("failed to restore plugins from redis", "error", err)
		os.Exit(1)
	}

	pool.Start(ctx)

	ctrlServer := control.NewServer(cfg.ControlAddr, cfg.AdminToken, pluginMgr, logger)
	go func() {
		if err := ctrlServer.Start(); err != nil {
			logger.Error("control server exited with error", "error", err)
			stop()
		}
	}()

	consumer := redisconsumer.NewConsumer(
		redisconsumer.NewClientAdapter(rdb),
		pool,
		redisconsumer.ConsumerOptions{
			PubSubChannel:     cfg.PubSubChannel,
			QueueKey:          cfg.QueueKey,
			ProcessingKey:     cfg.ProcessingKey,
			DLQKey:            cfg.DLQKey,
			DrainPollInterval: cfg.DrainPollInterval,
		},
		logger,
	)

	logger.Info("osint-engine batch started",
		"env", cfg.AppEnv,
		"pubsub_channel", cfg.PubSubChannel,
		"queue_key", cfg.QueueKey,
		"control_addr", cfg.ControlAddr,
		"workers", cfg.WorkerCount,
	)

	if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("consumer exited with error", "error", err)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := ctrlServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("control server shutdown error", "error", err)
	}

	pool.Shutdown()
	logger.Info("osint-engine batch exited cleanly")
}
