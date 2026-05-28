package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/config"
	applog "github.com/baixuejie/image-2/internal/log"
	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/queue"
	"github.com/baixuejie/image-2/internal/ratelimit"
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		stderr("load config: " + err.Error())
		os.Exit(1)
	}
	logger, err := applog.New(cfg.Log.Level)
	if err != nil {
		stderr("init logger: " + err.Error())
		os.Exit(1)
	}
	defer logger.Sync()

	db, err := mysqlrepo.Open(cfg.MySQL.DSN, cfg.MySQL.MaxOpenConns, cfg.MySQL.MaxIdleConns)
	if err != nil {
		logger.Fatal("open mysql", zap.Error(err))
	}
	defer db.Close()

	rdb, err := redisx.New(redisx.Config{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB})
	if err != nil {
		logger.Fatal("open redis", zap.Error(err))
	}
	defer rdb.Close()

	apiKeyRepo := mysqlrepo.NewAPIKeyRepo(db, time.Minute)
	taskRepo := mysqlrepo.NewTaskRepo(db)
	fileRepo := mysqlrepo.NewFileRepo(db)
	limiter := ratelimit.New(rdb)
	producer := queue.NewProducer(rdb, "image:queue")
	svc := task.NewService(taskRepo, producer)
	store := localfile.New(cfg.Storage.Local.BaseDir)
	upClient := upstream.New(cfg.Upstream.BaseURL, cfg.Upstream.APIKey, cfg.Worker.UpstreamTimeout)
	processor := worker.NewProcessor(taskRepo, fileRepo, store, upClient, cfg.Storage.Local.FileURLPrefix)

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	handler := api.NewServer(api.Deps{
		Registry:    reg,
		Metrics:     m,
		APIKeys:     apiKeyRepo,
		RateLimiter: limiter,
		TaskService: svc,
		Files:       fileRepo,
		LocalFiles:  store,
	})

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      handler,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	pool := worker.NewPool(cfg.Worker.PoolSize, func() worker.Consumer {
		return queue.NewConsumer(rdb, "image:queue", "workers")
	}, func(ctx context.Context, taskID string) error {
		return processor.Process(ctx, task.TaskID(taskID))
	})
	go func() {
		logger.Info("worker pool starting", zap.Int("size", cfg.Worker.PoolSize))
		if err := pool.Start(poolCtx); err != nil {
			logger.Error("worker pool exited", zap.Error(err))
		}
	}()

	go func() {
		logger.Info("http server starting", zap.String("addr", cfg.Server.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal("http server failed", zap.Error(err))
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down")

	poolCancel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server shutdown", zap.Error(err))
	}
}

func stderr(s string) {
	_, _ = os.Stderr.WriteString(s + "\n")
}
