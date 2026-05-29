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

	retryMax := cfg.Worker.RetryMax
	if retryMax <= 0 {
		retryMax = 3
	}

	bootReaper := queue.NewReaper(rdb, "image:queue", "workers", "boot-recover", 0)
	bootHandler := worker.ReaperHandler(taskRepo, rdb, producer, "image:queue", "workers", retryMax)
	bootCtx, bootCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := worker.BootRecover(bootCtx, rdb, taskRepo, producer, bootReaper, "image:queue", "workers", time.Now().Add(-24*time.Hour), bootHandler); err != nil {
		logger.Error("boot recover", zap.Error(err))
	}
	bootCancel()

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

	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	defer reaperCancel()
	minIdle := cfg.Reaper.PELTimeout
	if minIdle <= 0 {
		minIdle = 15 * time.Minute
	}
	reaperInterval := cfg.Reaper.PELTimeout
	if reaperInterval <= 0 {
		reaperInterval = time.Minute
	}
	liveReaper := queue.NewReaper(rdb, "image:queue", "workers", "reaper", minIdle)
	liveHandler := worker.ReaperHandler(taskRepo, rdb, producer, "image:queue", "workers", retryMax)
	go func() {
		logger.Info("reaper starting", zap.Duration("interval", reaperInterval), zap.Duration("min_idle", minIdle))
		if err := liveReaper.Run(reaperCtx, reaperInterval, liveHandler); err != nil {
			logger.Error("reaper exited", zap.Error(err))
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

	reaperCancel()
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
