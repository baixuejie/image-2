package main

import (
	"context"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/baixuejie/image-2/internal/admin"
	"github.com/baixuejie/image-2/internal/api"
	"github.com/baixuejie/image-2/internal/callback"
	"github.com/baixuejie/image-2/internal/config"
	applog "github.com/baixuejie/image-2/internal/log"
	"github.com/baixuejie/image-2/internal/metrics"
	"github.com/baixuejie/image-2/internal/queue"
	"github.com/baixuejie/image-2/internal/retention"
	runtimecfg "github.com/baixuejie/image-2/internal/runtime"
	"github.com/baixuejie/image-2/internal/secret"
	"github.com/baixuejie/image-2/internal/storage/cachedtask"
	"github.com/baixuejie/image-2/internal/storage/localfile"
	mysqlrepo "github.com/baixuejie/image-2/internal/storage/mysql"
	"github.com/baixuejie/image-2/internal/storage/redisx"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/baixuejie/image-2/internal/upstream"
	"github.com/baixuejie/image-2/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	mainStream     = "image:queue"
	mainGroup      = "workers"
	callbackStream = "image:callback:queue"
	callbackGroup  = "callback-workers"
)

func main() {
	cfgPath := flag.String("config", "configs/config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		stderr("load config: " + err.Error())
		os.Exit(1)
	}
	logBuffer := admin.NewLogBuffer(1000)
	logger, err := applog.NewWithWriter(cfg.Log.Level, logBuffer)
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
	settingsRepo := mysqlrepo.NewSettingsRepo(db)
	settingsManager := runtimecfg.NewSettingsManager(runtimecfg.Defaults{
		UpstreamBaseURL:          cfg.Upstream.BaseURL,
		UpstreamConcurrencyLimit: cfg.Upstream.ConcurrencyLimit,
		ImageRetentionDays:       cfg.Storage.Local.RetentionDays,
	}, settingsRepo)
	taskRepo := mysqlrepo.NewTaskRepo(db)
	if cfg.Secret.Key != "" {
		raw, err := base64.StdEncoding.DecodeString(cfg.Secret.Key)
		if err != nil {
			logger.Fatal("decode IMAGE2_SECRET_KEY (base64)", zap.Error(err))
		}
		sealer, err := secret.NewAESGCM(raw)
		if err != nil {
			logger.Fatal("init aes-gcm sealer", zap.Error(err))
		}
		taskRepo = taskRepo.WithSealer(sealer)
		logger.Info("callback_secret encryption enabled", zap.Int("key_bytes", len(raw)))
	} else {
		logger.Warn("callback_secret stored in plaintext: set IMAGE2_SECRET_KEY (base64-encoded 16/24/32 bytes) for production")
	}
	fileRepo := mysqlrepo.NewFileRepo(db)
	producer := queue.NewProducer(rdb, mainStream)
	// Cached layer wraps taskRepo for everything except the callback sender,
	// which needs the live CallbackSecret (intentionally not cached).
	cachedTasks := cachedtask.New(taskRepo, rdb, cachedtask.DefaultTTL)
	svc := task.NewService(cachedTasks, producer).WithUpstreamKeys(apiKeyRepo)
	store := localfile.New(cfg.Storage.Local.BaseDir)
	upClient := upstream.NewManagedClient(settingsManager, cfg.Worker.UpstreamTimeout)
	processor := worker.NewProcessor(cachedTasks, fileRepo, store, upClient, cfg.Storage.Local.FileURLPrefix)
	processor.UpstreamKeys = apiKeyRepo
	processor.UpstreamLimit = upstream.NewDynamicLimiter(settingsManager)

	callbackProducer := queue.NewProducer(rdb, callbackStream)
	processor.CallbackEnq = callbackProducer

	callbackGuard := callback.NewValidator()
	callbackSender := callback.NewSender(taskRepo, &http.Client{Timeout: 10 * time.Second})
	callbackRetry := callback.NewRetryQueue(rdb)
	callbackSender.Retry = callbackRetry

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	apiHandler := api.NewServer(api.Deps{
		Registry:      reg,
		Metrics:       m,
		TaskService:   svc,
		TaskOwners:    cachedTasks,
		Files:         fileRepo,
		LocalFiles:    store,
		CallbackGuard: callbackGuard,
		FileRetention: settingsManager,
	})
	adminHandler := admin.New(admin.Config{
		Username:      cfg.Admin.Username,
		Password:      cfg.Admin.Password,
		SessionSecret: cfg.Admin.SessionSecret,
		StaticDir:     cfg.Admin.StaticDir,
	}, apiKeyRepo, logBuffer, runtimecfg.NewAdminSettingsAdapter(settingsManager))
	mux := http.NewServeMux()
	mux.Handle("/admin", adminHandler)
	mux.Handle("/admin/", adminHandler)
	mux.Handle("/admin/api/", adminHandler)
	mux.Handle("/", apiHandler)

	srv := &http.Server{
		Addr:         cfg.Server.Addr,
		Handler:      mux,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
	}

	retryMax := cfg.Worker.RetryMax
	if retryMax <= 0 {
		retryMax = 3
	}

	bootReaper := queue.NewReaper(rdb, mainStream, mainGroup, "boot-recover", 0)
	bootHandler := worker.ReaperHandler(cachedTasks, rdb, producer, mainStream, mainGroup, retryMax)
	bootCtx, bootCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := worker.BootRecover(bootCtx, rdb, cachedTasks, producer, bootReaper, mainStream, mainGroup, time.Now().Add(-24*time.Hour), bootHandler); err != nil {
		logger.Error("boot recover", zap.Error(err))
	}
	bootCancel()

	poolCtx, poolCancel := context.WithCancel(context.Background())
	defer poolCancel()
	pool := worker.NewPool(cfg.Worker.PoolSize, func() worker.Consumer {
		return queue.NewConsumer(rdb, mainStream, mainGroup)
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
	liveReaper := queue.NewReaper(rdb, mainStream, mainGroup, "reaper", minIdle)
	liveHandler := worker.ReaperHandler(cachedTasks, rdb, producer, mainStream, mainGroup, retryMax)
	go func() {
		logger.Info("reaper starting", zap.Duration("interval", reaperInterval), zap.Duration("min_idle", minIdle))
		if err := liveReaper.Run(reaperCtx, reaperInterval, liveHandler); err != nil {
			logger.Error("reaper exited", zap.Error(err))
		}
	}()

	retentionCtx, retentionCancel := context.WithCancel(context.Background())
	defer retentionCancel()
	retentionCleaner := &retention.Cleaner{
		Settings: settingsManager,
		Files:    fileRepo,
		Store:    store,
		Logger:   logger,
	}
	go func() {
		logger.Info("image retention cleaner starting", zap.Duration("interval", time.Hour))
		if err := retentionCleaner.Run(retentionCtx, time.Hour); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("image retention cleaner exited", zap.Error(err))
		}
	}()

	cbCtx, cbCancel := context.WithCancel(context.Background())
	defer cbCancel()
	cbPoolSize := cfg.Callback.PoolSize
	if cbPoolSize <= 0 {
		cbPoolSize = 4
	}
	cbConsumer := queue.NewConsumer(rdb, callbackStream, callbackGroup)
	if err := cbConsumer.EnsureGroup(cbCtx); err != nil {
		logger.Error("ensure callback group", zap.Error(err))
	}
	cbHandler := func(ctx context.Context, fields map[string]any) error {
		id, _ := fields["task_id"].(string)
		attempt := 1
		if raw, ok := fields["attempt"].(string); ok && raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				attempt = n
			}
		}
		return callbackSender.SendAttempt(ctx, id, attempt)
	}
	for i := 0; i < cbPoolSize; i++ {
		name := fmt.Sprintf("callback-%d", i)
		go func(consumerName string) {
			logger.Info("callback worker starting", zap.String("name", consumerName))
			if err := cbConsumer.RunWithFields(cbCtx, consumerName, cbHandler); err != nil {
				logger.Error("callback worker exited", zap.String("name", consumerName), zap.Error(err))
			}
		}(name)
	}

	cbDispatcher := callback.NewDispatcher(callbackRetry, callbackProducer)
	go func() {
		logger.Info("callback retry dispatcher starting", zap.Duration("tick", cbDispatcher.Tick))
		if err := cbDispatcher.Run(cbCtx); err != nil {
			logger.Error("callback retry dispatcher exited", zap.Error(err))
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

	cbCancel()
	retentionCancel()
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
