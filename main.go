package main

import (
	"context"
	"flag"
	stdlog "log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/client"
	"cloudwatch-exporter/collector"
	"cloudwatch-exporter/config"
	cloudlog "cloudwatch-exporter/pkg/log"
	"cloudwatch-exporter/poller"
)

func main() {
	configPath := flag.String("c", "config.toml", "config file path")
	port := flag.String("p", "", "server listen port (overrides config file)")
	flag.Parse()

	// 加载配置
	cfg, err := config.Load(*configPath)
	if err != nil {
		stdlog.Fatalf("[FATAL] load config: %v", err)
	}

	// 初始化日志（必须在配置加载之后）
	cloudlog.New(cfg.Log)

	// 命令行端口参数覆盖配置文件
	if *port != "" {
		cfg.Server.Listen = ":" + *port
	}

	cloudlog.Log().Infof("config loaded: endpoint=%s, scrape_items=%d, credential=%s",
		cfg.DataSource.Endpoint, len(cfg.Scrape), cfg.Credential.String())

	// 创建客户端
	cli, err := client.NewClient(
		cfg.DataSource.Endpoint,
		cfg.Credential.PublicKey,
		cfg.Credential.PrivateKey,
		cfg.DataSource.TimeoutMs,
		cloudlog.Log(),
	)
	if err != nil {
		cloudlog.Log().Fatalf("create client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 元数据缓存：按依赖顺序首次同步，随后定期同步；首次拿不到指标定义直接启动失败
	meta := cache.New(cli, cfg, cloudlog.Log())
	if err := meta.Init(ctx); err != nil {
		cloudlog.Log().Fatalf("init metadata cache: %v", err)
	}
	meta.Start(ctx)
	defer meta.Stop()

	// 创建存储和采集器
	store := poller.NewStore()
	poll := poller.NewPoller(cli, meta, store, cfg, cloudlog.Log())

	// 启动后台轮询
	poll.Start(ctx)
	cloudlog.Log().Infof("poller started with %d scrape items", len(cfg.Scrape))

	// 注册 CloudWatch 指标到独立 registry
	ucCollector := collector.NewUCloudCollector(store)
	cloudwatchRegistry := prometheus.NewRegistry()
	cloudwatchRegistry.MustRegister(ucCollector)
	cloudlog.Log().Infof("cloudwatch collector registered")

	// 启动 HTTP server
	// /metrics: CloudWatch 采集指标（独立 registry）
	http.Handle(cfg.Server.MetricsPath, promhttp.HandlerFor(cloudwatchRegistry, promhttp.HandlerOpts{}))
	// /self/metrics: 自监控指标（进程、Go runtime 等，使用默认 registry）
	http.Handle("/self/metrics", promhttp.Handler())
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	server := &http.Server{
		Addr:         cfg.Server.Listen,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// 优雅退出
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		cloudlog.Log().Infof("shutting down...")
		cancel()
		poll.Stop()
		ctx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := server.Shutdown(ctx); err != nil {
			cloudlog.Log().Errorf("server shutdown: %v", err)
		}
	}()

	cloudlog.Log().Infof("server listening on %s%s (metrics) and %s/self/metrics (self-monitoring)", cfg.Server.Listen, cfg.Server.MetricsPath, cfg.Server.Listen)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		cloudlog.Log().Fatalf("server error: %v", err)
	}

	cloudlog.Log().Infof("exporter stopped")
}
