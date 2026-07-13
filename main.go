package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"ucloud-exporter/client"
	"ucloud-exporter/collector"
	"ucloud-exporter/config"
	"ucloud-exporter/poller"
)

func main() {
	configPath := flag.String("config", "config.toml", "config file path")
	port := flag.String("p", "", "server listen port (overrides config file)")
	flag.Parse()

	// 加载配置
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("[FATAL] load config: %v", err)
	}

	// 命令行端口参数覆盖配置文件
	if *port != "" {
		cfg.Server.Listen = ":" + *port
	}

	log.Printf("[INFO] config loaded: endpoint=%s, scrape_items=%d, credential=%s",
		cfg.CloudWatch.Endpoint, len(cfg.Scrape), cfg.Credential.String())

	// 创建客户端
	cli, err := client.NewClient(
		cfg.CloudWatch.Endpoint,
		cfg.Credential.PublicKey,
		cfg.Credential.PrivateKey,
		cfg.CloudWatch.TimeoutMs,
	)
	if err != nil {
		log.Fatalf("[FATAL] create client: %v", err)
	}

	// 创建存储和轮询器
	store := poller.NewStore()
	poll := poller.NewPoller(cli, store, cfg.Scrape, cfg.Credential.ProjectId, cfg.Credential.Region, cfg.Poller.StaleMultiplier, cfg.CloudWatch.Concurrency)

	// 启动后台轮询
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	poll.Start(ctx)
	log.Printf("[INFO] poller started with %d scrape items", len(cfg.Scrape))

	// 注册 Prometheus Collector
	ucCollector := collector.NewUCloudCollector(store)
	prometheus.MustRegister(ucCollector)
	log.Printf("[INFO] prometheus collector registered")

	// 启动 HTTP server
	http.Handle(cfg.Server.MetricsPath, promhttp.Handler())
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
		log.Printf("[INFO] shutting down...")
		cancel()
		poll.Stop()
		ctx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := server.Shutdown(ctx); err != nil {
			log.Printf("[ERROR] server shutdown: %v", err)
		}
	}()

	log.Printf("[INFO] server listening on %s%s", cfg.Server.Listen, cfg.Server.MetricsPath)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("[FATAL] server error: %v", err)
	}

	log.Printf("[INFO] exporter stopped")
}
