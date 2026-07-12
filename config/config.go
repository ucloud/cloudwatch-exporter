package config

import (
	"fmt"
	"os"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Server   ServerConfig   `toml:"server"`
	FlameAPI FlameAPIConfig `toml:"flame_api"`
	Poller   PollerConfig   `toml:"poller"`
	Tenant   TenantConfig   `toml:"tenant"`
	Scrape   []ScrapeItem   `toml:"scrape"`
}

type ServerConfig struct {
	Listen      string `toml:"listen"`
	MetricsPath string `toml:"metrics_path"`
}

type FlameAPIConfig struct {
	Endpoint    string `toml:"endpoint"`
	TimeoutMs   int    `toml:"timeout_ms"`
	ReqBatchMax int    `toml:"req_batch_max"`
	Concurrency int    `toml:"concurrency"`
	PublicKey   string `toml:"public_key"`
	PrivateKey  string `toml:"private_key"`
}

type PollerConfig struct {
	IntervalSec     int `toml:"interval_sec"`
	StaleMultiplier int `toml:"stale_multiplier"`
}

type TenantConfig struct {
	CompanyId int64  `toml:"company_id"`
	ProjectId string `toml:"project_id"`
	AzGroup   int64  `toml:"az_group"`
}

type ScrapeItem struct {
	ProductKey      string              `toml:"product_key"`
	ResourceIds     []string            `toml:"resource_ids"`
	Metrics         []string            `toml:"metrics"`
	Tags            map[string][]string `toml:"tags"`
	PollIntervalSec int                 `toml:"poll_interval_sec"`
}

// Load 从文件加载配置，应用默认值并校验
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	var cfg Config
	if err := toml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse toml: %w", err)
	}

	// 应用默认值
	if cfg.Server.Listen == "" {
		cfg.Server.Listen = ":9105"
	}
	if cfg.Server.MetricsPath == "" {
		cfg.Server.MetricsPath = "/metrics"
	}
	if cfg.FlameAPI.TimeoutMs == 0 {
		cfg.FlameAPI.TimeoutMs = 8000
	}
	if cfg.FlameAPI.ReqBatchMax == 0 {
		cfg.FlameAPI.ReqBatchMax = 50
	}
	if cfg.FlameAPI.Concurrency == 0 {
		cfg.FlameAPI.Concurrency = 4
	}
	if cfg.Poller.IntervalSec == 0 {
		cfg.Poller.IntervalSec = 60
	}
	if cfg.Poller.StaleMultiplier == 0 {
		cfg.Poller.StaleMultiplier = 3
	}

	// 补齐 ScrapeItem 的 poll_interval_sec
	for i := range cfg.Scrape {
		if cfg.Scrape[i].PollIntervalSec == 0 {
			cfg.Scrape[i].PollIntervalSec = cfg.Poller.IntervalSec
		}
	}

	// 校验
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return &cfg, nil
}

// Validate 校验配置完整性，失败时 fail-fast
func (c *Config) Validate() error {
	if c.FlameAPI.Endpoint == "" {
		return fmt.Errorf("flame_api.endpoint is required")
	}
	if c.FlameAPI.PublicKey == "" {
		return fmt.Errorf("flame_api.public_key is required")
	}
	if c.FlameAPI.PrivateKey == "" {
		return fmt.Errorf("flame_api.private_key is required")
	}
	if c.FlameAPI.ReqBatchMax <= 0 {
		return fmt.Errorf("flame_api.req_batch_max must be > 0")
	}
	if c.Tenant.CompanyId <= 0 {
		return fmt.Errorf("tenant.company_id must be > 0")
	}
	if c.Tenant.ProjectId == "" {
		return fmt.Errorf("tenant.project_id is required")
	}
	if len(c.Scrape) == 0 {
		return fmt.Errorf("at least one [[scrape]] entry is required")
	}

	for i, item := range c.Scrape {
		if item.ProductKey == "" {
			return fmt.Errorf("scrape[%d].product_key is required", i)
		}
		if len(item.ResourceIds) == 0 {
			return fmt.Errorf("scrape[%d].resource_ids is required", i)
		}
		if len(item.Metrics) == 0 {
			return fmt.Errorf("scrape[%d].metrics is required", i)
		}
	}

	return nil
}
