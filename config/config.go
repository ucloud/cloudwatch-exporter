package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Server      ServerConfig      `toml:"server"`
	CloudWatch  CloudWatchConfig  `toml:"cloudwatch"`
	Poller      PollerConfig      `toml:"poller"`
	Credential  CredentialConfig  `toml:"credential"`
	Scrape      []ScrapeItem      `toml:"scrape"`
}

type ServerConfig struct {
	Listen      string `toml:"listen"`
	MetricsPath string `toml:"metrics_path"`
}

type CloudWatchConfig struct {
	Endpoint    string `toml:"endpoint"`
	TimeoutMs   int    `toml:"timeout_ms"`
	Concurrency int    `toml:"concurrency"`
}

type PollerConfig struct {
	IntervalSec     int `toml:"interval_sec"`
	StaleMultiplier int `toml:"stale_multiplier"`
}

type CredentialConfig struct {
	PublicKey  string `toml:"public_key"`
	PrivateKey string `toml:"private_key"`
	ProjectId  string `toml:"project_id"`
	Region     string `toml:"region"`
}

// String 实现安全的字符串输出，遮蔽敏感凭证
func (c CredentialConfig) String() string {
	publicKeyMask := "***"
	if len(c.PublicKey) > 4 {
		publicKeyMask = c.PublicKey[:4] + "***"
	}
	return fmt.Sprintf("ProjectId=%s, Region=%s, PublicKey=%s, PrivateKey=***",
		c.ProjectId, c.Region, publicKeyMask)
}

// MarshalJSON 实现 JSON 序列化时遮蔽敏感字段
func (c CredentialConfig) MarshalJSON() ([]byte, error) {
	type credential CredentialConfig
	cn := credential{
		PublicKey:  "[REDACTED]",
		PrivateKey: "[REDACTED]",
		ProjectId:  c.ProjectId,
		Region:     c.Region,
	}
	return json.Marshal(cn)
}

type ScrapeItem struct {
	ProductKey      string              `toml:"product_key"`
	ResourceIds     []string            `toml:"resource_ids"`
	Metrics         []string            `toml:"metrics"`
	AllMetrics      bool                `toml:"all_metrics"`
	Tags            map[string][]string `toml:"tags"`
	PollIntervalSec int                 `toml:"poll_interval_sec"`
	ProjectId       string              `toml:"project_id"`
	Region          string              `toml:"region"`
}

// GetProjectId 返回 scrape 的 project_id，没有则回退到全局
func (s *ScrapeItem) GetProjectId(global string) string {
	if s.ProjectId != "" {
		return s.ProjectId
	}
	return global
}

// GetRegion 返回 scrape 的 region，没有则回退到全局
func (s *ScrapeItem) GetRegion(global string) string {
	if s.Region != "" {
		return s.Region
	}
	return global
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
	if cfg.CloudWatch.TimeoutMs == 0 {
		cfg.CloudWatch.TimeoutMs = 8000
	}
	if cfg.CloudWatch.Concurrency == 0 {
		cfg.CloudWatch.Concurrency = 20
	}
	// 限制 concurrency 最大值为 20（CloudWatch API 限制）
	if cfg.CloudWatch.Concurrency > 20 {
		cfg.CloudWatch.Concurrency = 20
	}
	if cfg.Poller.IntervalSec == 0 {
		cfg.Poller.IntervalSec = 60
	}
	if cfg.Poller.StaleMultiplier == 0 {
		cfg.Poller.StaleMultiplier = 3
	}

	// 环境变量覆盖凭证
	if pubKey := os.Getenv("UCLOUD_PUBLIC_KEY"); pubKey != "" {
		cfg.Credential.PublicKey = pubKey
	}
	if privKey := os.Getenv("UCLOUD_PRIVATE_KEY"); privKey != "" {
		cfg.Credential.PrivateKey = privKey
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
	if c.CloudWatch.Endpoint == "" {
		return fmt.Errorf("cloudwatch.endpoint is required")
	}
	if c.Credential.PublicKey == "" {
		return fmt.Errorf("credential.public_key is required")
	}
	if c.Credential.PrivateKey == "" {
		return fmt.Errorf("credential.private_key is required")
	}
	if c.Credential.ProjectId == "" {
		return fmt.Errorf("credential.project_id is required")
	}
	if c.Credential.Region == "" {
		return fmt.Errorf("credential.region is required")
	}
	if len(c.Scrape) == 0 {
		return fmt.Errorf("at least one [[scrape]] entry is required")
	}

	for i, item := range c.Scrape {
		if item.ProductKey == "" {
			return fmt.Errorf("scrape[%d].product_key is required", i)
		}
		if len(item.ResourceIds) == 0 && !item.AllMetrics {
			return fmt.Errorf("scrape[%d].resource_ids is required when all_metrics=false", i)
		}
		if len(item.Metrics) == 0 && !item.AllMetrics {
			return fmt.Errorf("scrape[%d].metrics is required when all_metrics=false", i)
		}
	}

	return nil
}
