package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Server     ServerConfig     `toml:"server"`
	DataSource DataSourceConfig `toml:"data_source"`
	Poller     PollerConfig     `toml:"poller"`
	Credential CredentialConfig `toml:"credential"`
	Log        *LogOptions      `toml:"log"`
	Scrape     []ScrapeItem     `toml:"scrape"`
}

type LogOptions struct {
	Level      string `toml:"level"`
	File       string `toml:"file"`
	MaxSize    int    `toml:"max_size"`
	MaxBackups int    `toml:"max_backups"`
	MaxAge     int    `toml:"max_age"`
	Compress   bool   `toml:"compress"`
}

type ServerConfig struct {
	Listen      string `toml:"listen"`
	MetricsPath string `toml:"metrics_path"`
}

type DataSourceConfig struct {
	Endpoint    string `toml:"endpoint"`
	TimeoutMs   int    `toml:"timeout_ms"`
	Concurrency int    `toml:"concurrency"`
}

type PollerConfig struct {
	StaleMultiplier          int `toml:"stale_multiplier"`
	SyncResourcesIntervalSec int `toml:"sync_resources_interval_sec"`
}

type CredentialConfig struct {
	PublicKey  string `toml:"public_key"`
	PrivateKey string `toml:"private_key"`
}

// String 实现安全的字符串输出，遮蔽敏感凭证
func (c CredentialConfig) String() string {
	publicKeyMask := "***"
	if len(c.PublicKey) > 4 {
		publicKeyMask = c.PublicKey[:4] + "***"
	}
	return fmt.Sprintf("PublicKey=%s, PrivateKey=***",
		publicKeyMask)
}

// MarshalJSON 实现 JSON 序列化时遮蔽敏感字段
func (c CredentialConfig) MarshalJSON() ([]byte, error) {
	type credential CredentialConfig
	cn := credential{
		PublicKey:  "[REDACTED]",
		PrivateKey: "[REDACTED]",
	}
	return json.Marshal(cn)
}

type ScrapeItem struct {
	ProductKey    string              `toml:"product_key"`
	ResourceIds   []string            `toml:"resource_ids"`
	AllResourceId bool                `toml:"all_resource_id"`
	Metrics       []string            `toml:"metrics"`
	AllMetrics    bool                `toml:"all_metrics"`
	Tags          map[string][]string `toml:"tags"`
	ProjectId     string              `toml:"project_id"`
	Region        string              `toml:"region"`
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
	if cfg.DataSource.TimeoutMs == 0 {
		cfg.DataSource.TimeoutMs = 30000
	}
	if cfg.DataSource.Concurrency == 0 {
		cfg.DataSource.Concurrency = 20
	}
	// 限制 concurrency 最大值为 20（CloudWatch API 限制）
	if cfg.DataSource.Concurrency > 20 {
		cfg.DataSource.Concurrency = 20
	}
	if cfg.Poller.StaleMultiplier == 0 {
		cfg.Poller.StaleMultiplier = 3
	}
	if cfg.Poller.SyncResourcesIntervalSec == 0 {
		cfg.Poller.SyncResourcesIntervalSec = 600 // 默认 10 分钟
	}
	if cfg.Log == nil {
		cfg.Log = &LogOptions{}
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	if cfg.Log.MaxSize == 0 {
		cfg.Log.MaxSize = 10
	}
	if cfg.Log.MaxBackups == 0 {
		cfg.Log.MaxBackups = 7
	}
	if cfg.Log.MaxAge == 0 {
		cfg.Log.MaxAge = 7
	}

	// 环境变量覆盖凭证
	if pubKey := os.Getenv("PUBLIC_KEY"); pubKey != "" {
		cfg.Credential.PublicKey = pubKey
	}
	if privKey := os.Getenv("PRIVATE_KEY"); privKey != "" {
		cfg.Credential.PrivateKey = privKey
	}

	// 校验
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return &cfg, nil
}

// Validate 校验配置完整性，失败时 fail-fast
func (c *Config) Validate() error {
	if c.DataSource.Endpoint == "" {
		return fmt.Errorf("data_source.endpoint is required")
	}
	if c.DataSource.TimeoutMs < 10000 {
		return fmt.Errorf("data_source.timeout_ms must be >= 10000 (10s)")
	}
	if c.Credential.PublicKey == "" {
		return fmt.Errorf("credential.public_key is required")
	}
	if c.Credential.PrivateKey == "" {
		return fmt.Errorf("credential.private_key is required")
	}
	if len(c.Scrape) == 0 {
		return fmt.Errorf("at least one [[scrape]] entry is required")
	}

	for i, item := range c.Scrape {
		if item.ProductKey == "" {
			return fmt.Errorf("scrape[%d].product_key is required", i)
		}
		if len(item.ResourceIds) == 0 && !item.AllResourceId {
			return fmt.Errorf("scrape[%d].resource_ids is required when all_resource_id=false", i)
		}
		if len(item.Metrics) == 0 && !item.AllMetrics {
			return fmt.Errorf("scrape[%d].metrics is required when all_metrics=false", i)
		}
	}

	return nil
}
