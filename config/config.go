package config

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

// BuiltinLabelNames 内置 label 名（collector 固定输出）。
var BuiltinLabelNames = []string{
	"project_id",
	"region",
	"product_key",
	"resource_id",
	"resource_name",
	"resource_remark",
}

// 关联资源采集时由 exporter 自己注入的 label 名（不来自上游 TagMap）
const (
	// DerivedSourceResourceIDLabel 标注「这条指标属于哪个源资源」
	DerivedSourceResourceIDLabel = "source_resource_id"
	// DerivedSourceResourceNameLabel 标注「源资源叫什么名字」
	DerivedSourceResourceNameLabel = "source_resource_name"
)

// reservedLabelNames 别名目标名不能用的名字：内置 label + 关联资源注入的 label
var reservedLabelNames = func() map[string]struct{} {
	m := make(map[string]struct{}, len(BuiltinLabelNames)+2)
	for _, name := range BuiltinLabelNames {
		m[name] = struct{}{}
	}
	m[DerivedSourceResourceIDLabel] = struct{}{}
	m[DerivedSourceResourceNameLabel] = struct{}{}
	return m
}()

// labelNamePattern 合法 label 名（不限大小写，上游 key 原样透传）
const labelNamePattern = `^[a-zA-Z_][a-zA-Z0-9_]*$`

var labelNameRe = regexp.MustCompile(labelNamePattern)

type Config struct {
	Server     ServerConfig     `toml:"server"`
	DataSource DataSourceConfig `toml:"data_source"`
	Poller     PollerConfig     `toml:"poller"`
	Credential CredentialConfig `toml:"credential"`
	Log        *LogOptions      `toml:"log"`
	Scrape     []ScrapeItem     `toml:"scrape"`
	// ProductTypes 产品类型的配置兜底：product_key -> 数字类型（如 ulb = 11）。
	// 优先级：接口 > 本配置 > 代码内置（见 cache/product.go）。
	ProductTypes map[string]int64 `toml:"product_types"`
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
	// RelatedResources 关联资源的产品标识列表，如 ["ulbvserver", "eip"]。
	// 非空时会把「源资源关联到的这些资源」一并采集（取关联产品的全部指标）。
	RelatedResources []string `toml:"related_resources"`
	// LabelAliases label 别名映射：源 label 名 -> 输出 label 名。
	// 源名需与上游 TagMap 的 key 或内置 label 名完全一致（大小写敏感）。
	LabelAliases map[string]string `toml:"label_aliases"`
}

// ScrapeKey 采集项标识：产品/项目/地域
func ScrapeKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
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
		if err := validateResourceIds(i, item.ResourceIds); err != nil {
			return err
		}
		if err := validateLabelAliases(i, item.LabelAliases); err != nil {
			return err
		}
		if err := validateRelatedResources(i, item); err != nil {
			return err
		}
	}

	if err := validateMergedAliases(c.Scrape); err != nil {
		return err
	}

	if err := validateNoDuplicateScrape(c.Scrape); err != nil {
		return err
	}

	if err := validateProductTypes(c.ProductTypes); err != nil {
		return err
	}

	return nil
}

// validateResourceIds 校验 resource_ids 没有空项和重复项
func validateResourceIds(idx int, ids []string) error {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			return fmt.Errorf("scrape[%d].resource_ids: resource id must not be empty", idx)
		}
		if _, ok := seen[id]; ok {
			return fmt.Errorf("scrape[%d].resource_ids: duplicate resource id %q", idx, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// validateMergedAliases 校验同一关联目标（源键 + 关联产品）由多条 [[scrape]] 合并而来时，
// 后续条目的 label_aliases 与生效的那份表没有冲突
func validateMergedAliases(items []ScrapeItem) error {
	type targetKey struct {
		sourceKey      string
		relatedProduct string
	}
	type merged struct {
		idx     int
		aliases map[string]string
	}

	seen := make(map[targetKey]merged)
	for i, item := range items {
		sourceKey := ScrapeKey(item.ProductKey, item.ProjectId, item.Region)
		for _, relatedProduct := range item.RelatedResources {
			key := targetKey{sourceKey: sourceKey, relatedProduct: relatedProduct}
			first, ok := seen[key]
			if !ok {
				seen[key] = merged{idx: i, aliases: item.LabelAliases}
				continue
			}
			if err := checkMergedAliases(i, item, relatedProduct, first.idx, first.aliases); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkMergedAliases 校验第 idx 条配置的别名与 firstIdx 条（生效的那份）不冲突：
// 同一源名映射到不同目标名时报错；生效表里没有的源名不算冲突（该别名仍作用于
// 该条目自己的采集，以及它独有的关联目标）
func checkMergedAliases(idx int, item ScrapeItem, relatedProduct string, firstIdx int, effective map[string]string) error {
	sources := make([]string, 0, len(item.LabelAliases))
	for source := range item.LabelAliases {
		sources = append(sources, source)
	}
	sort.Strings(sources)

	for _, source := range sources {
		got, ok := effective[source]
		if !ok || got == item.LabelAliases[source] {
			continue
		}
		return fmt.Errorf("scrape[%d].label_aliases[%s]: %q conflicts with scrape[%d] (%q); the merged related target (%s + %s) uses scrape[%d]'s alias table",
			idx, source, item.LabelAliases[source], firstIdx, got, item.ProductKey, relatedProduct, firstIdx)
	}
	return nil
}

// validateNoDuplicateScrape 校验有没有完全相同的 [[scrape]] 条目
func validateNoDuplicateScrape(items []ScrapeItem) error {
	firstIdx := make(map[string]int, len(items))
	for i, item := range items {
		key := fmt.Sprintf("%+v", item)
		if first, ok := firstIdx[key]; ok {
			return fmt.Errorf("scrape[%d] is identical to scrape[%d]; remove the duplicate", i, first)
		}
		firstIdx[key] = i
	}
	return nil
}

// validateProductTypes 校验产品类型的配置兜底：标识非空、类型为正整数
func validateProductTypes(productTypes map[string]int64) error {
	keys := make([]string, 0, len(productTypes))
	for key := range productTypes {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("product_types: product key must not be empty")
		}
		if productTypes[key] <= 0 {
			return fmt.Errorf("product_types.%s: product type must be a positive integer, got %d", key, productTypes[key])
		}
	}
	return nil
}

// validateRelatedResources 校验关联资源配置
func validateRelatedResources(idx int, item ScrapeItem) error {
	seen := make(map[string]struct{}, len(item.RelatedResources))
	for _, rp := range item.RelatedResources {
		if rp == "" {
			return fmt.Errorf("scrape[%d].related_resources: product key must not be empty", idx)
		}
		if rp == item.ProductKey {
			return fmt.Errorf("scrape[%d].related_resources: %q must not equal product_key", idx, rp)
		}
		if _, ok := seen[rp]; ok {
			return fmt.Errorf("scrape[%d].related_resources: duplicate product key %q", idx, rp)
		}
		seen[rp] = struct{}{}
	}
	return nil
}

// validateLabelAliases 校验单个 scrape 的 label 别名映射
func validateLabelAliases(idx int, aliases map[string]string) error {
	if len(aliases) == 0 {
		return nil
	}

	// 排序源名，使报错信息稳定
	sources := make([]string, 0, len(aliases))
	for src := range aliases {
		sources = append(sources, src)
	}
	sort.Strings(sources)

	seen := make(map[string]string, len(aliases)) // 目标名 -> 首个源名
	for _, src := range sources {
		target := aliases[src]
		// 源名是查表用的键，不受 label 名规则约束
		if src == "" {
			return fmt.Errorf("scrape[%d].label_aliases: source name must not be empty", idx)
		}
		if !labelNameRe.MatchString(target) {
			return fmt.Errorf("scrape[%d].label_aliases[%s]: target name %q must be a valid label name (%s)", idx, src, target, labelNamePattern)
		}
		// __ 前缀是 Prometheus 保留名，会被 NewDesc 拒绝并 panic
		if strings.HasPrefix(target, "__") {
			return fmt.Errorf("scrape[%d].label_aliases[%s]: target name %q must not use the reserved \"__\" prefix", idx, src, target)
		}
		if _, ok := reservedLabelNames[target]; ok {
			return fmt.Errorf("scrape[%d].label_aliases[%s]: target name %q is reserved (built-in label or related-resource label); "+
				"to rename a related-resource label, put it on the left-hand side", idx, src, target)
		}
		if firstSrc, ok := seen[target]; ok {
			return fmt.Errorf("scrape[%d].label_aliases[%s]: duplicate target name %q (already used by %q)", idx, src, target, firstSrc)
		}
		seen[target] = src
	}

	return nil
}
