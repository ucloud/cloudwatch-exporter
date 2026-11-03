package cache

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// metricCache 指标定义缓存：productKey -> 指标定义列表（含上报频率），按需拉取
type metricCache struct {
	client Client
	log    *zap.SugaredLogger

	mu sync.RWMutex
	// metricDefs 产品标识 -> 指标定义列表
	metricDefs map[string][]client.MetricDef
}

func newMetricCache(cli Client, log *zap.SugaredLogger) *metricCache {
	return &metricCache{client: cli, log: log, metricDefs: make(map[string][]client.MetricDef)}
}

// MetricGroup 某个上报频率下的指标集合
type MetricGroup struct {
	// FrequencyMs 上报频率（毫秒），组的标识；0 表示频率未知（降级）
	FrequencyMs int32
	// IntervalSec 轮询间隔（秒），由 FrequencyMs 转换而来
	IntervalSec int
	// Metrics 该频率下的指标名称
	Metrics []string
}

// defaultIntervalSec 上报频率未知时的轮询间隔（秒）
const defaultIntervalSec = 60

// frequencyMsToInterval 将上报频率（毫秒）转为轮询间隔（秒），最小 1s，默认 60s
func frequencyMsToInterval(freqMs int32) int {
	if freqMs <= 0 {
		return defaultIntervalSec
	}
	sec := int(freqMs) / 1000
	if sec < 1 {
		sec = 1
	}
	return sec
}

// getOrFetch 取产品的指标定义（普通 + 高精度合并），没有缓存时拉取
func (c *metricCache) getOrFetch(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	if defs, ok := c.get(productKey); ok {
		return defs, nil
	}

	defs, _, err := c.fetch(ctx, productKey)
	if err != nil {
		return nil, err
	}
	c.put(productKey, defs)
	return defs, nil
}

// sync 刷新这些产品的指标定义（去重）；单个产品失败时保留上一份，并返回第一个错误。
// 高精度指标没拿到时只有「还没有缓存」才写入普通指标，避免覆盖上一份完整定义
func (c *metricCache) sync(ctx context.Context, productKeys []string) error {
	fetched := make(map[string]struct{}, len(productKeys))
	var firstErr error

	for _, productKey := range productKeys {
		if _, ok := fetched[productKey]; ok {
			continue
		}
		fetched[productKey] = struct{}{}

		defs, complete, err := c.fetch(ctx, productKey)
		if err != nil {
			c.log.Errorf(" refresh metrics for %s failed: %v, keep previous", productKey, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("fetch metrics for %s: %w", productKey, err)
			}
			continue
		}
		if _, ok := c.get(productKey); ok && !complete {
			continue
		}
		c.put(productKey, defs)
	}
	return firstErr
}

// fetch 拉取产品的指标定义：普通 + 高精度合并；
// 高精度指标失败时只返回普通指标，并标记这份定义不完整
func (c *metricCache) fetch(ctx context.Context, productKey string) (defs []client.MetricDef, complete bool, err error) {
	regular, err := c.client.GetProductMetrics(ctx, productKey)
	if err != nil {
		return nil, false, err
	}
	highPrecision, err := c.client.GetProductHighPrecisionMetrics(ctx, productKey)
	if err != nil {
		c.log.Errorf(" fetch high precision metrics for %s failed: %v, using regular metrics only", productKey, err)
		return regular, false, nil
	}
	return mergeMetricDefs(regular, highPrecision), true, nil
}

// groups 取某个采集项要采集的指标，按上报频率分组（含轮询间隔）；
// all_metrics=false 时只保留 item.Metrics 里列出的指标；
// 指标定义拿不到时退回配置里的 metrics，按默认间隔采
func (c *metricCache) groups(ctx context.Context, item config.ScrapeItem) ([]MetricGroup, error) {
	metricDefs, err := c.getOrFetch(ctx, item.ProductKey)
	if err != nil {
		if len(item.Metrics) == 0 {
			return nil, err
		}
		return []MetricGroup{{IntervalSec: defaultIntervalSec, Metrics: item.Metrics}}, err
	}

	var want map[string]struct{}
	if !item.AllMetrics {
		want = make(map[string]struct{}, len(item.Metrics))
		for _, m := range item.Metrics {
			want[m] = struct{}{}
		}
	}

	groupMap := make(map[int32][]string)
	for _, def := range metricDefs {
		if want != nil {
			if _, ok := want[def.Metric]; !ok {
				continue
			}
		}
		groupMap[def.FrequencyMs] = append(groupMap[def.FrequencyMs], def.Metric)
	}

	groups := make([]MetricGroup, 0, len(groupMap))
	for freqMs, metrics := range groupMap {
		groups = append(groups, MetricGroup{
			FrequencyMs: freqMs,
			IntervalSec: frequencyMsToInterval(freqMs),
			Metrics:     metrics,
		})
	}
	return groups, nil
}

// get 取缓存的指标定义
func (c *metricCache) get(productKey string) ([]client.MetricDef, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	defs, ok := c.metricDefs[productKey]
	return defs, ok
}

// put 写入指标定义
func (c *metricCache) put(productKey string, defs []client.MetricDef) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.metricDefs[productKey] = defs
}

// mergeMetricDefs 合并普通指标与高精度指标，同名指标以普通指标为准
func mergeMetricDefs(regular, highPrecision []client.MetricDef) []client.MetricDef {
	seen := make(map[string]struct{}, len(regular)+len(highPrecision))
	merged := make([]client.MetricDef, 0, len(regular)+len(highPrecision))
	for _, def := range regular {
		seen[def.Metric] = struct{}{}
		merged = append(merged, def)
	}
	for _, def := range highPrecision {
		if _, exists := seen[def.Metric]; !exists {
			merged = append(merged, def)
		}
	}
	return merged
}
