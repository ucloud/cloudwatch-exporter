package cache

import (
	"context"
	"sync"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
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

// getOrFetch 取产品的指标定义（普通 + 高精度合并），首次调用时拉取
func (c *metricCache) getOrFetch(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	if defs, ok := c.get(productKey); ok {
		return defs, nil
	}

	defs, err := c.client.GetProductMetrics(ctx, productKey)
	if err != nil {
		return nil, err
	}
	if highPrecision, err := c.client.GetProductHighPrecisionMetrics(ctx, productKey); err != nil {
		c.log.Errorf(" fetch high precision metrics for %s failed: %v, using regular metrics only", productKey, err)
	} else {
		defs = mergeMetricDefs(defs, highPrecision)
	}

	c.put(productKey, defs)
	return defs, nil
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
