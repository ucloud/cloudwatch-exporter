package poller

import (
	"context"
	"sync"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
)

// metricCache 指标定义缓存：ProductKey -> 指标定义列表（含上报频率）。
type metricCache struct {
	cli Client
	log *zap.SugaredLogger

	mu sync.RWMutex
	// metricDefs 产品标识 -> 指标定义列表
	metricDefs map[string][]client.MetricDef
}

func newMetricCache(cli Client, log *zap.SugaredLogger) *metricCache {
	return &metricCache{
		cli:        cli,
		log:        log,
		metricDefs: make(map[string][]client.MetricDef),
	}
}

// get 取产品的指标定义（普通 + 高精度合并）
func (c *metricCache) get(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	c.mu.RLock()
	cached, ok := c.metricDefs[productKey]
	c.mu.RUnlock()
	if ok {
		return cached, nil
	}

	defs, err := c.cli.GetProductMetrics(ctx, productKey)
	if err != nil {
		return nil, err
	}
	if highPrecision, err := c.cli.GetProductHighPrecisionMetrics(ctx, productKey); err != nil {
		c.log.Errorf(" fetch high precision metrics for %s failed: %v, using regular metrics only", productKey, err)
	} else {
		defs = mergeMetricDefs(defs, highPrecision)
	}

	c.mu.Lock()
	c.metricDefs[productKey] = defs
	c.mu.Unlock()
	return defs, nil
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
