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

	mu   sync.RWMutex
	defs map[string][]client.MetricDef
}

func newMetricCache(cli Client, log *zap.SugaredLogger) *metricCache {
	return &metricCache{
		cli:  cli,
		log:  log,
		defs: make(map[string][]client.MetricDef),
	}
}

// get 取产品的指标定义（普通 + 高精度合并）。
//
// projectId 只用于接口请求，不参与缓存 key：首次调用的项目决定了灰度指标的
// 可见性，同一产品后续调用直接复用。
//
// 普通指标拉取失败时返回错误（调用方降级到配置里的 metrics）；
// 高精度指标拉取失败只记日志并用普通指标，与既有行为一致。
// 取到空列表也会缓存，避免每次都去问一遍。
func (c *metricCache) get(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
	c.mu.RLock()
	cached, ok := c.defs[productKey]
	c.mu.RUnlock()
	if ok {
		return cached, nil
	}

	defs, err := c.cli.GetProductMetrics(ctx, productKey, projectId)
	if err != nil {
		return nil, err
	}
	if highPrecision, err := c.cli.GetProductHighPrecisionMetrics(ctx, productKey, projectId); err != nil {
		c.log.Errorf(" fetch high precision metrics for %s failed: %v, using regular metrics only", productKey, err)
	} else {
		defs = mergeMetricDefs(defs, highPrecision)
	}

	c.mu.Lock()
	c.defs[productKey] = defs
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
