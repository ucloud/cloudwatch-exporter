package collector

import (
	"sort"
	"time"

	"cloudwatch-exporter/poller"

	"github.com/prometheus/client_golang/prometheus"
)

// Store 定义存储接口
type Store interface {
	GetAll() []poller.Sample
}

// UCloudCollector 实现 prometheus.Collector 接口
type UCloudCollector struct {
	store Store
}

// NewUCloudCollector 创建收集器
func NewUCloudCollector(store Store) *UCloudCollector {
	return &UCloudCollector{store: store}
}

// Describe 实现 prometheus.Collector 接口（动态指标，返回空）
func (c *UCloudCollector) Describe(ch chan<- *prometheus.Desc) {
	// 动态指标，不预先注册 Desc
}

// Collect 实现 prometheus.Collector 接口（每次 scrape 时调用）
func (c *UCloudCollector) Collect(ch chan<- prometheus.Metric) {
	for _, sample := range c.store.GetAll() {
		labelKeys := make([]string, 0, len(sample.Labels))
		for k := range sample.Labels {
			labelKeys = append(labelKeys, k)
		}
		sort.Strings(labelKeys)

		labelValues := make([]string, len(labelKeys))
		for i, k := range labelKeys {
			labelValues[i] = sample.Labels[k]
		}

		desc := prometheus.NewDesc(sample.Metric, "Cloud cloud metric", labelKeys, nil)
		metric := prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, sample.Value, labelValues...)
		ch <- prometheus.NewMetricWithTimestamp(time.Unix(sample.Timestamp, 0), metric)
	}
}
