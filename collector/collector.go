package collector

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"ucloud-exporter/poller"
)

// UCloudCollector 实现 prometheus.Collector 接口
type UCloudCollector struct {
	store *poller.Store
}

// NewUCloudCollector 创建收集器
func NewUCloudCollector(store *poller.Store) *UCloudCollector {
	return &UCloudCollector{store: store}
}

// Describe 实现 prometheus.Collector 接口（动态指标，返回空）
func (c *UCloudCollector) Describe(ch chan<- *prometheus.Desc) {
	// 动态指标，不预先注册 Desc
}

// Collect 实现 prometheus.Collector 接口（每次 scrape 时调用）
func (c *UCloudCollector) Collect(ch chan<- prometheus.Metric) {
	samples := c.store.GetAll()

	for _, sample := range samples {
		// 构建标签（product_key + resource_id + resource_name + tagMap）
		labelKeys := []string{"product_key", "resource_id", "resource_name"}
		labelValues := []string{sample.ProductKey, sample.ResourceId, sample.ResourceName}

		// 追加 TagMap 中的动态标签
		for k, v := range sample.TagMap {
			labelKeys = append(labelKeys, k)
			labelValues = append(labelValues, v)
		}

		// 构建 Desc（指标名 = metric）
		desc := prometheus.NewDesc(
			sample.Metric,         // 指标名
			"UCloud cloud metric", // help
			labelKeys,
			nil, // constLabels
		)

		// 创建 Metric（Gauge 类型）
		metric := prometheus.MustNewConstMetric(
			desc,
			prometheus.GaugeValue,
			sample.Value,
			labelValues...,
		)

		// 带时间戳的 Metric（Unix 秒时间戳转 time.Time）
		timestamp := time.Unix(sample.Timestamp, 0)
		ch <- prometheus.NewMetricWithTimestamp(timestamp, metric)
	}
}
