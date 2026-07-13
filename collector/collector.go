package collector

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"ucloud-exporter/poller"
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
	samples := c.store.GetAll()

	for _, sample := range samples {
		// 构建指标名：ucloud_<product>_<metric>
		metricName := "ucloud_" + sample.ProductKey + "_" + sample.Metric

		// 构建标签集，用 map 去重并按优先级覆盖：
		// 内置(resource_id/resource_name/region/project_id) < 自定义 labels < 上游 TagMap
		labels := map[string]string{"resource_id": sample.ResourceId}
		if sample.ResourceName != "" {
			labels["resource_name"] = sample.ResourceName
		}
		if sample.Region != "" {
			labels["region"] = sample.Region
		}
		if sample.ProjectId != "" {
			labels["project_id"] = sample.ProjectId
		}
		for k, v := range sample.Labels {
			labels[k] = v
		}
		for k, v := range sample.TagMap {
			labels[k] = v
		}

		labelKeys := make([]string, 0, len(labels))
		labelValues := make([]string, 0, len(labels))
		for k, v := range labels {
			labelKeys = append(labelKeys, k)
			labelValues = append(labelValues, v)
		}

		// 构建 Desc
		desc := prometheus.NewDesc(
			metricName,            // 指标名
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
