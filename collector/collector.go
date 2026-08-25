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
	samples := c.store.GetAll()

	for _, sample := range samples {
		// 构建指标名
		metricName := sample.Metric

		// 构建标签：内置标签 + 上游 TagMap
		labels := map[string]string{
			"product_key": sample.ProductKey,
			"resource_id": sample.ResourceId,
			"region":      sample.Region,
			"project_id":  sample.ProjectId,
		}
		if sample.ResourceName != "" {
			labels["resource_name"] = sample.ResourceName
		}
		if sample.ResourceRemark != "" {
			labels["resource_remark"] = sample.ResourceRemark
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
		// 排序 label keys 确保同一指标名的 label 顺序一致（Prometheus 要求）
		sort.Strings(labelKeys)
		for i, k := range labelKeys {
			labelValues[i] = labels[k]
		}

		// 构建 Desc
		desc := prometheus.NewDesc(
			metricName,           // 指标名
			"Cloud cloud metric", // help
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
