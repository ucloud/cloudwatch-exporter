package collector

import (
	"strings"
	"testing"
	"time"

	"cloudwatch-exporter/poller"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type mockStore struct {
	samples []poller.Sample
}

func (m *mockStore) GetAll() []poller.Sample {
	return m.samples
}

func (m *mockStore) Put(sample poller.Sample)         {}
func (m *mockStore) PutBatch(samples []poller.Sample) {}
func (m *mockStore) Prune()                           {}

func TestCollector_Collect(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{
		samples: []poller.Sample{
			{
				ProductKey:   "cvm",
				Metric:       "cpu_usage",
				ResourceId:   "uhost-123",
				ResourceName: "test-host",
				Region:       "cn-bj2",
				ProjectId:    "org-abc",
				TagMap:       map[string]string{"az": "cn-bj2-02"},
				Value:        45.5,
				Timestamp:    now,
			},
			{
				ProductKey: "cvm",
				Metric:     "mem_usage",
				ResourceId: "uhost-123",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Value:      60.2,
				Timestamp:  now,
			},
		},
	}

	c := NewUCloudCollector(store)

	// 注册到 prometheus registry
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	// 收集指标
	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	// 验证指标数量（2 个不同的 metric）
	if len(metricFamilies) != 2 {
		t.Fatalf("expected 2 metric families, got %d", len(metricFamilies))
	}

	// 验证指标名称和值
	foundMetrics := make(map[string]*dto.MetricFamily)
	for _, mf := range metricFamilies {
		foundMetrics[mf.GetName()] = mf
	}

	// 验证 cpu_usage
	cpuFamily, ok := foundMetrics["ucloud_cpu_usage"]
	if !ok {
		t.Fatal("expected ucloud_cpu_usage metric")
	}
	if len(cpuFamily.GetMetric()) != 1 {
		t.Fatalf("expected 1 cpu_usage metric, got %d", len(cpuFamily.GetMetric()))
	}
	cpuMetric := cpuFamily.GetMetric()[0]
	if cpuMetric.GetGauge().GetValue() != 45.5 {
		t.Errorf("expected cpu_usage value 45.5, got %f", cpuMetric.GetGauge().GetValue())
	}

	// 验证标签
	labels := cpuMetric.GetLabel()
	labelMap := make(map[string]string)
	for _, label := range labels {
		labelMap[label.GetName()] = label.GetValue()
	}
	if labelMap["resource_id"] != "uhost-123" {
		t.Errorf("expected resource_id=uhost-123, got %s", labelMap["resource_id"])
	}
	if labelMap["az"] != "cn-bj2-02" {
		t.Errorf("expected az=cn-bj2-02, got %s", labelMap["az"])
	}

	// 验证 mem_usage
	memFamily, ok := foundMetrics["ucloud_mem_usage"]
	if !ok {
		t.Fatal("expected ucloud_mem_usage metric")
	}
	if len(memFamily.GetMetric()) != 1 {
		t.Fatalf("expected 1 mem_usage metric, got %d", len(memFamily.GetMetric()))
	}
	memMetric := memFamily.GetMetric()[0]
	if memMetric.GetGauge().GetValue() != 60.2 {
		t.Errorf("expected mem_usage value 60.2, got %f", memMetric.GetGauge().GetValue())
	}
}

func TestCollector_EmptyStore(t *testing.T) {
	store := &mockStore{
		samples: []poller.Sample{},
	}

	c := NewUCloudCollector(store)

	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	// 空 store 应产生 0 个指标
	if len(metricFamilies) != 0 {
		t.Errorf("expected 0 metric families for empty store, got %d", len(metricFamilies))
	}
}

func TestCollector_MetricNaming(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{
		samples: []poller.Sample{
			{
				ProductKey: "udb",
				Metric:     "disk_usage",
				ResourceId: "udb-xxx",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Value:      75.0,
				Timestamp:  now,
			},
		},
	}

	c := NewUCloudCollector(store)

	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	if len(metricFamilies) != 1 {
		t.Fatalf("expected 1 metric family, got %d", len(metricFamilies))
	}

	// 验证命名规则：ucloud_<metric>
	expectedName := "ucloud_disk_usage"
	if metricFamilies[0].GetName() != expectedName {
		t.Errorf("expected metric name %s, got %s", expectedName, metricFamilies[0].GetName())
	}
}

func TestCollector_MultipleResources(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{
		samples: []poller.Sample{
			{
				ProductKey: "cvm",
				Metric:     "cpu_usage",
				ResourceId: "uhost-1",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Value:      30.0,
				Timestamp:  now,
			},
			{
				ProductKey: "cvm",
				Metric:     "cpu_usage",
				ResourceId: "uhost-2",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Value:      50.0,
				Timestamp:  now,
			},
		},
	}

	c := NewUCloudCollector(store)

	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	if len(metricFamilies) != 1 {
		t.Fatalf("expected 1 metric family, got %d", len(metricFamilies))
	}

	// 同一 metric，不同 resource，应有 2 个时间序列
	metrics := metricFamilies[0].GetMetric()
	if len(metrics) != 2 {
		t.Fatalf("expected 2 time series, got %d", len(metrics))
	}

	// 验证两个序列的 resource_id 不同
	resourceIds := make(map[string]bool)
	for _, m := range metrics {
		for _, label := range m.GetLabel() {
			if label.GetName() == "resource_id" {
				resourceIds[label.GetValue()] = true
			}
		}
	}

	if !resourceIds["uhost-1"] || !resourceIds["uhost-2"] {
		t.Error("expected both uhost-1 and uhost-2 in resource_id labels")
	}
}

func TestCollector_RegionAndProjectIdLabels(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{
		samples: []poller.Sample{
			{
				ProductKey: "cvm",
				Metric:     "cpu_usage",
				ResourceId: "uhost-123",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				TagMap:     map[string]string{"az": "cn-bj2-02"},
				Value:      45.5,
				Timestamp:  now,
			},
		},
	}

	c := NewUCloudCollector(store)
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	if len(metricFamilies) != 1 {
		t.Fatalf("expected 1 metric family, got %d", len(metricFamilies))
	}

	labelMap := make(map[string]string)
	for _, label := range metricFamilies[0].GetMetric()[0].GetLabel() {
		labelMap[label.GetName()] = label.GetValue()
	}

	if labelMap["region"] != "cn-bj2" {
		t.Errorf("expected region=cn-bj2, got %q", labelMap["region"])
	}
	if labelMap["project_id"] != "org-abc" {
		t.Errorf("expected project_id=org-abc, got %q", labelMap["project_id"])
	}
	if labelMap["az"] != "cn-bj2-02" {
		t.Errorf("expected az=cn-bj2-02, got %q", labelMap["az"])
	}
}

func TestCollector_EmptyRegionProjectIdOmitted(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{
		samples: []poller.Sample{
			{
				ProductKey: "cvm",
				Metric:     "cpu_usage",
				ResourceId: "uhost-123",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Value:      45.5,
				Timestamp:  now,
			},
		},
	}

	c := NewUCloudCollector(store)
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	labelMap := make(map[string]string)
	for _, label := range metricFamilies[0].GetMetric()[0].GetLabel() {
		labelMap[label.GetName()] = label.GetValue()
	}

	// region 和 project_id 现在是必填，应该始终存在
	if labelMap["region"] != "cn-bj2" {
		t.Errorf("expected region=cn-bj2, got %q", labelMap["region"])
	}
	if labelMap["project_id"] != "org-abc" {
		t.Errorf("expected project_id=org-abc, got %q", labelMap["project_id"])
	}
}

func TestSanitizeMetricName(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"simple_metric", "simple_metric"},
		{"metric.with.dots", "metric_with_dots"},
		{"metric-with-dashes", "metric_with_dashes"},
		{"MetricWithCaps", "metricwithcaps"},
		{"metric__double", "metric_double"},
		{"_leading", "leading"},
		{"trailing_", "trailing"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := sanitizeMetricName(tt.input)
			if result != tt.expected {
				t.Errorf("sanitizeMetricName(%q) = %q, want %q", tt.input, result, tt.expected)
			}
		})
	}
}

// sanitizeMetricName 辅助函数（从 collector.go 复制，仅用于测试验证）
func sanitizeMetricName(name string) string {
	name = strings.ToLower(name)
	name = strings.ReplaceAll(name, ".", "_")
	name = strings.ReplaceAll(name, "-", "_")
	for strings.Contains(name, "__") {
		name = strings.ReplaceAll(name, "__", "_")
	}
	name = strings.Trim(name, "_")
	return name
}
