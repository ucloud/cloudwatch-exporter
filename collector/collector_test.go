package collector

import (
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
				Labels: map[string]string{
					"product_key": "cvm", "resource_id": "uhost-123", "resource_name": "test-host",
					"region": "cn-bj2", "project_id": "org-abc", "az": "cn-bj2-02",
				},
				Value:     45.5,
				Timestamp: now,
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
	cpuFamily, ok := foundMetrics["cpu_usage"]
	if !ok {
		t.Fatal("expected cpu_usage metric")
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
	memFamily, ok := foundMetrics["mem_usage"]
	if !ok {
		t.Fatal("expected mem_usage metric")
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

	// 验证命名规则：<metric>
	expectedName := "disk_usage"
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
				Labels:     map[string]string{"resource_id": "uhost-1"},
				Value:      30.0,
				Timestamp:  now,
			},
			{
				ProductKey: "cvm",
				Metric:     "cpu_usage",
				ResourceId: "uhost-2",
				Region:     "cn-bj2",
				ProjectId:  "org-abc",
				Labels:     map[string]string{"resource_id": "uhost-2"},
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
				Labels: map[string]string{
					"product_key": "cvm", "resource_id": "uhost-123",
					"region": "cn-bj2", "project_id": "org-abc", "az": "cn-bj2-02",
				},
				Value:     45.5,
				Timestamp: now,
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
				Labels:     map[string]string{"region": "cn-bj2", "project_id": "org-abc"},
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

// TestCollector_RendersSampleLabelsVerbatim 验证 collector 只做直通输出，
// label 名与值完全取自 Sample.Labels（定稿发生在写入侧）
func TestCollector_RendersSampleLabelsVerbatim(t *testing.T) {
	now := time.Now().Unix()
	store := &mockStore{samples: []poller.Sample{{
		Metric: "cpu_usage",
		Labels: map[string]string{
			"product_key": "cvm",
			"id":          "uhost-123", // 内置 label 已被别名改名
			"AZ":          "cn-bj2-02", // 上游 key 原样透传
		},
		Value:     45.5,
		Timestamp: now,
	}}}

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewUCloudCollector(store))

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	labelMap := make(map[string]string)
	for _, label := range mfs[0].GetMetric()[0].GetLabel() {
		labelMap[label.GetName()] = label.GetValue()
	}

	want := map[string]string{"product_key": "cvm", "id": "uhost-123", "AZ": "cn-bj2-02"}
	if len(labelMap) != len(want) {
		t.Fatalf("expected %d labels, got %d: %v", len(want), len(labelMap), labelMap)
	}
	for k, v := range want {
		if labelMap[k] != v {
			t.Errorf("expected %s=%q, got %q", k, v, labelMap[k])
		}
	}
}
