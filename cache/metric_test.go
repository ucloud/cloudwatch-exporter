package cache

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// 同一产品只拉一次：普通采集和关联采集复用同一份指标定义
func TestMetricCache_FetchesOnce(t *testing.T) {
	regularCalls, highCalls := 0, 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			regularCalls++
			return []client.MetricDef{{Metric: "ulb_a", FrequencyMs: 60000}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			highCalls++
			return []client.MetricDef{{Metric: "ulb_hp", FrequencyMs: 10000}}, nil
		},
	}
	c := newTestCache(mock, nil)

	first, err := c.MetricDefs(context.Background(), "ulb")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	second, err := c.MetricDefs(context.Background(), "ulb")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if regularCalls != 1 || highCalls != 1 {
		t.Errorf("expected 1 call each, got regular=%d high=%d", regularCalls, highCalls)
	}
	if len(first) != 2 || len(second) != 2 {
		t.Errorf("expected 2 merged defs each time, got %d and %d", len(first), len(second))
	}
}

// 高精度指标合并进来；同名指标以普通指标为准
func TestMetricCache_MergesHighPrecision(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000, ProductType: 1}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{
				{Metric: "a", FrequencyMs: 10000, ProductType: 99}, // 同名，应被忽略
				{Metric: "b", FrequencyMs: 10000},
			}, nil
		},
	}

	defs, err := newTestCache(mock, nil).MetricDefs(context.Background(), "ulb")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	byName := make(map[string]client.MetricDef, len(defs))
	for _, def := range defs {
		byName[def.Metric] = def
	}
	if len(byName) != 2 {
		t.Fatalf("expected 2 metrics, got %v", byName)
	}
	if byName["a"].FrequencyMs != 60000 || byName["a"].ProductType != 1 {
		t.Errorf("expected the regular definition to win, got %+v", byName["a"])
	}
	if byName["b"].FrequencyMs != 10000 {
		t.Errorf("expected high precision metric b, got %+v", byName["b"])
	}
}

// 高精度拉取失败时只用普通指标，且结果仍要缓存（不反复重试）
func TestMetricCache_HighPrecisionFailureUsesRegular(t *testing.T) {
	highCalls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			highCalls++
			return nil, errors.New("boom")
		},
	}
	c := newTestCache(mock, nil)

	for i := 0; i < 2; i++ {
		defs, err := c.MetricDefs(context.Background(), "ulb")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(defs) != 1 || defs[0].Metric != "a" {
			t.Fatalf("expected regular metrics only, got %v", defs)
		}
	}
	if highCalls != 1 {
		t.Errorf("expected high precision to be attempted once, got %d", highCalls)
	}
}

// 普通指标拉取失败时不写缓存
func TestMetricCache_RegularFailureNotCached(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("boom")
			}
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000}}, nil
		},
	}
	c := newTestCache(mock, nil)

	if _, err := c.MetricDefs(context.Background(), "ulb"); err == nil {
		t.Fatal("expected an error on the first call")
	}
	defs, err := c.MetricDefs(context.Background(), "ulb")
	if err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
	if len(defs) != 1 {
		t.Errorf("expected 1 metric after retry, got %v", defs)
	}
}

// 空指标列表也写缓存
func TestMetricCache_CachesEmptyResult(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			calls++
			return nil, nil
		},
	}
	c := newTestCache(mock, nil)

	for i := 0; i < 3; i++ {
		if _, err := c.MetricDefs(context.Background(), "ulb"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if calls != 1 {
		t.Errorf("expected the empty result to be cached, got %d calls", calls)
	}
}

// 按上报频率组装指标分组；all_metrics=false 时只保留配置里列出的指标
func TestMetricCache_Groups(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{
				{Metric: "cpu", FrequencyMs: 60000},
				{Metric: "mem", FrequencyMs: 60000},
				{Metric: "disk", FrequencyMs: 300000},
			}, nil
		},
	}
	c := newMetricCache(mock, zap.NewNop().Sugar())

	groups, err := c.groups(context.Background(), config.ScrapeItem{ProductKey: "cvm", AllMetrics: true})
	if err != nil {
		t.Fatalf("groups: %v", err)
	}
	byFreq := groupMetrics(groups)
	for _, group := range groups {
		want := int(group.FrequencyMs) / 1000
		if group.IntervalSec != want {
			t.Errorf("expected interval %ds for %dms, got %d", want, group.FrequencyMs, group.IntervalSec)
		}
	}
	if len(byFreq[60000]) != 2 {
		t.Errorf("expected 2 metrics at 60000ms, got %v", byFreq[60000])
	}
	if len(byFreq[300000]) != 1 || byFreq[300000][0] != "disk" {
		t.Errorf("expected [disk] at 300000ms, got %v", byFreq[300000])
	}

	// 只保留配置里列出的指标
	groups, err = c.groups(context.Background(), config.ScrapeItem{ProductKey: "cvm", Metrics: []string{"cpu", "disk"}})
	if err != nil {
		t.Fatalf("groups: %v", err)
	}
	byFreq = groupMetrics(groups)
	if len(byFreq) != 2 || len(byFreq[60000]) != 1 || byFreq[60000][0] != "cpu" {
		t.Errorf("expected only the configured metrics, got %v", byFreq)
	}
}

// 指标定义拿不到时退回配置里的 metrics，按默认间隔采
func TestMetricCache_GroupsFallback(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return nil, errors.New("metrics API down")
		},
	}
	c := newMetricCache(mock, zap.NewNop().Sugar())

	groups, err := c.groups(context.Background(), config.ScrapeItem{
		ProductKey: "cvm", Metrics: []string{"cpu", "mem"},
	})
	if err == nil {
		t.Error("expected the fetch error to be reported")
	}
	if len(groups) != 1 || groups[0].IntervalSec != 60 || len(groups[0].Metrics) != 2 {
		t.Fatalf("expected a 60s fallback group with the configured metrics, got %v", groups)
	}

	// 没配 metrics 时没有可采集的指标
	groups, _ = c.groups(context.Background(), config.ScrapeItem{ProductKey: "cvm", AllMetrics: true})
	if len(groups) != 0 {
		t.Errorf("expected no groups, got %v", groups)
	}
}

// groupMetrics 按上报频率索引分组里的指标
func groupMetrics(groups []MetricGroup) map[int32][]string {
	byFreq := make(map[int32][]string, len(groups))
	for _, group := range groups {
		byFreq[group.FrequencyMs] = group.Metrics
	}
	return byFreq
}

// 上报频率转轮询间隔：最小 1s，频率未知时默认 60s
func TestFrequencyMsToInterval(t *testing.T) {
	tests := []struct {
		name     string
		freqMs   int32
		expected int
	}{
		{"60s", 60000, 60},
		{"10s", 10000, 10},
		{"300s", 300000, 300},
		{"zero defaults to 60", 0, 60},
		{"negative defaults to 60", -1, 60},
		{"sub-second rounds to 1s", 500, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := frequencyMsToInterval(tt.freqMs); got != tt.expected {
				t.Errorf("frequencyMsToInterval(%d) = %d, want %d", tt.freqMs, got, tt.expected)
			}
		})
	}
}

// 刷新时高精度指标接口失败：不能把上一份「普通 + 高精度」的定义覆盖成只有普通指标
func TestMetricCache_SyncKeepsCompleteDefsOnHighPrecisionFailure(t *testing.T) {
	highFail := false
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "regular", FrequencyMs: 60000}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			if highFail {
				return nil, errors.New("boom")
			}
			return []client.MetricDef{{Metric: "high", FrequencyMs: 10000}}, nil
		},
	}
	c := newTestCache(mock, nil)

	if err := c.syncAll(context.Background()); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	groups, err := c.MetricGroups(context.Background(), config.ScrapeItem{ProductKey: "ulb", AllMetrics: true})
	if err != nil || len(groups) != 2 {
		t.Fatalf("expected regular + high precision groups, got %v err=%v", groups, err)
	}

	// 高精度接口抖动：上一份定义必须保留
	highFail = true
	if err := c.syncAll(context.Background()); err != nil {
		t.Fatalf("second sync should not fail: %v", err)
	}
	groups, err = c.MetricGroups(context.Background(), config.ScrapeItem{ProductKey: "ulb", AllMetrics: true})
	if err != nil || len(groups) != 2 {
		t.Fatalf("expected the complete defs to survive, got %v err=%v", groups, err)
	}
}

// 采集侧每个轮询周期拉一次频率分组，指标定义走缓存、不会重复打接口
func TestMetricGroups_DoesNotRefetch(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			calls++
			return []client.MetricDef{{Metric: "cpu", FrequencyMs: 60000}}, nil
		},
	}
	c := newTestCache(mock, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey: "uhost", ResourceIds: []string{"uhost-1"}, Metrics: []string{"cpu"},
		ProjectId: "org-a", Region: "cn-bj2",
	}}})

	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("init: %v", err)
	}
	item := config.ScrapeItem{ProductKey: "uhost", Metrics: []string{"cpu"}}
	for i := 0; i < 100; i++ {
		if _, err := c.MetricGroups(context.Background(), item); err != nil {
			t.Fatalf("MetricGroups: %v", err)
		}
	}
	if calls != 1 {
		t.Errorf("expected the metric defs to be fetched once, got %d", calls)
	}
}
