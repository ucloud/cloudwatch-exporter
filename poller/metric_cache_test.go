package poller

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
)

func newTestMetricCache(mock *mockClient) *metricCache {
	return newMetricCache(mock, zap.NewNop().Sugar())
}

// 同一产品只拉一次：普通采集和关联采集复用同一份指标定义
func TestMetricCache_FetchesOnce(t *testing.T) {
	regularCalls, highCalls := 0, 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			regularCalls++
			return []client.MetricDef{{Metric: "ulb_a", FrequencyMs: 60000}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			highCalls++
			return []client.MetricDef{{Metric: "ulb_hp", FrequencyMs: 10000}}, nil
		},
	}
	c := newTestMetricCache(mock)

	first, err := c.get(context.Background(), "ulb", "org-a")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	second, err := c.get(context.Background(), "ulb", "org-a")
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
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000, ProductType: 1}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return []client.MetricDef{
				{Metric: "a", FrequencyMs: 10000, ProductType: 99}, // 同名，应被忽略
				{Metric: "b", FrequencyMs: 10000},
			}, nil
		},
	}

	defs, err := newTestMetricCache(mock).get(context.Background(), "ulb", "org-a")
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
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000}}, nil
		},
		getProductHighPrecisionMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			highCalls++
			return nil, errors.New("boom")
		},
	}
	c := newTestMetricCache(mock)

	for i := 0; i < 2; i++ {
		defs, err := c.get(context.Background(), "ulb", "org-a")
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

// 普通指标拉取失败不能写缓存，否则一次抖动会让该产品永久降级
func TestMetricCache_RegularFailureNotCached(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("boom")
			}
			return []client.MetricDef{{Metric: "a", FrequencyMs: 60000}}, nil
		},
	}
	c := newTestMetricCache(mock)

	if _, err := c.get(context.Background(), "ulb", "org-a"); err == nil {
		t.Fatal("expected an error on the first call")
	}
	defs, err := c.get(context.Background(), "ulb", "org-a")
	if err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
	if len(defs) != 1 {
		t.Errorf("expected 1 metric after retry, got %v", defs)
	}
}

// 指标定义与项目无关：同一产品跨项目复用同一份缓存，只拉一次
func TestMetricCache_KeyIsProjectIndependent(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			calls++
			return []client.MetricDef{{Metric: "ulb_a", FrequencyMs: 60000}}, nil
		},
	}
	c := newTestMetricCache(mock)

	for _, projectId := range []string{"org-a", "org-b", "org-a"} {
		defs, err := c.get(context.Background(), "ulb", projectId)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(defs) != 1 {
			t.Fatalf("expected 1 metric for project %s, got %d", projectId, len(defs))
		}
	}
	if calls != 1 {
		t.Errorf("expected the metric list to be fetched once across projects, got %d", calls)
	}
}

// 空指标列表也要缓存，避免每次都去问一遍
func TestMetricCache_CachesEmptyResult(t *testing.T) {
	calls := 0
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			calls++
			return nil, nil
		},
	}
	c := newTestMetricCache(mock)

	for i := 0; i < 3; i++ {
		if _, err := c.get(context.Background(), "ulb", "org-a"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if calls != 1 {
		t.Errorf("expected the empty result to be cached, got %d calls", calls)
	}
}
