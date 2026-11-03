package cache

import (
	"context"
	"errors"
	"testing"

	"cloudwatch-exporter/client"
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
