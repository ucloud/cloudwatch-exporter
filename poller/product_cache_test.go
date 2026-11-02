package poller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
)

// 产品类型与项目无关：不同项目查到的是同一份映射
func TestProductCache_KeyIsProjectIndependent(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context, projectId string) (map[string]int64, error) {
			types := map[string]int64{"ulb": 11}
			if projectId == "org-b" {
				types["gray-product"] = 77 // 只对 org-b 可见的灰度产品
			}
			return types, nil
		},
	}
	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), []string{"org-a", "org-b"})

	if got := p.products.typeFromList("ulb"); got != 11 {
		t.Errorf("expected ulb=11, got %d", got)
	}
	// 逐个项目拉取取并集，灰度产品不能丢
	if got := p.products.typeFromList("gray-product"); got != 77 {
		t.Errorf("expected gray-product=77 from the union of projects, got %d", got)
	}

	// 解析结果按 productKey 缓存：换一个项目不应重新解析
	metricsCalls := 0
	mock.getProductMetricsFunc = func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
		metricsCalls++
		return nil, nil
	}
	for _, projectId := range []string{"org-a", "org-b"} {
		got, err := p.products.typeFor(context.Background(), "ulb", projectId)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != 11 {
			t.Errorf("expected 11 for project %s, got %d", projectId, got)
		}
	}
	if metricsCalls != 0 {
		t.Errorf("expected the product list to answer both projects, got %d fallback calls", metricsCalls)
	}
}

// 产品列表拉取失败的项目不影响其它项目，也不清空已有映射
func TestProductCache_RefreshMergesPerProject(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context, projectId string) (map[string]int64, error) {
			if projectId == "org-bad" {
				return nil, context.DeadlineExceeded
			}
			return map[string]int64{"eip": 10}, nil
		},
	}
	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), []string{"org-bad", "org-a"})

	if got := p.products.typeFromList("eip"); got != 10 {
		t.Errorf("expected eip=10 from the healthy project, got %d", got)
	}
}

// newTestProductCache 构造只带指定配置兜底的 productCache
func newTestProductCache(mock *mockClient, configured map[string]int64) *productCache {
	return newProductCache(mock, zap.NewNop().Sugar(), configured)
}

// 优先级：接口 > 配置 > 代码内置
func TestProductCache_Priority(t *testing.T) {
	tests := []struct {
		name       string
		apiTypes   map[string]int64
		configured map[string]int64
		productKey string
		want       int64
	}{
		{
			name:       "接口优先于配置和内置",
			apiTypes:   map[string]int64{"ulb": 11},
			configured: map[string]int64{"ulb": 99},
			productKey: "ulb",
			want:       11,
		},
		{
			name:       "接口没有时配置优先于内置",
			apiTypes:   map[string]int64{},
			configured: map[string]int64{"ulb": 99},
			productKey: "ulb",
			want:       99,
		},
		{
			name:       "接口和配置都没有时用内置（ulb 下线场景）",
			apiTypes:   map[string]int64{"eip": 10},
			configured: nil,
			productKey: "ulb",
			want:       11,
		},
		{
			name:       "配置可以补充内置里没有的产品",
			apiTypes:   map[string]int64{},
			configured: map[string]int64{"custom": 42},
			productKey: "custom",
			want:       42,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockClient{
				listMonitorProductsFunc: func(ctx context.Context, projectId string) (map[string]int64, error) {
					return tt.apiTypes, nil
				},
				getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
					return nil, nil // 指标反推也拿不到
				},
			}
			c := newTestProductCache(mock, tt.configured)
			c.refresh(context.Background(), []string{"org-a"})

			got, err := c.typeFor(context.Background(), tt.productKey, "org-a")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("expected %d, got %d", tt.want, got)
			}
		})
	}
}

// 接口报错时仍要退到配置/内置兜底，不能直接失败
func TestProductCache_APIFailureFallsThroughToFallbacks(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context, projectId string) (map[string]int64, error) {
			return nil, errors.New("gateway down")
		},
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return nil, errors.New("gateway down")
		},
	}
	c := newTestProductCache(mock, map[string]int64{"ulb": 99})
	c.refresh(context.Background(), []string{"org-a"})

	got, err := c.typeFor(context.Background(), "ulb", "org-a")
	if err != nil {
		t.Fatalf("expected the config fallback to answer, got %v", err)
	}
	if got != 99 {
		t.Errorf("expected 99 from config, got %d", got)
	}
}

// 三处都拿不到时给出可定位的错误
func TestProductCache_ErrorWhenNothingFound(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "x"}}, nil // ProductType 为 0
		},
	}
	c := newTestProductCache(mock, nil)

	_, err := c.typeFor(context.Background(), "no-such-product", "org-a")
	if err == nil {
		t.Fatal("expected an error")
	}
	msg := err.Error()
	for _, want := range []string{"no-such-product", "配置与内置里也没有"} {
		if !strings.Contains(msg, want) {
			t.Errorf("expected the error to mention %q, got %q", want, msg)
		}
	}
}
