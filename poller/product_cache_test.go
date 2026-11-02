package poller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
)

// newTestProductCache 构造一个不带配置兜底的 productCache
func newTestProductCache(mock *mockClient) *productCache {
	return newProductCache(mock, zap.NewNop().Sugar())
}

// refresh 只拉一次接口，结果按 productKey 存一份
func TestProductCache_PullOncePerRefresh(t *testing.T) {
	calls := 0
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			calls++
			return map[string]int64{"ulb": 11, "gray-product": 77}, nil
		},
	}
	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), nil)

	if calls != 1 {
		t.Fatalf("expected exactly one ListMonitorProduct call, got %d", calls)
	}

	for _, tc := range []struct {
		productKey string
		want       int64
	}{
		{"ulb", 11},
		{"gray-product", 77}, // 灰度产品由网关按调用方公司过滤，能拿到就不能丢
	} {
		got, err := p.products.typeFor(tc.productKey)
		if err != nil {
			t.Fatalf("unexpected error for %s: %v", tc.productKey, err)
		}
		if got != tc.want {
			t.Errorf("expected %s=%d, got %d", tc.productKey, tc.want, got)
		}
	}
}

// 接口报错时不 panic，直接走配置/内置兜底（另有 TestProductCache_APIFailureFallsThroughToFallbacks）
func TestProductCache_RefreshToleratesAPIError(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return nil, context.DeadlineExceeded
		},
	}
	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), map[string]int64{"eip": 10})

	got, err := p.products.typeFor("eip")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 10 {
		t.Errorf("expected eip=10 from config, got %d", got)
	}
}

// 所有项目都失败时保留上一份映射，不能把已有类型清掉
func TestProductCache_RefreshKeepsPreviousWhenAllFail(t *testing.T) {
	fail := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			if fail {
				return nil, errors.New("gateway down")
			}
			return map[string]int64{"ulb": 11}, nil
		},
	}
	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), nil)

	fail = true
	p.products.refresh(context.Background(), nil)

	got, err := p.products.typeFor("ulb")
	if err != nil {
		t.Fatalf("expected the previous mapping to survive, got %v", err)
	}
	if got != 11 {
		t.Errorf("expected the previous 11 to survive a failed refresh, got %d", got)
	}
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
				listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
					return tt.apiTypes, nil
				},
			}
			c := newTestProductCache(mock)
			c.refresh(context.Background(), tt.configured)

			got, err := c.typeFor(tt.productKey)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("expected %d, got %d", tt.want, got)
			}
		})
	}
}

// 接口报错时仍要退到配置兜底，不能直接失败
func TestProductCache_APIFailureFallsThroughToFallbacks(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return nil, errors.New("gateway down")
		},
	}
	c := newTestProductCache(mock)
	c.refresh(context.Background(), map[string]int64{"ulb": 99})

	got, err := c.typeFor("ulb")
	if err != nil {
		t.Fatalf("expected the config fallback to answer, got %v", err)
	}
	if got != 99 {
		t.Errorf("expected 99 from config, got %d", got)
	}
}

// 解析在 refresh 里做完：typeFor 不调任何接口
func TestProductCache_TypeForDoesNotCallAPI(t *testing.T) {
	calls := 0
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			calls++
			return map[string]int64{"ulb": 11}, nil
		},
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			calls++
			return nil, nil
		},
	}
	c := newTestProductCache(mock)
	c.refresh(context.Background(), nil)

	afterRefresh := calls
	for i := 0; i < 3; i++ {
		if _, err := c.typeFor("ulb"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if calls != afterRefresh {
		t.Errorf("typeFor should be pure cache lookup, got %d extra calls", calls-afterRefresh)
	}
}

// 三处都拿不到时给出可定位的错误
func TestProductCache_ErrorWhenNothingFound(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"eip": 10}, nil
		},
	}
	c := newTestProductCache(mock)
	c.refresh(context.Background(), nil)

	_, err := c.typeFor("no-such-product")
	if err == nil {
		t.Fatal("expected an error")
	}
	msg := err.Error()
	for _, want := range []string{"no-such-product", "配置和代码内置表里都没有"} {
		if !strings.Contains(msg, want) {
			t.Errorf("expected the error to mention %q, got %q", want, msg)
		}
	}
}
