package cache

import (
	"context"
	"testing"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// mockClient 模拟元数据客户端
type mockClient struct {
	getProductMetricsFunc              func(ctx context.Context, productKey string) ([]client.MetricDef, error)
	getProductHighPrecisionMetricsFunc func(ctx context.Context, productKey string) ([]client.MetricDef, error)
	listAllResourcesFunc               func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error)
	listMonitorProductsFunc            func(ctx context.Context) (map[string]int64, error)
	listRelatedResourcesFunc           func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error)
}

func (m *mockClient) ListMonitorProducts(ctx context.Context) (map[string]int64, error) {
	if m.listMonitorProductsFunc != nil {
		return m.listMonitorProductsFunc(ctx)
	}
	return nil, nil
}

func (m *mockClient) ListRelatedResources(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
	if m.listRelatedResourcesFunc != nil {
		return m.listRelatedResourcesFunc(ctx, projectId, region, resourceType, relatedResourceType, sourceResourceIds)
	}
	return nil, nil
}

func (m *mockClient) GetProductMetrics(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	if m.getProductMetricsFunc != nil {
		return m.getProductMetricsFunc(ctx, productKey)
	}
	return []client.MetricDef{}, nil
}

func (m *mockClient) GetProductHighPrecisionMetrics(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	if m.getProductHighPrecisionMetricsFunc != nil {
		return m.getProductHighPrecisionMetricsFunc(ctx, productKey)
	}
	return []client.MetricDef{}, nil
}

func (m *mockClient) ListAllResources(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
	if m.listAllResourcesFunc != nil {
		return m.listAllResourcesFunc(ctx, productKey, projectId, region)
	}
	return nil, nil
}

// newTestCache 构造测试用缓存
func newTestCache(mock *mockClient, cfg *config.Config) *Cache {
	return newTestCacheWithLog(mock, cfg, zap.NewNop().Sugar())
}

// newTestCacheWithLog 同上，日志可替换
func newTestCacheWithLog(mock *mockClient, cfg *config.Config, log *zap.SugaredLogger) *Cache {
	if cfg == nil {
		cfg = &config.Config{}
	}
	return New(mock, cfg, log)
}

// resourceItems 由资源 ID 列表构造 ResourceItem（不带资源名）
func resourceItems(ids ...string) []client.ResourceItem {
	items := make([]client.ResourceItem, 0, len(ids))
	for _, id := range ids {
		items = append(items, client.ResourceItem{ResourceId: id})
	}
	return items
}

// 没同步过的目标键要能区分「没有」和「空」
func TestCache_ResourceIdsUnknownKey(t *testing.T) {
	c := newTestCache(&mockClient{}, nil)

	if _, ok := c.ResourceIds("uhost/org-a/cn-bj2"); ok {
		t.Error("expected ok=false for a key that was never synced")
	}
	if _, ok := c.ResourceName("uhost-1"); ok {
		t.Error("expected ok=false for an unknown resource name")
	}
}

// Init 立即同步一次，Start 按配置间隔周期同步，Stop 能自行收干净
func TestCache_StartStop(t *testing.T) {
	called := make(chan struct{}, 4)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			select {
			case called <- struct{}{}:
			default:
			}
			return resourceItems("uhost-1"), nil
		},
	}
	c := newTestCache(mock, &config.Config{
		Poller: config.PollerConfig{SyncResourcesIntervalSec: 1},
		Scrape: []config.ScrapeItem{{
			ProductKey: "uhost", AllResourceId: true, ProjectId: "org-a", Region: "cn-bj2",
		}},
	})

	c.Init(context.Background())
	select {
	case <-called:
	default:
		t.Fatal("expected Init to sync resources")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)

	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("expected the periodic sync to run")
	}

	done := make(chan struct{})
	go func() {
		c.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
}

// Targets 由配置派生：普通项用自身键，关联项用「源键/关联产品」
func TestCache_Targets(t *testing.T) {
	c := newTestCache(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{
		{ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, Metrics: []string{"x"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
	}})

	targets := c.Targets()
	if len(targets) != 2 {
		t.Fatalf("expected 2 targets (normal + related), got %v", targets)
	}

	if targets[0].Key != "ulb/org-a/cn-bj2" || targets[0].Item.ProductKey != "ulb" {
		t.Errorf("unexpected normal target: %+v", targets[0])
	}
	if targets[1].Key != "ulb/org-a/cn-bj2/eip" || targets[1].Item.ProductKey != "eip" {
		t.Errorf("unexpected related target: %+v", targets[1])
	}
}
