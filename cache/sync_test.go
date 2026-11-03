package cache

import (
	"context"
	"slices"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

func TestSyncResources(t *testing.T) {
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-001", "uhost-002", "uhost-003"), nil
		},
	}

	scrapeItems := []config.ScrapeItem{
		{
			ProductKey:    "uhost",
			AllResourceId: true,
			ProjectId:     "org-test",
			Region:        "cn-bj2",
		},
	}

	c := newTestCache(mock, &config.Config{Scrape: scrapeItems})

	c.resources.sync(context.Background(), c.cfg.Scrape)

	cached, ok := c.ResourceIds("uhost/org-test/cn-bj2")

	if !ok {
		t.Fatal("expected resources for uhost in cache")
	}
	if len(cached) != 3 {
		t.Errorf("expected 3 cached resources, got %d", len(cached))
	}
	if !slices.Contains(cached, "uhost-001") {
		t.Error("expected uhost-001 in cache")
	}
	if !slices.Contains(cached, "uhost-002") {
		t.Error("expected uhost-002 in cache")
	}
	if !slices.Contains(cached, "uhost-003") {
		t.Error("expected uhost-003 in cache")
	}
}

func TestSyncResources_NoAllResourceId(t *testing.T) {
	// 没有 all_resource_id=true 的 scrape item 时不应调用 ListAllResources
	listCalled := false
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			listCalled = true
			return nil, nil
		},
	}

	scrapeItems := []config.ScrapeItem{
		{
			ProductKey:  "uhost",
			ResourceIds: []string{"uhost-001"},
			Metrics:     []string{"cpu_usage"},
			ProjectId:   "org-test",
			Region:      "cn-bj2",
			// AllResourceId defaults to false
		},
	}

	c := newTestCache(mock, &config.Config{Scrape: scrapeItems})

	c.resources.sync(context.Background(), c.cfg.Scrape)

	if listCalled {
		t.Error("ListAllResources should not be called when no AllResourceId=true items")
	}
}

func TestSyncResources_DedupSameProductKey(t *testing.T) {
	// 相同 product_key 只调用一次 ListAllResources
	callCount := 0
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			callCount++
			return resourceItems("uhost-001", "uhost-002"), nil
		},
	}

	scrapeItems := []config.ScrapeItem{
		{
			ProductKey:    "uhost",
			AllResourceId: true,
			ProjectId:     "org-test",
			Region:        "cn-bj2",
		},
		{
			ProductKey:    "uhost",
			AllResourceId: true,
			ProjectId:     "org-test",
			Region:        "cn-bj2", // 相同的 productKey/projectId/region
		},
	}

	c := newTestCache(mock, &config.Config{Scrape: scrapeItems})

	c.resources.sync(context.Background(), c.cfg.Scrape)

	if callCount != 1 {
		t.Errorf("expected 1 ListAllResources call (dedup), got %d", callCount)
	}
}

// 显式配置 resource_ids 且配了 related_resources 时，也要拉资源清单：
// 关联资源序列要标注源资源名（source_resource_name），名字只能从清单里拿。
func TestSyncResources_ExplicitIdsWithRelatedResources(t *testing.T) {
	callCount := 0
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			callCount++
			return []client.ResourceItem{
				{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
			}, nil
		},
	}

	scrapeItems := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		Metrics:          []string{"x"},
		ProjectId:        "org-test",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: scrapeItems})

	c.resources.sync(context.Background(), c.cfg.Scrape)

	if callCount != 1 {
		t.Fatalf("expected 1 ListAllResources call, got %d", callCount)
	}
	name, ok := c.ResourceName("ulb-1")
	if !ok || name != "生产环境负载均衡" {
		t.Errorf("expected the source resource name to be cached, got %q ok=%v", name, ok)
	}
}

// 既没配 all_resource_id 也没配 related_resources 时，不发任何请求
func TestSyncResources_ExplicitIdsWithoutRelatedResources(t *testing.T) {
	listCalled := false
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			listCalled = true
			return nil, nil
		},
	}

	scrapeItems := []config.ScrapeItem{{
		ProductKey:  "uhost",
		ResourceIds: []string{"uhost-001"},
		Metrics:     []string{"cpu_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}}

	c := newTestCache(mock, &config.Config{Scrape: scrapeItems})

	c.resources.sync(context.Background(), c.cfg.Scrape)

	if listCalled {
		t.Error("ListAllResources should not be called when neither all_resource_id nor related_resources is set")
	}
}

// 配错的 resource_ids 要提前报出来（否则只会静默查不到数据）
func TestCheckConfiguredResourceIds_ReportsMissing(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-001", "uhost-002"), nil
		},
	}

	c := newTestCacheWithLog(mock, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:       "uhost",
		ResourceIds:      []string{"uhost-001", "uhost-404", "uhost-405"},
		Metrics:          []string{"cpu_usage"},
		ProjectId:        "org-test",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}}, zap.New(core).Sugar())

	c.resources.sync(context.Background(), c.cfg.Scrape)

	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("expected 1 warning, got %d: %v", len(entries), entries)
	}
	msg := entries[0].Message
	for _, want := range []string{"uhost-404", "uhost-405"} {
		if !strings.Contains(msg, want) {
			t.Errorf("warning should name the missing id %s, got: %s", want, msg)
		}
	}
	// 合法的不应出现在告警里
	if strings.Contains(msg, "uhost-001") {
		t.Errorf("warning should not mention the valid id, got: %s", msg)
	}
}

// 全部合法时不报
func TestCheckConfiguredResourceIds_NoWarningWhenAllValid(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-001", "uhost-002"), nil
		},
	}

	c := newTestCacheWithLog(mock, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:       "uhost",
		ResourceIds:      []string{"uhost-001", "uhost-002"},
		Metrics:          []string{"cpu_usage"},
		ProjectId:        "org-test",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}}, zap.New(core).Sugar())

	c.resources.sync(context.Background(), c.cfg.Scrape)

	if entries := logs.All(); len(entries) != 0 {
		t.Errorf("expected no warning, got %v", entries)
	}
}

// 每轮同步都告警，配错的资源 ID 持续提醒
func TestCheckConfiguredResourceIds_WarnsEverySync(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-001"), nil
		},
	}

	c := newTestCacheWithLog(mock, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:       "uhost",
		ResourceIds:      []string{"uhost-404"},
		Metrics:          []string{"cpu_usage"},
		ProjectId:        "org-test",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}}, zap.New(core).Sugar())

	for i := 0; i < 3; i++ {
		c.resources.sync(context.Background(), c.cfg.Scrape)
	}

	if entries := logs.All(); len(entries) != 3 {
		t.Errorf("expected 3 warnings across 3 syncs, got %d: %v", len(entries), entries)
	}
}

// 资源清单没同步成功时不要报「ID 非法」，否则接口失败会被误报成配置错误
func TestCheckConfiguredResourceIds_SkipsWhenListUnavailable(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return nil, context.DeadlineExceeded
		},
	}

	c := newTestCacheWithLog(mock, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:       "uhost",
		ResourceIds:      []string{"uhost-404"},
		Metrics:          []string{"cpu_usage"},
		ProjectId:        "org-test",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}}, zap.New(core).Sugar())

	c.resources.sync(context.Background(), c.cfg.Scrape)

	// 只有「拉清单失败」那条 Error，不应有「ID 不存在」的 Warn
	for _, e := range logs.All() {
		if strings.Contains(e.Message, "不存在") {
			t.Errorf("should not report missing ids when the list fetch failed, got: %s", e.Message)
		}
	}
}
