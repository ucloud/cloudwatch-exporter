package cache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// 每个「源采集项 × 关联产品」各自派生一个目标，键是「源键/关联产品」
func TestBuildTargets_PerSource(t *testing.T) {
	items := []config.ScrapeItem{
		{ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip", "ulbserver"}},
		// 另一个源产品也关联 eip：各自派生，不合并
		{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		// 不同地域，独立目标
		{ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj3", RelatedResources: []string{"eip"}},
	}

	targets := buildTargets(items)

	if len(targets) != 4 {
		t.Fatalf("expected 4 targets, got %d", len(targets))
	}

	byKey := make(map[string]relatedTarget, len(targets))
	for _, tg := range targets {
		byKey[tg.Key] = tg
		if !tg.Item.AllMetrics {
			t.Errorf("%s: expected AllMetrics=true for related target", tg.Item.ProductKey)
		}
		if !tg.Item.AllResourceId {
			t.Errorf("%s: expected AllResourceId=true (resource list resolved from cache)", tg.Item.ProductKey)
		}
	}

	for _, key := range []string{
		"ulb/org-a/cn-bj2/eip",
		"ulb/org-a/cn-bj2/ulbserver",
		"uhost/org-a/cn-bj2/eip",
		"ulb/org-a/cn-bj3/eip",
	} {
		if _, ok := byKey[key]; !ok {
			t.Errorf("expected target %s", key)
		}
	}

	tg := byKey["ulb/org-a/cn-bj2/eip"]
	if len(tg.sources) != 1 || tg.sources[0].ProductKey != "ulb" {
		t.Errorf("expected a single ulb source, got %v", tg.sources)
	}
}

// 同一源键拆成多条配置、都配了同一关联产品时落成一个目标，源资源范围取并集
func TestBuildTargets_MergesSameSourceEntries(t *testing.T) {
	items := []config.ScrapeItem{
		{ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		{ProductKey: "ulb", ResourceIds: []string{"ulb-2"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
	}

	targets := buildTargets(items)

	if len(targets) != 1 {
		t.Fatalf("expected 1 target, got %d", len(targets))
	}
	if len(targets[0].sources) != 2 {
		t.Errorf("expected both source entries merged, got %d", len(targets[0].sources))
	}
}

// 派生目标各自沿用自己源采集项的别名
func TestBuildTargets_InheritsSourceAliases(t *testing.T) {
	items := []config.ScrapeItem{
		{
			ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
		},
		{
			ProductKey: "nlb", ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "nlb_id"},
		},
	}

	byKey := make(map[string]relatedTarget)
	for _, tg := range buildTargets(items) {
		byKey[tg.Key] = tg
	}

	if got := byKey["ulb/org-a/cn-bj2/eip"].Item.LabelAliases[config.DerivedSourceResourceIDLabel]; got != "ulb_id" {
		t.Errorf("expected the ulb target to inherit ulb_id, got %q", got)
	}
	if got := byKey["nlb/org-a/cn-bj2/eip"].Item.LabelAliases[config.DerivedSourceResourceIDLabel]; got != "nlb_id" {
		t.Errorf("expected the nlb target to inherit nlb_id, got %q", got)
	}
}

// 同一产品既被普通采集又被当作关联资源采集时，构造缓存即告警（会产出两组序列）。
// 同一关联产品被多个源派生时只提示一次。
func TestNew_WarnsOverlap(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	items := []config.ScrapeItem{
		{ProductKey: "eip", ResourceIds: []string{"eip-1"}, ProjectId: "org-a", Region: "cn-bj2"},
		{
			ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
		},
		{
			ProductKey: "nlb", ResourceIds: []string{"nlb-1"}, ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
		},
	}
	_ = newTestCacheWithLog(&mockClient{}, &config.Config{Scrape: items}, zap.New(core).Sugar())

	all := logs.All()
	if len(all) != 1 {
		t.Fatalf("expected 1 overlap warning, got %d: %v", len(all), all)
	}
	msg := all[0].Message
	if !strings.Contains(msg, "eip") || !strings.Contains(msg, config.DerivedSourceResourceIDLabel) {
		t.Errorf("warning should name the product and the extra label, got: %s", msg)
	}
}

func TestSyncRelatedResources(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			if resourceType != 11 || relatedResourceType != 10 {
				t.Errorf("expected types 11 -> 10, got %d -> %d", resourceType, relatedResourceType)
			}
			if len(sourceResourceIds) != 1 || sourceResourceIds[0] != "ulb-1" {
				t.Errorf("expected source ids [ulb-1], got %v", sourceResourceIds)
			}
			return map[string][]string{"ulb-1": {"eip-1", "eip-2"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	key := "ulb/org-a/cn-bj2/eip"
	got, ok := c.ResourceIds(key)
	if !ok {
		t.Fatalf("expected the related target to be synced")
	}
	if len(got) != 2 || got[0] != "eip-1" || got[1] != "eip-2" {
		t.Fatalf("expected [eip-1 eip-2], got %v", got)
	}

	if src := c.SourceResourceOf(key, "eip-1"); src != "ulb-1" {
		t.Errorf("expected eip-1 -> ulb-1, got %q", src)
	}
	if src := c.SourceResourceOf(key, "eip-2"); src != "ulb-1" {
		t.Errorf("expected eip-2 -> ulb-1, got %q", src)
	}
	if src := c.SourceResourceOf(key, "eip-unknown"); src != "" {
		t.Errorf("expected empty for unknown resource, got %q", src)
	}
}

// 不同源产品各自派生目标：各查各的、各写各的缓存。
// 同一关联资源被两个源同时关联时，两边各采一次，归属分别写各自的源资源。
func TestSyncRelatedResources_PerSourceTargets(t *testing.T) {
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "nlb": 365, "eip": 10}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			// 每个源产品各调一次，且传的是自己的源类型
			switch resourceType {
			case 11: // ulb
				return map[string][]string{"ulb-1": {"eip-shared", "eip-ulb"}}, nil
			case 365: // nlb
				return map[string][]string{"nlb-1": {"eip-shared", "eip-nlb"}}, nil
			}
			return nil, fmt.Errorf("unexpected resourceType=%d", resourceType)
		},
	}

	items := []config.ScrapeItem{
		{ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		{ProductKey: "nlb", ResourceIds: []string{"nlb-1"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
	}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	ulbKey := "ulb/org-a/cn-bj2/eip"
	nlbKey := "nlb/org-a/cn-bj2/eip"

	ulbIds, ok := c.ResourceIds(ulbKey)
	if !ok || len(ulbIds) != 2 || ulbIds[0] != "eip-shared" || ulbIds[1] != "eip-ulb" {
		t.Fatalf("expected [eip-shared eip-ulb] for ulb, got %v", ulbIds)
	}
	nlbIds, ok := c.ResourceIds(nlbKey)
	if !ok || len(nlbIds) != 2 || nlbIds[0] != "eip-nlb" || nlbIds[1] != "eip-shared" {
		t.Fatalf("expected [eip-nlb eip-shared] for nlb, got %v", nlbIds)
	}

	// 归属各写各的源资源；另一个源的目标下查不到
	if src := c.SourceResourceOf(ulbKey, "eip-shared"); src != "ulb-1" {
		t.Errorf("expected eip-shared -> ulb-1 under the ulb target, got %q", src)
	}
	if src := c.SourceResourceOf(nlbKey, "eip-shared"); src != "nlb-1" {
		t.Errorf("expected eip-shared -> nlb-1 under the nlb target, got %q", src)
	}
	if src := c.SourceResourceOf(ulbKey, "eip-nlb"); src != "" {
		t.Errorf("expected no attribution across targets, got %q", src)
	}
}

// 同一源键拆成多条配置时，源资源范围取并集后只调一次接口
func TestSyncRelatedResources_SameSourceEntriesUnion(t *testing.T) {
	var calls [][]string
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			calls = append(calls, sourceResourceIds)
			return map[string][]string{
				"ulb-1": {"eip-1", "eip-shared"},
				"ulb-2": {"eip-2", "eip-shared"},
			}, nil
		},
	}

	items := []config.ScrapeItem{
		{ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		{ProductKey: "ulb", ResourceIds: []string{"ulb-2"}, ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
	}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	if len(calls) != 1 {
		t.Fatalf("expected 1 call with the merged scope, got %d: %v", len(calls), calls)
	}
	if !slices.Equal(calls[0], []string{"ulb-1", "ulb-2"}) {
		t.Errorf("expected the union scope [ulb-1 ulb-2], got %v", calls[0])
	}

	key := "ulb/org-a/cn-bj2/eip"
	got, ok := c.ResourceIds(key)
	if !ok || len(got) != 3 || got[0] != "eip-1" || got[1] != "eip-2" || got[2] != "eip-shared" {
		t.Fatalf("expected the union [eip-1 eip-2 eip-shared], got %v", got)
	}
	if src := c.SourceResourceOf(key, "eip-1"); src != "ulb-1" {
		t.Errorf("expected eip-1 -> ulb-1, got %q", src)
	}
	if src := c.SourceResourceOf(key, "eip-2"); src != "ulb-2" {
		t.Errorf("expected eip-2 -> ulb-2, got %q", src)
	}
	// 同一关联资源被多个源资源关联时，归属取源资源 ID 排序在前的
	if src := c.SourceResourceOf(key, "eip-shared"); src != "ulb-1" {
		t.Errorf("expected eip-shared -> ulb-1, got %q", src)
	}

	// 再同步一次，归属必须稳定（不能因 map 遍历顺序抖动）
	c.syncAll(context.Background())
	if src := c.SourceResourceOf(key, "eip-shared"); src != "ulb-1" {
		t.Errorf("after resync expected eip-shared -> ulb-1, got %q", src)
	}
}

func TestSyncRelatedResources_KeepsCacheOnFailure(t *testing.T) {
	fail := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			if fail {
				return nil, errors.New("upstream boom")
			}
			return map[string][]string{"ulb-1": {"eip-1"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})

	// 第一轮成功
	c.syncAll(context.Background())
	key := "ulb/org-a/cn-bj2/eip"
	if got, _ := c.ResourceIds(key); len(got) != 1 {
		t.Fatalf("expected [eip-1] after first sync, got %v", got)
	}

	// 第二轮上游失败，应保留上一份缓存而不是清空
	fail = true
	c.syncAll(context.Background())
	if got, _ := c.ResourceIds(key); len(got) != 1 || got[0] != "eip-1" {
		t.Errorf("expected previous cache kept on failure, got %v", got)
	}
}

// 源产品下确实没有资源时，不能调用接口（不传 ResourceIds 会被上游当成「全部」）
func TestSyncRelatedResources_EmptySourceResources(t *testing.T) {
	listCalled := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return nil, nil // 源产品下没有资源
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			listCalled = true
			return nil, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		AllResourceId:    true,
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})
	// 先跑一次同步，让源产品在缓存里存在但为空
	c.syncAll(context.Background())

	if listCalled {
		t.Error("expected no ListRelatedResources call when the source product has no resources")
	}
	key := "ulb/org-a/cn-bj2/eip"
	got, ok := c.ResourceIds(key)
	if !ok {
		t.Fatal("expected an empty related cache entry to be written")
	}
	if len(got) != 0 {
		t.Errorf("expected empty related cache, got %v", got)
	}
}

func TestSyncRelatedResources_NoProductType(t *testing.T) {
	// 源产品在「接口、配置、内置」三处都拿不到类型时应跳过，且不写入缓存。
	// 这里特意不用 ulb：ulb 有内置兜底（11），走不到失败分支。
	listCalled := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"eip": 10}, nil // 目标能解析，才能走到源解析
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			listCalled = true
			return nil, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "no-such-product",
		ResourceIds:      []string{"src-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	if listCalled {
		t.Error("expected no ListRelatedResources call when ProductType is unavailable")
	}
	if _, ok := c.ResourceIds("no-such-product/org-a/cn-bj2/eip"); ok {
		t.Error("expected no cache entry when the source type is unavailable")
	}
}

// 复现线上场景：ulb 在库里是下线状态，ListMonitorProduct 不返回它，
// 它自己也没有指标，只能靠内置兜底拿到 11。
func TestSyncRelatedResources_UsesBuiltinTypeForOfflineProduct(t *testing.T) {
	var gotSourceType, gotRelatedType int64
	metricsCalled := false
	mock := &mockClient{
		// 产品列表里没有 ulb（下线状态）
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"eip": 10}, nil
		},
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			metricsCalled = true
			return []client.MetricDef{}, nil // 指标接口不应参与类型解析
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			gotSourceType, gotRelatedType = resourceType, relatedResourceType
			return map[string][]string{"ulb-1": {"eip-1"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	if gotSourceType != 11 || gotRelatedType != 10 {
		t.Errorf("expected types 11 -> 10, got %d -> %d", gotSourceType, gotRelatedType)
	}
	if got, ok := c.ResourceIds("ulb/org-a/cn-bj2/eip"); !ok || len(got) != 1 || got[0] != "eip-1" {
		t.Fatalf("expected [eip-1], got %v", got)
	}
	// 类型解析已经收敛成「产品列表 > 配置 > 内置」，不再从指标反推
	if metricsCalled {
		t.Error("expected GetProductMetrics NOT to be called for type resolution")
	}
}

// 源产品没有指标（GetProductMetrics 返回空列表）时，用 ListMonitorProduct 拿数字类型
func TestSyncRelatedResources_MetriclessSourceUsesProductList(t *testing.T) {
	listCalled := false
	mock := &mockClient{
		// ulb 没有任何指标
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{}, nil
		},
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10, "ulbserver": 12}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			listCalled = true
			if resourceType != 11 || relatedResourceType != 10 {
				t.Errorf("expected types 11 -> 10, got %d -> %d", resourceType, relatedResourceType)
			}
			return map[string][]string{"ulb-1": {"eip-1"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	if !listCalled {
		t.Fatal("expected ListRelatedResources to be called (product list should supply types)")
	}
	key := "ulb/org-a/cn-bj2/eip"
	if got, ok := c.ResourceIds(key); !ok || len(got) != 1 || got[0] != "eip-1" {
		t.Fatalf("expected [eip-1], got %v", got)
	}
	if src := c.SourceResourceOf(key, "eip-1"); src != "ulb-1" {
		t.Errorf("expected eip-1 -> ulb-1, got %q", src)
	}
}

// TestRelatedResources_NoImpactWhenUnconfigured 固化「最小影响」：未配置 related_resources 时，
// 关联资源相关逻辑必须完全空转，不产生任何额外 API 调用。
func TestRelatedResources_NoImpactWhenUnconfigured(t *testing.T) {
	relatedCalled := false
	productMetricsCalled := false
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-1"), nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			relatedCalled = true
			return nil, nil
		},
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			productMetricsCalled = true
			return nil, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:    "uhost",
		AllResourceId: true,
		ProjectId:     "org-a",
		Region:        "cn-bj2",
		Metrics:       []string{"cpu"},
	}}

	c := newTestCache(mock, &config.Config{Scrape: items})

	c.syncAll(context.Background())

	if relatedCalled {
		t.Error("expected no ListRelatedResources call when related_resources is not configured")
	}
	if productMetricsCalled {
		t.Error("expected no GetProductMetrics call for related type resolution when unconfigured")
	}
	if len(c.relations.entries) != 0 {
		t.Error("expected the relation cache to stay empty when unconfigured")
	}
}

// 源项同时配了 all_resource_id 和显式 resource_ids 时，关联查询的范围与采集侧一致：
// 以资源清单缓存为准，缓存没同步出来时才退回显式 resource_ids
func TestSyncRelatedResources_AllResourceIdPreferredOverExplicitIds(t *testing.T) {
	var gotScope []string
	listFailed := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			if listFailed {
				return nil, context.DeadlineExceeded
			}
			return resourceItems("ulb-1", "ulb-2"), nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			gotScope = sourceResourceIds
			return map[string][]string{sourceResourceIds[0]: {"eip-1"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		AllResourceId:    true,
		ResourceIds:      []string{"ulb-9"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	// 清单已同步：以清单为准
	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())
	if !slices.Equal(gotScope, []string{"ulb-1", "ulb-2"}) {
		t.Errorf("expected the synced resource list to win, got %v", gotScope)
	}

	// 清单拉取失败（缓存里没有）：退回显式 resource_ids
	listFailed = true
	gotScope = nil
	c2 := newTestCache(mock, &config.Config{Scrape: items})
	c2.syncAll(context.Background())
	if !slices.Equal(gotScope, []string{"ulb-9"}) {
		t.Errorf("expected the explicit resource_ids as fallback, got %v", gotScope)
	}
}

// 源资源清单没拉到时，本轮关联关系整体跳过，保留上一份
func TestSyncRelated_KeepsCacheWhenSourceListUnavailable(t *testing.T) {
	listFailed := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			if listFailed {
				return nil, context.DeadlineExceeded
			}
			return resourceItems("ulb-1"), nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			return map[string][]string{"ulb-1": {"eip-1"}}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey: "ulb", AllResourceId: true, ProjectId: "org-a", Region: "cn-bj2",
		RelatedResources: []string{"eip"},
	}}
	c := newTestCache(mock, &config.Config{Scrape: items})
	c.syncAll(context.Background())

	key := "ulb/org-a/cn-bj2/eip"
	if got, _ := c.ResourceIds(key); len(got) != 1 || got[0] != "eip-1" {
		t.Fatalf("expected [eip-1] after the first sync, got %v", got)
	}

	// 资源清单拉取失败 -> 源资源列表不可用 -> 本轮跳过，保留上一份
	listFailed = true
	c.syncAll(context.Background())

	if got, _ := c.ResourceIds(key); len(got) != 1 || got[0] != "eip-1" {
		t.Errorf("expected the previous related cache to survive, got %v", got)
	}
}

// 源资源清单从未同步成功过时，本轮关联关系跳过并告警
func TestSyncRelated_SkipsWhenSourceListNeverSynced(t *testing.T) {
	relatedCalled := false
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "eip": 10}, nil
		},
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return nil, context.DeadlineExceeded
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			relatedCalled = true
			return nil, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey: "ulb", AllResourceId: true, ProjectId: "org-a", Region: "cn-bj2",
		RelatedResources: []string{"eip"},
	}}
	c := newTestCacheWithLog(mock, &config.Config{Scrape: items}, zap.New(core).Sugar())
	c.syncAll(context.Background())

	if relatedCalled {
		t.Error("expected no ListRelatedResources call when the source resource list is unavailable")
	}
	if _, ok := c.ResourceIds("ulb/org-a/cn-bj2/eip"); ok {
		t.Error("expected no related cache entry when the source resource list is unavailable")
	}
	if n := logs.FilterMessageSnippet("源资源列表尚未就绪").Len(); n != 1 {
		t.Errorf("expected 1 warning about the unavailable source resource list, got %d", n)
	}
}
