package poller

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// mockClient 模拟客户端
type mockClient struct {
	queryInstantFunc                   func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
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

func (m *mockClient) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
	if m.queryInstantFunc != nil {
		return m.queryInstantFunc(ctx, productKey, projectId, region, metricInfos)
	}
	return &client.QueryInstantResponse{}, nil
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

// resourceItems 由资源 ID 列表构造 ResourceItem（不带资源名）。
// 需要资源名的用例直接用 client.ResourceItem{ResourceId: ..., Name: ...}。
func resourceItems(ids ...string) []client.ResourceItem {
	items := make([]client.ResourceItem, 0, len(ids))
	for _, id := range ids {
		items = append(items, client.ResourceItem{ResourceId: id})
	}
	return items
}

// testPollOnce 测试辅助函数：执行 pollOnce 并处理工作队列
func testPollOnce(t *testing.T, p *Poller, scrapeItem config.ScrapeItem, intervalSec int) {
	t.Helper()

	workChan := make(chan workItem, 10)
	resultChan := make(chan workResult, 10)
	ctx := context.Background()

	// 启动一个 worker
	go func() {
		for work := range workChan {
			resp, err := p.client.QueryInstant(ctx, work.target.Item.ProductKey, work.target.Item.ProjectId, work.target.Item.Region, work.metricInfos)
			resultChan <- workResult{
				target:      work.target,
				response:    resp,
				err:         err,
				intervalSec: work.intervalSec,
			}
		}
		close(resultChan)
	}()

	// 启动结果收集器
	done := make(chan struct{})
	go func() {
		for result := range resultChan {
			if result.err != nil {
				continue
			}
			samples := p.convertToSamples(result.target, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
		close(done)
	}()

	// 调用 pollOnce
	p.pollOnce(ctx, normalTarget(scrapeItem), intervalSec, workChan)

	// 等待处理完成
	close(workChan)
	<-done
}

func TestPoller_PollOnce_Success(t *testing.T) {
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 45.5},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p, _ := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})

	testPollOnce(t, p, scrapeItem, 60)

	// 验证数据已存入 store
	samples := p.store.GetAll()
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if samples[0].Value != 45.5 {
		t.Errorf("expected value 45.5, got %f", samples[0].Value)
	}
	if samples[0].ProductKey != "cvm" {
		t.Errorf("expected productKey cvm, got %s", samples[0].ProductKey)
	}
}

func TestPoller_PollOnce_ClientError(t *testing.T) {
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return nil, errors.New("network error")
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p, _ := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})

	// pollOnce 不返回 error，只记录日志，因此不会导致测试失败
	testPollOnce(t, p, scrapeItem, 60)

	// 验证 store 仍为空
	samples := p.store.GetAll()
	if len(samples) != 0 {
		t.Errorf("expected 0 samples after error, got %d", len(samples))
	}
}

func TestPoller_PollOnce_MultipleMetrics(t *testing.T) {
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 45.5},
					},
				},
				{
					Metric:     "mem_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 60.2},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage", "mem_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p, _ := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})

	testPollOnce(t, p, scrapeItem, 60)

	// 验证两个指标都存入
	samples := p.store.GetAll()
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(samples))
	}

	// 验证值
	found := map[string]float64{}
	for _, s := range samples {
		found[s.Metric] = s.Value
	}
	if found["cpu_usage"] != 45.5 {
		t.Errorf("expected cpu_usage=45.5, got %f", found["cpu_usage"])
	}
	if found["mem_usage"] != 60.2 {
		t.Errorf("expected mem_usage=60.2, got %f", found["mem_usage"])
	}
}

func TestExpandMetricInfos_WithTags(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1"},
		Metrics:     []string{"cpu_usage"},
		Tags: map[string][]string{
			"status": {"Running", "Stopped"},
		},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 1 个资源 × 1 个指标 = 1 个请求项
	if len(reqs) != 1 {
		t.Fatalf("expected 1 metric request, got %d", len(reqs))
	}

	// 验证 TagList 正确转换
	req := reqs[0]
	if len(req.TagList) != 1 {
		t.Fatalf("expected 1 tag in TagList, got %d", len(req.TagList))
	}

	tag := req.TagList[0]
	if tag.TagKey != "status" {
		t.Errorf("expected tag key 'status', got %q", tag.TagKey)
	}
	if len(tag.TagValues) != 2 {
		t.Errorf("expected 2 tag values, got %d", len(tag.TagValues))
	}
	if tag.TagValues[0] != "Running" || tag.TagValues[1] != "Stopped" {
		t.Errorf("expected values [Running Stopped], got %v", tag.TagValues)
	}
}

func TestExpandMetricInfos_WithMultipleTags(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1", "uhost-2"},
		Metrics:     []string{"cpu_usage"},
		Tags: map[string][]string{
			"status": {"Running"},
			"env":    {"prod", "staging"},
		},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 2 个资源 × 1 个指标 = 2 个请求项
	if len(reqs) != 2 {
		t.Fatalf("expected 2 metric requests, got %d", len(reqs))
	}

	// 每个请求都应包含相同的 TagList（两个 tag key）
	for i, req := range reqs {
		if len(req.TagList) != 2 {
			t.Errorf("req[%d]: expected 2 tags in TagList, got %d", i, len(req.TagList))
		}

		// 验证 tagList 中包含 status 和 env
		foundKeys := make(map[string][]string)
		for _, tag := range req.TagList {
			foundKeys[tag.TagKey] = tag.TagValues
		}

		if values, ok := foundKeys["status"]; !ok {
			t.Errorf("req[%d]: expected 'status' tag", i)
		} else if len(values) != 1 || values[0] != "Running" {
			t.Errorf("req[%d]: expected status values [Running], got %v", i, values)
		}

		if values, ok := foundKeys["env"]; !ok {
			t.Errorf("req[%d]: expected 'env' tag", i)
		} else if len(values) != 2 {
			t.Errorf("req[%d]: expected 2 env values, got %d", i, len(values))
		}
	}
}

func TestExpandMetricInfos(t *testing.T) {
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-1", "uhost-2"},
		Metrics:     []string{"cpu_usage", "mem_usage"},
	}

	reqs := expandMetricInfos(scrapeItem)

	// 期望 2 个资源 × 2 个指标 = 4 个请求项
	if len(reqs) != 4 {
		t.Fatalf("expected 4 metric requests, got %d", len(reqs))
	}

	// 验证笛卡尔积正确
	expectedCombos := map[string]bool{
		"uhost-1/cpu_usage": false,
		"uhost-1/mem_usage": false,
		"uhost-2/cpu_usage": false,
		"uhost-2/mem_usage": false,
	}

	for _, req := range reqs {
		key := req.ResourceId + "/" + req.Metric
		if _, exists := expectedCombos[key]; !exists {
			t.Errorf("unexpected combination: %s", key)
		}
		expectedCombos[key] = true
	}

	for combo, found := range expectedCombos {
		if !found {
			t.Errorf("missing expected combination: %s", combo)
		}
	}
}

func TestStore_PutAndGetAll(t *testing.T) {
	store := NewStore()

	now := time.Now().Unix()
	samples := []Sample{
		{
			ProductKey: "cvm",
			Metric:     "cpu_usage",
			ResourceId: "uhost-1",
			Value:      45.5,
			Timestamp:  now,
			StaleAt:    now + 180,
		},
		{
			ProductKey: "cvm",
			Metric:     "mem_usage",
			ResourceId: "uhost-1",
			Value:      60.2,
			Timestamp:  now,
			StaleAt:    now + 180,
		},
	}

	store.PutBatch(samples)

	retrieved := store.GetAll()
	if len(retrieved) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(retrieved))
	}
}

func TestStore_Prune(t *testing.T) {
	store := NewStore()

	now := time.Now().Unix()

	// 插入一个已过期的样本
	staleSample := Sample{
		ProductKey: "cvm",
		Metric:     "cpu_usage",
		ResourceId: "uhost-1",
		Value:      10.0,
		Timestamp:  now - 200,
		StaleAt:    now - 100, // 已过期
	}
	store.Put(staleSample)

	// 插入一个未过期的样本
	freshSample := Sample{
		ProductKey: "cvm",
		Metric:     "mem_usage",
		ResourceId: "uhost-1",
		Value:      20.0,
		Timestamp:  now,
		StaleAt:    now + 100, // 未过期
	}
	store.Put(freshSample)

	// 清理前应有 2 个样本（GetAll 不做过滤，Prune 负责清理）
	if len(store.GetAll()) != 2 {
		t.Fatalf("expected 2 samples before prune, got %d", len(store.GetAll()))
	}

	// 清理
	store.Prune()

	// 清理后只剩 1 个
	samples := store.GetAll()
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample after prune, got %d", len(samples))
	}
	if samples[0].Metric != "mem_usage" {
		t.Errorf("expected mem_usage to remain, got %s", samples[0].Metric)
	}
}

func TestPoller_AllMetrics(t *testing.T) {
	// 模拟 QueryInstant 返回
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 45.5},
					},
				},
				{
					Metric:     "mem_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 60.2},
					},
				},
				{
					Metric:     "disk_usage",
					ResourceId: "uhost-123",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 75.0},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		AllMetrics:  true, // 启用 all_metrics
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p, meta := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})
	meta.metricDefs["cvm"] = []client.MetricDef{
		{Metric: "cpu_usage", FrequencyMs: 60000},
		{Metric: "mem_usage", FrequencyMs: 60000},
		{Metric: "disk_usage", FrequencyMs: 60000},
	}

	// 走真实的 all_metrics 解析路径，再按分组采集
	groups, _ := p.meta.MetricGroups(context.Background(), scrapeItem)
	if len(groups) != 1 {
		t.Fatalf("expected 1 frequency group, got %d", len(groups))
	}
	for _, g := range groups {
		groupItem := scrapeItem
		groupItem.Metrics = g.Metrics
		groupItem.AllMetrics = false
		testPollOnce(t, p, groupItem, g.IntervalSec)
	}

	// 验证获取了 3 个指标的数据
	samples := p.store.GetAll()
	if len(samples) != 3 {
		t.Fatalf("expected 3 samples (all metrics), got %d", len(samples))
	}

	// 验证指标名称
	foundMetrics := make(map[string]bool)
	for _, s := range samples {
		foundMetrics[s.Metric] = true
	}

	expectedMetrics := []string{"cpu_usage", "mem_usage", "disk_usage"}
	for _, metric := range expectedMetrics {
		if !foundMetrics[metric] {
			t.Errorf("expected metric %s not found", metric)
		}
	}
}

func TestResolveFrequencyGroups(t *testing.T) {
	p, meta := newTestPoller(nil, nil)
	meta.metricDefs["cvm"] = []client.MetricDef{
		{Metric: "cpu_usage", FrequencyMs: 60000},
		{Metric: "mem_usage", FrequencyMs: 60000},
		{Metric: "disk_usage", FrequencyMs: 300000},
	}

	item := config.ScrapeItem{
		ProductKey: "cvm",
		AllMetrics: true,
		ProjectId:  "org-test",
	}

	groups, _ := p.meta.MetricGroups(context.Background(), item)

	// 应该有两个频率组：60s（60000ms）和 300s（300000ms）
	if len(groups) != 2 {
		t.Fatalf("expected 2 frequency groups, got %d", len(groups))
	}

	// 验证分组
	groupMap := make(map[int32][]string)
	for _, g := range groups {
		groupMap[g.FrequencyMs] = g.Metrics
	}

	if metrics, ok := groupMap[60000]; !ok {
		t.Error("expected 60s frequency group")
	} else if len(metrics) != 2 {
		t.Errorf("expected 2 metrics in 60s group, got %d", len(metrics))
	}

	if metrics, ok := groupMap[300000]; !ok {
		t.Error("expected 300s interval group")
	} else if len(metrics) != 1 {
		t.Errorf("expected 1 metric in 300s group, got %d", len(metrics))
	}
}

func TestResolveFrequencyGroups_ExplicitMetrics(t *testing.T) {
	p, meta := newTestPoller(nil, nil)
	meta.metricDefs["cvm"] = []client.MetricDef{
		{Metric: "cpu_usage", FrequencyMs: 60000},
		{Metric: "mem_usage", FrequencyMs: 300000},
		{Metric: "disk_usage", FrequencyMs: 10000},
	}

	item := config.ScrapeItem{
		ProductKey: "cvm",
		Metrics:    []string{"cpu_usage", "disk_usage"}, // 只指定两个
		AllMetrics: false,
		ProjectId:  "org-test",
	}

	groups, _ := p.meta.MetricGroups(context.Background(), item)

	// 应该只有两个频率组（mem_usage 被过滤掉了）
	if len(groups) != 2 {
		t.Fatalf("expected 2 frequency groups, got %d", len(groups))
	}

	groupMap := make(map[int32][]string)
	for _, g := range groups {
		groupMap[g.FrequencyMs] = g.Metrics
	}

	if metrics, ok := groupMap[60000]; !ok {
		t.Error("expected 60s frequency group for cpu_usage")
	} else if len(metrics) != 1 || metrics[0] != "cpu_usage" {
		t.Errorf("unexpected metrics in 60s group: %v", metrics)
	}

	if metrics, ok := groupMap[10000]; !ok {
		t.Error("expected 10s interval group for disk_usage")
	} else if len(metrics) != 1 || metrics[0] != "disk_usage" {
		t.Errorf("unexpected metrics in 10s group: %v", metrics)
	}
}

func TestResolveFrequencyGroups_Fallback(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return nil, errors.New("api error")
		},
	}

	p, _ := newTestPoller(mock, nil)

	item := config.ScrapeItem{
		ProductKey: "cvm",
		Metrics:    []string{"cpu_usage", "mem_usage"},
		AllMetrics: false,
		ProjectId:  "org-test",
	}

	groups, _ := p.meta.MetricGroups(context.Background(), item)

	// API 失败时应降级到配置里的 metrics，按 60s 采集
	if len(groups) != 1 {
		t.Fatalf("expected 1 fallback group, got %d", len(groups))
	}
	if groups[0].IntervalSec != 60 {
		t.Errorf("expected fallback interval 60s, got %d", groups[0].IntervalSec)
	}
	if len(groups[0].Metrics) != 2 {
		t.Errorf("expected 2 fallback metrics, got %d", len(groups[0].Metrics))
	}
}

func TestPoller_PollOnce_AllResourceId(t *testing.T) {
	mockResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-001",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 45.5},
					},
				},
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-002",
					Results: []client.MetricResult{
						{Timestamp: time.Now().Unix(), Value: 60.0},
					},
				},
			},
		},
	}

	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true, // 无 ResourceIds，从缓存获取
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p, meta := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})
	meta.setResources("uhost", "org-test", "cn-bj2", resourceItems("uhost-001", "uhost-002"))

	testPollOnce(t, p, scrapeItem, 60)

	// 验证两个资源的数据都已存入
	samples := p.store.GetAll()
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples (2 resources × 1 metric), got %d", len(samples))
	}

	resourceIds := make(map[string]bool)
	for _, s := range samples {
		resourceIds[s.ResourceId] = true
		if s.Value != 45.5 && s.Value != 60.0 {
			t.Errorf("unexpected value %f for resource %s", s.Value, s.ResourceId)
		}
	}
	if !resourceIds["uhost-001"] {
		t.Error("expected sample for uhost-001")
	}
	if !resourceIds["uhost-002"] {
		t.Error("expected sample for uhost-002")
	}
}

func TestPoller_PollOnce_AllResourceIdEmptyCache(t *testing.T) {
	// 缓存为空时应跳过轮询
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			t.Error("QueryInstant should not be called when cache is empty")
			return nil, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true,
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p, _ := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})

	testPollOnce(t, p, scrapeItem, 60)

	// 缓存为空，不应有任何样本
	samples := p.store.GetAll()
	if len(samples) != 0 {
		t.Errorf("expected 0 samples with empty cache, got %d", len(samples))
	}
}

func TestPoller_PollOnce_AllResourceIdFallsBackToExplicitIds(t *testing.T) {
	// all_resource_id=true 同时显式配了 resource_ids：缓存还没同步出来时用显式的，
	// 不要因为缓存为空就把这次采集丢掉
	var gotResourceIds []string
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			for _, mi := range metricInfos {
				gotResourceIds = append(gotResourceIds, mi.ResourceId)
			}
			return &client.QueryInstantResponse{
				Data: client.QueryInstantData{
					List: []client.MetricInfo{{
						Metric:     "cpu_usage",
						ResourceId: "uhost-009",
						Results:    []client.MetricResult{{Timestamp: time.Now().Unix(), Value: 1}},
					}},
				},
			}, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true,
		ResourceIds:   []string{"uhost-009"},
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p, _ := newTestPoller(mock, &config.Config{
		Scrape:     []config.ScrapeItem{scrapeItem},
		Poller:     config.PollerConfig{StaleMultiplier: 3},
		DataSource: config.DataSourceConfig{Concurrency: 4},
	})

	testPollOnce(t, p, scrapeItem, 60)

	if len(gotResourceIds) != 1 || gotResourceIds[0] != "uhost-009" {
		t.Errorf("expected explicit resource_ids to be used, got %v", gotResourceIds)
	}
	if samples := p.store.GetAll(); len(samples) != 1 {
		t.Errorf("expected 1 sample, got %d", len(samples))
	}
}

func TestStore_SameLabelsOverwrite(t *testing.T) {
	store := NewStore()
	labels := map[string]string{"product_key": "uhost", "resource_id": "uhost-1"}

	store.Put(Sample{Metric: "cpu", Labels: labels, Value: 1})
	store.Put(Sample{Metric: "cpu", Labels: labels, Value: 2})

	got := store.GetAll()
	if len(got) != 1 {
		t.Fatalf("expected 1 series for identical labels, got %d", len(got))
	}
	if got[0].Value != 2 {
		t.Errorf("expected last write to win, got value %v", got[0].Value)
	}
}

func TestStore_DifferentLabelsAreDistinctSeries(t *testing.T) {
	// 同一采集目标、不同别名 → 最终 label 名不同 → 必须是两条独立序列，不能互相覆盖
	store := NewStore()

	store.Put(Sample{
		Metric: "cpu",
		Labels: map[string]string{"product_key": "uhost", "resource_id": "uhost-1"},
		Value:  1,
	})
	store.Put(Sample{
		Metric: "cpu",
		Labels: map[string]string{"product_key": "uhost", "id": "uhost-1"},
		Value:  2,
	})

	if got := len(store.GetAll()); got != 2 {
		t.Fatalf("expected 2 distinct series, got %d", got)
	}
}

func TestConvertToSamples_BuildsFinalLabels(t *testing.T) {
	p, _ := newTestPoller(nil, &config.Config{Poller: config.PollerConfig{StaleMultiplier: 3}})

	item := config.ScrapeItem{
		ProductKey:   "uhost",
		ProjectId:    "org-a",
		Region:       "cn-bj2",
		LabelAliases: map[string]string{"AZ": "az", "resource_id": "id"},
	}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:         "cpu_usage",
					ResourceId:     "uhost-1",
					ResourceName:   "host-a",
					ResourceRemark: "remark-a",
					Results: []client.MetricResult{
						{TagMap: map[string]string{"AZ": "cn-bj2-02"}, Timestamp: time.Now().Unix(), Value: 45.5},
					},
				},
			},
		},
	}

	samples := p.convertToSamples(normalTarget(item), 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}

	want := map[string]string{
		"product_key":     "uhost",
		"id":              "uhost-1", // 内置 label 被别名改名
		"region":          "cn-bj2",
		"project_id":      "org-a",
		"resource_name":   "host-a",
		"resource_remark": "remark-a",
		"az":              "cn-bj2-02", // 上游 TagMap key 被别名改名
	}
	got := samples[0].Labels
	if len(got) != len(want) {
		t.Fatalf("expected %d labels, got %d: %v", len(want), len(got), got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("expected %s=%q, got %q", k, v, got[k])
		}
	}
}

func TestConvertToSamples_LabelCollisionIsDeterministic(t *testing.T) {
	// 别名目标撞上另一个未被映射的上游 tag 时，结果必须稳定
	p, _ := newTestPoller(nil, &config.Config{Poller: config.PollerConfig{StaleMultiplier: 3}})
	item := config.ScrapeItem{
		ProductKey:   "uhost",
		ProjectId:    "org-a",
		Region:       "cn-bj2",
		LabelAliases: map[string]string{"NodeGroupId": "AZ"},
	}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-1",
					Results: []client.MetricResult{
						{TagMap: map[string]string{"AZ": "from-tag", "NodeGroupId": "from-nodegroup"}, Timestamp: time.Now().Unix(), Value: 1},
					},
				},
			},
		},
	}

	var first string
	for i := range 50 {
		got := p.convertToSamples(normalTarget(item), 60, resp)[0].Labels["AZ"]
		if i == 0 {
			first = got
			continue
		}
		if got != first {
			t.Fatalf("expected stable value, got %q then %q", first, got)
		}
	}
}

// TestBuildLabels_BuiltinNamesMatchConfig 防止 poller 产出的内置 label
// 与 config 用于校验别名冲突的保留名单脱节
func TestBuildLabels_BuiltinNamesMatchConfig(t *testing.T) {
	sample := Sample{
		ProductKey:     "cvm",
		ResourceId:     "uhost-123",
		ResourceName:   "test-host",
		ResourceRemark: "a remark",
		Region:         "cn-bj2",
		ProjectId:      "org-abc",
	}

	labels := buildLabels(rawLabels(sample, nil), nil)

	if len(labels) != len(config.BuiltinLabelNames) {
		t.Fatalf("expected %d built-in labels, got %d: %v", len(config.BuiltinLabelNames), len(labels), labels)
	}
	for _, name := range config.BuiltinLabelNames {
		if _, ok := labels[name]; !ok {
			t.Errorf("expected built-in label %q to be produced", name)
		}
	}
}

func TestSeriesKey_NoAmbiguity(t *testing.T) {
	// 值里含分隔符时，不同 label 集合不能拼出同一个键
	a := seriesKey("cpu", map[string]string{"a": "x/y=z"})
	b := seriesKey("cpu", map[string]string{"a": "x", "y": "z"})
	if a == b {
		t.Fatalf("key collision: %q == %q", a, b)
	}

	c := seriesKey("cpu", map[string]string{"r": "prod/db=1"})
	d := seriesKey("cpu", map[string]string{"r": "prod", "db": "1"})
	if c == d {
		t.Fatalf("key collision: %q == %q", c, d)
	}
}

func TestReportUnmatchedAliases(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	p, _ := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:   "uhost",
		ProjectId:    "org-a",
		Region:       "test03",
		LabelAliases: map[string]string{"ucs:general_ParentResourceID": "parent_resource_id"},
	}}}, zap.New(core).Sugar())
	key := "uhost/org-a/test03"

	// 上游实际返回的是点号，配置里写的是下划线（写错了）
	p.labels.recordLabelNames(key, map[string]struct{}{
		"ucs:general.ParentResourceID": {},
		"resource_id":                  {},
	})
	p.labels.reportUnmatched(key)

	entries := logs.All()
	if len(entries) != 1 {
		t.Fatalf("expected 1 warning, got %d: %v", len(entries), entries)
	}
	msg := entries[0].Message
	// 告警必须同时给出：写错的源名 + 实际可用的 label 名
	if !strings.Contains(msg, "ucs:general_ParentResourceID") {
		t.Errorf("warning should name the unmatched source, got: %s", msg)
	}
	if !strings.Contains(msg, "ucs:general.ParentResourceID") {
		t.Errorf("warning should list available label names, got: %s", msg)
	}
}

func TestReportUnmatchedAliases_MatchedSourceIsSilent(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	p, _ := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:   "uhost",
		ProjectId:    "org-a",
		Region:       "test03",
		LabelAliases: map[string]string{"ucs:general.ParentResourceID": "parent_resource_id"},
	}}}, zap.New(core).Sugar())
	key := "uhost/org-a/test03"
	p.labels.recordLabelNames(key, map[string]struct{}{"ucs:general.ParentResourceID": {}})
	p.labels.reportUnmatched(key)

	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning when alias matches, got %d", n)
	}
}

func TestReportUnmatchedAliases_OnlyOnce(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	p, _ := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{{
		ProductKey:   "uhost",
		ProjectId:    "org-a",
		Region:       "test03",
		LabelAliases: map[string]string{"typo_name": "x"},
	}}}, zap.New(core).Sugar())
	key := "uhost/org-a/test03"
	p.labels.recordLabelNames(key, map[string]struct{}{"resource_id": {}})
	p.labels.reportUnmatched(key)
	p.labels.reportUnmatched(key)
	p.labels.reportUnmatched(key)

	if n := len(logs.All()); n != 1 {
		t.Errorf("expected exactly 1 warning, got %d", n)
	}
}

// 用显式 resource_ids 的源 scrape（同时也配了 related_resources）只查配置里的资源
func TestPollOnce_ExplicitResourceIdsNotOverriddenByRelatedCache(t *testing.T) {
	var queried []string
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			for _, info := range metricInfos {
				queried = append(queried, info.ResourceId)
			}
			return &client.QueryInstantResponse{}, nil
		},
	}

	scrapeItem := config.ScrapeItem{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		Metrics:          []string{"conn"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}
	p, meta := newTestPoller(mock, &config.Config{Scrape: []config.ScrapeItem{scrapeItem}})
	// 配了 related_resources 会拉一次资源清单，缓存里是全量资源
	meta.setResources("ulb", "org-a", "cn-bj2", resourceItems("ulb-1", "ulb-2", "ulb-3"))

	testPollOnce(t, p, scrapeItem, 60)

	sort.Strings(queried)
	if len(queried) != 1 || queried[0] != "ulb-1" {
		t.Errorf("expected only the configured resource [ulb-1], got %v", queried)
	}
}

// 关联资源还没同步出来时跳过本轮，不发起任何查询
func TestPollOnce_RelatedResourceIdsEmptyCache(t *testing.T) {
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			t.Error("QueryInstant should not be called when the related cache is empty")
			return nil, nil
		},
	}
	p, _ := newTestPoller(mock, nil)

	workChan := make(chan workItem, 10)
	item := config.ScrapeItem{
		ProductKey: "eip",
		Metrics:    []string{"eip_bandwidth"},
		ProjectId:  "org-a",
		Region:     "cn-bj2",
	}
	p.pollOnce(context.Background(), cache.Target{Key: "ulb/org-a/cn-bj2/eip", Item: item}, 60, workChan)
	close(workChan)

	if n := len(workChan); n != 0 {
		t.Errorf("expected no work dispatched, got %d", n)
	}
}

// 关系已同步但为空（源资源没有关联资源）：跳过本轮，不打 WARN
func TestPollOnce_RelatedResourcesSyncedEmptyNoWarn(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	items := []config.ScrapeItem{{
		ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, Metrics: []string{"x"},
		ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"},
	}}
	p, meta := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: items}, zap.New(core).Sugar())

	key := "ulb/org-a/cn-bj2/eip"
	meta.setRelatedResources(key, nil) // 已同步，且为空

	target := relatedTargetForTest(t, meta, key)
	target.Item.Metrics = []string{"eip_bandwidth"}

	workChan := make(chan workItem, 10)
	p.pollOnce(context.Background(), target, 60, workChan)
	close(workChan)

	if n := len(workChan); n != 0 {
		t.Errorf("expected no work dispatched, got %d", n)
	}
	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning for a synced-but-empty target, got %v", logs.All())
	}
}

// 运行中新增指标：每个轮询周期从缓存重新拉频率分组，自动开始采集
func TestPoller_PicksUpNewMetricAtRuntime(t *testing.T) {
	queried := make(chan string, 64)
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			for _, info := range metricInfos {
				select {
				case queried <- info.Metric:
				default:
				}
			}
			return &client.QueryInstantResponse{}, nil
		},
	}
	p, meta := newTestPoller(mock, &config.Config{
		DataSource: config.DataSourceConfig{Concurrency: 1},
		Scrape: []config.ScrapeItem{{
			ProductKey: "eip", ResourceIds: []string{"eip-1"}, AllMetrics: true,
			ProjectId: "org-a", Region: "cn-bj2",
		}},
	})
	meta.metricDefs["eip"] = []client.MetricDef{{Metric: "eip_inbw", FrequencyMs: 1000}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	waitForMetric(t, queried, "eip_inbw")

	// 运行中新增一个指标：下一轮自动采集
	meta.setMetricDefs("eip", []client.MetricDef{
		{Metric: "eip_inbw", FrequencyMs: 1000},
		{Metric: "eip_outbw", FrequencyMs: 1000},
	})
	waitForMetric(t, queried, "eip_outbw")
}

// 运行中新增上报频率（新频率组）也会自动开始采集
func TestPoller_PicksUpNewFrequencyAtRuntime(t *testing.T) {
	queried := make(chan string, 64)
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			for _, info := range metricInfos {
				select {
				case queried <- info.Metric:
				default:
				}
			}
			return &client.QueryInstantResponse{}, nil
		},
	}
	p, meta := newTestPoller(mock, &config.Config{
		DataSource: config.DataSourceConfig{Concurrency: 1},
		Scrape: []config.ScrapeItem{{
			ProductKey: "eip", ResourceIds: []string{"eip-1"}, AllMetrics: true,
			ProjectId: "org-a", Region: "cn-bj2",
		}},
	})
	meta.metricDefs["eip"] = []client.MetricDef{{Metric: "eip_inbw", FrequencyMs: 60000}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	waitForMetric(t, queried, "eip_inbw")

	// 新增一个更高频率的指标：新频率组应自动开始采集
	meta.setMetricDefs("eip", []client.MetricDef{
		{Metric: "eip_inbw", FrequencyMs: 60000},
		{Metric: "eip_pps", FrequencyMs: 1000},
	})
	waitForMetric(t, queried, "eip_pps")
}

// waitForMetric 等待某个指标被查询到
func waitForMetric(t *testing.T, queried <-chan string, metric string) {
	t.Helper()

	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-queried:
			if got == metric {
				return
			}
		case <-deadline:
			t.Fatalf("expected a query for %s", metric)
		}
	}
}

// 缓存里还没有资源时只提示一次，不每个轮询周期刷屏
func TestPollOnce_WarnsOnceWhenResourcesNotSynced(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	item := config.ScrapeItem{
		ProductKey: "uhost", AllResourceId: true, Metrics: []string{"cpu"},
		ProjectId: "org-a", Region: "cn-bj2",
	}
	p, _ := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{item}}, zap.New(core).Sugar())

	workChan := make(chan workItem, 10)
	for i := 0; i < 3; i++ {
		p.pollOnce(context.Background(), normalTarget(item), 60, workChan)
	}
	close(workChan)

	if n := logs.FilterMessageSnippet("no cached resources").Len(); n != 1 {
		t.Errorf("expected exactly 1 warning, got %d: %v", n, logs.All())
	}
}

// 空响应不登记 label 名，否则别名诊断会拿没有数据点的首轮误报「未匹配」
func TestConvertToSamples_EmptyResponseSkipsLabelReport(t *testing.T) {
	p, _ := newTestPoller(&mockClient{}, nil)
	target := normalTarget(config.ScrapeItem{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2"})

	p.convertToSamples(target, 60, &client.QueryInstantResponse{})

	if _, ok := p.labels.reports[target.Key]; ok {
		t.Error("expected no alias report for an empty response")
	}
}

// 频率组按各自间隔采集：60s 的组在几秒内只采一次（启动后立即一次）
func TestPoller_PollsAtGroupInterval(t *testing.T) {
	var mu sync.Mutex
	batches := 0
	mock := &mockClient{
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			mu.Lock()
			batches++
			mu.Unlock()
			return &client.QueryInstantResponse{}, nil
		},
	}
	p, meta := newTestPoller(mock, &config.Config{
		DataSource: config.DataSourceConfig{Concurrency: 1},
		Scrape: []config.ScrapeItem{{
			ProductKey: "uhost", ResourceIds: []string{"uhost-1"}, Metrics: []string{"cpu"},
			ProjectId: "org-a", Region: "cn-bj2",
		}},
	})
	meta.metricDefs["uhost"] = []client.MetricDef{{Metric: "cpu", FrequencyMs: 60000}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	time.Sleep(2500 * time.Millisecond) // 跨过两个调度周期
	cancel()
	p.Stop()

	mu.Lock()
	defer mu.Unlock()
	if batches != 1 {
		t.Errorf("expected exactly 1 batch for a 60s group in ~2.5s, got %d", batches)
	}
}

// Start 起后台轮询，Stop 不依赖外部取消 ctx 也能收干净
func TestPoller_StartStop(t *testing.T) {
	p, _ := newTestPoller(&mockClient{}, &config.Config{
		DataSource: config.DataSourceConfig{Concurrency: 2},
		Scrape: []config.ScrapeItem{{
			ProductKey: "uhost", ResourceIds: []string{"uhost-1"},
			Metrics: []string{"cpu"}, ProjectId: "org-a", Region: "cn-bj2",
		}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	done := make(chan struct{})
	go func() {
		p.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
}

func TestPollOnce_RelatedResourceIds(t *testing.T) {
	items := []config.ScrapeItem{{
		ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, Metrics: []string{"x"},
		ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"},
	}}
	p, meta := newTestPoller(&mockClient{}, &config.Config{Scrape: items})

	key := "ulb/org-a/cn-bj2/eip"
	meta.setRelatedResources(key, []string{"eip-1", "eip-2"})

	// 用真实派生的关联目标；指标平时由 pollTarget 按频率组填进 item
	target := relatedTargetForTest(t, meta, key)
	target.Item.Metrics = []string{"eip_bandwidth"}

	workChan := make(chan workItem, 10)
	p.pollOnce(context.Background(), target, 60, workChan)
	close(workChan)

	var got []string
	for work := range workChan {
		for _, info := range work.metricInfos {
			got = append(got, info.ResourceId)
		}
		if work.target.Key != key {
			t.Errorf("expected Key=%q, got %q", key, work.target.Key)
		}
	}
	sort.Strings(got)
	if len(got) != 2 || got[0] != "eip-1" || got[1] != "eip-2" {
		t.Errorf("expected [eip-1 eip-2], got %v", got)
	}
}

func TestConvertToSamples_RelatedSourceLabel(t *testing.T) {
	p, meta := newTestPoller(&mockClient{}, nil)
	key := "ulb/org-a/cn-bj2/eip"
	meta.setSourceResource(key, "eip-1", "ulb-1")

	item := config.ScrapeItem{ProductKey: "eip", ProjectId: "org-a", Region: "cn-bj2"}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
				{
					// 关系缓存里没有它：这个 label 不写（写空串会和普通采集撞成对外同身份）
					Metric:     "eip_bandwidth",
					ResourceId: "eip-orphan",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 2}},
				},
			},
		},
	}

	samples := p.convertToSamples(cache.Target{Key: key, Item: item}, 60, resp)
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(samples))
	}

	byResource := make(map[string]Sample, len(samples))
	for _, s := range samples {
		byResource[s.ResourceId] = s
	}

	if got := byResource["eip-1"].Labels[config.DerivedSourceResourceIDLabel]; got != "ulb-1" {
		t.Errorf("expected eip-1 source_resource_id=ulb-1, got %q", got)
	}
	// 查不到归属时不写这个 label（写空串会和普通采集的序列撞成对外同身份）
	if _, ok := byResource["eip-orphan"].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Errorf("did not expect source_resource_id on an unmatched resource, got %q",
			byResource["eip-orphan"].Labels[config.DerivedSourceResourceIDLabel])
	}
}

// 关联资源的归属 label 也支持用 label_aliases 改名：
// 注入发生在改名之前，和上游 label 走同一套别名表。
func TestConvertToSamples_RelatedSourceLabelAlias(t *testing.T) {
	p, meta := newTestPoller(&mockClient{}, nil)
	key := "ulb/org-a/cn-bj2/eip"
	meta.setSourceResource(key, "eip-1", "ulb-1")

	item := config.ScrapeItem{
		ProductKey:   "eip",
		ProjectId:    "org-a",
		Region:       "cn-bj2",
		LabelAliases: map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
	}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}

	samples := p.convertToSamples(cache.Target{Key: key, Item: item}, 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if got := samples[0].Labels["ulb_id"]; got != "ulb-1" {
		t.Errorf("expected ulb_id=ulb-1, got %q (labels=%v)", got, samples[0].Labels)
	}
	if got, ok := samples[0].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Errorf("expected the original label name to be renamed away, got %s=%q", config.DerivedSourceResourceIDLabel, got)
	}
}

// 关联资源指标带源资源名：从资源清单缓存里把 source_resource_id 翻成名字
func TestConvertToSamples_RelatedSourceNameLabel(t *testing.T) {
	p, meta := newTestPoller(&mockClient{}, nil)
	key := "ulb/org-a/cn-bj2/eip"
	meta.setSourceResource(key, "eip-1", "ulb-1")
	meta.setSourceResource(key, "eip-2", "ulb-2")
	// 只有 ulb-1 的资源名同步到了
	meta.setResources("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
	})

	item := config.ScrapeItem{ProductKey: "eip", ProjectId: "org-a", Region: "cn-bj2"}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-2",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 2}},
				},
			},
		},
	}

	samples := p.convertToSamples(cache.Target{Key: key, Item: item}, 60, resp)
	if len(samples) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(samples))
	}

	byResource := make(map[string]Sample, len(samples))
	for _, s := range samples {
		byResource[s.ResourceId] = s
	}

	if got := byResource["eip-1"].Labels[config.DerivedSourceResourceNameLabel]; got != "生产环境负载均衡" {
		t.Errorf("expected source_resource_name=生产环境负载均衡, got %q", got)
	}
	// 名字没同步到时不写这个 label（写空串会和普通采集的序列撞成对外同身份）
	if got, ok := byResource["eip-2"].Labels[config.DerivedSourceResourceNameLabel]; ok {
		t.Errorf("did not expect source_resource_name when the name is unknown, got %q", got)
	}
	// 但 ID 是有的，不受影响
	if got := byResource["eip-2"].Labels[config.DerivedSourceResourceIDLabel]; got != "ulb-2" {
		t.Errorf("expected eip-2 source_resource_id=ulb-2, got %q", got)
	}
}

// source_resource_name 也支持 label_aliases 改名
func TestConvertToSamples_RelatedSourceNameLabelAlias(t *testing.T) {
	p, meta := newTestPoller(&mockClient{}, nil)
	key := "ulb/org-a/cn-bj2/eip"
	meta.setSourceResource(key, "eip-1", "ulb-1")
	meta.setResources("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
	})

	item := config.ScrapeItem{
		ProductKey: "eip",
		ProjectId:  "org-a",
		Region:     "cn-bj2",
		LabelAliases: map[string]string{
			config.DerivedSourceResourceIDLabel:   "ulb_id",
			config.DerivedSourceResourceNameLabel: "ulb_name",
		},
	}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}

	samples := p.convertToSamples(cache.Target{Key: key, Item: item}, 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if got := samples[0].Labels["ulb_name"]; got != "生产环境负载均衡" {
		t.Errorf("expected ulb_name=生产环境负载均衡, got %q (labels=%v)", got, samples[0].Labels)
	}
	if got, ok := samples[0].Labels[config.DerivedSourceResourceNameLabel]; ok {
		t.Errorf("expected the original label name to be renamed away, got %s=%q", config.DerivedSourceResourceNameLabel, got)
	}
}

// 端到端：源 scrape 用显式 resource_ids（不是 all_resource_id）时，
// 也要能拿到源资源名并注入 source_resource_name。
func TestRelatedSourceName_ExplicitResourceIdsEndToEnd(t *testing.T) {
	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		Metrics:          []string{"x"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	p, meta := newTestPoller(&mockClient{}, &config.Config{Scrape: items})
	meta.setResources("ulb", "org-a", "cn-bj2", []client.ResourceItem{
		{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
	})

	// 关系缓存：eip-1 属于 ulb-1
	key := "ulb/org-a/cn-bj2/eip"
	meta.setSourceResource(key, "eip-1", "ulb-1")

	item := config.ScrapeItem{ProductKey: "eip", ProjectId: "org-a", Region: "cn-bj2", AllMetrics: true}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{{
				Metric:     "eip_bandwidth",
				ResourceId: "eip-1",
				Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
			}},
		},
	}

	samples := p.convertToSamples(cache.Target{Key: key, Item: item}, 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if got := samples[0].Labels[config.DerivedSourceResourceIDLabel]; got != "ulb-1" {
		t.Errorf("expected source_resource_id=ulb-1, got %q", got)
	}
	if got := samples[0].Labels[config.DerivedSourceResourceNameLabel]; got != "生产环境负载均衡" {
		t.Errorf("expected source_resource_name=生产环境负载均衡, got %q (labels=%v)", got, samples[0].Labels)
	}
}

// 端到端：源 scrape 配的 label_aliases 要能被派生出的关联目标继承，
// 从而让 source_resource_id 改名生效（派生 item 自己不带别名，必须显式继承）。
func TestRelatedSourceLabelAlias_EndToEnd(t *testing.T) {
	key := "ulb/org-a/cn-bj2/eip"

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
		LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
	}}

	p, meta := newTestPoller(&mockClient{}, &config.Config{Scrape: items})

	// 派生目标必须继承别名，否则后面注入 label 时查不到
	target := relatedTargetForTest(t, meta, key)
	if target.Item.ProductKey != "eip" {
		t.Fatalf("unexpected related target: %+v", target)
	}
	if got := target.Item.LabelAliases[config.DerivedSourceResourceIDLabel]; got != "ulb_id" {
		t.Fatalf("expected derived target to inherit alias, got %q (aliases=%v)",
			got, target.Item.LabelAliases)
	}

	meta.setSourceResource(key, "eip-1", "ulb-1")
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "eip_bandwidth",
					ResourceId: "eip-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}

	// 用派生目标跑真实转换路径
	samples := p.convertToSamples(target, 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if got := samples[0].Labels["ulb_id"]; got != "ulb-1" {
		t.Errorf("expected ulb_id=ulb-1, got %q (labels=%v)", got, samples[0].Labels)
	}
	if got, ok := samples[0].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Errorf("expected the original label name to be renamed away, got %s=%q", config.DerivedSourceResourceIDLabel, got)
	}
}

// 改名之后别名诊断不能误报。别名配在「源 scrape」上，诊断也跑在源 scrape 的报告键上；
// 归属 label 只出现在关联目标的输出里，所以源 scrape 必须把它登记进 seenNames。
func TestRelatedSourceLabelAlias_NoSpuriousWarning(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	item := config.ScrapeItem{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
		LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
	}
	p, _ := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{item}}, zap.New(core).Sugar())

	// 源 scrape 自己的普通采集（ulb 的样本上没有 source_resource_id）
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "ulb_conn",
					ResourceId: "ulb-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}
	p.convertToSamples(normalTarget(item), 60, resp)

	p.labels.reportUnmatched(config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region))
	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning for a working alias, got %d: %v", n, logs.All())
	}
}

// 别名源名只出现在派生目标的序列上时（如 eip 独有的 TagMap key），
// 源采集项的别名检查要把它算上
func TestRelatedSourceLabelAlias_DerivedLabelsCountedForSourceItem(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	item := config.ScrapeItem{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		Metrics:          []string{"x"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
		// 这个源名只存在于 eip 的 TagMap 里
		LabelAliases: map[string]string{"eip_tag": "renamed_tag"},
	}
	p, meta := newTestPollerWithLog(&mockClient{}, &config.Config{Scrape: []config.ScrapeItem{item}}, zap.New(core).Sugar())

	// 源采集项自己的样本：没有 eip_tag
	sourceResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{{
				Metric:     "ulb_conn",
				ResourceId: "ulb-1",
				Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
			}},
		},
	}
	p.convertToSamples(normalTarget(item), 60, sourceResp)

	// 派生目标的样本：带 eip_tag
	key := "ulb/org-a/cn-bj2/eip"
	target := relatedTargetForTest(t, meta, key)
	target.Item.Metrics = []string{"eip_bandwidth"}
	derivedResp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{{
				Metric:     "eip_bandwidth",
				ResourceId: "eip-1",
				Results:    []client.MetricResult{{TagMap: map[string]string{"eip_tag": "v"}, Timestamp: time.Now().Unix(), Value: 1}},
			}},
		},
	}
	p.convertToSamples(target, 60, derivedResp)

	p.labels.reportUnmatched(config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region))
	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning (the alias applies to derived series), got %d: %v", n, logs.All())
	}
}

// TestConvertToSamples_NoEmptyRelatedLabelCollision 保证关联采集不会给现有序列引入重复样本。
//
// Prometheus 里 label="" 等价于没有该 label，若查不到归属时写空串，同一个资源被
// 「普通采集」和「关联采集」各写一次就会在 store 里变成两条内部键不同、对外身份
// 相同的序列，最终表现为重复样本。
func TestConvertToSamples_NoEmptyRelatedLabelCollision(t *testing.T) {
	p, _ := newTestPoller(&mockClient{}, nil)
	p.store = NewStore()

	item := config.ScrapeItem{ProductKey: "eip", ProjectId: "org-a", Region: "cn-bj2"}
	newResp := func() *client.QueryInstantResponse {
		return &client.QueryInstantResponse{
			Data: client.QueryInstantData{
				List: []client.MetricInfo{
					{
						Metric:     "eip_bandwidth",
						ResourceId: "eip-1",
						Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
					},
				},
			},
		}
	}

	// 普通采集写入一次
	p.store.PutBatch(p.convertToSamples(normalTarget(item), 60, newResp()))
	// 关联采集再写同一个资源，且归属查不到（反向索引为空）
	p.store.PutBatch(p.convertToSamples(
		cache.Target{Key: "ulb/org-a/cn-bj2/eip", Item: item}, 60, newResp()))

	if got := len(p.store.GetAll()); got != 1 {
		t.Errorf("expected 1 series for the same resource, got %d (duplicate series)", got)
	}
}

func TestConvertToSamples_NoRelatedLabelForNormalScrape(t *testing.T) {
	// 普通采集不应带 source_resource_id，否则会给所有序列平白加一个空 label
	p, _ := newTestPoller(&mockClient{}, nil)
	item := config.ScrapeItem{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2"}
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu",
					ResourceId: "uhost-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}

	samples := p.convertToSamples(normalTarget(item), 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if _, ok := samples[0].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Error("did not expect source_resource_id on a normal scrape sample")
	}
}

// ---- 跨源合并别名：目标名也先到先得（归属 ID 不能被覆盖）----

// 指标解析不出来时不轮询：产品没有指标，或配置的指标在产品里都不存在
func TestResolveFrequencyGroups_NoMetrics(t *testing.T) {
	tests := []struct {
		name string
		defs []client.MetricDef
		item config.ScrapeItem
	}{
		{
			name: "产品没有任何指标",
			item: config.ScrapeItem{ProductKey: "cvm", AllMetrics: true},
		},
		{
			name: "配置的指标在产品里都不存在",
			defs: []client.MetricDef{{Metric: "cpu_usage", FrequencyMs: 60000}},
			item: config.ScrapeItem{ProductKey: "cvm", Metrics: []string{"not_exist"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, meta := newTestPoller(nil, nil)
			meta.metricDefs["cvm"] = tt.defs

			if groups, _ := p.meta.MetricGroups(context.Background(), tt.item); len(groups) != 0 {
				t.Errorf("expected no groups, got %v", groups)
			}
		})
	}
}

// 指标接口失败、降级也拿不到指标时该采集项不轮询
func TestResolveFrequencyGroups_MetricDefsErrorWithoutMetrics(t *testing.T) {
	p, _ := newTestPoller(nil, nil)
	item := config.ScrapeItem{ProductKey: "unknown", AllMetrics: true}
	if groups, _ := p.meta.MetricGroups(context.Background(), item); len(groups) != 0 {
		t.Errorf("expected no groups, got %v", groups)
	}
}

// 上游对单个指标返回错误码时跳过该指标并告警，其余指标照常产出
func TestConvertToSamples_SkipsErrorMetric(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	p, _ := newTestPollerWithLog(&mockClient{}, nil, zap.New(core).Sugar())

	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{Metric: "cpu_usage", ResourceId: "uhost-1", ErrCode: 150, ErrMsg: "service unavailable"},
				{Metric: "mem_usage", ResourceId: "uhost-1", Results: []client.MetricResult{{Timestamp: time.Now().Unix(), Value: 2}}},
			},
		},
	}

	samples := p.convertToSamples(normalTarget(config.ScrapeItem{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2"}), 60, resp)
	if len(samples) != 1 || samples[0].Metric != "mem_usage" {
		t.Fatalf("expected only mem_usage, got %v", samples)
	}
	if len(logs.All()) == 0 {
		t.Error("expected a warning for the failed metric")
	}
}

// worker + resultCollector 的真实管线：查询成功写入 store，查询失败只记日志不写 store
func TestPoller_Pipeline(t *testing.T) {
	tests := []struct {
		name        string
		queryErr    error
		wantSamples int
		wantLog     string
	}{
		{name: "成功写入 store", wantSamples: 1},
		{name: "查询失败只记日志", queryErr: errors.New("network error"), wantSamples: 0, wantLog: "failed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			core, logs := observer.New(zap.DebugLevel)
			mock := &mockClient{
				queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
					if tt.queryErr != nil {
						return nil, tt.queryErr
					}
					return &client.QueryInstantResponse{
						Data: client.QueryInstantData{
							List: []client.MetricInfo{{
								Metric:     "cpu_usage",
								ResourceId: "uhost-1",
								Results:    []client.MetricResult{{Timestamp: time.Now().Unix(), Value: 1}},
							}},
						},
					}, nil
				},
			}
			p, _ := newTestPollerWithLog(mock, &config.Config{
				Poller: config.PollerConfig{StaleMultiplier: 3},
			}, zap.New(core).Sugar())

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			workChan := make(chan workItem, 4)
			resultChan := make(chan workResult, 4)
			p.wg.Add(2)
			go p.worker(ctx, 0, workChan, resultChan)
			go p.resultCollector(ctx, resultChan)

			workChan <- workItem{
				target:      normalTarget(config.ScrapeItem{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2"}),
				metricInfos: []client.MetricReqInfo{{Metric: "cpu_usage", ResourceId: "uhost-1"}},
				intervalSec: 60,
			}

			hasLog := func(sub string) bool {
				for _, e := range logs.All() {
					if strings.Contains(e.Message, sub) {
						return true
					}
				}
				return false
			}

			// 等这一条走完管线
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if len(p.store.GetAll()) == tt.wantSamples && (tt.wantLog == "" || hasLog(tt.wantLog)) {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}

			if got := len(p.store.GetAll()); got != tt.wantSamples {
				t.Errorf("expected %d samples, got %d", tt.wantSamples, got)
			}
			if tt.wantLog != "" && !hasLog(tt.wantLog) {
				t.Errorf("expected a log containing %q, got %v", tt.wantLog, logs.All())
			}
		})
	}
}
