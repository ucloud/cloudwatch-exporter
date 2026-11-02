package poller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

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
			resp, err := p.client.QueryInstant(ctx, work.scrapeItem.ProductKey, work.projectId, work.region, work.metricInfos)
			resultChan <- workResult{
				scrapeItem:  work.scrapeItem,
				projectId:   work.projectId,
				region:      work.region,
				response:    resp,
				err:         err,
				intervalSec: work.intervalSec,
				relatedKey:  work.relatedKey,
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
			samples := p.convertToSamples(pollTarget{item: result.scrapeItem, relatedSourceKey: result.relatedKey},
				result.projectId, result.region, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
		close(done)
	}()

	// 调用 pollOnce
	p.pollOnce(ctx, pollTarget{item: scrapeItem}, intervalSec, workChan)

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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()

	testPollOnce(t, p, scrapeItem, 60)

	// 验证数据已存入 store
	samples := st.GetAll()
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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()

	// pollOnce 不返回 error，只记录日志，因此不会导致测试失败
	testPollOnce(t, p, scrapeItem, 60)

	// 验证 store 仍为空
	samples := st.GetAll()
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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		Metrics:     []string{"cpu_usage", "mem_usage"},
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()

	testPollOnce(t, p, scrapeItem, 60)

	// 验证两个指标都存入
	samples := st.GetAll()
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
	// 模拟 GetProductMetrics 返回所有指标（含频率）
	mockGetProductMetrics := func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
		return []client.MetricDef{
			{Metric: "cpu_usage", FrequencyMs: 60000},
			{Metric: "mem_usage", FrequencyMs: 60000},
			{Metric: "disk_usage", FrequencyMs: 60000},
		}, nil
	}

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
		getProductMetricsFunc: mockGetProductMetrics,
		queryInstantFunc: func(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
			return mockResp, nil
		},
	}

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:  "cvm",
		ResourceIds: []string{"uhost-123"},
		AllMetrics:  true, // 启用 all_metrics
		ProjectId:   "org-test",
		Region:      "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()

	// 通过 pollOnce 直接测试（模拟频率分组后的轮询，intervalSec=60 对应 60000ms）
	// 设置 resolved metrics
	scrapeItem.Metrics = []string{"cpu_usage", "mem_usage", "disk_usage"}
	scrapeItem.AllMetrics = false
	testPollOnce(t, p, scrapeItem, 60)

	// 验证获取了 3 个指标的数据
	samples := st.GetAll()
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
	mockGetProductMetrics := func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
		return []client.MetricDef{
			{Metric: "cpu_usage", FrequencyMs: 60000},
			{Metric: "mem_usage", FrequencyMs: 60000},
			{Metric: "disk_usage", FrequencyMs: 300000},
		}, nil
	}

	mock := &mockClient{
		getProductMetricsFunc: mockGetProductMetrics,
	}

	p := &Poller{
		client: mock,
		log:    zap.NewNop().Sugar(),
	}
	p.initCaches()

	item := config.ScrapeItem{
		ProductKey: "cvm",
		AllMetrics: true,
		ProjectId:  "org-test",
	}

	groups := p.resolveFrequencyGroups(context.Background(), item)

	// 应该有两个频率组：60s（60000ms）和 300s（300000ms）
	if len(groups) != 2 {
		t.Fatalf("expected 2 frequency groups, got %d", len(groups))
	}

	// 验证分组
	groupMap := make(map[int][]string)
	for _, g := range groups {
		groupMap[g.intervalSec] = g.metrics
	}

	if metrics, ok := groupMap[60]; !ok {
		t.Error("expected 60s interval group")
	} else if len(metrics) != 2 {
		t.Errorf("expected 2 metrics in 60s group, got %d", len(metrics))
	}

	if metrics, ok := groupMap[300]; !ok {
		t.Error("expected 300s interval group")
	} else if len(metrics) != 1 {
		t.Errorf("expected 1 metric in 300s group, got %d", len(metrics))
	}
}

func TestResolveFrequencyGroups_ExplicitMetrics(t *testing.T) {
	mockGetProductMetrics := func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
		return []client.MetricDef{
			{Metric: "cpu_usage", FrequencyMs: 60000},
			{Metric: "mem_usage", FrequencyMs: 300000},
			{Metric: "disk_usage", FrequencyMs: 10000},
		}, nil
	}

	mock := &mockClient{
		getProductMetricsFunc: mockGetProductMetrics,
	}

	p := &Poller{
		client: mock,
		log:    zap.NewNop().Sugar(),
	}
	p.initCaches()

	item := config.ScrapeItem{
		ProductKey: "cvm",
		Metrics:    []string{"cpu_usage", "disk_usage"}, // 只指定两个
		AllMetrics: false,
		ProjectId:  "org-test",
	}

	groups := p.resolveFrequencyGroups(context.Background(), item)

	// 应该只有两个频率组（mem_usage 被过滤掉了）
	if len(groups) != 2 {
		t.Fatalf("expected 2 frequency groups, got %d", len(groups))
	}

	groupMap := make(map[int][]string)
	for _, g := range groups {
		groupMap[g.intervalSec] = g.metrics
	}

	if metrics, ok := groupMap[60]; !ok {
		t.Error("expected 60s interval group for cpu_usage")
	} else if len(metrics) != 1 || metrics[0] != "cpu_usage" {
		t.Errorf("unexpected metrics in 60s group: %v", metrics)
	}

	if metrics, ok := groupMap[10]; !ok {
		t.Error("expected 10s interval group for disk_usage")
	} else if len(metrics) != 1 || metrics[0] != "disk_usage" {
		t.Errorf("unexpected metrics in 10s group: %v", metrics)
	}
}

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
			got := frequencyMsToInterval(tt.freqMs)
			if got != tt.expected {
				t.Errorf("frequencyMsToInterval(%d) = %d, want %d", tt.freqMs, got, tt.expected)
			}
		})
	}
}

func TestResolveFrequencyGroups_Fallback(t *testing.T) {
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return nil, errors.New("api error")
		},
	}

	p := &Poller{
		client: mock,
		log:    zap.NewNop().Sugar(),
	}
	p.initCaches()

	item := config.ScrapeItem{
		ProductKey: "cvm",
		Metrics:    []string{"cpu_usage", "mem_usage"},
		AllMetrics: false,
		ProjectId:  "org-test",
	}

	groups := p.resolveFrequencyGroups(context.Background(), item)

	// API 失败时应降级到 60s 默认间隔
	if len(groups) != 1 {
		t.Fatalf("expected 1 fallback group, got %d", len(groups))
	}
	if groups[0].intervalSec != 60 {
		t.Errorf("expected fallback interval 60s, got %d", groups[0].intervalSec)
	}
	if len(groups[0].metrics) != 2 {
		t.Errorf("expected 2 fallback metrics, got %d", len(groups[0].metrics))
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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true, // 无 ResourceIds，从缓存获取
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()
	p.resources.replace("uhost", "org-test", "cn-bj2", resourceItems("uhost-001", "uhost-002"))

	testPollOnce(t, p, scrapeItem, 60)

	// 验证两个资源的数据都已存入
	samples := st.GetAll()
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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true,
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches()

	testPollOnce(t, p, scrapeItem, 60)

	// 缓存为空，不应有任何样本
	samples := st.GetAll()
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

	st := NewStore()
	scrapeItem := config.ScrapeItem{
		ProductKey:    "uhost",
		AllResourceId: true,
		ResourceIds:   []string{"uhost-009"},
		Metrics:       []string{"cpu_usage"},
		ProjectId:     "org-test",
		Region:        "cn-bj2",
	}

	p := &Poller{
		client:          mock,
		store:           st,
		scrapeItems:     []config.ScrapeItem{scrapeItem},
		staleMultiplier: 3,
		concurrency:     4,
		log:             zap.NewNop().Sugar(),
	}
	p.initCaches() // 资源缓存为空

	testPollOnce(t, p, scrapeItem, 60)

	if len(gotResourceIds) != 1 || gotResourceIds[0] != "uhost-009" {
		t.Errorf("expected explicit resource_ids to be used, got %v", gotResourceIds)
	}
	if samples := st.GetAll(); len(samples) != 1 {
		t.Errorf("expected 1 sample, got %d", len(samples))
	}
}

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

	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: scrapeItems,
	}
	p.initCaches()

	p.syncResources(context.Background())

	cached, ok := p.resources.ids("uhost", "org-test", "cn-bj2")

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

	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: scrapeItems,
	}
	p.initCaches()

	p.syncResources(context.Background())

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

	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: scrapeItems,
	}
	p.initCaches()

	p.syncResources(context.Background())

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

	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: scrapeItems,
	}
	p.initCaches()

	p.syncResources(context.Background())

	if callCount != 1 {
		t.Fatalf("expected 1 ListAllResources call, got %d", callCount)
	}
	name, ok := p.resources.name("ulb-1")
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

	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: scrapeItems,
	}
	p.initCaches()

	p.syncResources(context.Background())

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

	p := &Poller{
		client: mock,
		log:    zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:       "uhost",
			ResourceIds:      []string{"uhost-001", "uhost-404", "uhost-405"},
			Metrics:          []string{"cpu_usage"},
			ProjectId:        "org-test",
			Region:           "cn-bj2",
			RelatedResources: []string{"eip"},
		}},
	}
	p.initCaches()

	p.syncResources(context.Background())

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

	p := &Poller{
		client: mock,
		log:    zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:       "uhost",
			ResourceIds:      []string{"uhost-001", "uhost-002"},
			Metrics:          []string{"cpu_usage"},
			ProjectId:        "org-test",
			Region:           "cn-bj2",
			RelatedResources: []string{"eip"},
		}},
	}
	p.initCaches()

	p.syncResources(context.Background())

	if entries := logs.All(); len(entries) != 0 {
		t.Errorf("expected no warning, got %v", entries)
	}
}

// 同一份缺失清单只报一次，避免每轮同步刷屏
func TestCheckConfiguredResourceIds_DedupsRepeatedWarnings(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return resourceItems("uhost-001"), nil
		},
	}

	p := &Poller{
		client: mock,
		log:    zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:       "uhost",
			ResourceIds:      []string{"uhost-404"},
			Metrics:          []string{"cpu_usage"},
			ProjectId:        "org-test",
			Region:           "cn-bj2",
			RelatedResources: []string{"eip"},
		}},
	}
	p.initCaches()

	for i := 0; i < 3; i++ {
		p.syncResources(context.Background())
	}

	if entries := logs.All(); len(entries) != 1 {
		t.Errorf("expected exactly 1 warning across 3 syncs, got %d: %v", len(entries), entries)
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

	p := &Poller{
		client: mock,
		log:    zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:       "uhost",
			ResourceIds:      []string{"uhost-404"},
			Metrics:          []string{"cpu_usage"},
			ProjectId:        "org-test",
			Region:           "cn-bj2",
			RelatedResources: []string{"eip"},
		}},
	}
	p.initCaches()

	p.syncResources(context.Background())

	// 只有「拉清单失败」那条 Error，不应有「ID 不存在」的 Warn
	for _, e := range logs.All() {
		if strings.Contains(e.Message, "不存在") {
			t.Errorf("should not report missing ids when the list fetch failed, got: %s", e.Message)
		}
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
	p := &Poller{staleMultiplier: 3, log: zap.NewNop().Sugar()}
	p.initCaches()

	item := config.ScrapeItem{
		ProductKey:   "uhost",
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

	samples := p.convertToSamples(pollTarget{item: item}, "org-a", "cn-bj2", 60, resp)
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
	p := &Poller{staleMultiplier: 3, log: zap.NewNop().Sugar()}
	p.initCaches()
	item := config.ScrapeItem{
		ProductKey:   "uhost",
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
		got := p.convertToSamples(pollTarget{item: item}, "org-a", "cn-bj2", 60, resp)[0].Labels["AZ"]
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
	p := &Poller{
		log: zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:   "uhost",
			ProjectId:    "org-a",
			Region:       "test03",
			LabelAliases: map[string]string{"ucs:general_ParentResourceID": "parent_resource_id"},
		}},
		aliasReports: make(map[string]*aliasReport),
	}
	p.initCaches()
	key := "uhost/org-a/test03"

	// 上游实际返回的是点号，配置里写的是下划线（写错了）
	p.noteLabels(key, map[string]struct{}{
		"ucs:general.ParentResourceID": {},
		"resource_id":                  {},
	})
	p.reportUnmatchedAliases(key)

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
	p := &Poller{
		log: zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:   "uhost",
			ProjectId:    "org-a",
			Region:       "test03",
			LabelAliases: map[string]string{"ucs:general.ParentResourceID": "parent_resource_id"},
		}},
		aliasReports: make(map[string]*aliasReport),
	}
	p.initCaches()
	key := "uhost/org-a/test03"
	p.noteLabels(key, map[string]struct{}{"ucs:general.ParentResourceID": {}})
	p.reportUnmatchedAliases(key)

	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning when alias matches, got %d", n)
	}
}

func TestReportUnmatchedAliases_OnlyOnce(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	p := &Poller{
		log: zap.New(core).Sugar(),
		scrapeItems: []config.ScrapeItem{{
			ProductKey:   "uhost",
			ProjectId:    "org-a",
			Region:       "test03",
			LabelAliases: map[string]string{"typo_name": "x"},
		}},
		aliasReports: make(map[string]*aliasReport),
	}
	p.initCaches()
	key := "uhost/org-a/test03"
	p.noteLabels(key, map[string]struct{}{"resource_id": {}})
	p.reportUnmatchedAliases(key)
	p.reportUnmatchedAliases(key)
	p.reportUnmatchedAliases(key)

	if n := len(logs.All()); n != 1 {
		t.Errorf("expected exactly 1 warning, got %d", n)
	}
}

// newRelatedTestPoller 构造一个带关联资源配置的 poller（relatedTargets 已派生）
func newRelatedTestPoller(t *testing.T, mock *mockClient, items []config.ScrapeItem) *Poller {
	t.Helper()
	p := &Poller{
		client:      mock,
		log:         zap.NewNop().Sugar(),
		scrapeItems: items,
	}
	p.initCaches()
	p.relatedTargets = buildRelatedTargets(items)
	return p
}

func TestBuildRelatedTargets_Dedup(t *testing.T) {
	items := []config.ScrapeItem{
		{ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip", "ulbserver"}},
		// 同一项目地域下另一个源产品也关联 eip，应合并进同一个目标
		{ProductKey: "uhost", ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		// 不同地域，独立目标
		{ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj3", RelatedResources: []string{"eip"}},
	}

	targets := buildRelatedTargets(items)

	if len(targets) != 3 {
		t.Fatalf("expected 3 targets, got %d", len(targets))
	}

	byKey := make(map[string]relatedTarget, len(targets))
	for _, tg := range targets {
		byKey[relatedSourceKey(tg.relatedProductKey, tg.item.ProjectId, tg.item.Region)] = tg
		if !tg.item.AllMetrics {
			t.Errorf("%s: expected AllMetrics=true for related target", tg.relatedProductKey)
		}
	}

	eipBj2, ok := byKey["eip/org-a/cn-bj2"]
	if !ok {
		t.Fatal("expected eip/org-a/cn-bj2 target")
	}
	if len(eipBj2.sources) != 2 {
		t.Errorf("expected 2 sources merged into eip/org-a/cn-bj2, got %d", len(eipBj2.sources))
	}
	if _, ok := byKey["eip/org-a/cn-bj3"]; !ok {
		t.Error("expected eip/org-a/cn-bj3 target")
	}
	if _, ok := byKey["ulbserver/org-a/cn-bj2"]; !ok {
		t.Error("expected ulbserver/org-a/cn-bj2 target")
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

	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	key := "eip/org-a/cn-bj2"
	got := p.related.ids(key)
	if len(got) != 2 || got[0] != "eip-1" || got[1] != "eip-2" {
		t.Fatalf("expected [eip-1 eip-2], got %v", got)
	}

	if src := p.related.sourceOf(key, "eip-1"); src != "ulb-1" {
		t.Errorf("expected eip-1 -> ulb-1, got %q", src)
	}
	if src := p.related.sourceOf(key, "eip-2"); src != "ulb-1" {
		t.Errorf("expected eip-2 -> ulb-1, got %q", src)
	}
	if src := p.related.sourceOf(key, "eip-unknown"); src != "" {
		t.Errorf("expected empty for unknown resource, got %q", src)
	}
}

// 两个源产品关联同一产品时合并成一个目标：接口仍按源产品分别调用（各传自己的类型），
// 结果求并集后同一关联资源只采集一次，归属按配置顺序取第一个认领的源。
// 正常业务里一个 eip 只属于一个源，这里锁的是「万一共享」时的确定性与不重复采集。
func TestSyncRelatedResources_MergesMultipleSources(t *testing.T) {
	var calls []string
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11, "nlb": 365, "eip": 10}, nil
		},
		listRelatedResourcesFunc: func(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
			// 每个源产品各调一次，且传的是自己的源类型
			calls = append(calls, fmt.Sprintf("%d->%d:%v", resourceType, relatedResourceType, sourceResourceIds))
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

	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	// 两个源产品各调一次，类型各自正确
	if len(calls) != 2 {
		t.Fatalf("expected 2 calls (one per source), got %d: %v", len(calls), calls)
	}
	if calls[0] != "11->10:[ulb-1]" || calls[1] != "365->10:[nlb-1]" {
		t.Errorf("unexpected calls: %v", calls)
	}

	key := "eip/org-a/cn-bj2"
	got := p.related.ids(key)
	// eip-shared 被两个源同时关联，但只采集一次（求并集）
	want := []string{"eip-nlb", "eip-shared", "eip-ulb"}
	if len(got) != len(want) {
		t.Fatalf("expected %v (shared eip polled once), got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected %v, got %v", want, got)
		}
	}

	// 归属确定：按 t.sources 配置顺序，ulb 在前 → ulb-1 认领
	if src := p.related.sourceOf(key, "eip-shared"); src != "ulb-1" {
		t.Errorf("expected eip-shared -> ulb-1 (config order), got %q", src)
	}
	if src := p.related.sourceOf(key, "eip-nlb"); src != "nlb-1" {
		t.Errorf("expected eip-nlb -> nlb-1, got %q", src)
	}

	// 再同步一次，归属必须稳定（不能因 map 遍历顺序抖动）
	p.syncRelatedResources(context.Background())
	if src := p.related.sourceOf(key, "eip-shared"); src != "ulb-1" {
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

	p := newRelatedTestPoller(t, mock, items)

	// 第一轮成功
	p.syncRelatedResources(context.Background())
	key := "eip/org-a/cn-bj2"
	if got := p.related.ids(key); len(got) != 1 {
		t.Fatalf("expected [eip-1] after first sync, got %v", got)
	}

	// 第二轮上游失败，应保留上一份缓存而不是清空
	fail = true
	p.syncRelatedResources(context.Background())
	if got := p.related.ids(key); len(got) != 1 || got[0] != "eip-1" {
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

	p := newRelatedTestPoller(t, mock, items)
	// 先跑一次源资源同步，让源产品在缓存里存在但为空
	p.syncResources(context.Background())

	if listCalled {
		t.Error("expected no ListRelatedResources call when the source product has no resources")
	}
	if got := p.related.ids("eip/org-a/cn-bj2"); len(got) != 0 {
		t.Errorf("expected empty related cache, got %v", got)
	}
	// 「已同步且为空」与「尚未同步」要区分开：前者应写入空缓存，后者才跳过本轮
	_, exists := p.related.relatedIds["eip/org-a/cn-bj2"]
	if !exists {
		t.Error("expected an empty related cache entry to be written")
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
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			return []client.MetricDef{{Metric: "x_a"}}, nil // ProductType 为 0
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

	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	if listCalled {
		t.Error("expected no ListRelatedResources call when ProductType is unavailable")
	}
	if got := p.related.ids("eip/org-a/cn-bj2"); len(got) != 0 {
		t.Errorf("expected empty cache, got %v", got)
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
			return []client.MetricDef{}, nil // ulb 没有任何指标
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

	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	if gotSourceType != 11 || gotRelatedType != 10 {
		t.Errorf("expected types 11 -> 10, got %d -> %d", gotSourceType, gotRelatedType)
	}
	if got := p.related.ids("eip/org-a/cn-bj2"); len(got) != 1 || got[0] != "eip-1" {
		t.Fatalf("expected [eip-1], got %v", got)
	}
	// 类型解析已经收敛成「产品列表 > 配置 > 内置」，不再从指标反推
	if metricsCalled {
		t.Error("expected GetProductMetrics NOT to be called for type resolution")
	}
}

// 复现线上问题：源产品 ulb 本身没有指标（CloudWatch 里只有 ulbserver 有指标），
// GetProductMetrics 返回空列表。此时必须靠 ListMonitorProduct 拿数字类型，
// 否则关联资源同步会一直失败：product type not found for ulb。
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

	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	if !listCalled {
		t.Fatal("expected ListRelatedResources to be called (product list should supply types)")
	}
	if got := p.related.ids("eip/org-a/cn-bj2"); len(got) != 1 || got[0] != "eip-1" {
		t.Fatalf("expected [eip-1], got %v", got)
	}
	if src := p.related.sourceOf("eip/org-a/cn-bj2", "eip-1"); src != "ulb-1" {
		t.Errorf("expected eip-1 -> ulb-1, got %q", src)
	}
}

// 产品列表可用时优先用它，不再调 GetProductMetrics 反推
func TestResolveProductType_PrefersProductList(t *testing.T) {
	metricsCalled := false
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			metricsCalled = true
			return []client.MetricDef{{Metric: "x", ProductType: 99}}, nil
		},
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			return map[string]int64{"ulb": 11}, nil
		},
	}

	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), nil)

	got, err := p.products.typeFor("ulb")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 11 {
		t.Errorf("expected 11 from product list, got %d", got)
	}
	if metricsCalled {
		t.Error("expected GetProductMetrics NOT to be called when the product list has the key")
	}
}

// 产品列表里没有该 key 时不再从指标反推，而是直接走配置/内置兜底
func TestResolveProductType_NoMetricReverseLookup(t *testing.T) {
	metricsCalled := false
	mock := &mockClient{
		getProductMetricsFunc: func(ctx context.Context, productKey string) ([]client.MetricDef, error) {
			metricsCalled = true
			return []client.MetricDef{{Metric: "ulb_a", ProductType: 11}}, nil
		},
	}

	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), nil)

	// 接口没给出类型，配置与内置也没有 -> 报错，且不去调 GetProductMetrics
	if _, err := p.products.typeFor("some-offline-product"); err == nil {
		t.Fatal("expected an error when the product list has no such key")
	}
	if metricsCalled {
		t.Error("expected GetProductMetrics NOT to be called: the metric reverse lookup was removed")
	}

	// 内置兜底仍然生效（ulb 下线场景）
	got, err := p.products.typeFor("ulb")
	if err != nil {
		t.Fatalf("expected the builtin fallback to answer for ulb, got %v", err)
	}
	if got != 11 {
		t.Errorf("expected 11 from the builtin table, got %d", got)
	}
}

// 产品列表拉取失败时沿用上一份映射，而不是把已有类型丢掉
func TestRefreshProductTypes_KeepsPreviousOnError(t *testing.T) {
	fail := false
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			if fail {
				return nil, errors.New("boom")
			}
			return map[string]int64{"ulb": 11}, nil
		},
	}

	p := newRelatedTestPoller(t, mock, nil)
	p.products.refresh(context.Background(), nil)
	if got, err := p.products.typeFor("ulb"); err != nil || got != 11 {
		t.Fatalf("expected 11 after first refresh, got %d (err=%v)", got, err)
	}

	fail = true
	p.products.refresh(context.Background(), nil)
	if got, err := p.products.typeFor("ulb"); err != nil || got != 11 {
		t.Errorf("expected previous mapping to survive a failed refresh, got %d (err=%v)", got, err)
	}
}

// 产品列表只拉一次：多个项目也只调一次接口
func TestProductCache_RefreshCallsAPIOnce(t *testing.T) {
	calls := 0
	mock := &mockClient{
		listMonitorProductsFunc: func(ctx context.Context) (map[string]int64, error) {
			calls++
			return map[string]int64{"ulb": 11}, nil
		},
	}
	items := []config.ScrapeItem{
		{ProductKey: "ulb", ProjectId: "org-b", Region: "cn-bj2", RelatedResources: []string{"eip"}},
		{ProductKey: "nlb", ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{"eip"}},
	}
	p := newRelatedTestPoller(t, mock, items)
	p.syncRelatedResources(context.Background())

	if calls != 1 {
		t.Errorf("expected exactly 1 ListMonitorProduct call, got %d", calls)
	}
}

func TestPollOnce_RelatedResourceIds(t *testing.T) {
	p := newRelatedTestPoller(t, &mockClient{}, nil)
	key := "eip/org-a/cn-bj2"
	p.related.relatedIds[key] = []string{"eip-1", "eip-2"}

	workChan := make(chan workItem, 10)
	item := config.ScrapeItem{
		ProductKey: "eip",
		Metrics:    []string{"eip_bandwidth"},
		ProjectId:  "org-a",
		Region:     "cn-bj2",
	}
	p.pollOnce(context.Background(), pollTarget{item: item, relatedSourceKey: key}, 60, workChan)
	close(workChan)

	var got []string
	for work := range workChan {
		for _, info := range work.metricInfos {
			got = append(got, info.ResourceId)
		}
		if work.relatedKey != key {
			t.Errorf("expected relatedKey=%q, got %q", key, work.relatedKey)
		}
	}
	sort.Strings(got)
	if len(got) != 2 || got[0] != "eip-1" || got[1] != "eip-2" {
		t.Errorf("expected [eip-1 eip-2], got %v", got)
	}
}

func TestConvertToSamples_RelatedSourceLabel(t *testing.T) {
	p := newRelatedTestPoller(t, &mockClient{}, nil)
	key := "eip/org-a/cn-bj2"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"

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

	samples := p.convertToSamples(pollTarget{item: item, relatedSourceKey: key}, "org-a", "cn-bj2", 60, resp)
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
	p := newRelatedTestPoller(t, &mockClient{}, nil)
	key := "eip/org-a/cn-bj2"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"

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

	samples := p.convertToSamples(pollTarget{item: item, relatedSourceKey: key}, "org-a", "cn-bj2", 60, resp)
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
	p := newRelatedTestPoller(t, &mockClient{}, nil)
	key := "eip/org-a/cn-bj2"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-2")] = "ulb-2"
	// 只有 ulb-1 的资源名同步到了
	p.resources.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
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

	samples := p.convertToSamples(pollTarget{item: item, relatedSourceKey: key}, "org-a", "cn-bj2", 60, resp)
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
	p := newRelatedTestPoller(t, &mockClient{}, nil)
	key := "eip/org-a/cn-bj2"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"
	p.resources.replace("ulb", "org-a", "cn-bj2", []client.ResourceItem{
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

	samples := p.convertToSamples(pollTarget{item: item, relatedSourceKey: key}, "org-a", "cn-bj2", 60, resp)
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
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error) {
			return []client.ResourceItem{
				{ResourceId: "ulb-1", Name: "生产环境负载均衡"},
			}, nil
		},
	}

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		Metrics:          []string{"x"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
	}}

	p := newRelatedTestPoller(t, mock, items)
	p.syncResources(context.Background())

	// 关系缓存：eip-1 属于 ulb-1
	key := "eip/org-a/cn-bj2"
	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"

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

	samples := p.convertToSamples(pollTarget{item: item, relatedSourceKey: key}, "org-a", "cn-bj2", 60, resp)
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
	key := "eip/org-a/cn-bj2"

	items := []config.ScrapeItem{{
		ProductKey:       "ulb",
		ResourceIds:      []string{"ulb-1"},
		ProjectId:        "org-a",
		Region:           "cn-bj2",
		RelatedResources: []string{"eip"},
		LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
	}}

	p := newRelatedTestPoller(t, &mockClient{}, items)
	if len(p.relatedTargets) != 1 {
		t.Fatalf("expected 1 related target, got %d", len(p.relatedTargets))
	}
	// 派生目标必须继承别名，否则后面注入 label 时查不到
	if got := p.relatedTargets[0].item.LabelAliases[config.DerivedSourceResourceIDLabel]; got != "ulb_id" {
		t.Fatalf("expected derived target to inherit alias, got %q (aliases=%v)",
			got, p.relatedTargets[0].item.LabelAliases)
	}

	p.related.sourceIdByRelatedId[relatedSourceIndexKey(key, "eip-1")] = "ulb-1"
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
	target := pollTarget{item: p.relatedTargets[0].item, relatedSourceKey: key}
	samples := p.convertToSamples(target, "org-a", "cn-bj2", 60, resp)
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
	p := &Poller{
		log:          zap.New(core).Sugar(),
		client:       &mockClient{},
		scrapeItems:  []config.ScrapeItem{item},
		aliasReports: make(map[string]*aliasReport),
	}
	p.initCaches()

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
	p.convertToSamples(pollTarget{item: item}, "org-a", "cn-bj2", 60, resp)

	p.reportUnmatchedAliases(scrapeKey(item.ProductKey, item.ProjectId, item.Region))
	if n := len(logs.All()); n != 0 {
		t.Errorf("expected no warning for a working alias, got %d: %v", n, logs.All())
	}
}

// 多个源把归属 label 改成不同名字时，启动告警说明实际生效的是哪个
func TestWarnRelatedAliasConflicts(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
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
	p := &Poller{log: zap.New(core).Sugar(), scrapeItems: items}
	p.initCaches()
	p.relatedTargets = buildRelatedTargets(items)
	p.warnRelatedAliasConflicts()

	all := logs.All()
	if len(all) != 1 {
		t.Fatalf("expected 1 conflict warning, got %d: %v", len(all), all)
	}
	msg := all[0].Message
	if !strings.Contains(msg, "ulb_id") || !strings.Contains(msg, "nlb_id") {
		t.Errorf("warning should mention both names, got: %s", msg)
	}

	// 先到先得：派生目标里实际生效的是 ulb 的 ulb_id
	if got := p.relatedTargets[0].item.LabelAliases[config.DerivedSourceResourceIDLabel]; got != "ulb_id" {
		t.Errorf("expected first source's alias to win, got %q", got)
	}
}

// 走真实启动路径，确认冲突告警确实接线了（光测函数本身测不出漏调用）
func TestStart_WarnsRelatedAliasConflicts(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	items := []config.ScrapeItem{
		{
			ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "ulb_id"},
		},
		{
			ProductKey: "nlb", ResourceIds: []string{"nlb-1"}, ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{config.DerivedSourceResourceIDLabel: "nlb_id"},
		},
	}
	p := NewPoller(&mockClient{}, NewStore(), items, 3, 1, 600, nil, zap.New(core).Sugar())
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	cancel()
	p.Stop()

	found := false
	for _, e := range logs.All() {
		if strings.Contains(e.Message, "ulb_id") && strings.Contains(e.Message, "nlb_id") {
			found = true
		}
	}
	if !found {
		t.Errorf("expected Start to warn about conflicting aliases, got: %v", logs.All())
	}
}

// TestConvertToSamples_NoEmptyRelatedLabelCollision 保证关联采集不会给现有序列引入重复样本。
//
// Prometheus 里 label="" 等价于没有该 label，若查不到归属时写空串，同一个资源被
// 「普通采集」和「关联采集」各写一次就会在 store 里变成两条内部键不同、对外身份
// 相同的序列，最终表现为重复样本。
func TestConvertToSamples_NoEmptyRelatedLabelCollision(t *testing.T) {
	p := newRelatedTestPoller(t, &mockClient{}, nil)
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
	p.store.PutBatch(p.convertToSamples(pollTarget{item: item}, "org-a", "cn-bj2", 60, newResp()))
	// 关联采集再写同一个资源，且归属查不到（反向索引为空）
	p.store.PutBatch(p.convertToSamples(
		pollTarget{item: item, relatedSourceKey: "eip/org-a/cn-bj2"}, "org-a", "cn-bj2", 60, newResp()))

	if got := len(p.store.GetAll()); got != 1 {
		t.Errorf("expected 1 series for the same resource, got %d (duplicate series)", got)
	}
}

// TestRelatedResources_NoImpactWhenUnconfigured 固化「最小影响」：未配置 related_resources 时，
// 关联资源相关逻辑必须完全空转，不产生任何额外 API 调用，也不改动现有序列的 label。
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

	p := newRelatedTestPoller(t, mock, items)
	if len(p.relatedTargets) != 0 {
		t.Fatalf("expected no related targets, got %d", len(p.relatedTargets))
	}

	p.syncResources(context.Background())

	if relatedCalled {
		t.Error("expected no ListRelatedResources call when related_resources is not configured")
	}
	if productMetricsCalled {
		t.Error("expected no GetProductMetrics call for related type resolution when unconfigured")
	}
	if len(p.related.relatedIds) != 0 || len(p.related.sourceIdByRelatedId) != 0 {
		t.Error("expected related caches to stay empty when unconfigured")
	}

	// 现有采集的 label 集合不变：不带 source_resource_id
	resp := &client.QueryInstantResponse{
		Data: client.QueryInstantData{
			List: []client.MetricInfo{
				{
					Metric:     "cpu",
					ResourceId: "uhost-1",
					Results:    []client.MetricResult{{TagMap: map[string]string{"AZ": "cn-bj2-01"}, Timestamp: time.Now().Unix(), Value: 1}},
				},
			},
		},
	}
	samples := p.convertToSamples(pollTarget{item: items[0]}, "org-a", "cn-bj2", 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if _, ok := samples[0].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Error("did not expect source_resource_id on existing scrape samples")
	}
}

func TestConvertToSamples_NoRelatedLabelForNormalScrape(t *testing.T) {
	// 普通采集不应带 source_resource_id，否则会给所有序列平白加一个空 label
	p := newRelatedTestPoller(t, &mockClient{}, nil)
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

	samples := p.convertToSamples(pollTarget{item: item}, "org-a", "cn-bj2", 60, resp)
	if len(samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(samples))
	}
	if _, ok := samples[0].Labels[config.DerivedSourceResourceIDLabel]; ok {
		t.Error("did not expect source_resource_id on a normal scrape sample")
	}
}

// ---- 跨源合并别名：目标名也先到先得（归属 ID 不能被覆盖）----

// 不同源名被改成同一个目标名时，后到的丢弃
func TestMergeAliases_TargetCollisionFirstWins(t *testing.T) {
	dst := mergeAliases(nil, map[string]string{"az": "zone"})
	if dst["az"] != "zone" {
		t.Fatalf("expected az -> zone, got %v", dst)
	}

	// 第二个源把 zone_id 也改成 zone：目标名撞名，后到的丢弃
	dst = mergeAliases(dst, map[string]string{"zone_id": "zone"})
	if _, ok := dst["zone_id"]; ok {
		t.Errorf("the later alias should have been dropped, got %v", dst)
	}
	if dst["az"] != "zone" {
		t.Errorf("the first alias must survive, got %v", dst)
	}
}

// 两个源分别把 source_resource_id / source_resource_name 改成同一个名字时，
// 后到的必须丢弃，否则两个归属 label 会写到同一个名字上。
func TestMergeAliases_SourceIDAndNameCannotCollide(t *testing.T) {
	dst := mergeAliases(nil, map[string]string{config.DerivedSourceResourceIDLabel: "ulb"})
	dst = mergeAliases(dst, map[string]string{config.DerivedSourceResourceNameLabel: "ulb"})

	if got := dst[config.DerivedSourceResourceIDLabel]; got != "ulb" {
		t.Errorf("expected the first source's rename to win, got %q", got)
	}
	if got, ok := dst[config.DerivedSourceResourceNameLabel]; ok {
		t.Errorf("expected the colliding rename to be dropped, got %q", got)
	}
}

// 走 buildRelatedTargets：合并后的别名表里目标名唯一
func TestBuildRelatedTargets_MergedAliasTargetsAreUnique(t *testing.T) {
	items := []config.ScrapeItem{
		{
			ProductKey: "ulb", ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{"az": "zone"},
		},
		{
			ProductKey: "nlb", ProjectId: "org-a", Region: "cn-bj2",
			RelatedResources: []string{"eip"},
			LabelAliases:     map[string]string{"zone_id": "zone"},
		},
	}
	targets := buildRelatedTargets(items)
	if len(targets) != 1 {
		t.Fatalf("expected 1 merged target, got %d", len(targets))
	}
	merged := targets[0].item.LabelAliases
	if merged["az"] != "zone" {
		t.Errorf("expected az -> zone to win, got %v", merged)
	}
	if _, ok := merged["zone_id"]; ok {
		t.Errorf("expected the colliding alias to be dropped, got %v", merged)
	}
}
