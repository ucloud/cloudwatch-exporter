package poller

import (
	"context"
	"errors"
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
	getProductMetricsFunc              func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	getProductHighPrecisionMetricsFunc func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	listAllResourcesFunc               func(ctx context.Context, productKey, projectId, region string) ([]string, error)
}

func (m *mockClient) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error) {
	if m.queryInstantFunc != nil {
		return m.queryInstantFunc(ctx, productKey, projectId, region, metricInfos)
	}
	return &client.QueryInstantResponse{}, nil
}

func (m *mockClient) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
	if m.getProductMetricsFunc != nil {
		return m.getProductMetricsFunc(ctx, productKey, projectId)
	}
	return []client.MetricDef{}, nil
}

func (m *mockClient) GetProductHighPrecisionMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
	if m.getProductHighPrecisionMetricsFunc != nil {
		return m.getProductHighPrecisionMetricsFunc(ctx, productKey, projectId)
	}
	return []client.MetricDef{}, nil
}

func (m *mockClient) ListAllResources(ctx context.Context, productKey, projectId, region string) ([]string, error) {
	if m.listAllResourcesFunc != nil {
		return m.listAllResourcesFunc(ctx, productKey, projectId, region)
	}
	return nil, nil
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
			samples := p.convertToSamples(result.scrapeItem, result.projectId, result.region, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
		close(done)
	}()

	// 调用 pollOnce
	p.pollOnce(ctx, scrapeItem, intervalSec, workChan)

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
	mockGetProductMetrics := func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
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
	mockGetProductMetrics := func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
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
	mockGetProductMetrics := func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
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
		getProductMetricsFunc: func(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error) {
			return nil, errors.New("api error")
		},
	}

	p := &Poller{
		client: mock,
		log:    zap.NewNop().Sugar(),
	}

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
		resourceCache: map[string]map[string]struct{}{
			"uhost/org-test/cn-bj2": {"uhost-001": {}, "uhost-002": {}},
		},
	}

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
		resourceCache:   make(map[string]map[string]struct{}), // 空缓存
	}

	testPollOnce(t, p, scrapeItem, 60)

	// 缓存为空，不应有任何样本
	samples := st.GetAll()
	if len(samples) != 0 {
		t.Errorf("expected 0 samples with empty cache, got %d", len(samples))
	}
}

func TestSyncResources(t *testing.T) {
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]string, error) {
			return []string{"uhost-001", "uhost-002", "uhost-003"}, nil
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
		client:        mock,
		log:           zap.NewNop().Sugar(),
		scrapeItems:   scrapeItems,
		resourceCache: make(map[string]map[string]struct{}),
	}

	p.syncResources(context.Background())

	p.resourceCacheMu.RLock()
	cached, ok := p.resourceCache["uhost/org-test/cn-bj2"]
	p.resourceCacheMu.RUnlock()

	if !ok {
		t.Fatal("expected resources for uhost in cache")
	}
	if len(cached) != 3 {
		t.Errorf("expected 3 cached resources, got %d", len(cached))
	}
	if _, exists := cached["uhost-001"]; !exists {
		t.Error("expected uhost-001 in cache")
	}
	if _, exists := cached["uhost-002"]; !exists {
		t.Error("expected uhost-002 in cache")
	}
	if _, exists := cached["uhost-003"]; !exists {
		t.Error("expected uhost-003 in cache")
	}
}

func TestSyncResources_NoAllResourceId(t *testing.T) {
	// 没有 all_resource_id=true 的 scrape item 时不应调用 ListAllResources
	listCalled := false
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]string, error) {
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
		client:        mock,
		log:           zap.NewNop().Sugar(),
		scrapeItems:   scrapeItems,
		resourceCache: make(map[string]map[string]struct{}),
	}

	p.syncResources(context.Background())

	if listCalled {
		t.Error("ListAllResources should not be called when no AllResourceId=true items")
	}
}

func TestSyncResources_DedupSameProductKey(t *testing.T) {
	// 相同 product_key 只调用一次 ListAllResources
	callCount := 0
	mock := &mockClient{
		listAllResourcesFunc: func(ctx context.Context, productKey, projectId, region string) ([]string, error) {
			callCount++
			return []string{"uhost-001", "uhost-002"}, nil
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
		client:        mock,
		log:           zap.NewNop().Sugar(),
		scrapeItems:   scrapeItems,
		resourceCache: make(map[string]map[string]struct{}),
	}

	p.syncResources(context.Background())

	if callCount != 1 {
		t.Errorf("expected 1 ListAllResources call (dedup), got %d", callCount)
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

	samples := p.convertToSamples(item, "org-a", "cn-bj2", 60, resp)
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
		got := p.convertToSamples(item, "org-a", "cn-bj2", 60, resp)[0].Labels["AZ"]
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

	labels := buildLabels(sample, nil, nil)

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
	key := "uhost/org-a/test03"
	p.noteLabels(key, map[string]struct{}{"resource_id": {}})
	p.reportUnmatchedAliases(key)
	p.reportUnmatchedAliases(key)
	p.reportUnmatchedAliases(key)

	if n := len(logs.All()); n != 1 {
		t.Errorf("expected exactly 1 warning, got %d", n)
	}
}
