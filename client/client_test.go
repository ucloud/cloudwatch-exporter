package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ucloud/ucloud-sdk-go/ucloud/response"
	"go.uber.org/zap"
)

func TestNewClient(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)

	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	if client.endpoint != "https://api.ucloud.cn" {
		t.Errorf("expected endpoint https://api.ucloud.cn, got %s", client.endpoint)
	}
	if client.timeout != 5000*time.Millisecond {
		t.Errorf("expected timeout 5000ms, got %v", client.timeout)
	}
}

func TestQueryInstant_Success(t *testing.T) {
	mockResp := QueryInstantResponse{
		Data: QueryInstantData{
			List: []MetricInfo{
				{
					Metric:     "cpu_usage",
					ResourceId: "uhost-123",
					Results: []MetricResult{
						{Timestamp: 1720800000, Value: 45.5},
					},
				},
			},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}

		// 模拟成功响应
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(mockResp)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	metricInfos := []MetricReqInfo{
		{
			Metric:     "cpu_usage",
			ResourceId: "uhost-123",
		},
	}

	ctx := context.Background()
	resp, err := client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", metricInfos)
	if err != nil {
		t.Fatalf("QueryInstant failed: %v", err)
	}

	if len(resp.Data.List) != 1 {
		t.Fatalf("expected 1 metric, got %d", len(resp.Data.List))
	}
	if resp.Data.List[0].Metric != "cpu_usage" {
		t.Errorf("expected metric cpu_usage, got %s", resp.Data.List[0].Metric)
	}
	if len(resp.Data.List[0].Results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(resp.Data.List[0].Results))
	}
	if resp.Data.List[0].Results[0].Value != 45.5 {
		t.Errorf("expected value 45.5, got %f", resp.Data.List[0].Results[0].Value)
	}
}

func TestQueryInstant_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	metricInfos := []MetricReqInfo{
		{
			Metric:     "cpu_usage",
			ResourceId: "uhost-123",
		},
	}

	ctx := context.Background()
	_, err = client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", metricInfos)
	if err == nil {
		t.Fatal("expected error for HTTP 500")
	}
}

func TestQueryInstant_EmptyMetrics(t *testing.T) {
	client, err := NewClient(
		"https://api.ucloud.cn",
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	_, err = client.QueryInstant(ctx, "cvm", "org-test", "cn-bj2", []MetricReqInfo{})
	if err == nil {
		t.Fatal("expected error for empty metrics")
	}
}

func TestListResource_Success(t *testing.T) {
	mockResp := ListResourceResponse{
		Data: ListResourceData{
			List: []ResourceItem{
				{ResourceId: "uhost-001"},
				{ResourceId: "uhost-002"},
				{ResourceId: "uhost-003"},
			},
			Total: 3,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(mockResp)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	resp, err := client.ListResource(ctx, "uhost", "org-test", "cn-bj2", 200, 0)
	if err != nil {
		t.Fatalf("ListResource failed: %v", err)
	}

	if resp.Data.Total != 3 {
		t.Errorf("expected total 3, got %d", resp.Data.Total)
	}
	if len(resp.Data.List) != 3 {
		t.Errorf("expected 3 items, got %d", len(resp.Data.List))
	}
	if resp.Data.List[0].ResourceId != "uhost-001" {
		t.Errorf("expected uhost-001, got %s", resp.Data.List[0].ResourceId)
	}
}

func TestListAllResources_Pagination(t *testing.T) {
	// 模拟分页：共 450 条，分 3 页返回
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++

		var reqBody ListResourceRequest
		json.NewDecoder(r.Body).Decode(&reqBody)

		// 根据 offset 返回不同页
		list := make([]ResourceItem, 0)
		startId := reqBody.Offset + 1
		endId := min(startId+199, 450)
		for i := startId; i <= endId; i++ {
			list = append(list, ResourceItem{
				ResourceId: fmt.Sprintf("uhost-%03d", i),
				Name:       fmt.Sprintf("主机-%03d", i),
			})
		}

		resp := ListResourceResponse{
			Data: ListResourceData{
				List:  list,
				Total: 450,
			},
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	client, err := NewClient(
		server.URL,
		"test_public",
		"test_private",
		5000,
		zap.NewNop().Sugar(),
	)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	ids, err := client.ListAllResources(ctx, "uhost", "org-test", "cn-bj2")
	if err != nil {
		t.Fatalf("ListAllResources failed: %v", err)
	}

	if len(ids) != 450 {
		t.Errorf("expected 450 resource IDs, got %d", len(ids))
	}
	if ids[0].ResourceId != "uhost-001" {
		t.Errorf("expected uhost-001, got %s", ids[0])
	}
	if ids[449].ResourceId != "uhost-450" {
		t.Errorf("expected uhost-450, got %s", ids[449])
	}
	// 资源名要跟着分页一起带回来（关联资源用它补 source_resource_name）
	if ids[0].Name != "主机-001" {
		t.Errorf("expected 主机-001, got %s", ids[0].Name)
	}
	if ids[449].Name != "主机-450" {
		t.Errorf("expected 主机-450, got %s", ids[449].Name)
	}
	if callCount != 3 {
		t.Errorf("expected 3 API calls, got %d", callCount)
	}
}

// relatedPage 按 flameapi 真实响应格式构造一页数据：
// 网关信封 + Data{Total, Infos}，Infos 每条按源资源分组带 ResourceIds 数组。
// TotalCount 与 Data.Total 用同一个入参，因为线上它们就是同一个值。
func relatedPage(total int64, infos []RelatedResourceInfo) map[string]any {
	return map[string]any{
		"Action":     "DescribeRelatedResourcesResponse",
		"TraceId":    "trace-1",
		"RetCode":    0,
		"Message":    "",
		"TotalCount": total,
		"Data": map[string]any{
			"Total": total,
			"Infos": infos,
		},
	}
}

// TestListRelatedResources_MergesAcrossPages 覆盖需求里最关键的一点：
// flameapi 的 Offset/Limit 切的是扁平化的关联资源条数，而 Infos 按源资源分组，
// 因此同一个源资源会被拆到相邻页，exporter 必须跨页合并。
func TestListRelatedResources_MergesAcrossPages(t *testing.T) {
	// 每页 2 条关联资源，共 6 条；ulb-1 的关联资源被拆到三页里。
	// 注意每页内每个源资源只出现一次——flameapi 已经在页内归并过了。
	pages := [][]RelatedResourceInfo{
		{
			{ProjectId: 1, ResourceType: 10, SourceResourceId: "ulb-1", ResourceIds: []string{"eip-1"}},
			{ProjectId: 1, ResourceType: 10, SourceResourceId: "ulb-2", ResourceIds: []string{"eip-3"}},
		},
		{
			{ProjectId: 1, ResourceType: 10, SourceResourceId: "ulb-1", ResourceIds: []string{"eip-2"}},
			{ProjectId: 1, ResourceType: 10, SourceResourceId: "ulb-2", ResourceIds: []string{"eip-4"}},
		},
		{
			// ulb-1 的关联资源被切到了第三页
			{ProjectId: 1, ResourceType: 10, SourceResourceId: "ulb-1", ResourceIds: []string{"eip-5", "eip-6"}},
		},
	}
	const total int64 = 6

	var gotOffsets []int64
	pageIdx := 0

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("Action"); got != "DescribeRelatedResources" {
			t.Errorf("expected Action=DescribeRelatedResources, got %q", got)
		}

		var reqBody DescribeRelatedResourcesRequest
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			t.Errorf("decode request: %v", err)
		}
		gotOffsets = append(gotOffsets, reqBody.Offset)

		if reqBody.ResourceType != 11 {
			t.Errorf("expected ResourceType=11, got %d", reqBody.ResourceType)
		}
		if reqBody.RelatedResourceType != 10 {
			t.Errorf("expected RelatedResourceType=10, got %d", reqBody.RelatedResourceType)
		}
		if len(reqBody.ResourceIds) != 1 || reqBody.ResourceIds[0] != "ulb-1" {
			t.Errorf("expected ResourceIds=[ulb-1], got %v", reqBody.ResourceIds)
		}
		// ProjectId 按字符串透传，由网关转成整形
		if reqBody.ProjectId != "org-test" {
			t.Errorf("expected ProjectId=org-test, got %q", reqBody.ProjectId)
		}
		if reqBody.Region != "cn-bj2" {
			t.Errorf("expected Region=cn-bj2, got %q", reqBody.Region)
		}
		// Limit 是必填项，不能为 0
		if reqBody.Limit <= 0 {
			t.Errorf("expected Limit>0, got %d", reqBody.Limit)
		}

		// 服务端按调用次序给页（Offset 是按关联资源条数推进的，不等于页号）
		page := []RelatedResourceInfo{}
		if pageIdx < len(pages) {
			page = pages[pageIdx]
		}
		pageIdx++

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(relatedPage(total, page))
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	merged, err := cli.ListRelatedResources(context.Background(), "org-test", "cn-bj2", 11, 10, []string{"ulb-1"})
	if err != nil {
		t.Fatalf("ListRelatedResources failed: %v", err)
	}

	if len(merged) != 2 {
		t.Fatalf("expected 2 source resources, got %d: %v", len(merged), merged)
	}
	// ulb-1 的关联资源横跨三页，必须合并成一条完整列表且去重
	want1 := []string{"eip-1", "eip-2", "eip-5", "eip-6"}
	if got := merged["ulb-1"]; !equalStrings(got, want1) {
		t.Errorf("ulb-1: expected %v, got %v", want1, got)
	}
	want2 := []string{"eip-3", "eip-4"}
	if got := merged["ulb-2"]; !equalStrings(got, want2) {
		t.Errorf("ulb-2: expected %v, got %v", want2, got)
	}

	// Offset 按「关联资源条数」推进：每页 2 条 → 0, 2, 4
	wantOffsets := []int64{0, 2, 4}
	if len(gotOffsets) != len(wantOffsets) {
		t.Fatalf("expected %d pages, got %d (offsets=%v)", len(wantOffsets), len(gotOffsets), gotOffsets)
	}
	for i, want := range wantOffsets {
		if gotOffsets[i] != want {
			t.Errorf("page %d: expected Offset=%d, got %d", i, want, gotOffsets[i])
		}
	}
}

// 跨页出现重复的关联资源 ID 时要去重：flameapi 页内只做拼接不去重，
// 重复项一路传到采集侧会变成重复序列。
func TestListRelatedResources_DedupesAcrossPages(t *testing.T) {
	// 每页 2 条关联资源，共 4 条；eip-1 在第 2 页又出现了一次
	pages := [][]RelatedResourceInfo{
		{
			{SourceResourceId: "ulb-1", ResourceIds: []string{"eip-1"}},
			{SourceResourceId: "ulb-2", ResourceIds: []string{"eip-3"}},
		},
		{
			{SourceResourceId: "ulb-1", ResourceIds: []string{"eip-1", "eip-2"}},
		},
	}
	const total int64 = 4

	pageIdx := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := []RelatedResourceInfo{}
		if pageIdx < len(pages) {
			page = pages[pageIdx]
		}
		pageIdx++
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(relatedPage(total, page))
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	merged, err := cli.ListRelatedResources(context.Background(), "org-test", "cn-bj2", 11, 10, nil)
	if err != nil {
		t.Fatalf("ListRelatedResources failed: %v", err)
	}
	if got := merged["ulb-1"]; !equalStrings(got, []string{"eip-1", "eip-2"}) {
		t.Errorf("ulb-1: expected dedupe to [eip-1 eip-2], got %v", got)
	}
	if got := merged["ulb-2"]; !equalStrings(got, []string{"eip-3"}) {
		t.Errorf("ulb-2: expected [eip-3], got %v", got)
	}
}

func TestListRelatedResources_Empty(t *testing.T) {
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(relatedPage(0, nil))
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	merged, err := cli.ListRelatedResources(context.Background(), "org-test", "cn-bj2", 11, 10, nil)
	if err != nil {
		t.Fatalf("ListRelatedResources failed: %v", err)
	}
	if len(merged) != 0 {
		t.Errorf("expected empty result, got %v", merged)
	}
	if callCount != 1 {
		t.Errorf("expected 1 API call, got %d", callCount)
	}
}

// flameapi 出错时 Data 为 null，RetCode 是业务错误码（如 219517）
func TestListRelatedResources_UpstreamError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(DescribeRelatedResourcesResponse{
			CommonBase: response.CommonBase{
				Action:  "DescribeRelatedResourcesResponse",
				RetCode: 219517,
				Message: "获取关联资源失败",
			},
		})
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	if _, err := cli.ListRelatedResources(context.Background(), "org-test", "cn-bj2", 11, 10, nil); err == nil {
		t.Fatal("expected error for non-zero RetCode, got nil")
	}
}

// 上游若返回「非空但 ResourceIds 全空」的异常页，不能直接结束分页而丢掉后面的页
func TestListRelatedResources_EmptyRelatedIdsPageKeepsPaging(t *testing.T) {
	var gotOffsets []int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqBody DescribeRelatedResourcesRequest
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			t.Errorf("decode request: %v", err)
		}
		gotOffsets = append(gotOffsets, reqBody.Offset)

		var page []RelatedResourceInfo
		switch reqBody.Offset {
		case 0:
			// 异常页：有条目但没有关联资源
			page = []RelatedResourceInfo{{SourceResourceId: "ulb-1"}}
		case 1:
			page = []RelatedResourceInfo{{SourceResourceId: "ulb-1", ResourceIds: []string{"eip-1"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(relatedPage(2, page))
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	merged, err := cli.ListRelatedResources(context.Background(), "org-test", "cn-bj2", 11, 10, []string{"ulb-1"})
	if err != nil {
		t.Fatalf("ListRelatedResources failed: %v", err)
	}
	if got := merged["ulb-1"]; !equalStrings(got, []string{"eip-1"}) {
		t.Errorf("expected to keep paging and find eip-1, got %v (offsets=%v)", got, gotOffsets)
	}
}

// 请求体字段名/类型必须和 flameapi 的 DTO 对齐（reflectToMap 用的是 Go 字段名）
func TestDescribeRelatedResources_RequestBodyContract(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(relatedPage(0, nil))
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if _, err := cli.ListRelatedResources(context.Background(), "org-test", "test03", 11, 10, []string{"ulb-1"}); err != nil {
		t.Fatalf("ListRelatedResources failed: %v", err)
	}

	for _, k := range []string{"Action", "ProjectId", "ResourceType", "ResourceIds", "RelatedResourceType", "Region", "Offset", "Limit"} {
		if _, ok := body[k]; !ok {
			t.Errorf("request body missing %q: %v", k, body)
		}
	}
	if body["Action"] != "DescribeRelatedResources" {
		t.Errorf("Action: expected DescribeRelatedResources, got %v", body["Action"])
	}
	// 数字类型必须是 JSON number，不能被序列化成字符串
	for _, k := range []string{"ResourceType", "RelatedResourceType", "Offset", "Limit"} {
		if _, ok := body[k].(float64); !ok {
			t.Errorf("%s: expected JSON number, got %T (%v)", k, body[k], body[k])
		}
	}
	// ProjectId 必须是字符串（网关据此转成 organization_id）
	if _, ok := body["ProjectId"].(string); !ok {
		t.Errorf("ProjectId: expected JSON string, got %T (%v)", body["ProjectId"], body["ProjectId"])
	}
	if body["Region"] != "test03" {
		t.Errorf("Region: expected test03, got %v", body["Region"])
	}
}

// ListMonitorProduct 的请求契约与响应解析。关联资源的数字类型靠它拿，
// 因为「本身没有指标」的产品无法从 GetProductMetrics 反推类型。
func TestListMonitorProducts_RequestAndResponse(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"Action":  "ListMonitorProduct",
			"RetCode": 0,
			"Data": map[string]any{
				"Total": 3,
				"List": []map[string]any{
					{"ProductKey": "ulb", "ProductType": 11},
					{"ProductKey": "eip", "ProductType": 10},
					// ProductType 为 0 的条目应被忽略
					{"ProductKey": "broken", "ProductType": 0},
				},
			},
		})
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	types, err := cli.ListMonitorProducts(context.Background(), "org-test")
	if err != nil {
		t.Fatalf("ListMonitorProducts failed: %v", err)
	}

	if body["Action"] != "ListMonitorProduct" {
		t.Errorf("Action: expected ListMonitorProduct, got %v", body["Action"])
	}
	// ProjectId 必须是字符串（网关据此转成 organization_id）
	if _, ok := body["ProjectId"].(string); !ok {
		t.Errorf("ProjectId: expected JSON string, got %T (%v)", body["ProjectId"], body["ProjectId"])
	}
	if types["ulb"] != 11 || types["eip"] != 10 {
		t.Errorf("expected ulb=11 eip=10, got %v", types)
	}
	if _, ok := types["broken"]; ok {
		t.Errorf("expected ProductType=0 entry to be dropped, got %v", types)
	}
}

func TestListMonitorProducts_UpstreamError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"Action": "ListMonitorProduct", "RetCode": 219998, "Message": "不支持的云产品",
		})
	}))
	defer server.Close()

	cli, err := NewClient(server.URL, "test_public", "test_private", 5000, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if _, err := cli.ListMonitorProducts(context.Background(), "org-test"); err == nil {
		t.Fatal("expected an error on non-zero RetCode")
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
