package client

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/config"
)

// 真实环境探针：不打桩，直接调 api-test03 看接口到底返回什么。
//
//	PROBE_REAL_API=1 go test -run TestProbeRealAPI -v ./client/ -timeout 180s
//
// 默认跳过，避免在 CI 里发起真实网络请求。
func TestProbeRealAPI(t *testing.T) {
	if os.Getenv("PROBE_REAL_API") == "" {
		t.Skip("set PROBE_REAL_API=1 to run against the real gateway")
	}

	cfg, err := config.Load("../config/config.toml")
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cli, err := NewClient(cfg.DataSource.Endpoint, cfg.Credential.PublicKey, cfg.Credential.PrivateKey,
		cfg.DataSource.TimeoutMs, zap.NewNop().Sugar())
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	var projectId, region string
	for _, s := range cfg.Scrape {
		if s.ProductKey == "ulb" {
			projectId, region = s.ProjectId, s.Region
		}
	}
	if projectId == "" {
		t.Fatal("config has no ulb scrape")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()

	section("环境")
	fmt.Printf("endpoint   = %s\n", cfg.DataSource.Endpoint)
	fmt.Printf("project_id = %s\n", projectId)
	fmt.Printf("region     = %s\n", region)

	// ---------- 1. 产品列表 ----------
	section("1. ListMonitorProduct（产品列表，只含 Online/Gray）")
	products, err := cli.ListMonitorProducts(ctx, projectId)
	if err != nil {
		t.Fatalf("ListMonitorProducts: %v", err)
	}
	fmt.Printf("共 %d 个产品\n", len(products))
	for _, want := range []string{"ulb", "ulbvserver", "eip", "uhost"} {
		if v, ok := products[want]; ok {
			fmt.Printf("  [有] %-12s = %d\n", want, v)
		} else {
			fmt.Printf("  [无] %-12s  —— 不在产品列表里（下线状态？）\n", want)
		}
	}

	// ---------- 2. 各产品的指标定义 ----------
	section("2. GetProductMetrics（指标定义）")
	metricNames := map[string][]string{}
	for _, key := range []string{"ulb", "ulbvserver", "eip"} {
		defs, err := cli.GetProductMetrics(ctx, key, projectId)
		if err != nil {
			fmt.Printf("  %-12s ERROR: %v\n", key, err)
			continue
		}
		for _, d := range defs {
			metricNames[key] = append(metricNames[key], d.Metric)
		}
		types := map[int64]int{}
		for _, d := range defs {
			types[d.ProductType]++
		}
		fmt.Printf("  %-12s %d 个指标, ProductType 分布 %v\n", key, len(defs), types)
		fmt.Printf("               %v\n", metricNames[key])
	}

	// ---------- 3. 源资源清单 ----------
	section("3. ListAllResources(ulb)")
	ulbItems, err := cli.ListAllResources(ctx, "ulb", projectId, region)
	if err != nil {
		t.Fatalf("ListAllResources: %v", err)
	}
	fmt.Printf("共 %d 个 ulb 资源:\n", len(ulbItems))
	for _, r := range ulbItems {
		fmt.Printf("    id=%-24s name=%q\n", r.ResourceId, r.Name)
	}
	if len(ulbItems) == 0 {
		t.Fatal("no ulb resource to probe")
	}
	ulbIds := make([]string, 0, len(ulbItems))
	for _, r := range ulbItems {
		ulbIds = append(ulbIds, r.ResourceId)
	}
	sample := ulbIds
	if len(sample) > 3 {
		sample = sample[:3]
	}

	// ---------- 4. 关联资源关系 ----------
	section("4. DescribeRelatedResources（ulb 为源）")
	ulbType := int64(11)
	if v, ok := products["ulb"]; ok {
		ulbType = v
	}
	fmt.Printf("源 ResourceType(ulb) = %d（产品列表里没有，用兜底值）\n", ulbType)

	relatedIds := map[string][]string{}
	for _, target := range []string{"ulbvserver", "eip"} {
		targetType, ok := products[target]
		if !ok {
			fmt.Printf("\n  --- ulb -> %s: 不在产品列表里，跳过 ---\n", target)
			continue
		}
		resp, err := cli.DescribeRelatedResources(ctx, &DescribeRelatedResourcesRequest{
			ProjectId:           projectId,
			ResourceType:        ulbType,
			ResourceIds:         sample,
			RelatedResourceType: targetType,
			Region:              region,
			Offset:              0,
			Limit:               20,
		})
		if err != nil {
			fmt.Printf("\n  --- ulb -> %s: ERROR %v ---\n", target, err)
			continue
		}
		fmt.Printf("\n  --- ulb -> %s (ResourceType=%d) ---\n", target, targetType)
		fmt.Printf("  RetCode=%d Message=%q\n", resp.RetCode, resp.Message)
		fmt.Printf("  Data.Total=%d, Infos=%d 条\n", resp.Data.Total, len(resp.Data.Infos))
		for i, info := range resp.Data.Infos {
			fmt.Printf("    [%d] SourceResourceId=%q ResourceType=%d ProjectId=%d ResourceIds=%v\n",
				i, info.SourceResourceId, info.ResourceType, info.ProjectId, info.ResourceIds)
			relatedIds[target] = append(relatedIds[target], info.ResourceIds...)
		}
	}

	// ---------- 5. 实际监控数据 ----------
	section("5. QueryInstant（实际监控数据）")
	type queryCase struct {
		productKey string
		ids        []string
	}
	cases := []queryCase{
		{"ulb", sample}, // 源产品本身
		{"ulbvserver", relatedIds["ulbvserver"]},
		{"eip", relatedIds["eip"]},
	}

	for _, qc := range cases {
		fmt.Printf("\n########## %s ##########\n", qc.productKey)
		if len(qc.ids) == 0 {
			fmt.Println("  没有资源 ID，跳过")
			continue
		}
		metrics := metricNames[qc.productKey]
		if len(metrics) == 0 {
			fmt.Printf("  该产品没有指标定义，无数据可查（资源 %v）\n", qc.ids)
			continue
		}

		var infos []MetricReqInfo
		for _, id := range qc.ids {
			for _, m := range metrics {
				infos = append(infos, MetricReqInfo{Metric: m, ResourceId: id})
			}
		}
		fmt.Printf("  查询 %d 个资源 x %d 个指标 = %d 条\n", len(qc.ids), len(metrics), len(infos))

		// 网关限制 MetricInfos 单次最多 10 条（超了报 219999），和 poller 一样按 10 分批
		const batchSize = 10
		var list []MetricInfo
		for i := 0; i < len(infos); i += batchSize {
			end := i + batchSize
			if end > len(infos) {
				end = len(infos)
			}
			resp, err := cli.QueryInstant(ctx, qc.productKey, projectId, region, infos[i:end])
			if err != nil {
				fmt.Printf("  ERROR (batch %d-%d): %v\n", i, end, err)
				continue
			}
			list = append(list, resp.Data.List...)
		}
		fmt.Printf("  返回 %d 条\n", len(list))

		withData, empty, failed := 0, 0, 0
		for _, mi := range list {
			switch {
			case mi.ErrCode != 0:
				failed++
			case len(mi.Results) == 0:
				empty++
			default:
				withData++
			}
		}
		fmt.Printf("  有数据 %d 条 / 空 %d 条 / 出错 %d 条\n", withData, empty, failed)

		// 先打前几条有数据的，展示真实结构
		shown := 0
		for _, mi := range list {
			if len(mi.Results) == 0 {
				continue
			}
			fmt.Printf("    %s | %s | name=%q remark=%q | %d 个数据点\n",
				mi.ResourceId, mi.Metric, mi.ResourceName, mi.ResourceRemark, len(mi.Results))
			for j, r := range mi.Results {
				if j >= 3 {
					fmt.Printf("        ... 共 %d 个点\n", len(mi.Results))
					break
				}
				fmt.Printf("        ts=%d value=%v tags=%v\n", r.Timestamp, r.Value, r.TagMap)
			}
			shown++
			if shown >= 5 {
				fmt.Println("    （只展示前 5 条有数据的）")
				break
			}
		}
		// 出错的和空的也各举一例
		for _, mi := range list {
			if mi.ErrCode != 0 {
				fmt.Printf("    [ErrCode] %s | %s | code=%d msg=%q\n", mi.ResourceId, mi.Metric, mi.ErrCode, mi.ErrMsg)
				break
			}
		}
		for _, mi := range list {
			if mi.ErrCode == 0 && len(mi.Results) == 0 {
				fmt.Printf("    [空] %s | %s\n", mi.ResourceId, mi.Metric)
				break
			}
		}
	}
}

func section(title string) {
	fmt.Printf("\n==================== %s ====================\n", title)
}
