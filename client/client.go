package client

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	sdkhttp "github.com/ucloud/ucloud-sdk-go/private/protocol/http"
	"github.com/ucloud/ucloud-sdk-go/ucloud"
	"github.com/ucloud/ucloud-sdk-go/ucloud/auth"
	sdklog "github.com/ucloud/ucloud-sdk-go/ucloud/log"
	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// queryInstantBatchTotal 统计 QueryInstant API 调用次数（按结果分：success / error）
var queryInstantBatchTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cloudwatch_query_instant_batch_total",
		Help: "Total number of QueryInstant (queryInstantBatch) API calls.",
	},
	[]string{"result"}, // "success" or "error"
)

// describeRelatedResourcesTotal 统计 DescribeRelatedResources API 调用次数
var describeRelatedResourcesTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cloudwatch_describe_related_resources_total",
		Help: "Total number of DescribeRelatedResources API calls (one per page).",
	},
	[]string{"result"}, // "success" or "error"
)

// Client 封装 UCloud SDK 的通用网关调用
type Client struct {
	client   *ucloud.Client
	cfg      *ucloud.Config
	cred     *auth.Credential
	endpoint string
	timeout  time.Duration
	log      *zap.SugaredLogger
}

func init() {
	prometheus.MustRegister(queryInstantBatchTotal)
	prometheus.MustRegister(describeRelatedResourcesTotal)
}

// NewClient 构建客户端
func NewClient(endpoint, publicKey, privateKey string, timeoutMs int, log *zap.SugaredLogger) (*Client, error) {
	cfg := ucloud.NewConfig()
	cfg.BaseUrl = endpoint
	cfg.Timeout = time.Duration(timeoutMs) * time.Millisecond
	cfg.MaxRetries = 3
	// SDK 内部通过此级别决定是否调用 Debugf 打印请求/响应体
	// 设为 DebugLevel 让 SDK 始终产出日志，由 zap 的 log.level 配置最终过滤
	cfg.LogLevel = sdklog.DebugLevel

	cred := auth.NewCredential()
	cred.PublicKey = publicKey
	cred.PrivateKey = privateKey

	client := ucloud.NewClient(&cfg, &cred)

	// 注入 zap 日志适配器，SDK 日志统一走项目 zap logger
	client.SetLogger(&zapSdkLogger{sugar: log})

	// 添加 x-api-lang 请求头
	client.AddHttpRequestHandler(func(c *ucloud.Client, req *sdkhttp.HttpRequest) (*sdkhttp.HttpRequest, error) {
		_ = req.SetHeader("X-Api-Lang", "zh_CN")
		return req, nil
	})

	return &Client{
		client:   client,
		cfg:      &cfg,
		cred:     &cred,
		endpoint: endpoint,
		timeout:  time.Duration(timeoutMs) * time.Millisecond,
		log:      log,
	}, nil
}

// QueryInstant 查询瞬时值（单批，poller 层已做分批）
func (c *Client) QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	return c.queryInstantBatch(productKey, projectId, region, metricInfos)
}

// queryInstantBatch 单批请求
func (c *Client) queryInstantBatch(productKey, projectId, region string, metricInfos []MetricReqInfo) (*QueryInstantResponse, error) {
	req := &QueryInstantRequest{
		ProductKey:  productKey,
		MetricInfos: metricInfos,
		ProjectId:   projectId,
		Region:      region,
	}
	req.SetAction("QueryLatestMetricData")
	// 使用 JSON 编码，保证 TagList 等嵌套结构正确序列化
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	// 用 SDK 的 InvokeAction 通用调用（自动签名）
	respBody := &QueryInstantResponse{}
	err := c.client.InvokeAction("QueryLatestMetricData", req, respBody)
	if err != nil {
		queryInstantBatchTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] QueryInstant request failed: ProductKey=%s, ProjectId=%s, Region=%s, MetricInfos=%+v, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.MetricInfos, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		queryInstantBatchTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] QueryInstant response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	queryInstantBatchTotal.WithLabelValues("success").Inc()
	return respBody, nil
}

// GetProductMetrics 获取产品支持的普通指标列表（含上报频率）
func (c *Client) GetProductMetrics(ctx context.Context, productKey, projectId string) ([]MetricDef, error) {
	req := &GetProductMetricsRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
	}
	req.SetAction("GetProductMetrics")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &GetProductMetricsResponse{}
	err := c.client.InvokeAction("GetProductMetrics", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] GetProductMetrics request failed: ProductKey=%s, ProjectId=%s, err=%v",
			req.ProductKey, req.ProjectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] GetProductMetrics response error: ProductKey=%s, ProjectId=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	return extractMetricDefs(respBody.Data.List), nil
}

// GetProductHighPrecisionMetrics 获取产品高精度指标列表
func (c *Client) GetProductHighPrecisionMetrics(ctx context.Context, productKey, projectId string) ([]MetricDef, error) {
	req := &GetProductHighPrecisionMetricsRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
	}
	req.SetAction("GetProductHighPrecisionMetrics")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &GetProductHighPrecisionMetricsResponse{}
	err := c.client.InvokeAction("GetProductHighPrecisionMetrics", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] GetProductHighPrecisionMetrics request failed: ProductKey=%s, ProjectId=%s, err=%v",
			req.ProductKey, req.ProjectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] GetProductHighPrecisionMetrics response error: ProductKey=%s, ProjectId=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	return extractMetricDefs(respBody.Data.List), nil
}

// ListMonitorProducts 获取监控产品列表，返回 ProductKey -> ProductType 映射。
//
// 关联资源接口的 ResourceType / RelatedResourceType 是数字类型编号，只能从产品
// 元数据拿。不能用 GetProductMetrics 反推：产品可能「本身没有指标」（如 ulb，
// 只有 ulbserver 有指标），那种情况下指标列表为空，反推不出类型。
func (c *Client) ListMonitorProducts(ctx context.Context, projectId string) (map[string]int64, error) {
	req := &ListMonitorProductRequest{ProjectId: projectId}
	req.SetAction("ListMonitorProduct")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &ListMonitorProductResponse{}
	err := c.client.InvokeAction("ListMonitorProduct", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] ListMonitorProduct request failed: ProjectId=%s, err=%v", projectId, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] ListMonitorProduct response error: ProjectId=%s, RetCode=%d, Message=%s",
			projectId, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}

	types := make(map[string]int64, len(respBody.Data.List))
	for _, p := range respBody.Data.List {
		if p.ProductKey != "" && p.ProductType > 0 {
			types[p.ProductKey] = p.ProductType
		}
	}
	return types, nil
}

// ListResource 获取产品下资源列表（单页）
func (c *Client) ListResource(ctx context.Context, productKey, projectId, region string, limit, offset int) (*ListResourceResponse, error) {
	req := &ListResourceRequest{
		ProductKey: productKey,
		ProjectId:  projectId,
		Region:     region,
		Limit:      limit,
		Offset:     offset,
	}
	req.SetAction("ListResource")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &ListResourceResponse{}
	err := c.client.InvokeAction("ListResource", req, respBody)
	if err != nil {
		c.log.Errorf("[ERROR] ListResource request failed: ProductKey=%s, ProjectId=%s, Region=%s, Limit=%d, Offset=%d, err=%v",
			req.ProductKey, req.ProjectId, req.Region, req.Limit, req.Offset, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		c.log.Errorf("[ERROR] ListResource response error: ProductKey=%s, ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProductKey, req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	return respBody, nil
}

// ListAllResources 分页获取产品下所有资源（含资源名）
func (c *Client) ListAllResources(ctx context.Context, productKey, projectId, region string) ([]ResourceItem, error) {
	const pageSize = 200
	var allResources []ResourceItem
	offset := 0

	for {
		resp, err := c.ListResource(ctx, productKey, projectId, region, pageSize, offset)
		if err != nil {
			return nil, err
		}

		for _, item := range resp.Data.List {
			if item.ResourceId != "" {
				allResources = append(allResources, item)
			}
		}

		offset += pageSize
		if offset >= resp.Data.Total {
			break
		}
	}

	return allResources, nil
}

// extractMetricDefs 从 MetricListItem 列表中提取指标定义，过滤已删除的指标并去重
func extractMetricDefs(items []MetricListItem) []MetricDef {
	seen := make(map[string]struct{})
	metrics := make([]MetricDef, 0, len(items))
	for _, item := range items {
		if item.Metric != "" && item.DeletedAt == 0 {
			if _, exists := seen[item.Metric]; exists {
				continue
			}
			seen[item.Metric] = struct{}{}
			metrics = append(metrics, MetricDef{
				Metric:      item.Metric,
				FrequencyMs: item.FrequencyMs,
				ProductType: item.ProductType,
			})
		}
	}
	return metrics
}

// DescribeRelatedResources 查询关联资源（单页）
//
// resourceType / relatedResourceType 为数字资源类型编号，由 GetProductMetrics
// 返回的 ProductType 推导；sourceResourceIds 为空表示该类型下全部源资源。
func (c *Client) DescribeRelatedResources(ctx context.Context, req *DescribeRelatedResourcesRequest) (*DescribeRelatedResourcesResponse, error) {
	req.SetAction("DescribeRelatedResources")
	req.SetEncoder(request.NewJSONEncoder(c.cfg, c.cred))

	respBody := &DescribeRelatedResourcesResponse{}
	err := c.client.InvokeAction("DescribeRelatedResources", req, respBody)
	if err != nil {
		describeRelatedResourcesTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] DescribeRelatedResources request failed: ProjectId=%s, Region=%s, ResourceType=%d, RelatedResourceType=%d, Offset=%d, Limit=%d, err=%v",
			req.ProjectId, req.Region, req.ResourceType, req.RelatedResourceType, req.Offset, req.Limit, err)
		return nil, fmt.Errorf("invoke action: %w", err)
	}

	if respBody.RetCode != 0 {
		describeRelatedResourcesTotal.WithLabelValues("error").Inc()
		c.log.Errorf("[ERROR] DescribeRelatedResources response error: ProjectId=%s, Region=%s, RetCode=%d, Message=%s",
			req.ProjectId, req.Region, respBody.RetCode, respBody.Message)
		return nil, fmt.Errorf("upstream error: RetCode=%d, Message=%s", respBody.RetCode, respBody.Message)
	}
	describeRelatedResourcesTotal.WithLabelValues("success").Inc()
	return respBody, nil
}

// maxRelatedPages 分页上限，防御 Total 异常导致的死循环
const maxRelatedPages = 10000

// ListRelatedResources 分页拉取关联资源，并按源资源 ID 跨页合并。
//
// flameapi 的 Offset/Limit/Total 作用在「扁平化的关联资源条数」上，但 Infos 是按
// 源资源分组返回的，且它只在页内按 SourceResourceId 归并（mergeRelatedResourceInfos），
// 所以同一个源资源会被拆到相邻页，跨页合并必须由调用方完成——这正是本函数的作用。
//
// 返回：源资源 ID -> 关联资源 ID 列表（已排序、去重）。
func (c *Client) ListRelatedResources(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error) {
	const pageSize int64 = 100

	merged := make(map[string][]string)
	seen := make(map[string]map[string]struct{})
	var offset int64

	for page := 0; ; page++ {
		if page >= maxRelatedPages {
			c.log.Warnf("DescribeRelatedResources 分页超过 %d 页，提前结束: ProjectId=%s, Region=%s, ResourceType=%d, RelatedResourceType=%d",
				maxRelatedPages, projectId, region, resourceType, relatedResourceType)
			break
		}

		resp, err := c.DescribeRelatedResources(ctx, &DescribeRelatedResourcesRequest{
			ProjectId:           projectId,
			Region:              region,
			ResourceType:        resourceType,
			ResourceIds:         sourceResourceIds,
			RelatedResourceType: relatedResourceType,
			Offset:              offset,
			Limit:               pageSize,
		})
		if err != nil {
			return nil, err
		}

		infos := resp.Data.Infos
		if len(infos) == 0 {
			break
		}

		pageRelated := int64(0)
		for _, info := range infos {
			if info.SourceResourceId == "" {
				continue
			}
			pageRelated += int64(len(info.ResourceIds))
			set := seen[info.SourceResourceId]
			if set == nil {
				set = make(map[string]struct{})
				seen[info.SourceResourceId] = set
			}
			for _, rid := range info.ResourceIds {
				if rid == "" {
					continue
				}
				if _, dup := set[rid]; dup {
					continue
				}
				set[rid] = struct{}{}
				merged[info.SourceResourceId] = append(merged[info.SourceResourceId], rid)
			}
		}

		// 按本页实际返回的关联资源条数推进偏移，避免上游单页返回不足 Limit 时漏数据。
		// 理论上 Infos 里每条都至少带一个 ResourceIds（上游只按真实关联关系建条目），
		// 若出现全空页说明上游行为异常：此时按 1 推进保证不会原地死循环，并告警，
		// 否则直接 break 会把后面所有页一起丢掉。
		if pageRelated == 0 {
			c.log.Warnf("DescribeRelatedResources 返回了非空但无关联资源的页，按 1 推进偏移: ProjectId=%s, Region=%s, ResourceType=%d, RelatedResourceType=%d, Offset=%d, Infos=%d",
				projectId, region, resourceType, relatedResourceType, offset, len(infos))
			pageRelated = 1
		}
		offset += pageRelated

		if total := resp.Data.Total; total > 0 {
			if offset >= total {
				break
			}
		} else if pageRelated < pageSize {
			break
		}
	}

	// 排序保证结果确定（后续据此构建反向索引）
	for src := range merged {
		sort.Strings(merged[src])
	}
	return merged, nil
}

// zapSdkLogger 将 zap SugaredLogger 适配为 SDK 的 log.Logger 接口
// SDK 的 logDebugHTTPHandler 会通过此适配器输出请求/响应详情
type zapSdkLogger struct {
	sugar *zap.SugaredLogger
}

func (z *zapSdkLogger) log(level zapcore.Level, msg string) {
	if ce := z.sugar.Desugar().Check(level, msg); ce != nil {
		ce.Write()
	}
}

func (z *zapSdkLogger) logf(level zapcore.Level, format string, args ...interface{}) {
	if ce := z.sugar.Desugar().Check(level, fmt.Sprintf(format, args...)); ce != nil {
		ce.Write()
	}
}

func (z *zapSdkLogger) Debug(args ...interface{})   { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Print(args ...interface{})   { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Info(args ...interface{})    { z.log(zapcore.DebugLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Warn(args ...interface{})    { z.log(zapcore.WarnLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Warning(args ...interface{}) { z.log(zapcore.WarnLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Error(args ...interface{})   { z.log(zapcore.ErrorLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Panic(args ...interface{}) {
	z.log(zapcore.PanicLevel, fmt.Sprint(args...))
	panic(fmt.Sprint(args...))
}
func (z *zapSdkLogger) Fatal(args ...interface{})              { z.log(zapcore.FatalLevel, fmt.Sprint(args...)) }
func (z *zapSdkLogger) Debugf(f string, args ...interface{})   { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Printf(f string, args ...interface{})   { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Infof(f string, args ...interface{})    { z.logf(zapcore.DebugLevel, f, args...) }
func (z *zapSdkLogger) Warnf(f string, args ...interface{})    { z.logf(zapcore.WarnLevel, f, args...) }
func (z *zapSdkLogger) Warningf(f string, args ...interface{}) { z.logf(zapcore.WarnLevel, f, args...) }
func (z *zapSdkLogger) Errorf(f string, args ...interface{})   { z.logf(zapcore.ErrorLevel, f, args...) }
func (z *zapSdkLogger) Panicf(f string, args ...interface{}) {
	z.logf(zapcore.PanicLevel, f, args...)
	panic(fmt.Sprintf(f, args...))
}
func (z *zapSdkLogger) Fatalf(f string, args ...interface{}) { z.logf(zapcore.FatalLevel, f, args...) }
func (z *zapSdkLogger) SetOutput(w io.Writer)                { /* zap 统一管理输出 */ }
func (z *zapSdkLogger) SetFormatter(_ sdklog.Formatter)      { /* zap 统一管理格式 */ }
func (z *zapSdkLogger) SetLevel(_ sdklog.Level)              { /* 级别由 zap 配置决定 */ }
func (z *zapSdkLogger) GetLevel() sdklog.Level               { return sdklog.DebugLevel }
