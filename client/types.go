package client

import (
	"time"

	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
	"github.com/ucloud/ucloud-sdk-go/ucloud/response"
)

// MetricReqInfo 单个指标请求项（展开后）
type MetricReqInfo struct {
	Metric       string              `json:"Metric"`
	ResourceId   string              `json:"ResourceId"`
	Tags         map[string][]string `json:"Tags,omitempty"`
	TagList      []MetricReqTag      `json:"TagList,omitempty"`
	TagOperation string              `json:"TagOperation,omitempty"`
}

type MetricReqTag struct {
	TagKey    string   `json:"TagKey"`
	TagValues []string `json:"TagValues"`
}

// QueryInstantRequest 瞬时值查询请求（嵌入 SDK CommonBase）
type QueryInstantRequest struct {
	request.CommonBase
	ProductKey  string          `json:"ProductKey"`
	MetricInfos []MetricReqInfo `json:"MetricInfos"`
	ProjectId   string          `json:"ProjectId"`
	Region      string          `json:"Region"`
}

// QueryInstantResponse 瞬时值查询响应
type QueryInstantResponse struct {
	response.CommonBase
	Data QueryInstantData `json:"Data"`
}

type QueryInstantData struct {
	List []MetricInfo `json:"List"`
}

type MetricInfo struct {
	Metric         string         `json:"Metric"`
	ResourceId     string         `json:"ResourceId"`
	ResourceName   string         `json:"ResourceName"`
	ResourceRemark string         `json:"ResourceRemark"`
	Results        []MetricResult `json:"Results"`
	ErrCode        int            `json:"ErrCode"`
	ErrMsg         string         `json:"ErrMsg"`
}

type MetricResult struct {
	TagMap    map[string]string `json:"TagMap"`
	Timestamp int64             `json:"Timestamp"`
	Value     float64           `json:"Value"`
}

// MetricDef 指标定义（名称 + 上报频率），由 GetProductMetrics 返回
type MetricDef struct {
	Metric      string
	FrequencyMs int32
	ProductType int64
}

// GetProductHighPrecisionMetricsRequest 高精度指标查询请求
type GetProductHighPrecisionMetricsRequest struct {
	request.CommonBase
	ProductKey string `json:"ProductKey"`
	ProjectId  string `json:"ProjectId"`
}

// GetProductHighPrecisionMetricsResponse 高精度指标查询响应（复用 GetProductMetricsData）
type GetProductHighPrecisionMetricsResponse struct {
	response.CommonBase
	Data       GetProductMetricsData `json:"Data"`
	TotalCount int                   `json:"TotalCount"`
}

// GetProductMetricsRequest 获取产品指标列表请求
type GetProductMetricsRequest struct {
	request.CommonBase
	ProductKey string `json:"ProductKey"`
	ProjectId  string `json:"ProjectId"`
}

// GetProductMetricsResponse 获取产品指标列表响应
type GetProductMetricsResponse struct {
	response.CommonBase
	Data       GetProductMetricsData `json:"Data"`
	TotalCount int                   `json:"TotalCount"`
}

type GetProductMetricsData struct {
	List         []MetricListItem `json:"List"`
	MetricGroups []string         `json:"MetricGroups"`
	Total        int              `json:"Total"`
	UnitConfigs  []UnitConfig     `json:"UnitConfigs"`
}

// ListMonitorProductRequest 获取监控产品列表请求。
//
// 关联资源接口要的是数字资源类型（ResourceType），而「本身没有指标」的产品无法从
// 指标列表反推类型（典型例子：ulb 在 CloudWatch 里只有 ulbserver 有指标），
// 必须用产品列表拿 ProductKey -> ProductType 映射。
type ListMonitorProductRequest struct {
	request.CommonBase
	ProjectId string `json:"ProjectId"`
}

type ListMonitorProductResponse struct {
	response.CommonBase
	Data GetProductListData `json:"Data"`
}

// GetProductListData 产品列表业务数据
type GetProductListData struct {
	Total int64         `json:"Total"`
	List  []ProductItem `json:"List"`
}

// ProductItem 产品条目（只取用得到的字段）
type ProductItem struct {
	ProductType int64  `json:"ProductType"`
	ProductKey  string `json:"ProductKey"`
}

// ListResourceRequest 获取产品下资源列表请求
type ListResourceRequest struct {
	request.CommonBase
	ProductKey string `json:"ProductKey"`
	ProjectId  string `json:"ProjectId"`
	Region     string `json:"Region"`
	Limit      int    `json:"Limit"`
	Offset     int    `json:"Offset"`
}

// ListResourceResponse 获取产品下资源列表响应
type ListResourceResponse struct {
	response.CommonBase
	Data ListResourceData `json:"Data"`
}

type ListResourceData struct {
	List  []ResourceItem `json:"List"`
	Total int            `json:"Total"`
}

type ResourceItem struct {
	ResourceId string `json:"ResourceId"`
	// Name 资源名（ListResource 返回）。关联资源指标用它给源资源补 source_resource_name。
	Name string `json:"Name"`
}

type MetricListItem struct {
	ID           int64    `json:"ID"`
	ProductType  int64    `json:"ProductType"`
	UnitID       uint64   `json:"UnitID"`
	MetricID     uint64   `json:"MetricID"`
	Metric       string   `json:"Metric"`
	MetricEnName string   `json:"MetricEnName"`
	MetricChName string   `json:"MetricChName"`
	MetricEnDesc string   `json:"MetricEnDesc"`
	MetricChDesc string   `json:"MetricChDesc"`
	MetricName   string   `json:"MetricName"`
	MetricDesc   string   `json:"MetricDesc"`
	MetricGroup  string   `json:"MetricGroup"`
	ChartLabel   string   `json:"ChartLabel"`
	Remark       string   `json:"Remark"`
	Groups       []string `json:"Groups"`
	// ChartLabel   string    `json:"ChartLabel"`
	FrequencyMs int32     `json:"FrequencyMs"`
	MetricType  string    `json:"MetricType"`
	CreatedBy   string    `json:"CreatedBy"`
	UpdatedBy   string    `json:"UpdatedBy"`
	CreatedAt   time.Time `json:"CreatedAt"`
	UpdatedAt   time.Time `json:"UpdatedAt"`
	DeletedAt   int64     `json:"DeletedAt"`
}

type UnitConfig struct {
	ConversionFactor int              `json:"ConversionFactor"`
	ConversionRules  []ConversionRule `json:"ConversionRules"`
}

type ConversionRule struct {
	ConversionFactor int    `json:"ConversionFactor"`
	From             string `json:"From"`
	To               string `json:"To"`
}

type DescribeRelatedResourcesRequest struct {
	request.CommonBase
	ProjectId           string   `json:"ProjectId,omitempty"`
	ResourceType        int64    `json:"ResourceType"`
	ResourceIds         []string `json:"ResourceIds,omitempty"`
	RelatedResourceType int64    `json:"RelatedResourceType"`
	Region              string   `json:"Region"`
	Offset              int64    `json:"Offset"`
	Limit               int64    `json:"Limit"`
}

type DescribeRelatedResourcesResponse struct {
	response.CommonBase
	TraceId string                       `json:"TraceId"`
	Data    DescribeRelatedResourcesData `json:"Data"`
}

// DescribeRelatedResourcesData 关联资源业务数据
type DescribeRelatedResourcesData struct {
	Total int64                 `json:"Total"`
	Infos []RelatedResourceInfo `json:"Infos"`
}

// RelatedResourceInfo 一条按源资源分组的关联资源条目
type RelatedResourceInfo struct {
	// ProjectId 项目 ID
	ProjectId int64 `json:"ProjectId"`
	// ResourceType 关联资源类型编号
	ResourceType int64 `json:"ResourceType"`
	// ResourceIds 该源资源关联到的资源 ID 列表（数组）
	ResourceIds []string `json:"ResourceIds"`
	// SourceResourceId 源资源 ID（如 ulb-xxx），跨页合并的依据
	SourceResourceId string `json:"SourceResourceId"`
}
