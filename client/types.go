package client

import (
	"github.com/ucloud/ucloud-sdk-go/ucloud/request"
	"github.com/ucloud/ucloud-sdk-go/ucloud/response"
)

// MetricReqInfo 单个指标请求项（展开后）
type MetricReqInfo struct {
	Metric     string        `json:"Metric"`
	ResourceId string        `json:"ResourceId"`
	TagList    []MetricTagKV `json:"TagList,omitempty"`
}

type MetricTagKV struct {
	Key    string   `json:"Key"`
	Values []string `json:"Values"`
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
	List               []MetricInfo `json:"List"`
	InvalidResourceIds []string     `json:"InvalidResourceIds"`
}

type MetricInfo struct {
	Metric  string            `json:"Metric"`
	Tags    map[string]string `json:"Tags"`
	Results []MetricValues    `json:"Results"`
	ErrCode int               `json:"ErrCode"`
	ErrMsg  string            `json:"ErrMsg"`
}

type MetricValues struct {
	ResourceId   string            `json:"ResourceId"`
	ResourceName string            `json:"ResourceName"`
	TagMap       map[string]string `json:"TagMap"`
	Values       []MetricPoint     `json:"Values"`
}

type MetricPoint struct {
	Timestamp int64   `json:"Timestamp"`
	Value     float64 `json:"Value"`
}
