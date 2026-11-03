package poller

import (
	"context"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// Client 采集接口
type Client interface {
	QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
}

// Metadata 采集所需的元数据查询，由 cache.Cache 实现
type Metadata interface {
	// Targets 全部采集目标（普通采集项 + 关联资源派生项）
	Targets() []cache.Target
	// MetricGroups 取该采集项要采集的指标，按上报频率分组（按该产品最新指标定义）
	MetricGroups(ctx context.Context, item config.ScrapeItem) ([]cache.MetricGroup, error)
	// ResourceIds 取某个采集目标要采集的资源 ID 列表：
	// 普通目标键走资源清单缓存，关联目标键走关联关系缓存
	ResourceIds(key string) ([]string, bool)
	// ResourceName 取资源名
	ResourceName(resourceId string) (string, bool)
	// SourceResourceOf 查关联资源所属的源资源 ID；非关联目标返回空串
	SourceResourceOf(key, resourceId string) string
}
