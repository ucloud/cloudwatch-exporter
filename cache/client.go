package cache

import (
	"context"

	"cloudwatch-exporter/client"
)

// Client 缓存需要拉取的上游元数据接口
type Client interface {
	// ListMonitorProducts 获取 ProductKey -> ProductType 映射
	ListMonitorProducts(ctx context.Context) (map[string]int64, error)
	// GetProductMetrics 获取产品的普通指标定义
	GetProductMetrics(ctx context.Context, productKey string) ([]client.MetricDef, error)
	// GetProductHighPrecisionMetrics 获取产品的高精度指标定义
	GetProductHighPrecisionMetrics(ctx context.Context, productKey string) ([]client.MetricDef, error)
	// ListAllResources 获取某个（产品, 项目, 地域）下的资源清单
	ListAllResources(ctx context.Context, productKey, projectId, region string) ([]client.ResourceItem, error)
	// ListRelatedResources 分页拉取关联资源，按源资源 ID 跨页合并
	ListRelatedResources(ctx context.Context, projectId, region string, resourceType, relatedResourceType int64, sourceResourceIds []string) (map[string][]string, error)
}
