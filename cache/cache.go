package cache

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// defaultSyncIntervalSec 同步间隔兜底（配置未走 config.Load 时用）
const defaultSyncIntervalSec = 600

// Target 采集目标：普通 [[scrape]] 项，或 related_resources 派生出的关联采集项
type Target struct {
	// Key 元数据解析键：普通项 = 产品/项目/地域；关联项 = 源键/关联产品
	Key string
	// Item 要采集的采集项
	Item config.ScrapeItem
}

// Cache 元数据缓存：产品类型、指标定义、资源清单、关联关系的统一入口。
// 采集侧只通过这里做只读查询。
type Cache struct {
	cfg *config.Config

	products  *productCache
	metrics   *metricCache
	resources *resourceCache
	relations *relationCache

	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// New 创建缓存
func New(cli Client, cfg *config.Config, log *zap.SugaredLogger) *Cache {
	c := &Cache{
		cfg:       cfg,
		products:  newProductCache(cli, log, cfg.ProductTypes),
		metrics:   newMetricCache(cli, log),
		resources: newResourceCache(cli, log),
		relations: newRelationCache(cli, log),
	}
	warnOverlap(cfg.Scrape, log)
	return c
}

// Init 首次同步；指标定义拉不到时返回错误，让启动失败而不是带着缺指标的配置跑
func (c *Cache) Init(ctx context.Context) error {
	return c.syncAll(ctx)
}

// Start 启动定期同步
func (c *Cache) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)

	syncIntervalSec := c.cfg.Poller.SyncResourcesIntervalSec
	if syncIntervalSec <= 0 {
		syncIntervalSec = defaultSyncIntervalSec
	}

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(time.Duration(syncIntervalSec) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.syncAll(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop 停止定期同步
func (c *Cache) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
}

// syncAll 按依赖顺序同步：资源清单 -> 指标定义 -> 产品类型 -> 关联关系。
// 返回指标定义的拉取错误（首次同步据此决定是否启动失败）
func (c *Cache) syncAll(ctx context.Context) error {
	c.resources.sync(ctx, c.cfg.Scrape)

	// 关联目标由配置派生；没配 related_resources 时整段空转
	targets := buildTargets(c.cfg.Scrape)
	metricsErr := c.metrics.sync(ctx, metricProductKeys(c.cfg.Scrape, targets))
	if len(targets) == 0 {
		return metricsErr
	}
	c.products.sync(ctx)
	c.relations.sync(ctx, targets, c.products, c.resources)
	return metricsErr
}

// metricProductKeys 需要指标定义的产品：普通采集项 + 关联资源派生项
func metricProductKeys(items []config.ScrapeItem, targets []relatedTarget) []string {
	keys := make([]string, 0, len(items)+len(targets))
	for _, item := range items {
		keys = append(keys, item.ProductKey)
	}
	for _, target := range targets {
		keys = append(keys, target.Item.ProductKey)
	}
	return keys
}

// Targets 全部采集目标：普通采集项 + 关联资源派生项
func (c *Cache) Targets() []Target {
	related := buildTargets(c.cfg.Scrape)
	targets := make([]Target, 0, len(c.cfg.Scrape)+len(related))
	for _, item := range c.cfg.Scrape {
		targets = append(targets, Target{
			Key:  config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region),
			Item: item,
		})
	}
	for _, target := range related {
		targets = append(targets, Target{Key: target.Key, Item: target.Item})
	}
	return targets
}

// MetricDefs 取产品的指标定义（普通 + 高精度合并），首次调用时拉取
func (c *Cache) MetricDefs(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	return c.metrics.getOrFetch(ctx, productKey)
}

// MetricGroups 取某个采集项要采集的指标，按上报频率分组（按该产品最新指标定义）
func (c *Cache) MetricGroups(ctx context.Context, item config.ScrapeItem) ([]MetricGroup, error) {
	return c.metrics.groups(ctx, item)
}

// ResourceIds 取某个采集目标要采集的资源 ID 列表：
// 普通目标键走资源清单缓存，关联目标键走关联关系缓存。
// 第二个返回值为 false 表示该键还没同步出来；返回空列表是合法结果。
func (c *Cache) ResourceIds(key string) ([]string, bool) {
	if ids, ok := c.relations.resourceIds(key); ok {
		return ids, true
	}
	return c.resources.ids(key)
}

// ResourceName 取资源名
func (c *Cache) ResourceName(resourceId string) (string, bool) {
	return c.resources.name(resourceId)
}

// SourceResourceOf 查关联资源所属的源资源 ID；非关联目标查不到，返回空串
func (c *Cache) SourceResourceOf(key, resourceId string) string {
	return c.relations.sourceOf(key, resourceId)
}
