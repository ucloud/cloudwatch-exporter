package poller

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"
)

// productCache 产品元数据缓存：ProductKey -> ProductType（数字资源类型编号）。
//
// 关联资源接口要的是数字类型，而产品可能「本身没有指标」——典型例子是 ulb，
// CloudWatch 里只有 ulbserver 有指标。这种情况下 GetProductMetrics 返回空列表，
// 从指标反推类型必然失败，所以类型的权威来源是 ListMonitorProduct；
// 只有产品列表拿不到该 key 时，才退回从指标反推以兼容接口不可用的场景。
//
// 解析优先级（高到低）：
//  1. 接口：ListMonitorProduct（产品列表）→ GetProductMetrics（从指标反推）
//  2. 配置：配置文件里的 product_types
//  3. 代码：builtinProductTypes
//
// 之所以需要 2、3 两级兜底：产品在库里可能是下线状态（ulb 就是），
// ListMonitorProduct 只返回 Online/Gray，接口永远给不出它。
//
// key 只用 ProductKey：产品类型是产品自身的属性，与项目无关
// （flameapi 侧就是全局的 cache.Key2ProductType(productKey)）。
type productCache struct {
	cli Client
	log *zap.SugaredLogger
	// configured 配置文件里的兜底映射（构造后只读，不再改动）
	configured map[string]int64

	mu sync.RWMutex
	// types 是 ListMonitorProduct 建立的映射：productKey -> ProductType
	types map[string]int64
	// resolved 是解析结果缓存：productKey -> ProductType（含兜底出来的结果）
	resolved map[string]int64
}

func newProductCache(cli Client, log *zap.SugaredLogger, configured map[string]int64) *productCache {
	return &productCache{
		cli:        cli,
		log:        log,
		configured: configured,
		types:      make(map[string]int64),
		resolved:   make(map[string]int64),
	}
}

// refresh 拉取产品列表，建立 ProductKey -> ProductType 映射。
//
// 逐个项目拉取后取并集：产品类型本身与项目无关，但灰度产品的可见性是按项目
// （公司）控制的，取并集可以保证不漏。某个项目拉取失败只影响它自己，
// 也不会把已有的映射清掉。
func (c *productCache) refresh(ctx context.Context, projectIds []string) {
	for _, projectId := range projectIds {
		types, err := c.cli.ListMonitorProducts(ctx, projectId)
		if err != nil {
			c.log.Errorf(" related resources: 获取产品列表失败 (project=%s): %v，沿用上一份映射", projectId, err)
			continue
		}
		c.mu.Lock()
		for productKey, productType := range types {
			if productType > 0 {
				c.types[productKey] = productType
			}
		}
		c.mu.Unlock()
	}
}

// typeFor 按「接口 > 配置 > 代码」解析产品的数字资源类型编号。
// projectId 只用于接口请求（灰度可见性），不参与缓存 key。
func (c *productCache) typeFor(ctx context.Context, productKey, projectId string) (int64, error) {
	c.mu.RLock()
	cached, ok := c.resolved[productKey]
	c.mu.RUnlock()
	if ok {
		return cached, nil
	}

	// 1. 接口：产品列表
	if t := c.typeFromList(productKey); t > 0 {
		c.remember(productKey, t)
		return t, nil
	}

	// 2. 接口：从指标列表反推（兼容产品列表拿不到的场景）
	metricCount := 0
	metricsErr := error(nil)
	if defs, err := c.cli.GetProductMetrics(ctx, productKey, projectId); err != nil {
		metricsErr = err
	} else {
		metricCount = len(defs)
		for _, def := range defs {
			if def.ProductType > 0 {
				c.remember(productKey, def.ProductType)
				return def.ProductType, nil
			}
		}
	}

	// 3. 配置
	if t := c.configured[productKey]; t > 0 {
		c.log.Debugf(" product type for %s resolved from config: %d", productKey, t)
		c.remember(productKey, t)
		return t, nil
	}

	// 4. 代码内置
	if t := builtinProductTypes[productKey]; t > 0 {
		c.log.Debugf(" product type for %s resolved from builtin table: %d", productKey, t)
		c.remember(productKey, t)
		return t, nil
	}

	if metricsErr != nil {
		return 0, fmt.Errorf("product type not found for %s (产品列表里没有该 key，GetProductMetrics 失败: %v，配置与内置里也没有)",
			productKey, metricsErr)
	}
	return 0, fmt.Errorf("product type not found for %s (产品列表里没有该 key，GetProductMetrics 返回的 %d 个指标都没有 ProductType，配置与内置里也没有)",
		productKey, metricCount)
}

// typeFromList 查产品列表映射；没查到返回 0
func (c *productCache) typeFromList(productKey string) int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.types[productKey]
}

func (c *productCache) remember(productKey string, productType int64) {
	c.mu.Lock()
	c.resolved[productKey] = productType
	c.mu.Unlock()
}
