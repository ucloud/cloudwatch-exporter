package cache

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"
)

// builtinProductTypes 代码内置的产品类型兜底（优先级最低）
var builtinProductTypes = map[string]int64{
	"ulb": 11,
}

// productCache 产品类型缓存：productKey -> productType（数字资源类型编号）。
// 优先级：接口 > 配置 > 代码内置。
type productCache struct {
	client Client
	log    *zap.SugaredLogger

	mu sync.RWMutex
	// productTypes 产品标识 -> 数字资源类型
	productTypes map[string]int64
}

func newProductCache(cli Client, log *zap.SugaredLogger, configured map[string]int64) *productCache {
	productTypes := make(map[string]int64)
	fillMissing(productTypes, configured)
	fillMissing(productTypes, builtinProductTypes)
	return &productCache{client: cli, log: log, productTypes: productTypes}
}

// sync 拉取产品列表，刷新产品类型缓存；接口失败时保留上一份
func (c *productCache) sync(ctx context.Context) {
	productTypes, err := c.client.ListMonitorProducts(ctx)
	if err != nil {
		c.log.Errorf("related resources: 获取产品列表失败: %v，沿用上一份映射", err)
		return
	}
	c.merge(productTypes)
}

// merge 用接口结果覆盖已有类型
func (c *productCache) merge(productTypes map[string]int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for productKey, productType := range productTypes {
		if productType > 0 {
			c.productTypes[productKey] = productType
		}
	}
}

// typeFor 取产品的数字资源类型编号
func (c *productCache) typeFor(productKey string) (int64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	productType, ok := c.productTypes[productKey]
	if ok && productType > 0 {
		return productType, nil
	}
	return 0, fmt.Errorf("product type not found for %s (产品列表、[product_types] 配置和代码内置表里都没有)", productKey)
}

// fillMissing 把 src 里 dst 还没有的键补进去（先到先得，不覆盖已有值）
func fillMissing(dst, src map[string]int64) {
	for productKey, productType := range src {
		if _, ok := dst[productKey]; !ok && productType > 0 {
			dst[productKey] = productType
		}
	}
}
