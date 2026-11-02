package poller

import (
	"context"
	"fmt"
	"sync"

	"go.uber.org/zap"
)

// productCache 产品类型缓存：productKey -> productType（数字资源类型编号）。
type productCache struct {
	cli Client
	log *zap.SugaredLogger

	mu sync.RWMutex
	// productTypes 产品标识 -> 数字资源类型
	productTypes map[string]int64
}

func newProductCache(cli Client, log *zap.SugaredLogger) *productCache {
	return &productCache{
		cli:          cli,
		log:          log,
		productTypes: make(map[string]int64),
	}
}

// refresh 拉取产品列表，再用 configured 和内置表补齐接口没给出的类型。
// 接口失败时保留上一份映射。
func (c *productCache) refresh(ctx context.Context, configured map[string]int64) {
	fromAPI := make(map[string]int64)
	if types, err := c.cli.ListMonitorProducts(ctx); err != nil {
		c.log.Errorf(" related resources: 获取产品列表失败: %v，沿用上一份映射", err)
	} else {
		for productKey, productType := range types {
			if productType > 0 {
				fromAPI[productKey] = productType
			}
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 接口：覆盖旧值（接口改了以接口为准）
	for productKey, productType := range fromAPI {
		c.productTypes[productKey] = productType
	}
	// 2. 配置：只补接口没有的
	fillMissing(c.productTypes, configured)
	// 3. 代码内置：只补前面都没有的
	fillMissing(c.productTypes, builtinProductTypes)
}

// fillMissing 把 src 里 dst 还没有的键补进去（先到先得，不覆盖已有值）
func fillMissing(dst, src map[string]int64) {
	for productKey, productType := range src {
		if _, ok := dst[productKey]; !ok && productType > 0 {
			dst[productKey] = productType
		}
	}
}

// typeFor 取产品的数字资源类型编号。
// 解析已经在 refresh 里做完了，这里只读缓存。
func (c *productCache) typeFor(productKey string) (int64, error) {
	c.mu.RLock()
	productType, ok := c.productTypes[productKey]
	c.mu.RUnlock()
	if ok && productType > 0 {
		return productType, nil
	}
	return 0, fmt.Errorf("product type not found for %s (产品列表、[product_types] 配置和代码内置表里都没有)", productKey)
}
