package poller

import (
	"context"
	"fmt"
	"testing"

	"go.uber.org/zap"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// testMetadata 采集测试用的元数据桩，内容可直接写入
type testMetadata struct {
	metricDefs      map[string][]client.MetricDef
	ids             map[string][]string // 目标键 -> 资源 ID（普通键=产品/项目/地域，关联键=源键/关联产品）
	resourceNames   map[string]string
	sourceByRelated map[string]string
	targets         []cache.Target
}

func newTestMetadata() *testMetadata {
	return &testMetadata{
		metricDefs:      make(map[string][]client.MetricDef),
		ids:             make(map[string][]string),
		resourceNames:   make(map[string]string),
		sourceByRelated: make(map[string]string),
	}
}

// setResources 登记某个（产品, 项目, 地域）的资源清单
func (m *testMetadata) setResources(productKey, projectId, region string, items []client.ResourceItem) {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ResourceId)
		if item.Name != "" {
			m.resourceNames[item.ResourceId] = item.Name
		}
	}
	m.ids[config.ScrapeKey(productKey, projectId, region)] = ids
}

// setRelatedResources 登记某个关联目标的关联资源 ID
func (m *testMetadata) setRelatedResources(key string, ids []string) {
	m.ids[key] = ids
}

// setSourceResource 登记关联资源属于哪个源资源
func (m *testMetadata) setSourceResource(key, relatedResourceId, sourceResourceId string) {
	m.sourceByRelated[key+"/"+relatedResourceId] = sourceResourceId
}

func (m *testMetadata) MetricDefs(ctx context.Context, productKey string) ([]client.MetricDef, error) {
	defs, ok := m.metricDefs[productKey]
	if !ok {
		return nil, fmt.Errorf("no metric defs for %s", productKey)
	}
	return defs, nil
}

func (m *testMetadata) ResourceIds(key string) ([]string, bool) {
	ids, ok := m.ids[key]
	return ids, ok
}

func (m *testMetadata) ResourceName(resourceId string) (string, bool) {
	name, ok := m.resourceNames[resourceId]
	return name, ok
}

func (m *testMetadata) SourceResourceOf(key, relatedResourceId string) string {
	return m.sourceByRelated[key+"/"+relatedResourceId]
}

func (m *testMetadata) Targets() []cache.Target { return m.targets }

// normalTarget 普通采集项的测试目标，键与 cache.Targets() 一致
func normalTarget(item config.ScrapeItem) cache.Target {
	return cache.Target{
		Key:  config.ScrapeKey(item.ProductKey, item.ProjectId, item.Region),
		Item: item,
	}
}

// relatedTargetForTest 取出某个关联目标（测试用）
func relatedTargetForTest(t *testing.T, meta *testMetadata, key string) cache.Target {
	t.Helper()
	for _, target := range meta.targets {
		if target.Key == key {
			return target
		}
	}
	t.Fatalf("related target %s not found", key)
	return cache.Target{}
}

// newTestPoller 构造采集测试用的采集器，元数据桩一并返回
func newTestPoller(mock *mockClient, cfg *config.Config) (*Poller, *testMetadata) {
	return newTestPollerWithLog(mock, cfg, zap.NewNop().Sugar())
}

// newTestPollerWithLog 同上，日志可替换
func newTestPollerWithLog(mock *mockClient, cfg *config.Config, log *zap.SugaredLogger) (*Poller, *testMetadata) {
	if cfg == nil {
		cfg = &config.Config{}
	}
	meta := newTestMetadata()
	// 采集目标由配置派生，和线上走同一份实现
	meta.targets = cache.New(mock, cfg, log).Targets()
	return NewPoller(mock, meta, NewStore(), cfg, log), meta
}
