package poller

import (
	"context"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/cache"
	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// frequencyGroup 按上报频率分组的指标集合
type frequencyGroup struct {
	intervalSec int      // 轮询间隔（秒），由 FrequencyMs 转换而来
	metrics     []string // 该组内的指标名称
}

// workItem 工作项（一批待查询的指标）
type workItem struct {
	target      cache.Target
	metricInfos []client.MetricReqInfo
	intervalSec int // 用于计算 staleAt
}

// workResult 工作结果
type workResult struct {
	target      cache.Target
	response    *client.QueryInstantResponse
	err         error
	intervalSec int // 用于计算 staleAt
}

// Poller 采集器：按采集项排期、查询、写入 store
type Poller struct {
	client Client
	meta   Metadata
	store  *Store
	cfg    *config.Config
	log    *zap.SugaredLogger

	labels *labeler

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewPoller 创建采集器
func NewPoller(cli Client, meta Metadata, store *Store, cfg *config.Config, log *zap.SugaredLogger) *Poller {
	return &Poller{
		client: cli,
		meta:   meta,
		store:  store,
		cfg:    cfg,
		log:    log,
		labels: newLabeler(meta, cfg, log),
	}
}

// Start 启动后台轮询
func (p *Poller) Start(ctx context.Context) {
	ctx, p.cancel = context.WithCancel(ctx)

	workChan := make(chan workItem, 100)
	resultChan := make(chan workResult, 100)

	p.log.Debugf(" poller started with %d workers", p.cfg.DataSource.Concurrency)

	// 启动消费者 workers
	for i := 0; i < p.cfg.DataSource.Concurrency; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i, workChan, resultChan)
	}

	// 启动结果收集器
	p.wg.Add(1)
	go p.resultCollector(ctx, resultChan)

	// 采集目标：普通采集项 + 关联资源派生项
	for _, target := range p.meta.Targets() {
		p.startTargetLoops(ctx, target, workChan)
	}

	// 启动定期清理过期样本（每分钟一次）
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.store.Prune()
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop 停止所有轮询
func (p *Poller) Stop() {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
}

// startTargetLoops 解析指标频率并为每个频率组启动一个轮询循环
func (p *Poller) startTargetLoops(ctx context.Context, target cache.Target, workChan chan<- workItem) {
	groups := p.resolveFrequencyGroups(ctx, target.Item)
	for _, group := range groups {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.pollLoop(ctx, target, group, workChan)
		}()
	}
}

// resolveFrequencyGroups 获取指标上报频率并分组
func (p *Poller) resolveFrequencyGroups(ctx context.Context, item config.ScrapeItem) []frequencyGroup {
	metricDefs, err := p.meta.MetricDefs(ctx, item.ProductKey)
	if err != nil {
		p.log.Errorf(" fetch metrics for %s failed: %v", item.ProductKey, err)
		groups := p.fallbackFrequencyGroups(item)
		if len(groups) == 0 {
			p.log.Errorf(" %s not polled: no explicit metrics configured and the metric list is unavailable", item.ProductKey)
		}
		return groups
	}

	// 非 all_metrics 模式只保留用户指定的指标
	if !item.AllMetrics {
		want := make(map[string]struct{}, len(item.Metrics))
		for _, m := range item.Metrics {
			want[m] = struct{}{}
		}
		filtered := make([]client.MetricDef, 0, len(item.Metrics))
		for _, def := range metricDefs {
			if _, ok := want[def.Metric]; ok {
				filtered = append(filtered, def)
			}
		}
		metricDefs = filtered
	}

	if len(metricDefs) == 0 {
		p.log.Warnf(" no metrics resolved for %s", item.ProductKey)
		return nil
	}

	// 按 FrequencyMs 分组
	groupMap := make(map[int32][]string)
	for _, def := range metricDefs {
		groupMap[def.FrequencyMs] = append(groupMap[def.FrequencyMs], def.Metric)
	}

	groups := make([]frequencyGroup, 0, len(groupMap))
	for freqMs, metrics := range groupMap {
		groups = append(groups, frequencyGroup{
			intervalSec: frequencyMsToInterval(freqMs),
			metrics:     metrics,
		})
	}

	return groups
}

// fallbackFrequencyGroups API 调用失败时的降级方案：使用配置中的 metrics，默认 60s 间隔
func (p *Poller) fallbackFrequencyGroups(item config.ScrapeItem) []frequencyGroup {
	if len(item.Metrics) == 0 {
		return nil
	}
	return []frequencyGroup{
		{intervalSec: 60, metrics: item.Metrics},
	}
}

// frequencyMsToInterval 将上报频率（毫秒）转为轮询间隔（秒），最小 1s，默认 60s
func frequencyMsToInterval(freqMs int32) int {
	if freqMs <= 0 {
		return 60
	}
	sec := int(freqMs) / 1000
	if sec < 1 {
		sec = 1
	}
	return sec
}

// pollLoop 单个频率组的轮询循环
func (p *Poller) pollLoop(ctx context.Context, target cache.Target, group frequencyGroup, workChan chan<- workItem) {
	ticker := time.NewTicker(time.Duration(group.intervalSec) * time.Second)
	defer ticker.Stop()

	// 本组只查组内指标
	groupTarget := target
	groupTarget.Item.Metrics = group.metrics
	groupTarget.Item.AllMetrics = false

	// 启动后立即执行第一次
	p.pollOnce(ctx, groupTarget, group.intervalSec, workChan)

	for {
		select {
		case <-ticker.C:
			p.pollOnce(ctx, groupTarget, group.intervalSec, workChan)
		case <-ctx.Done():
			return
		}
	}
}

// pollOnce 单次轮询：解析资源 ID、按批推送到工作队列
func (p *Poller) pollOnce(ctx context.Context, target cache.Target, intervalSec int, workChan chan<- workItem) {
	item, ok := p.resolveItem(target)
	if !ok {
		return
	}
	target.Item = item

	// 展开 metricInfos（resource × metric 笛卡尔积，tags 挂在每个 metricInfo 上）
	metricInfos := expandMetricInfos(item)

	const batchSize = 10
	batchCount := 0
	for i := 0; i < len(metricInfos); i += batchSize {
		end := i + batchSize
		if end > len(metricInfos) {
			end = len(metricInfos)
		}

		work := workItem{
			target:      target,
			metricInfos: metricInfos[i:end],
			intervalSec: intervalSec,
		}

		select {
		case workChan <- work:
			batchCount++
		case <-ctx.Done():
			return
		}
	}

	p.log.Debugf(" dispatched %s: %d series in %d batches (interval=%ds)", item.ProductKey, len(metricInfos), batchCount, intervalSec)
}

// resolveItem 解析本次轮询要查的资源 ID 列表：资源范围不在配置里写死时
// （all_resource_id 的普通项、关联资源派生项）按目标键从元数据缓存取
// （普通键走资源清单，关联键走关联关系缓存），取不到时保留配置里显式写的 resource_ids。
// 第二个返回值为 false 表示没有可查的资源，本轮跳过。
func (p *Poller) resolveItem(target cache.Target) (config.ScrapeItem, bool) {
	item := target.Item

	synced := false
	if item.AllResourceId {
		if cached, ok := p.meta.ResourceIds(target.Key); ok {
			synced = true
			if len(cached) > 0 {
				item.ResourceIds = cached
			}
		}
	}
	if len(item.ResourceIds) == 0 {
		if synced {
			// 已同步但为空（产品下没有资源，或关联关系为空）
			p.log.Debugf(" no resources for %s, skipping poll", item.ProductKey)
		} else {
			p.log.Warnf(" no cached resources for %s, skipping poll", item.ProductKey)
		}
		return item, false
	}
	return item, true
}

// worker 消费者：从队列中获取工作项并调用 QueryInstant
func (p *Poller) worker(ctx context.Context, id int, workChan <-chan workItem, resultChan chan<- workResult) {
	defer p.wg.Done()
	p.log.Debugf(" worker %d started", id)

	for {
		select {
		case <-ctx.Done():
			return
		case work, ok := <-workChan:
			if !ok {
				return
			}

			resp, err := p.client.QueryInstant(ctx, work.target.Item.ProductKey, work.target.Item.ProjectId, work.target.Item.Region, work.metricInfos)

			result := workResult{
				target:      work.target,
				response:    resp,
				err:         err,
				intervalSec: work.intervalSec,
			}

			select {
			case resultChan <- result:
			case <-ctx.Done():
				return
			}
		}
	}
}

// resultCollector 结果收集器：处理查询结果并存储
func (p *Poller) resultCollector(ctx context.Context, resultChan <-chan workResult) {
	defer p.wg.Done()
	p.log.Infof(" result collector started")

	for {
		select {
		case <-ctx.Done():
			p.log.Infof(" result collector stopped")
			return
		case result, ok := <-resultChan:
			if !ok {
				p.log.Infof(" result collector: result channel closed")
				return
			}

			if result.err != nil {
				p.log.Errorf(" poll %s failed: %v", result.target.Item.ProductKey, result.err)
				continue
			}

			samples := p.convertToSamples(result.target, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
	}
}

// convertToSamples 将上游响应转为 Sample 列表
func (p *Poller) convertToSamples(target cache.Target, intervalSec int, resp *client.QueryInstantResponse) []Sample {
	item := target.Item
	now := time.Now().Unix()
	staleAt := now + int64(intervalSec*p.cfg.Poller.StaleMultiplier)

	var samples []Sample
	seen := newLabelNameSet()
	for _, metricInfo := range resp.Data.List {
		if metricInfo.ErrCode != 0 {
			p.log.Warnf(" metric %s query error: code=%d, msg=%s", metricInfo.Metric, metricInfo.ErrCode, metricInfo.ErrMsg)
			continue
		}
		for _, result := range metricInfo.Results {
			sample := Sample{
				ProductKey:     item.ProductKey,
				Metric:         metricInfo.Metric,
				ResourceId:     metricInfo.ResourceId,
				ResourceName:   metricInfo.ResourceName,
				ResourceRemark: metricInfo.ResourceRemark,
				Region:         item.Region,
				ProjectId:      item.ProjectId,
				Value:          result.Value,
				Timestamp:      result.Timestamp,
				StaleAt:        staleAt,
			}
			sample.Labels = p.labels.build(target, sample, result.TagMap, seen)
			for name := range result.TagMap {
				seen[name] = struct{}{}
			}
			samples = append(samples, sample)
		}
	}

	p.labels.recordLabelNames(target.Key, seen)
	return samples
}

// expandMetricInfos 将 ScrapeItem 展开为 MetricReqInfo 列表（resource × metric 笛卡尔积）
func expandMetricInfos(item config.ScrapeItem) []client.MetricReqInfo {
	var infos []client.MetricReqInfo

	// 转换 tags map[string][]string -> []MetricReqTag
	tagKeys := make([]string, 0, len(item.Tags))
	for k := range item.Tags {
		tagKeys = append(tagKeys, k)
	}
	sort.Strings(tagKeys)
	var tagList []client.MetricReqTag
	for _, key := range tagKeys {
		tagList = append(tagList, client.MetricReqTag{
			TagKey:    key,
			TagValues: item.Tags[key],
		})
	}

	// 确定 TagOperation：多 tag 时默认 "and"
	tagOperation := ""
	if len(tagList) > 1 {
		tagOperation = "and"
	}

	for _, resourceId := range item.ResourceIds {
		for _, metric := range item.Metrics {
			infos = append(infos, client.MetricReqInfo{
				Metric:       metric,
				ResourceId:   resourceId,
				TagList:      tagList,
				TagOperation: tagOperation,
			})
		}
	}

	return infos
}
