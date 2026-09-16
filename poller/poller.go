package poller

import (
	"context"
	"maps"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"cloudwatch-exporter/client"
	"cloudwatch-exporter/config"
)

// Client 定义客户端接口（便于测试）
type Client interface {
	QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
	GetProductMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	GetProductHighPrecisionMetrics(ctx context.Context, productKey, projectId string) ([]client.MetricDef, error)
	ListAllResources(ctx context.Context, productKey, projectId, region string) ([]string, error)
}

// frequencyGroup 按上报频率分组的指标集合
type frequencyGroup struct {
	intervalSec int      // 轮询间隔（秒），由 FrequencyMs 转换而来
	metrics     []string // 该组内的指标名称
}

// workItem 工作项（一批待查询的指标）
type workItem struct {
	scrapeItem  config.ScrapeItem
	projectId   string
	region      string
	metricInfos []client.MetricReqInfo
	intervalSec int // 用于计算 staleAt
}

// workResult 工作结果
type workResult struct {
	scrapeItem  config.ScrapeItem
	projectId   string
	region      string
	response    *client.QueryInstantResponse
	err         error
	intervalSec int // 用于计算 staleAt
}

// Poller 后台轮询器
type Poller struct {
	client          Client
	store           *Store
	scrapeItems     []config.ScrapeItem
	staleMultiplier int
	concurrency     int
	log             *zap.SugaredLogger
	wg              sync.WaitGroup
	stopCh          chan struct{}

	// 资源缓存同步间隔（秒）
	syncResourcesIntervalSec int

	// 资源缓存：productKey -> set of resourceIds（all_resource_id=true 时使用）
	resourceCache   map[string]map[string]struct{}
	resourceCacheMu sync.RWMutex

	// 别名匹配情况：scrape 标识 -> 该 scrape 已出现过的 label 名（用于报告写错的别名源）
	aliasMu      sync.Mutex
	aliasReports map[string]*aliasReport
}

// aliasReport 记录某个 scrape 已出现过的 label 名，用于在首轮采集后
// 报告匹配不到任何 label 的别名源（源名写错是静默失效的，不报出来用户无从发现）
type aliasReport struct {
	seen     map[string]struct{}
	reported bool
}

// aliasReportDelay 首轮采集后等待多久再检查别名匹配情况（留出各分组第一批响应到达的时间）
const aliasReportDelay = 30 * time.Second

// NewPoller 创建轮询器
func NewPoller(cli Client, store *Store, scrapeItems []config.ScrapeItem, staleMultiplier, concurrency, syncResourcesIntervalSec int, log *zap.SugaredLogger) *Poller {
	return &Poller{
		client:                   cli,
		store:                    store,
		scrapeItems:              scrapeItems,
		staleMultiplier:          staleMultiplier,
		concurrency:              concurrency,
		log:                      log,
		stopCh:                   make(chan struct{}),
		resourceCache:            make(map[string]map[string]struct{}),
		aliasReports:             make(map[string]*aliasReport),
		syncResourcesIntervalSec: syncResourcesIntervalSec,
	}
}

// Start 启动后台轮询（根据 GetProductMetrics 返回的上报频率分组轮询）
func (p *Poller) Start(ctx context.Context) {
	// 创建工作队列和结果收集通道
	workChan := make(chan workItem, 100)
	resultChan := make(chan workResult, 100)

	p.log.Debugf(" poller started with %d workers", p.concurrency)

	// 初始化同步资源缓存（all_resource_id=true 的 scrape item 需要）
	p.syncResources(ctx)

	// 启动消费者 workers（根据 concurrency 配置）
	for i := 0; i < p.concurrency; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i, workChan, resultChan)
	}

	// 启动结果收集器
	p.wg.Add(1)
	go p.resultCollector(ctx, resultChan)

	// 为每个 scrape item 获取指标频率并启动分组轮询
	for _, item := range p.scrapeItems {
		item := item
		groups := p.resolveFrequencyGroups(ctx, item)
		for _, group := range groups {
			group := group
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				p.pollLoop(ctx, item, group, workChan)
			}()
		}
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
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	// 启动定期资源缓存同步
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(time.Duration(p.syncResourcesIntervalSec) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.syncResources(ctx)
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
}

// resourceCacheKey 构建资源缓存键：productKey/projectId/region 三元组
func resourceCacheKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
}

// syncResources 同步资源缓存：对每个 all_resource_id=true 的 scrape item 调用 ListAllResources
func (p *Poller) syncResources(ctx context.Context) {
	// 收集需要同步的唯一 (productKey, projectId, region) 组合
	type syncKey struct {
		productKey string
		projectId  string
		region     string
	}
	seen := make(map[syncKey]bool)
	var toSync []syncKey

	for _, item := range p.scrapeItems {
		if !item.AllResourceId {
			continue
		}
		key := syncKey{item.ProductKey, item.ProjectId, item.Region}
		if !seen[key] {
			seen[key] = true
			toSync = append(toSync, key)
		}
	}

	if len(toSync) == 0 {
		return
	}

	for _, key := range toSync {
		resourceIds, err := p.client.ListAllResources(ctx, key.productKey, key.projectId, key.region)
		if err != nil {
			p.log.Errorf("failed to list resources for %s/%s/%s: %v", key.productKey, key.projectId, key.region, err)
			continue
		}

		// 更新缓存
		p.resourceCacheMu.Lock()
		idSet := make(map[string]struct{}, len(resourceIds))
		for _, id := range resourceIds {
			idSet[id] = struct{}{}
		}
		p.resourceCache[resourceCacheKey(key.productKey, key.projectId, key.region)] = idSet
		p.resourceCacheMu.Unlock()

		p.log.Debugf("synced %d resources for product_key=%s, project=%s, region=%s",
			len(resourceIds), key.productKey, key.projectId, key.region)
	}
}

// resolveFrequencyGroups 获取指标上报频率并分组
func (p *Poller) resolveFrequencyGroups(ctx context.Context, item config.ScrapeItem) []frequencyGroup {
	// 1. 调用 GetProductMetrics 获取普通指标列表
	metricDefs, err := p.client.GetProductMetrics(ctx, item.ProductKey, item.ProjectId)
	if err != nil {
		p.log.Errorf(" fetch metrics for %s failed: %v, fallback to 60s default", item.ProductKey, err)
		return p.fallbackFrequencyGroups(item)
	}
	// 2. 获取高精度指标并合并
	highPrecisionDefs, err := p.client.GetProductHighPrecisionMetrics(ctx, item.ProductKey, item.ProjectId)
	if err != nil {
		p.log.Errorf(" fetch high precision metrics for %s failed: %v, using regular metrics only", item.ProductKey, err)
	} else {
		metricDefs = mergeMetricDefs(metricDefs, highPrecisionDefs)
	}

	// 3. 如果非 all_metrics 模式，只保留用户指定的指标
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

	// 4. 按 FrequencyMs 分组
	groupMap := make(map[int32][]string)
	for _, def := range metricDefs {
		groupMap[def.FrequencyMs] = append(groupMap[def.FrequencyMs], def.Metric)
	}

	groups := make([]frequencyGroup, 0, len(groupMap))
	for freqMs, metrics := range groupMap {
		intervalSec := frequencyMsToInterval(freqMs)
		groups = append(groups, frequencyGroup{
			intervalSec: intervalSec,
			metrics:     metrics,
		})
	}

	return groups
}

// mergeMetricDefs 合并普通指标和高精度指标，高精度指标同名时以已存在的为准（普通指标优先）
func mergeMetricDefs(regular, highPrecision []client.MetricDef) []client.MetricDef {
	seen := make(map[string]struct{}, len(regular)+len(highPrecision))
	merged := make([]client.MetricDef, 0, len(regular)+len(highPrecision))
	for _, def := range regular {
		seen[def.Metric] = struct{}{}
		merged = append(merged, def)
	}
	for _, def := range highPrecision {
		if _, exists := seen[def.Metric]; !exists {
			merged = append(merged, def)
		}
	}
	return merged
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

// Stop 停止所有轮询
func (p *Poller) Stop() {
	close(p.stopCh)
	p.wg.Wait()
}

// pollLoop 单个频率组的轮询循环
func (p *Poller) pollLoop(ctx context.Context, item config.ScrapeItem, group frequencyGroup, workChan chan<- workItem) {
	ticker := time.NewTicker(time.Duration(group.intervalSec) * time.Second)
	defer ticker.Stop()

	// 构建本组的 scrapeItem（使用分组内的指标列表，不修改原始参数）
	groupItem := item
	groupItem.Metrics = group.metrics
	groupItem.AllMetrics = false

	// 启动后立即执行第一次
	p.pollOnce(ctx, groupItem, group.intervalSec, workChan)

	for {
		select {
		case <-ticker.C:
			p.pollOnce(ctx, groupItem, group.intervalSec, workChan)
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// pollOnce 单次轮询 - 生产者模式：生成工作项并推送到队列
func (p *Poller) pollOnce(ctx context.Context, item config.ScrapeItem, intervalSec int, workChan chan<- workItem) {
	// 使用 scrape 级别的 project_id 和 region
	projectId := item.ProjectId
	region := item.Region

	// all_resource_id=true 时从缓存获取资源 ID 列表
	if item.AllResourceId {
		cacheKey := resourceCacheKey(item.ProductKey, item.ProjectId, item.Region)
		p.resourceCacheMu.RLock()
		if cached, ok := p.resourceCache[cacheKey]; ok && len(cached) > 0 {
			item.ResourceIds = make([]string, 0, len(cached))
			for id := range cached {
				item.ResourceIds = append(item.ResourceIds, id)
			}
		}
		p.resourceCacheMu.RUnlock()

		if len(item.ResourceIds) == 0 {
			p.log.Warnf("no cached resources for %s, skipping poll", item.ProductKey)
			return
		}
	}

	// 展开 metricInfos（笛卡尔积：resource × metric × tags）
	metricInfos := expandMetricInfos(item)
	totalMetricInfos := len(metricInfos)

	// 按批次（每批10个）切分并推送到工作队列
	const batchSize = 10
	batchCount := 0
	for i := 0; i < len(metricInfos); i += batchSize {
		end := i + batchSize
		if end > len(metricInfos) {
			end = len(metricInfos)
		}

		work := workItem{
			scrapeItem:  item,
			projectId:   projectId,
			region:      region,
			metricInfos: metricInfos[i:end],
			intervalSec: intervalSec,
		}

		select {
		case workChan <- work:
			batchCount++
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		}
	}

	p.log.Debugf(" dispatched %s: %d series in %d batches (interval=%ds)", item.ProductKey, totalMetricInfos, batchCount, intervalSec)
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

			// 调用 QueryInstant
			resp, err := p.client.QueryInstant(ctx, work.scrapeItem.ProductKey, work.projectId, work.region, work.metricInfos)

			// 推送结果到结果通道
			result := workResult{
				scrapeItem:  work.scrapeItem,
				projectId:   work.projectId,
				region:      work.region,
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
				p.log.Errorf(" poll %s failed: %v", result.scrapeItem.ProductKey, result.err)
				continue
			}

			// 转换为 Sample 并写入 store
			samples := p.convertToSamples(result.scrapeItem, result.projectId, result.region, result.intervalSec, result.response)
			p.store.PutBatch(samples)
		}
	}
}

// rawLabels 构建别名生效前的 label 集合：内置 label + 上游 TagMap 原样 key
func rawLabels(sample Sample, tagMap map[string]string) map[string]string {
	raw := make(map[string]string, len(tagMap)+6)

	raw["product_key"] = sample.ProductKey
	raw["resource_id"] = sample.ResourceId
	raw["region"] = sample.Region
	raw["project_id"] = sample.ProjectId
	if sample.ResourceName != "" {
		raw["resource_name"] = sample.ResourceName
	}
	if sample.ResourceRemark != "" {
		raw["resource_remark"] = sample.ResourceRemark
	}
	// 上游 TagMap 的 key 原样使用，与内置 label 同名时以 TagMap 为准（保持既有语义）
	maps.Copy(raw, tagMap)

	return raw
}

// buildLabels 构建样本的最终 label 集合：内置 label + 上游 TagMap，再应用别名映射。
// label 名原样透传、不做大小写转换；需要归一化时由别名配置承担。
// 结果在写入 store 时定稿，使 store 的序列身份与对外暴露的身份保持一致。
func buildLabels(sample Sample, tagMap, aliases map[string]string) map[string]string {
	raw := rawLabels(sample, tagMap)

	if len(aliases) == 0 {
		return raw
	}

	// 按名排序遍历，保证别名撞名时结果确定（不随 map 遍历顺序变化）
	names := make([]string, 0, len(raw))
	for name := range raw {
		names = append(names, name)
	}
	sort.Strings(names)

	labels := make(map[string]string, len(raw))
	for _, name := range names {
		if alias, ok := aliases[name]; ok {
			// 别名目标与其它 label 撞名时，排序靠后的源名胜出，结果确定
			labels[alias] = raw[name]
			continue
		}
		labels[name] = raw[name]
	}
	return labels
}

// scrapeKey 标识一个 scrape 目标（同一目标下各分组的可用 label 名相同）
func scrapeKey(productKey, projectId, region string) string {
	return productKey + "/" + projectId + "/" + region
}

// noteLabels 累积某个 scrape 出现过的 label 名；第一次累积时安排一次别名匹配检查。
// 延迟到首轮采集之后再查，避免各分组响应到达先后造成的误报。
func (p *Poller) noteLabels(key string, names map[string]struct{}) {
	p.aliasMu.Lock()
	defer p.aliasMu.Unlock()

	if p.aliasReports == nil {
		p.aliasReports = make(map[string]*aliasReport)
	}
	rep := p.aliasReports[key]
	if rep == nil {
		rep = &aliasReport{seen: make(map[string]struct{}, len(names))}
		p.aliasReports[key] = rep
		time.AfterFunc(aliasReportDelay, func() { p.reportUnmatchedAliases(key) })
	}
	for name := range names {
		rep.seen[name] = struct{}{}
	}
}

// reportUnmatchedAliases 报告匹配不到任何 label 的别名源，并列出实际可用的 label 名。
// 源名写错时别名会静默失效，这个告警是用户发现写错的唯一途径（尤其是上游 key 含
// `.`、`-` 等字符时，`/metrics` 上显示的是转义后的名字，照着抄会抄错）。
// 每个 scrape 只报告一次。
func (p *Poller) reportUnmatchedAliases(key string) {
	p.aliasMu.Lock()
	rep := p.aliasReports[key]
	if rep == nil || rep.reported {
		p.aliasMu.Unlock()
		return
	}
	rep.reported = true
	available := make([]string, 0, len(rep.seen))
	matched := make(map[string]struct{}, len(rep.seen))
	for name := range rep.seen {
		available = append(available, name)
		matched[name] = struct{}{}
	}
	p.aliasMu.Unlock()
	sort.Strings(available)

	for _, item := range p.scrapeItems {
		if scrapeKey(item.ProductKey, item.ProjectId, item.Region) != key {
			continue
		}
		for src := range item.LabelAliases {
			if _, ok := matched[src]; ok {
				continue
			}
			p.log.Warnf("label_aliases 源名 %q 未匹配到任何 label，该别名不会生效；本次采集到的 label 名: %v", src, available)
		}
	}
}

// convertToSamples 将上游响应转为 Sample 列表
func (p *Poller) convertToSamples(item config.ScrapeItem, projectId, region string, intervalSec int, resp *client.QueryInstantResponse) []Sample {
	now := time.Now().Unix()
	staleAt := now + int64(intervalSec*p.staleMultiplier)

	var samples []Sample
	// 收集本次响应出现过的 label 名，供别名匹配检查（内置 label 名固定）
	seenNames := make(map[string]struct{}, len(config.BuiltinLabelNames))
	for _, name := range config.BuiltinLabelNames {
		seenNames[name] = struct{}{}
	}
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
				Region:         region,
				ProjectId:      projectId,
				Value:          result.Value,
				Timestamp:      result.Timestamp,
				StaleAt:        staleAt,
			}
			sample.Labels = buildLabels(sample, result.TagMap, item.LabelAliases)
			for name := range result.TagMap {
				seenNames[name] = struct{}{}
			}
			samples = append(samples, sample)
		}
	}
	p.noteLabels(scrapeKey(item.ProductKey, projectId, region), seenNames)
	return samples
}

// expandMetricInfos 将 ScrapeItem 展开为 MetricReqInfo 列表（resource × metric 笛卡尔积）
func expandMetricInfos(item config.ScrapeItem) []client.MetricReqInfo {
	var infos []client.MetricReqInfo

	// 转换 tags map[string][]string -> []MetricReqTag（排序 key 确保顺序确定）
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

	// 笛卡尔积：resource × metric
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
