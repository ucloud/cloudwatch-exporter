package poller

import (
	"context"
	"log"
	"sync"
	"time"

	"ucloud-exporter/client"
	"ucloud-exporter/config"
)

// Client 定义客户端接口（便于测试）
type Client interface {
	QueryInstant(ctx context.Context, productKey, projectId, region string, metricInfos []client.MetricReqInfo) (*client.QueryInstantResponse, error)
	GetProductMetrics(ctx context.Context, productKey, projectId string) ([]string, error)
}

// workItem 工作项（一批待查询的指标）
type workItem struct {
	scrapeItem  config.ScrapeItem
	projectId   string
	region      string
	metricInfos []client.MetricReqInfo
}

// workResult 工作结果
type workResult struct {
	scrapeItem config.ScrapeItem
	projectId  string
	region     string
	response   *client.QueryInstantResponse
	err        error
}

// Poller 后台轮询器
type Poller struct {
	client          Client
	store           *Store
	scrapeItems     []config.ScrapeItem
	globalProjectId string
	globalRegion    string
	staleMultiplier int
	concurrency     int
	metricsCache    sync.Map // 缓存产品指标列表 key: productKey_projectId_region, value: []string
	wg              sync.WaitGroup
	stopCh          chan struct{}
}

// NewPoller 创建轮询器
func NewPoller(cli Client, store *Store, scrapeItems []config.ScrapeItem, globalProjectId, globalRegion string, staleMultiplier, concurrency int) *Poller {
	return &Poller{
		client:          cli,
		store:           store,
		scrapeItems:     scrapeItems,
		globalProjectId: globalProjectId,
		globalRegion:    globalRegion,
		staleMultiplier: staleMultiplier,
		concurrency:     concurrency,
		stopCh:          make(chan struct{}),
	}
}

// Start 启动后台轮询（按每个 scrape item 的 poll_interval_sec 分别调度）
func (p *Poller) Start(ctx context.Context) {
	// 创建工作队列和结果收集通道
	workChan := make(chan workItem, 100)
	resultChan := make(chan workResult, 100)

	log.Printf("[INFO] poller started with %d workers", p.concurrency)

	// 启动消费者 workers（根据 concurrency 配置）
	for i := 0; i < p.concurrency; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i, workChan, resultChan)
	}

	// 启动结果收集器
	p.wg.Add(1)
	go p.resultCollector(ctx, resultChan)

	// 为每个 scrape item 启动轮询循环
	for _, item := range p.scrapeItems {
		item := item
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.pollLoop(ctx, item, workChan)
		}()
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
}

// Stop 停止所有轮询
func (p *Poller) Stop() {
	close(p.stopCh)
	p.wg.Wait()
}

// pollLoop 单个 scrape item 的轮询循环
func (p *Poller) pollLoop(ctx context.Context, item config.ScrapeItem, workChan chan<- workItem) {
	ticker := time.NewTicker(time.Duration(item.PollIntervalSec) * time.Second)
	defer ticker.Stop()

	// 启动后立即执行第一次
	p.pollOnce(ctx, item, workChan)

	for {
		select {
		case <-ticker.C:
			p.pollOnce(ctx, item, workChan)
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		}
	}
}

// pollOnce 单次轮询 - 生产者模式：生成工作项并推送到队列
func (p *Poller) pollOnce(ctx context.Context, item config.ScrapeItem, workChan chan<- workItem) {
	// 获取 project_id 和 region（scrape 配置优先，否则使用全局）
	projectId := item.GetProjectId(p.globalProjectId)
	region := item.GetRegion(p.globalRegion)

	// 如果启用 all_metrics，先获取产品的所有指标
	if item.AllMetrics {
		cacheKey := item.ProductKey
		cachedMetrics, found := p.metricsCache.Load(cacheKey)

		if !found {
			// 首次获取指标列表
			metrics, err := p.client.GetProductMetrics(ctx, item.ProductKey, projectId)
			if err != nil {
				log.Printf("[ERROR] fetch metrics for %s failed: %v", item.ProductKey, err)
				return
			}
			log.Printf("[INFO] fetched %d unique metrics for product %s", len(metrics), item.ProductKey)
			p.metricsCache.Store(cacheKey, metrics)
			item.Metrics = metrics
		} else {
			// 使用缓存的指标列表
			item.Metrics = cachedMetrics.([]string)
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

	log.Printf("[INFO] dispatched %s: %d series in %d batches", item.ProductKey, totalMetricInfos, batchCount)
}

// worker 消费者：从队列中获取工作项并调用 QueryInstant
func (p *Poller) worker(ctx context.Context, id int, workChan <-chan workItem, resultChan chan<- workResult) {
	defer p.wg.Done()
	log.Printf("[INFO] worker %d started", id)

	for {
		select {
		case <-ctx.Done():
			log.Printf("[INFO] worker %d stopped", id)
			return
		case work, ok := <-workChan:
			if !ok {
				log.Printf("[INFO] worker %d: work channel closed", id)
				return
			}

			// 调用 QueryInstant
			resp, err := p.client.QueryInstant(ctx, work.scrapeItem.ProductKey, work.projectId, work.region, work.metricInfos)

			// 推送结果到结果通道
			result := workResult{
				scrapeItem: work.scrapeItem,
				projectId:  work.projectId,
				region:     work.region,
				response:   resp,
				err:        err,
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
	log.Printf("[INFO] result collector started")

	for {
		select {
		case <-ctx.Done():
			log.Printf("[INFO] result collector stopped")
			return
		case result, ok := <-resultChan:
			if !ok {
				log.Printf("[INFO] result collector: result channel closed")
				return
			}

			if result.err != nil {
				log.Printf("[ERROR] poll %s failed: %v", result.scrapeItem.ProductKey, result.err)
				continue
			}

			// 转换为 Sample 并写入 store
			samples := p.convertToSamples(result.scrapeItem, result.projectId, result.region, result.response)
			p.store.PutBatch(samples)

			// 只记录有数据的批次或异常情况
			if len(samples) > 0 {
				log.Printf("[INFO] collected batch for %s: %d metrics, %d samples", result.scrapeItem.ProductKey, len(result.response.Data.List), len(samples))
			} else if len(result.response.Data.List) > 0 {
				log.Printf("[WARN] collected batch for %s: %d metrics returned no data points", result.scrapeItem.ProductKey, len(result.response.Data.List))
			}
		}
	}
}

// convertToSamples 将上游响应转为 Sample 列表
func (p *Poller) convertToSamples(item config.ScrapeItem, projectId, region string, resp *client.QueryInstantResponse) []Sample {
	now := time.Now().Unix()
	staleAt := now + int64(item.PollIntervalSec*p.staleMultiplier)

	var samples []Sample
	for _, metricInfo := range resp.Data.List {
		for _, result := range metricInfo.Results {
			for _, point := range result.Values {
				samples = append(samples, Sample{
					ProductKey:   item.ProductKey,
					Metric:       metricInfo.Metric,
					ResourceId:   result.ResourceId,
					ResourceName: result.ResourceName,
					Region:       region,
					ProjectId:    projectId,
					TagMap:       result.TagMap,
					Value:        point.Value,
					Timestamp:    point.Timestamp,
					StaleAt:      staleAt,
				})
			}
		}
	}
	return samples
}

// expandMetricInfos 将 ScrapeItem 展开为 MetricReqInfo 列表（resource × metric × tags 笛卡尔积）
func expandMetricInfos(item config.ScrapeItem) []client.MetricReqInfo {
	var infos []client.MetricReqInfo

	// 转换 tags map[string][]string -> []MetricTagKV
	var tagList []client.MetricTagKV
	for key, values := range item.Tags {
		tagList = append(tagList, client.MetricTagKV{
			Key:    key,
			Values: values,
		})
	}

	// 笛卡尔积：resource × metric
	for _, resourceId := range item.ResourceIds {
		for _, metric := range item.Metrics {
			infos = append(infos, client.MetricReqInfo{
				Metric:     metric,
				ResourceId: resourceId,
				TagList:    tagList,
			})
		}
	}

	return infos
}
