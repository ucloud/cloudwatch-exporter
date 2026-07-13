# UCloud Exporter

UCloud 云监控 Prometheus Exporter，用于采集 UCloud 云产品监控指标并暴露为 Prometheus 标准格式。

## 特性

- **后台轮询 + 缓存架构**：定期从 CloudWatch 查询服务拉取瞬时值，缓存到内存，Prometheus 抓取时无需等待上游请求
- **批量查询优化**：自动将同产品多资源查询合并为批量请求，减少 API 调用次数
- **并发控制**：可配置并发请求数上限，避免过载
- **过期清理**：自动清理长时间未更新的时间序列，避免暴露过期数据
- **安全日志**：自动遮蔽敏感凭证，防止日志泄露

## 快速开始

### 1. 配置文件

复制示例配置：

```bash
cp config/config.example.toml config/config.toml
```

编辑 `config/config.toml`：

```toml
[server]
listen         = ":9105"       # Exporter 监听地址
metrics_path   = "/metrics"    # Prometheus 抓取路径

[cloudwatch]
endpoint       = "https://api.ucloud.cn"   # CloudWatch API 网关地址
timeout_ms     = 8000                       # 单次请求超时（毫秒）
concurrency    = 20                         # 后台轮询并发数（CloudWatch QueryInstant 接口最大支持 20 并发）

[credential]
public_key     = "YOUR_PUBLIC_KEY"          # UCloud 公钥（必填）
private_key    = "YOUR_PRIVATE_KEY"         # UCloud 私钥（必填）
project_id     = "org-xxxxxx"               # 项目 ID（必填）
region         = "cn-bj2"                   # 地域（必填）

[poller]
interval_sec     = 60   # 默认轮询间隔（秒）
stale_multiplier = 3    # 过期倍数（超过 interval*multiplier 未更新则停止暴露）

# 采集配置（可配置多个）
[[scrape]]
product_key  = "uhost"                     # 产品标识（必填）
resource_ids = ["uhost-xxx", "uhost-yyy"]  # 资源 ID 列表（必填）
metrics      = ["cpu_usage", "mem_usage"]  # 指标名称列表（必填）
all_metrics  = false                       # 是否导出该产品的所有指标（默认 false）
poll_interval_sec = 60                     # 可选：覆盖默认轮询间隔
project_id   = "org-xxxxxx"                # 可选：覆盖全局项目 ID
region       = "cn-sh2"                    # 可选：覆盖全局地域
```

### 2. 环境变量（可选）

支持通过环境变量传入凭证，优先级高于配置文件：

```bash
export UCLOUD_PUBLIC_KEY="your_public_key"
export UCLOUD_PRIVATE_KEY="your_private_key"
```

或直接在启动命令中指定：

```bash
UCLOUD_PUBLIC_KEY=your_public_key UCLOUD_PRIVATE_KEY=your_private_key ./ucloud-exporter -p 9105 -config config/config.toml
```

### 3. 启动

```bash
./ucloud-exporter -config config/config.toml
```

可选参数：
- `-config`: 配置文件路径（默认 `config.toml`）
- `-p`: 监听端口，覆盖配置文件中的端口设置（如 `-p 9106`）

示例：

```bash
# 使用默认配置文件
./ucloud-exporter

# 指定配置文件和端口
./ucloud-exporter -config config/config.toml -p 9106

# 通过环境变量传入凭证
export UCLOUD_PUBLIC_KEY="your_public_key"
export UCLOUD_PRIVATE_KEY="your_private_key"
./ucloud-exporter -config config/config.toml
```

启动日志示例（凭证已自动遮蔽）：

```
[INFO] config loaded: endpoint=https://api.ucloud.cn, scrape_items=1, credential=ProjectId=org-xxxxxx, Region=cn-bj2, PublicKey=4Dx6***, PrivateKey=***
[INFO] poller started with 1 scrape items
[INFO] prometheus collector registered
[INFO] server listening on :9105/metrics
```

### 4. 验证

访问 `http://localhost:9105/metrics`，查看暴露的指标：

```
# HELP ucloud_cpu_usage UCloud cloud metric
# TYPE ucloud_cpu_usage gauge
ucloud_cpu_usage{resource_id="uhost-xxx",resource_name="test-host",region="cn-bj2",project_id="org-xxxxxx"} 45.5 1720857600000
```

### 5. Prometheus 配置

在 Prometheus 配置文件中添加抓取目标：

```yaml
scrape_configs:
  - job_name: 'ucloud'
    static_configs:
      - targets: ['localhost:9105']
```

## 指标命名规则

暴露的指标遵循以下命名规则：

```
ucloud_<metric_name>{labels...}
```

- `metric_name`: 指标名称，原样取自配置/上游（不做大小写或字符转换）
- `labels`: 默认包含 `resource_id`（必含）、`resource_name`、`region`、`project_id` 以及上游 `TagMap` 动态标签

## Docker 部署

### 构建镜像

```bash
docker build -t ucloud-exporter:latest .
```

### 运行容器

```bash
docker run -d \
  --name ucloud-exporter \
  -p 9105:9105 \
  -v $(pwd)/config:/app/config:ro \
  -e UCLOUD_PUBLIC_KEY="your_public_key" \
  -e UCLOUD_PRIVATE_KEY="your_private_key" \
  ucloud-exporter:latest
```

## 开发

### 运行测试

```bash
go test ./...
```

### 构建

```bash
go build -o ucloud-exporter .
```

## 配置说明

> 下表中「默认」列为空表示无内置默认值。

### 服务配置 ([server])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `listen` | 否 | `:9105` | Exporter HTTP 监听地址 |
| `metrics_path` | 否 | `/metrics` | Prometheus 抓取路径 |

### API 配置 ([cloudwatch])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `endpoint` | 是 | — | CloudWatch API 网关地址 |
| `timeout_ms` | 否 | `8000` | 单次请求超时（毫秒） |
| `concurrency` | 否 | `20` | 后台轮询并发数，最大 20（CloudWatch QueryInstant 接口限制） |

**注意：** 单批请求数固定为 10（CloudWatch API 限制单次最多 10 个 series），代码中自动分批处理。

### 凭证配置 ([credential])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `public_key` | 是 | — | UCloud 公钥，可用环境变量 `UCLOUD_PUBLIC_KEY` 覆盖 |
| `private_key` | 是 | — | UCloud 私钥，可用环境变量 `UCLOUD_PRIVATE_KEY` 覆盖 |
| `project_id` | 是 | — | 项目 ID（必填） |
| `region` | 是 | — | 地域（必填） |

**获取凭证：**
- `public_key` 和 `private_key` 可从 [UCloud API 密钥管理](https://console.ucloud.cn/uapi/apikey) 获取

### 轮询配置 ([poller])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `interval_sec` | 否 | `60` | 默认轮询间隔（秒） |
| `stale_multiplier` | 否 | `3` | 过期倍数（超过 `interval_sec * stale_multiplier` 未更新则停止暴露） |

### 采集配置 ([[scrape]])

每个 `[[scrape]]` 块代表一组采集任务（至少配置一个）：

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `product_key` | 是 | — | 产品标识（如 `uhost`、`udb`），[支持的产品列表](https://docs.ucloud.cn/cloudwatch/metric/intro) |
| `resource_ids` | 条件必填 | — | 资源 ID 列表（`all_metrics=false` 时必填） |
| `metrics` | 条件必填 | — | 指标名称列表（`all_metrics=false` 时必填），如 [UHost 指标参考](https://docs.ucloud.cn/cloudwatch/metric/uhost) |
| `all_metrics` | 否 | `false` | 是否导出该产品的所有支持指标（`true` 时自动获取指标列表） |
| `tags` | 否 | — | 上游查询标签过滤（`key = ["值1", "值2"]`），参与 resource×metric×tags 笛卡尔积展开 |
| `poll_interval_sec` | 否 | 继承 `[poller].interval_sec` | 轮询间隔 |
| `project_id` | 否 | 继承 `[credential].project_id` | 项目 ID |
| `region` | 否 | 继承 `[credential].region` | 地域标识 |

### 批量查询优化

当同一产品有多个资源时，Exporter 会自动合并为单个批量请求，减少 API 调用：

```toml
[[scrape]]
product_key  = "uhost"
resource_ids = ["uhost-1", "uhost-2", "uhost-3"]  # 合并为一个批量请求
metrics      = ["cpu_usage", "mem_usage"]
```

### 自动导出所有指标

设置 `all_metrics = true` 可自动获取产品支持的所有指标，无需手动列举：

```toml
[[scrape]]
product_key  = "uhost"
resource_ids = ["uhost-xxx", "uhost-yyy"]
all_metrics  = true  # 自动获取 uhost 产品的所有支持指标
```

**工作原理：**
- 首次轮询时调用 `GetProductMetrics` API 获取该产品的指标列表
- 后续轮询使用缓存的指标列表，无需重复获取
- 适用于需要全量监控或指标名称不固定的场景

### 过期清理

当某个时间序列超过 `interval_sec * stale_multiplier` 未更新时，自动停止暴露，避免 Prometheus 抓取到过期数据。

## 安全特性

### 日志遮蔽

所有日志输出自动遮蔽敏感凭证：

- `PublicKey`: 显示前4位 + `***`
- `PrivateKey`: 完全遮蔽为 `***`

实现机制：

1. `CredentialConfig.String()`: 自定义字符串输出
2. `CredentialConfig.MarshalJSON()`: JSON 序列化时遮蔽

即使未来代码变更添加新日志，也不会意外泄露凭证。

### 环境变量优先级

环境变量 > 配置文件，适合 Kubernetes Secret 等场景：

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: ucloud-credentials
type: Opaque
stringData:
  public-key: "your_public_key"
  private-key: "your_private_key"
---
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
      - name: ucloud-exporter
        env:
        - name: UCLOUD_PUBLIC_KEY
          valueFrom:
            secretKeyRef:
              name: ucloud-credentials
              key: public-key
        - name: UCLOUD_PRIVATE_KEY
          valueFrom:
            secretKeyRef:
              name: ucloud-credentials
              key: private-key
```

## 架构说明

```
┌─────────────┐      ┌──────────────┐      ┌──────────────┐
│ Prometheus  │─────>│  Exporter    │      │  CloudWatch  │
│             │ HTTP │  (Collector) │      │ 查询服务      │
└─────────────┘      └──────────────┘      └──────────────┘
                            │                      ▲
                            │ Read Cache           │ Poll (定期)
                            ▼                      │
                     ┌──────────────┐      ┌──────────────┐
                     │    Store     │<─────│   Poller     │
                     │  (内存缓存)   │      │  (后台轮询)   │
                     └──────────────┘      └──────────────┘
```

**组件职责：**

- **Poller**: 后台定期轮询 CloudWatch 查询服务，获取瞬时值并写入 Store
- **Store**: 内存缓存，存储最新采集的样本数据，自动清理过期数据
- **Collector**: 实现 `prometheus.Collector` 接口，从 Store 读取数据并转换为 Prometheus 指标
- **Client**: 封装 UCloud SDK，提供批量查询和错误重试

## 故障排查

### 日志级别

查看启动日志：

- `[INFO]`: 正常运行信息
- `[ERROR]`: 轮询失败、请求错误
- `[FATAL]`: 启动失败，进程退出

### 常见问题

1. **启动失败：`credential.public_key is required`**
   - 检查配置文件或环境变量是否正确设置

2. **指标暴露为空**
   - 检查 Poller 日志是否有 `[ERROR] poll xxx failed`
   - 验证凭证是否有效、资源 ID 是否正确

3. **指标数量突然减少**
   - 可能触发过期清理，检查资源是否已删除或指标不再更新

4. **`address already in use`**
   - 端口 9105 被占用，修改 `[server].listen` 配置

## License

MIT
