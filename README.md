# CloudWatch Exporter

UCloud CloudWatch 监控 Prometheus Exporter，用于采集 UCloud 云产品监控指标并暴露为 Prometheus 标准格式。

#### 注意事项

⚠️  **出于安全考虑，建议不要把exporter开放到公网。**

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

[data_source]
endpoint       = "https://api.ucloud.cn"   # CloudWatch API 网关地址
timeout_ms     = 8000                       # 单次请求超时（毫秒）
concurrency    = 20                         # 后台轮询并发数（CloudWatch QueryInstant 接口最大支持 20 并发）

[credential]
public_key     = "YOUR_PUBLIC_KEY"          # UCloud 公钥（必填）
private_key    = "YOUR_PRIVATE_KEY"         # UCloud 私钥（必填）

[poller]
stale_multiplier = 3    # 过期倍数（超过 采集间隔*multiplier 未更新则停止暴露）

# 采集配置（可配置多个）
[[scrape]]
product_key  = "uhost"                     # 产品标识（必填）
resource_ids = ["uhost-xxx", "uhost-yyy"]  # 资源 ID 列表（必填）
metrics      = ["cpu_usage", "mem_usage"]  # 指标名称列表（必填）
project_id   = "org-xxxxxx"                # 项目 ID（必填）
region       = "cn-bj2"                    # 地域（必填）
all_metrics  = false                       # 是否导出该产品的所有指标（默认 false）
```

### 2. 环境变量（可选）

支持通过环境变量传入凭证，优先级高于配置文件：

```bash
export PUBLIC_KEY="your_public_key"
export PRIVATE_KEY="your_private_key"
```

或直接在启动命令中指定：

```bash
PUBLIC_KEY=your_public_key PRIVATE_KEY=your_private_key ./cloudwatch-exporter -p 9105 -c config/config.toml
```

### 3. 启动

```bash
./cloudwatch-exporter -c config/config.toml
```

可选参数：
- `-c`: 配置文件路径（默认 `config.toml`）
- `-p`: 监听端口，覆盖配置文件中的端口设置（如 `-p 9106`）

示例：

```bash
# 使用默认配置文件
./cloudwatch-exporter

# 指定配置文件和端口
./cloudwatch-exporter -c config/config.toml -p 9106

# 通过环境变量传入凭证
export PUBLIC_KEY="your_public_key"
export PRIVATE_KEY="your_private_key"
./cloudwatch-exporter -c config/config.toml
```

启动日志示例（凭证已自动遮蔽）：

```
[INFO] config loaded: endpoint=https://api.ucloud.cn, scrape_items=1, credential=PublicKey=4Dx6***, PrivateKey=***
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
- `labels`: 默认包含 `product_key`、`resource_id`、`region`、`project_id`、`resource_name`、`resource_remark`，以及上游 `TagMap` 动态标签
- 内置 label 名固定为小写（如上），上游 `TagMap` 的 key **原样透传**，exporter 不做大小写或字符转换

### label 别名

可为每个 `[[scrape]]` 单独配置 `label_aliases`，把 label 名重命名为你期望的名字：

```toml
[[scrape]]
product_key   = "uhost"
resource_ids  = ["uhost-xxx"]
all_metrics   = true
label_aliases = { AZ = "az", resource_id = "id" }
```

- 格式为 `源 label 名 = 输出 label 名`
- **源名大小写敏感**：必须与上游 `TagMap` 的 key 或内置 label 名**完全一致**。例如上游返回的 key 是 `AZ`，就必须写 `AZ = "..."`，写 `az` 匹配不上
- **源名不要求是合法 label 名**：上游 key 含 `-`、`.`、`/` 等字符时，照原样写即可，例如 `{ "my-tag" = "my_tag" }`
- **目标名**须是合法 label 名（`^[a-zA-Z_][a-zA-Z0-9_]*$`），且不能以 Prometheus 保留前缀 `__` 开头
- 内置 label 与上游 `TagMap` label 都可被重命名
- 上游 key 大小写不统一时（如 `AZ`），用别名归一化：`label_aliases = { AZ = "az" }`
- 改名在**采集落库时**定稿，因此不同 `[[scrape]]` 可以给同一指标配不同别名，导出的序列互不干扰

启动时会校验别名配置，以下情况会直接报错退出：

| 情况 | 说明 |
|------|------|
| 源名为空 | 必须非空 |
| 目标名不是合法 label 名 | 须匹配 `^[a-zA-Z_][a-zA-Z0-9_]*$` |
| 目标名以 `__` 开头 | `__` 是 Prometheus 保留前缀 |
| 目标名重复 | 同一 `[[scrape]]` 内两个源名映射到同一目标名 |
| 目标名与内置 label 冲突 | 如 `az = "region"`。内置 label 名为 `product_key`、`resource_id`、`region`、`project_id`、`resource_name`、`resource_remark` |

> **⚠ 不要照抄 `/metrics` 上的 label 名**：Prometheus 输出时会对 label 名做转义（`.` 会变成 `_`，其它字符也可能），所以 `/metrics` 显示的名字未必是上游真实的 key。例如上游真实 key 是 `ucs:general.ParentResourceID`，`/metrics` 上显示为 `ucs:general_ParentResourceID`，照着它配会匹配不上。
>
> **源名写错不会被启动校验发现**：上游的 key 有哪些是运行期才知道的，拼写错误或大小写不符无法在启动时检出。这类别名会静默不生效、label 保持上游原名。
>
> 为此，启动约 30 秒后如果存在匹配不到任何 label 的别名源，日志里会有一条 WARN，并列出本次采集实际用到的 label 名：
>
> ```
> WARN  label_aliases 源名 "ucs:general_ParentResourceID" 未匹配到任何 label，该别名不会生效；
>       本次采集到的 label 名: [product_key project_id region resource_id resource_name ucs:general.ParentResourceID]
> ```
>
> 照它列出的名字改即可。该告警每个 `[[scrape]]` 只出现一次。

> **别名目标撞上其它 label 时**：如果目标名恰好等于上游另一个 tag 的 key（例如 `{ NodeGroupId = "AZ" }` 而上游同时有 `AZ` tag），两者会落到同一个 label 名上，按名排序靠后的源胜出，另一个的值被丢弃——这一点无法在启动时检出。取名时避开已知的上游 tag key 即可。

## Docker 部署

### 构建镜像

```bash
docker build -t cloudwatch-exporter:latest .
```

### 运行容器

```bash
docker run -d \
  --name cloudwatch-exporter \
  -p 9105:9105 \
  -v $(pwd)/config:/app/config:ro \
  -e PUBLIC_KEY="your_public_key" \
  -e PRIVATE_KEY="your_private_key" \
  cloudwatch-exporter:latest
```

## 开发

### 运行测试

```bash
go test ./...
```

### 构建

```bash
make build
```

## 配置说明

> 下表中「默认」列为空表示无内置默认值。

### 服务配置 ([server])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `listen` | 否 | `:9105` | Exporter HTTP 监听地址 |
| `metrics_path` | 否 | `/metrics` | Prometheus 抓取路径 |

### API 配置 ([data_source])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `endpoint` | 是 | — | CloudWatch API 网关地址 |
| `timeout_ms` | 否 | `8000` | 单次请求超时（毫秒） |
| `concurrency` | 否 | `20` | 后台轮询并发数，上限 20 |

**注意：** 单批请求数固定为 10（CloudWatch API 限制单次最多 10 个 series），代码中自动分批处理。

### 凭证配置 ([credential])

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `public_key` | 是 | — | UCloud 公钥 |
| `private_key` | 是 | — | UCloud 私钥 |

支持环境变量 `PUBLIC_KEY` / `PRIVATE_KEY` 覆盖。

**获取凭证：**
- `public_key` 和 `private_key` 可从 [UCloud API 密钥管理](https://console.ucloud.cn/uapi/apikey) 获取

### 轮询配置 ([poller])

采集间隔由 `GetProductMetrics` API 返回的指标上报频率（`FrequencyMs`）自动决定，
不同频率的指标分为独立轮询组各自采集。

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `stale_multiplier` | 否 | `3` | 过期倍数 |

- 启动时调用 `GetProductMetrics` API 获取每个产品的指标列表及上报频率
- 指标按 `FrequencyMs` 分组，每组以 `FrequencyMs / 1000` 秒为间隔独立轮询
- 若 `FrequencyMs` 为 0 或 API 调用失败，降级使用默认 60s 间隔

### 采集配置 ([[scrape]])

每个 `[[scrape]]` 块代表一组采集任务（至少配置一个）：

| 字段 | 必填 | 默认 | 说明 |
|------|------|------|------|
| `product_key` | 是 | — | 产品标识，如 `uhost` |
| `project_id` | 是 | — | 项目 ID |
| `region` | 是 | — | 地域标识 |
| `resource_ids` | 条件必填 | — | 资源 ID 列表 |
| `metrics` | 条件必填 | — | 指标名称列表 |
| `all_metrics` | 否 | `false` | 是否导出所有支持指标 |
| `label_aliases` | 否 | — | label 别名映射，`{ 源 label 名 = 输出 label 名 }`，见 [label 别名](#label-别名) |

> `resource_ids` / `metrics` 在 `all_metrics=false` 时必填。产品列表见 [CloudWatch 指标参考](https://docs.ucloud.cn/cloudwatch/metric/intro)。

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

当某个时间序列超过 `采集间隔 * stale_multiplier` 未更新时，自动停止暴露，避免 Prometheus 抓取到过期数据。
采集间隔由指标的上报频率决定，不同频率组的指标拥有不同的过期阈值。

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
      - name: cloudwatch-exporter
        env:
        - name: PUBLIC_KEY
          valueFrom:
            secretKeyRef:
              name: ucloud-credentials
              key: public-key
        - name: PRIVATE_KEY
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

- **Poller**: 后台根据指标上报频率分组轮询 CloudWatch 查询服务，获取瞬时值并写入 Store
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
