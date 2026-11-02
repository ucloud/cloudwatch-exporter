# 关联资源查询接口（flameapi DescribeRelatedResources）

本文按 SkymFlameAPI 实际代码整理，供 exporter 对接使用。

- 分发入口：`api/action.go` 中 `"DescribeRelatedResources": related_resource.DescribeRelatedResources`
- 入参 DTO：`api/dto/related_resource.go` 的 `DescribeRelatedResourcesReq`
- 处理逻辑：`api/handle/related_resource/related_resource.go`
- 服务实现：`services/resource_api/describe_related_resources.go`
- 响应信封：`utils/httphelper/resp.go` 的 `ResponserWithTotalCount`

## 1. 接口说明

给定「源资源类型 + 源资源 ID（可选）+ 关联资源类型」，返回按源资源分组的关联资源列表。典型场景：通过 ULB 查询其关联的 EIP，进而采集 EIP 数据。

| 术语     | 说明                                         |
| :------- | :------------------------------------------- |
| 源资源   | 查询起点，如 ULB（`ResourceType`=11）        |
| 关联资源 | 查询目标，如 EIP（`RelatedResourceType`=10） |

## 2. 请求

| 项       | 内容                       |
| :------- | :------------------------- |
| 接口名称 | `DescribeRelatedResources` |
| 请求方式 | `POST`                     |
| 请求格式 | `application/json`         |

| 字段                  | 类型          | 必填  | 说明                                                           |
| :-------------------- | :------------ | :---: | :------------------------------------------------------------- |
| `ProjectId`           | string        |  否   | 项目 ID（字符串），网关转成整形 `organization_id` 后传给业务层 |
| `ResourceType`        | int64         |  是   | 源资源类型，如 11=ULB、365=NLB                                 |
| `ResourceIds`         | array[string] |  否   | 源资源 ID 列表；不传表示不按资源过滤                           |
| `RelatedResourceType` | int64         |  是   | 关联资源类型，如 10=EIP                                        |
| `Region`              | string        |  是   | 地域名，如 `cn-bj2`、`test03`；业务层会转成上游的 `az_group`   |
| `Offset`              | int64         |  否   | 分页偏移，作用在「关联资源条数」上，透传给上游                 |
| `Limit`               | int64         |  是   | 每页条数，作用在「关联资源条数」上；不能传 0                   |

> `Limit` 在 DTO 上是 `binding:"required"`，必须传正数。业务层对 `Limit<=0` 会兜底为 100，但上游 `Limit=0` 表示「不限」，所以调用方不要依赖这个兜底。

请求示例：

```json
{
  "Action": "DescribeRelatedResources",
  "ProjectId": "org-rul0za",
  "ResourceType": 11,
  "ResourceIds": ["ulb-001"],
  "RelatedResourceType": 10,
  "Region": "test03",
  "Offset": 0,
  "Limit": 200
}
```

## 3. 响应

外层是网关信封，业务数据在 `Data` 里：

| 字段         | 类型   | 说明                                      |
| :----------- | :----- | :---------------------------------------- |
| `Action`     | string | 固定为 `DescribeRelatedResourcesResponse` |
| `TraceId`    | string | 链路 ID                                   |
| `RetCode`    | int    | `0` 表示成功；非 0 为业务错误码           |
| `Message`    | string | 错误描述，成功时可能为空                  |
| `Data`       | object | 业务数据，失败时为 `null`                 |
| `TotalCount` | int64  | 关联资源总数，与 `Data.Total` 是同一个值  |

`Data` 字段：

| 字段    | 类型  | 说明                                                 |
| :------ | :---- | :--------------------------------------------------- |
| `Total` | int64 | 关联资源总数（不是源资源个数），与 `TotalCount` 同值 |
| `Infos` | array | 按源资源分组的关联资源列表，可为空                   |

> `TotalCount` 与 `Data.Total` 取自 handler 里同一个 `total` 变量，必然相等；取任意一个即可，不必做「一个缺失回退另一个」的兜底。

`Data.Infos[]` 元素字段：

| 字段               | 类型          | 说明                                           |
| :----------------- | :------------ | :--------------------------------------------- |
| `ProjectId`        | int64         | 项目 ID                                        |
| `ResourceType`     | int64         | 关联资源类型，等于请求的 `RelatedResourceType` |
| `ResourceIds`      | array[string] | 该源资源关联到的资源 ID 列表                   |
| `SourceResourceId` | string        | 源资源 ID，跨页合并的依据                      |

**这个接口不返回源资源的名字**（只有 ID）。exporter 上的 `source_resource_name` label 是从另一个接口取的，见 [7. 源资源名从哪来](#7-源资源名从哪来)。

响应示例：

```json
{
  "Action": "DescribeRelatedResourcesResponse",
  "TraceId": "8f2c1e0a-1f4b-4c62-9a3d-1b2c3d4e5f60",
  "RetCode": 0,
  "Message": "",
  "TotalCount": 137,
  "Data": {
    "Total": 137,
    "Infos": [
      {
        "ProjectId": 10530001,
        "ResourceType": 10,
        "ResourceIds": ["eip-001", "eip-002"],
        "SourceResourceId": "ulb-001"
      },
      {
        "ProjectId": 10530001,
        "ResourceType": 10,
        "ResourceIds": ["eip-003"],
        "SourceResourceId": "ulb-002"
      }
    ]
  }
}
```

## 4. 分页与合并

这是对接时最容易踩坑的地方：

- `Offset`/`Limit` 切的是**扁平化后的关联资源条数**，`Total`/`TotalCount` 也是关联资源总数，不是源资源个数。
- 返回的 `Infos` 却是**按源资源分组**的（每条带 `SourceResourceId` + `ResourceIds` 数组）。

因此**同一个源资源的关联资源会被拆到相邻两页**。例如 `ulb-001` 关联 3 个 EIP，`Limit=2` 时第 1 页返回 `ulb-001 → [eip-001, eip-002]`，第 2 页又出现 `ulb-001 → [eip-003]`。

调用方必须按 `SourceResourceId` **跨页累加合并**（并去重），不能假设一个源资源只出现在一页。flameapi 只在单页内做了合并，跨页合并由调用方负责。

翻页建议：按本页实际返回的关联资源条数推进 `Offset`，直到 `Offset >= Total` 或返回空页。

## 5. 错误码

| `RetCode` | 说明                                                     |
| :-------: | :------------------------------------------------------- |
|    `0`    | 成功，`Data.Infos` 可能为空数组                          |
| `219517`  | 获取关联资源失败（地域非法、Backend 未配置、上游报错等） |
|   `400`   | 参数校验失败（如缺 `Limit`、缺 `Region`）                |

`ResourceType` 必须已在后台表 `skym_related_resource_backend` 配置 Backend 映射，否则报 `219517`，Message 为 `resource: unsupported ResourceType=%d, 请在后台配置关联资源Backend`。

## 6. 数字类型从哪来（exporter 侧）

接口要的是数字类型编号，而 exporter 配置里写的是 `product_key`，中间需要一次 key → type 映射。

**必须用 `ListMonitorProduct`，不能靠 `GetProductMetrics` 反推。** 原因：`GetProductMetrics` 返回的每个指标的 `ProductType` 是 `LinkedProductType`，只有当该产品**确实有指标**时才拿得到；而 ULB 这类产品在 CloudWatch 里本身没有指标（只有 ulbserver 有），指标列表为空，反推必然失败（实测 `GetProductMetrics(ulb)` 返回 0 个指标）。

所以 exporter 在每次同步关联资源前会调一次 `ListMonitorProduct`（不传 `Filter`，返回全部有效产品），建立 `ProductKey → ProductType` 映射。这条接口拿不到的类型直接走配置与内置兜底，**不再尝试从指标反推**。

| Action                | 关键请求字段 | 关键响应字段                                  |
| :-------------------- | :----------- | :-------------------------------------------- |
| `ListMonitorProduct`  | 无（不带 `ProjectId`） | `Data.List[].ProductKey` / `.ProductType`     |

### 6.1 下线产品：接口给不出，需要兜底

`ListMonitorProduct` 的 handler 用的是 `cache.GetAllValidProducts()`，**只返回 Online/Gray 状态的产品**：

```go
// flameapi cache/product_cache.go
switch {
case p.Status == model.SkymProductStatusOnline:  result = append(result, p)
case p.Status == model.SkymProductStatusGray:    result = append(result, p)
}
```

而 `Key2ProductType` 用的是同一份 `productList`、**不过滤状态**。两者的差别正好解释了 ulb 的表现：

| 现象 | 原因 |
| :--- | :--- |
| `GetProductMetrics(ulb)` 不报 `219998`，但返回 0 个指标 | `Key2ProductType("ulb")` 能查到（不过滤状态），所以 key 有效；但该产品没有关联指标 |
| `ListMonitorProduct` 的返回里没有 `ulb` | `ulb` 在库里是**下线（Offline）状态**，被 `GetAllValidProducts` 过滤掉了 |
| `GetProductMetrics(ulbserver)` 报 `219998` | `ulbserver` 根本不是产品 key（它只出现在 flameapi 的单测 fixture 里，`ProductType=9001`） |

状态枚举：`NoOnline=0 / Gray=1 / Online=2 / Offline=3`。

所以 exporter 侧做了一条兜底链，**优先级：接口 > 配置 > 代码内置**：

1. **接口**：`ListMonitorProduct` 建映射
2. **配置**：`[product_types]` 段，如 `ulb = 11`
3. **代码内置**：`poller/builtin_product_types.go`（目前 `ulb = 11`）

三处的解析在每次同步关联资源前**一次做完**（`productCache.refresh`），结果只存一份 map，`typeFor` 只读它，不再逐键回退。三处都拿不到时报错：

```
product type not found for <key> (产品列表、[product_types] 配置和代码内置表里都没有)
```

灰度产品的可见性按**公司 ID** 控制，而 `ListMonitorProduct` 的 handler 只读 `req.CompanyId`（网关从调用方身份填），跟项目无关，所以请求里**不带 `ProjectId`**，这个接口每次同步只调一次；映射只按 `product_key` 存一份。

## 7. 源资源名从哪来

关联资源的序列上有两个「源」label：

| label                  | 值                             | 来源                                     |
| :--------------------- | :----------------------------- | :--------------------------------------- |
| `source_resource_id`   | 源资源 ID（如 `ulb-1x6fx8ml8k51`） | `DescribeRelatedResources` 的 `SourceResourceId` |
| `source_resource_name` | 源资源名字（如 `生产环境负载均衡`）  | **`ListResource` 的 `Data.List[].Name`**  |

`DescribeRelatedResources` 只给 ID，所以名字得另找。`ListResource`（exporter 拉资源清单用的就是这个 action）的响应里**本来就带 `Name`**，只是早期只解析了 `ResourceId`：

```go
// flameapi api/handle/resource_group/resource.go
res.List = append(res.List, &dto.ResourceInfo{
    Name:       resource.Name,   // ← 资源名在这里
    ResourceId: resource.Id,
    ...
})
```

对应 `api/dto/resource_group.go` 的 `ResourceInfo`：`Name string \`json:"Name"\``。

exporter 侧的处理：

- `client.ResourceItem` 增加 `Name` 字段，`ListAllResources` 返回 `[]ResourceItem`（原来只返回 ID）
- `resourceCache` 除了 ID 集合，再维护一份 `资源ID -> 资源名` 的全局索引
  （资源 ID 自带产品前缀且全局唯一，所以不按 `productKey/projectId/region` 分层）
- `convertToSamples` 注入 `source_resource_id` 时，顺带查一次名字，查到才写 `source_resource_name`

**什么时候会拉资源清单**（`syncResources`）：

| scrape 配置 | 是否拉清单 | 原因 |
| :--- | :--- | :--- |
| `all_resource_id = true` | 是 | 采集本身要用资源 ID 列表 |
| 配了 `related_resources` | 是 | 关联资源要标注源资源名；显式 `resource_ids` 要校验合法性 |
| 两者都没有 | **否** | 不发任何额外请求，与不配关联资源时完全一致 |

注意第二种情况**不看 `all_resource_id`**：用显式 `resource_ids` 的源 scrape 也会拉一次清单，
这样 `source_resource_name` 在两种模式下都有。代价是每个源产品多一次（可能分页的）`ListResource` 调用，
所以只在配了 `related_resources` 时才拉。

**显式 `resource_ids` 的合法性校验**：拉回清单后会比对配置里的 ID，不存在的会打 WARN：

```
scrape ulb (project=org-a, region=cn-bj2): 配置的 resource_ids 里有 2 个在资源清单中不存在，
这些资源不会产生任何指标: [ulb-404 ulb-405]
```

配错的 ID 不会报错，只会静默查不到数据（表现为该资源没有序列），很难排查，所以提前报出来。
同一份缺失清单只报一次（同步周期默认 10 分钟，每轮都报会刷屏）；缺失集合变化时会重新报。
清单没拉成功时跳过校验，避免把「接口失败」误报成「ID 非法」。

> 上游其实支持按 ID 过滤（`services/resource_api` 的 `IGetResourceListReq.ResourceIds`），
> 但 flameapi 的 handler 和网关 DTO 都没透传这个字段，所以只能全量拉回本地比对。

> 为什么拿不到名字时不写空串：Prometheus 里 `label=""` 等价于「没有该 label」。写空串会让「普通采集」和「关联采集」对同一资源产生两条内部键不同、对外身份相同的序列，最终变成重复样本。

两个 label 都可以用 `label_aliases` 改名，配置写在**源 scrape** 上：

```toml
label_aliases = { "source_resource_id" = "ulb_id", "source_resource_name" = "ulb_name" }
```
