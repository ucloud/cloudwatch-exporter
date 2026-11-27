# 关联资源接口对接说明

本文说明 CloudWatch Exporter 对接 `DescribeRelatedResources` 所需的接口约定。

## 1. 接口

| 项 | 内容 |
| --- | --- |
| Action | `DescribeRelatedResources` |
| 请求方式 | `POST` |
| 请求格式 | `application/json` |

该接口根据源资源类型、源资源 ID 和关联资源类型，返回按源资源分组的关联资源列表。

## 2. 请求字段

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `ProjectId` | string | 否 | 项目 ID |
| `ResourceType` | int64 | 是 | 源资源类型，如 `11` 表示 ULB |
| `ResourceIds` | []string | 否 | 源资源 ID 列表；不传表示不过滤 |
| `RelatedResourceType` | int64 | 是 | 关联资源类型，如 `10` 表示 EIP |
| `Region` | string | 是 | 地域，如 `cn-bj2` |
| `Offset` | int64 | 否 | 分页偏移 |
| `Limit` | int64 | 是 | 每页数量，必须大于 `0` |

请求示例：

```json
{
  "Action": "DescribeRelatedResources",
  "ProjectId": "org-rul0za",
  "ResourceType": 11,
  "ResourceIds": ["ulb-001"],
  "RelatedResourceType": 10,
  "Region": "cn-bj2",
  "Offset": 0,
  "Limit": 200
}
```

## 3. 响应字段

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `Action` | string | 固定为 `DescribeRelatedResourcesResponse` |
| `TraceId` | string | 链路 ID |
| `RetCode` | int | `0` 表示成功 |
| `Message` | string | 错误信息 |
| `TotalCount` | int64 | 关联资源总数 |
| `Data` | object | 业务数据 |

`Data` 字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `Total` | int64 | 关联资源总数，与 `TotalCount` 相同 |
| `Infos` | array | 按源资源分组的关联资源列表 |

`Data.Infos[]` 字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `ProjectId` | int64 | 项目 ID |
| `ResourceType` | int64 | 关联资源类型 |
| `ResourceIds` | []string | 关联资源 ID 列表 |
| `SourceResourceId` | string | 源资源 ID |

响应示例：

```json
{
  "Action": "DescribeRelatedResourcesResponse",
  "TraceId": "8f2c1e0a-1f4b-4c62-9a3d-1b2c3d4e5f60",
  "RetCode": 0,
  "Message": "",
  "TotalCount": 3,
  "Data": {
    "Total": 3,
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

## 4. 分页

- `Offset` 和 `Limit` 按关联资源条数分页，`Total` 也是关联资源总数。
- 同一源资源的关联资源可能出现在不同页。
- 调用方需要按 `SourceResourceId` 跨页合并并去重。
- 建议按本页返回的关联资源条数推进 `Offset`，直到 `Offset >= Total` 或返回空页。

## 5. 错误码

| `RetCode` | 说明 |
| --- | --- |
| `0` | 成功 |
| `219517` | 获取关联资源失败，例如地域非法、Backend 未配置或上游报错 |
| `400` | 参数校验失败 |

## 6. Exporter 侧约定

### 产品类型映射

接口使用数字资源类型，Exporter 配置使用 `product_key`。Exporter 通过 `ListMonitorProduct` 建立 `product_key -> product_type` 映射。

接口无法返回类型时，可按以下顺序补充：

1. `[product_types]` 配置。
2. 代码内置映射。

配置示例：

```toml
[product_types]
ulb = 11
```

### 源资源名称

`DescribeRelatedResources` 只返回源资源 ID。Exporter 通过 `ListResource` 获取源资源名称，并输出为 `source_resource_name` label。

### label

关联资源序列包含：

| label | 说明 |
| --- | --- |
| `source_resource_id` | 源资源 ID |
| `source_resource_name` | 源资源名称；无法获取时省略 |

两个 label 都可以通过 `label_aliases` 重命名：

```toml
label_aliases = { "source_resource_id" = "ulb_id", "source_resource_name" = "ulb_name" }
```
