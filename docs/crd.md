# CRD 与 API 参考

API Group 为 `metering.scclabs.dev/v1alpha1`，包含三类资源：

| 资源 | 作用域 | 简称 | 写入方 | 说明 |
|---|---|---|---|---|
| `ResourceMeter` | `Cluster` | `rmeter` | 平台管理员 | 计量策略：租户选择器、UTC 窗口、Pod/Node 计量策略、维度提取、账本模式、导出与汇总 |
| `ResourceUsage` | `Namespaced` | `rusage` | 仅控制器 | 单个资源在单个对齐 UTC 窗口内的无损资源·秒明细账本 |
| `ResourceUsageSummary` | `Namespaced` | `rusummary` | 仅控制器 | 按 `rollup.windowDuration` 与 `groupBy` 聚合的租户级汇总账本 |

> 本项目只计量、不计费：所有 API 字段均为客观用量（资源·秒），不包含任何单价、货币或金额字段；外部系统关联所需的元数据统一通过 `spec.dimensions` 输出至账本 `status.dimensions`。

## 1. ResourceMeter（`Cluster` 作用域，简称 `rmeter`）

### 示例配置

```yaml
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: cluster-default
spec:
  selector:
    excludeNamespaces:
      - monitoring
    resourceTypes:
      - Pod
      - PersistentVolumeClaim
  windowDuration: 1h
  ledgerMode: PerResourceOnSeal
  retentionPeriod: 168h
  podPolicy:
    startPolicy: Scheduled
    resourcePolicy: Requests
    includeOverhead: true
    includeDRA: true
  dimensions:
    namespaceLabels:
      - team
    workloadLabels:
      - app.kubernetes.io/part-of
    nodeLabels:
      - node.kubernetes.io/instance-type
      - nvidia.com/gpu.product
    builtinFields:
      - priorityClassName
      - qosClass
    keyAliases:
      node.kubernetes.io/instance-type: instance_type
  export:
    sinks:
      - name: primary-s3
        s3:
          endpoint: https://minio.example.org
          bucket: metering
          prefix: clusters/prod
          usePathStyle: true
          compression: gzip
          secretRef:
            name: metering-s3-credentials   # 必须位于控制器 Namespace 且带标签 metering.scclabs.dev/export-secret=true
    requireExportBeforeDelete: true
    exportMaxHoldPeriod: 24h
    includeSummaries: true
  rollup:
    enabled: true
    windowDuration: 24h
    groupBy:
      - Workload
    retentionPeriod: 720h
```

更多示例见 [`config/samples/`](../config/samples/)（含 `SummaryOnly` 与 `StreamOnly` 示例）。

### `spec` 基础字段

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.paused` | bool | `false` | 暂停计量。暂停时刻所有未封账窗口立即按暂停时间封账，恢复前不再累计用量；`Paused=True`、`Ready=False` |
| `spec.dryRun` | bool | `false` | 策略预演模式：仅运行内存槽位引擎并更新 `status` 与预估指标，不持久化账本 CRD、不推送外部导出 Sink，`DryRun=True` |
| `spec.windowDuration` | duration | `1h` | 对齐 UTC 的整秒计量窗口时长；必须在 `1m`～`24h` 之间、无亚秒余数且整除 `24h`（桶边界全局对齐 UTC 零点）；设置后不可变 |
| `spec.ledgerMode` | enum | `PerResourceOnSeal` | 封账时写入 etcd 的账本类型，见 [账本模式](#5-账本模式ledgermode) |
| `spec.retentionPeriod` | duration | `168h` | 已封账 `ResourceUsage` 自 `windowEnd` 起的保留期；`0s` 关闭自动删除；修改对存量记录即时生效 |

### `spec.selector` — 租户与资源选择

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.selector` | object | — | 选择纳入计量的租户 Namespace 与资源 |
| `spec.selector.namespaces` | []string | 全部 | 显式 Namespace 白名单（为空表示全部非受保护 Namespace） |
| `spec.selector.excludeNamespaces` | []string | `[]` | 额外排除的 Namespace |
| `spec.selector.namespaceSelector` | LabelSelector | — | 按 Namespace 标签筛选租户 |
| `spec.selector.labelSelector` | LabelSelector | — | 按被计量资源（Pod/PVC 等）标签筛选 |
| `spec.selector.resourceTypes` | []enum | `["Pod","PersistentVolumeClaim"]` | 计量资源类型：`Pod`、`PersistentVolumeClaim`、`VolumeSnapshot`、`Service`（LoadBalancer）、`Gateway`（Gateway API）、`Node`、`ResourceQuota` |

**受保护 Namespace**：`kube-system`、`kube-public`、`kube-node-lease`、`metering-system` 以及控制器自身所在 Namespace（环境变量 `POD_NAMESPACE`）**始终被排除**，即使显式列入 `spec.selector.namespaces` 也不会被计量。

### `spec.podPolicy` — Pod 计量策略

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.podPolicy` | object | — | Pod 起算时机与有效配额计算方式 |
| `spec.podPolicy.startPolicy` | enum | `Scheduled` | `Scheduled`：绑定节点（`spec.nodeName != ""`）后开始计量；`Running`：容器实际启动后开始计量 |
| `spec.podPolicy.resourcePolicy` | enum | `Requests` | `Requests`：优先 KEP-753 `status.containerStatuses[].allocatedResources`，回退 `requests`；`RequestsOrLimits`：未声明 request 时回退 `limits`；`MaxRequestsLimits`：逐资源取 `max(requests, limits)` |
| `spec.podPolicy.includeOverhead` | bool | `false` | 将 `spec.overhead`（RuntimeClass 开销）计入有效配额 |
| `spec.podPolicy.includeDRA` | bool | `true` | 读取 Pod 关联的 DRA `ResourceClaim` 分配结果，按 `dra.resource.k8s.io/<deviceClassName>` 计入 `extendedSeconds` |
| `spec.podPolicy.resourceFilter` | object | — | 可选的 Pod 资源名称过滤规则 |
| `spec.podPolicy.resourceFilter.includePrefixes` | []string | — | 非空时仅计量匹配前缀或精确名称的资源（例如 `["cpu", "memory", "nvidia.com/"]`） |
| `spec.podPolicy.resourceFilter.excludePrefixes` | []string | — | 排除匹配前缀或精确名称的资源（优先级高于 `includePrefixes`，例如 `["hugepages-"]`） |

### `spec.nodeMetering` — 节点计量与租户归属

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.nodeMetering` | object | — | 仅当 `resourceTypes` 包含 `Node` 时生效 |
| `spec.nodeMetering.nodeSelector` | LabelSelector | 全部节点 | 选择纳入计量的节点池 |
| `spec.nodeMetering.tenantNamespaceLabel` | string | `metering.scclabs.dev/tenant-namespace` | 节点标签键，其值为节点归属的租户 Namespace；节点 `status.allocatable` 记账到该 Namespace（分片时节点按该 Namespace 归属分片）。默认 `ValidatingAdmissionPolicy` 禁止 `system:nodes`（kubelet）篡改默认标签，生产亦可改用受 `NodeRestriction` 保护的 `node-restriction.kubernetes.io/` 前缀标签 |

### `spec.dimensions` — 声明式元数据维度

仅此处列出的标签/注解键会保留在控制器 Informer 缓存中（白名单投影，每类数组/映射上限 64 项），其余元数据在入缓存前即被裁剪。提取结果按以下顺序覆盖合并（后者优先，上限 64 个键）后写入账本 `status.dimensions`：

| 字段 | 类型 | 说明 |
|---|---|---|
| `spec.dimensions` | object | 维度提取规则 |
| `spec.dimensions.namespaceLabels` | []string | 1. 租户 Namespace 标签键 |
| `spec.dimensions.namespaceAnnotations` | []string | 2. 租户 Namespace 注解键 |
| `spec.dimensions.workloadLabels` | []string | 3. 根 Workload 标签键 |
| `spec.dimensions.workloadAnnotations` | []string | 4. 根 Workload 注解键 |
| `spec.dimensions.nodeLabels` | []string | 5. Pod 所在节点标签键 |
| `spec.dimensions.resourceLabels` | []string | 6. 被计量资源自身标签键 |
| `spec.dimensions.resourceAnnotations` | []string | 7. 被计量资源自身注解键 |
| `spec.dimensions.builtinFields` | []string | 8. 内置字段：`priorityClassName`、`runtimeClassName`、`qosClass`、`nodeName`、`schedulerName`、`serviceAccountName`、`topologyZone`、`topologyRegion`、`instanceType`、`arch`、`draDeviceClasses` |
| `spec.dimensions.keyAliases` | map | 最终输出时的键重命名映射（如 `nvidia.com/gpu.product: gpu_model`） |

此外资源固有属性（PVC `storageClassName`/`volumeMode`、LoadBalancer `loadBalancerClass`、Gateway `gatewayClassName`、VolumeSnapshot `volumeSnapshotClassName`）作为第 9 层自动写入。新增注解维度键时控制器在进程内原子热扩展白名单并失效属主元数据缓存，无需重启分片实例。

### `spec.export` — 外部导出

所有 Sink 的凭据与 TLS Secret **只能**位于控制器所在 Namespace（`metering-system`），`secretRef`/`caSecretRef`/`tlsSecretRef` 不接受 `namespace` 字段，且目标 Secret **必须**显式携带授权标签 `metering.scclabs.dev/export-secret: "true"`（防止 Confused-Deputy 窃取同 Namespace 内无关凭据）；另可通过可选注解 `metering.scclabs.dev/allowed-meters`（逗号分隔的策略名）与 `metering.scclabs.dev/allowed-hosts`（逗号分隔的目标主机名）进一步缩小 Secret 授权范围。凭据 Secret 必须为 `Opaque` 类型；`caSecretRef` / `tlsSecretRef` 接受 `Opaque` 或 `kubernetes.io/tls`。凭据在运行时按 30s TTL 动态解析，支持无重启密钥轮换。

推荐使用 `spec.export.sinks[]` 声明命名多 Sink；顶层单 Sink 简写字段（`spec.export.webhook`/`s3`/`file`/`otlp`/`kafka`）标记为 **Deprecated**（保留 `v1alpha1` 兼容，且禁止与同名 `sinks[].name` 混用）。

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.export` | object | — | 封账记录的导出管道与删除保持策略 |
| `spec.export.requireExportBeforeDelete` | bool | 配置任意 Sink 时默认 `true`，否则 `false` | 为 `true` 时，未导出到全部 Sink 的记录在 TTL 到期后继续保留，最长再保持 `exportMaxHoldPeriod` |
| `spec.export.exportMaxHoldPeriod` | duration | `24h` | 导出保持的最长时长（非负） |
| `spec.export.includeSummaries` | bool | `false` | 为全部传统/未指定 `recordTypes` 的 Sink 启用已封账 `ResourceUsageSummary` 导出（若任意 `sinks[].recordTypes` 包含 `ResourceUsageSummary`，汇总也会自动进入导出管道） |
| `spec.export.emitWindowManifest` | bool | `false` | 每个 UTC 窗口全部明细在批次落盘成功后，向支持 `ManifestSink` 的目标（S3 / File / Webhook）输出窗口对账回执 `window-<YYYYMMDDTHHmmssZ>-shard-<i>-of-<S>.json`（逐 Sink 追踪进度，部分失败不重复投递） |
| `spec.export.webhook` | object | — | （Deprecated：请改用 `spec.export.sinks[]`）HTTP(S) POST Sink |
| `spec.export.webhook.url` | string | — | 必填；必须为 `https://`（`http://` 需控制器开启 `--export-allow-insecure-http`），最长 2048 |
| `spec.export.webhook.format` | enum | `json` | `json`、`cloudevents`（v1.0）或 `focus`（FOCUS 列规范纯用量行，不含任何单价） |
| `spec.export.webhook.headers` | map | — | 额外静态请求头（最多 32 个）；禁止设置精确头 `Authorization`、`Proxy-Authorization`、`Cookie`、`Set-Cookie`、`Host`、`X-Metering-Signature`、`X-Metering-Timestamp`、`Forwarded`、`X-Real-IP`、`True-Client-IP`、`CF-Connecting-IP`、`X-Original-URL`、`X-Rewrite-URL`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Upgrade`、`TE`、`Content-Type`、`Content-Encoding`、`Content-MD5`、`Accept-Encoding`，以及前缀 `X-Forwarded-*`、`Proxy-*`、`Metadata*`、`X-Amz-*`、`X-Aws-*`、`X-Google-*`、`X-Azure-*` |
| `spec.export.webhook.secretRef` | object | — | 引用控制器 Namespace 中的授权 `Opaque` Secret |
| `spec.export.webhook.secretRef.name` | string | — | Secret 名称；键 `bearerToken` 作为 Bearer 凭据；键 `hmacSecret` 附带防重放时间戳头 `X-Metering-Timestamp: <unix-sec>` 与签名头 `X-Metering-Signature: sha256=<hex(HMAC-SHA256(hmacSecret, "<timestamp>.<raw-body>"))>` |
| `spec.export.webhook.caSecretRef` | object | — | 可选自定义 CA Secret（键 `ca.crt`） |
| `spec.export.webhook.caSecretRef.name` | string | — | CA Secret 名称 |
| `spec.export.webhook.tlsSecretRef` | object | — | 可选 mTLS 客户端证书 Secret（键 `tls.crt`、`tls.key`） |
| `spec.export.webhook.tlsSecretRef.name` | string | — | mTLS Secret 名称 |
| `spec.export.webhook.timeout` | duration | `10s` | 单次请求超时（`> 0s` 且 `<= 5m`） |
| `spec.export.webhook.insecureSkipVerify` | bool | `false` | 跳过 TLS 证书校验（仅测试环境） |
| `spec.export.s3` | object | — | （Deprecated：请改用 `spec.export.sinks[]`）S3 兼容对象存储 Sink（原生 SigV4 + 无 SDK WebIdentity STS） |
| `spec.export.s3.endpoint` | string | AWS 区域端点 | 自定义端点（MinIO、Ceph RGW 等，须 `https://` 或开启不安全模式下的 `http://`） |
| `spec.export.s3.region` | string | `us-east-1` | 签名区域（未设置 `endpoint` 时必填） |
| `spec.export.s3.bucket` | string | — | 必填，严格 S3 桶名校验 |
| `spec.export.s3.prefix` | string | `""` | 对象键前缀；对象键为 `<prefix>/cluster=<cluster>/date=YYYY-MM-DD/hour=HH/<kind>-<window>-<batchhash>.<ext>[.gz]`，重试同一批次幂等覆盖 |
| `spec.export.s3.format` | enum | `json` | `json`、`cloudevents`、`focus`、`parquet` 或 `csv`（权威 18 列无损展开长表，RFC3339 时间戳 + 整数 `quantity_seconds`） |
| `spec.export.s3.compression` | enum | `none` | `none`、`gzip`、`zstd` 或 `snappy`（`zstd`/`snappy` 仅用于 `parquet`） |
| `spec.export.s3.usePathStyle` | bool | `false` | 使用 path-style 寻址（IP 字面量端点自动启用） |
| `spec.export.s3.secretRef` | object | — | 与 `webIdentity` 二选一；静态凭据 Secret |
| `spec.export.s3.secretRef.name` | string | — | Secret 名称；键 `accessKeyId`、`secretAccessKey`、可选 `sessionToken` |
| `spec.export.s3.webIdentity` | object | — | 与 `secretRef` 二选一；基于 Projected SA Token 的 `AssumeRoleWithWebIdentity` 无静态密钥认证 |
| `spec.export.s3.webIdentity.roleARN` | string | — | 目标 IAM 角色 ARN（必填） |
| `spec.export.s3.webIdentity.tokenFile` | string | `/var/run/secrets/eks.amazonaws.com/serviceaccount/token` | Projected ServiceAccount JWT 路径（须位于 `/var/run/secrets/` 沙箱下，且禁止指向控制器自身 K8s API 令牌目录 `/var/run/secrets/kubernetes.io/serviceaccount/`） |
| `spec.export.s3.webIdentity.roleSessionName` | string | `metering-controller` | STS 会话名称 |
| `spec.export.s3.webIdentity.stsEndpoint` | string | 区域 STS 端点 | 自定义 STS 端点（MinIO / Ceph RGW / 私有云 STS） |
| `spec.export.s3.caSecretRef` | object | — | 可选自定义 CA Secret（键 `ca.crt`） |
| `spec.export.s3.caSecretRef.name` | string | — | CA Secret 名称 |
| `spec.export.s3.tlsSecretRef` | object | — | 可选 mTLS 客户端证书 Secret（键 `tls.crt`、`tls.key`） |
| `spec.export.s3.tlsSecretRef.name` | string | — | mTLS Secret 名称 |
| `spec.export.s3.timeout` | duration | `30s` | 单次 PUT 超时（`> 0s` 且 `<= 5m`） |
| `spec.export.s3.insecureSkipVerify` | bool | `false` | 跳过 TLS 证书校验（仅测试环境） |
| `spec.export.file` | object | — | （Deprecated：请改用 `spec.export.sinks[]`）本地文件 Sink；按 `(cluster, namespace, kind, window)` 分区微批流式原子落盘，未设置 `--export-file-root` 时一律拒绝 |
| `spec.export.file.directory` | string | — | 必填，`--export-file-root` 下的相对子目录（禁止绝对路径与 `..`，经 `os.Root` 沙箱解析） |
| `spec.export.file.format` | enum | `json` | `json`、`cloudevents`、`focus`、`parquet` 或 `csv` |
| `spec.export.file.compression` | enum | `none` | `none`、`gzip`、`zstd` 或 `snappy`（`zstd`/`snappy` 仅用于 `parquet`） |
| `spec.export.otlp` | object | — | （Deprecated：请改用 `spec.export.sinks[]`）OpenTelemetry OTLP/HTTP Logs Sink（零反射流式编码，单批上限 4 MiB / 5,000 条，含全量资源与维度富属性） |
| `spec.export.otlp.endpoint` | string | — | 必填，OTLP/HTTP Logs 端点 URL（例如 `https://otel-collector:4318/v1/logs`） |
| `spec.export.otlp.headers` | map | — | 额外静态非敏感请求头（受与 `webhook.headers` 完全一致的黑名单校验） |
| `spec.export.otlp.secretRef` | object | — | 可选，引用控制器 Namespace 中的授权 Secret |
| `spec.export.otlp.secretRef.name` | string | — | Secret 名称；键 `bearerToken` |
| `spec.export.otlp.caSecretRef` | object | — | 可选自定义 CA Secret（键 `ca.crt`） |
| `spec.export.otlp.caSecretRef.name` | string | — | CA Secret 名称 |
| `spec.export.otlp.tlsSecretRef` | object | — | 可选 mTLS 客户端证书 Secret（键 `tls.crt`、`tls.key`） |
| `spec.export.otlp.tlsSecretRef.name` | string | — | mTLS Secret 名称 |
| `spec.export.otlp.compression` | enum | `gzip` | `none` 或 `gzip` |
| `spec.export.otlp.timeout` | duration | `15s` | 单次请求超时（`> 0s` 且 `<= 5m`） |
| `spec.export.otlp.insecureSkipVerify` | bool | `false` | 跳过 TLS 证书校验（仅测试环境） |
| `spec.export.kafka` | object | — | （Deprecated：请改用 `spec.export.sinks[]`）Apache Kafka / Redpanda 流式导出 Sink（按 `<cluster>/<namespace>` 分区，单批上限 4 MiB） |
| `spec.export.kafka.brokers` | []string | — | 必填，Broker `host:port` 地址列表（1~16 个） |
| `spec.export.kafka.topic` | string | — | 必填，目标 Topic 名称 |
| `spec.export.kafka.format` | enum | `json` | `json`、`cloudevents` 或 `focus`（零用量 FOCUS 记录自动跳过不发送空消息） |
| `spec.export.kafka.compression` | enum | `snappy` | `none`、`gzip`、`zstd` 或 `snappy` |
| `spec.export.kafka.tls` | bool | `false` | 启用 TLS 传输加密（未设置 `--export-allow-insecure-http` 时控制器强制要求 `tls: true`） |
| `spec.export.kafka.insecureSkipVerify` | bool | `false` | 启用 TLS 时跳过证书校验 |
| `spec.export.kafka.saslMechanism` | enum | `NONE` | `NONE`、`PLAIN`、`SCRAM-SHA-256` 或 `SCRAM-SHA-512` |
| `spec.export.kafka.secretRef` | object | — | 启用 SASL 时必填，引用控制器 Namespace 中的授权 Secret |
| `spec.export.kafka.secretRef.name` | string | — | Secret 名称；键 `saslUsername`、`saslPassword` |
| `spec.export.kafka.caSecretRef` | object | — | 可选自定义 CA Secret（键 `ca.crt`） |
| `spec.export.kafka.caSecretRef.name` | string | — | CA Secret 名称 |
| `spec.export.kafka.tlsSecretRef` | object | — | 可选 mTLS 客户端证书 Secret（键 `tls.crt`、`tls.key`） |
| `spec.export.kafka.tlsSecretRef.name` | string | — | mTLS Secret 名称 |
| `spec.export.kafka.timeout` | duration | `15s` | 单次 Produce 超时（`> 0s` 且 `<= 5m`） |
| `spec.export.sinks` | []object | — | 命名多 Sink 列表（最多 16 个，每项配置且仅配置 `webhook`/`s3`/`file`/`otlp`/`kafka` 之一，按 Sink 并发隔离投递与指数退避） |
| `spec.export.sinks[].name` | string | — | 策略内唯一 Sink 名称，写入 `status.exportedSinks` |
| `spec.export.sinks[].recordTypes` | []enum | — | 可选过滤：`ResourceUsage`、`ResourceUsageSummary`（CRD 与运行时严格校验枚举值） |
| `spec.export.sinks[].webhook` | object | — | 命名 Webhook Sink（字段同 `spec.export.webhook`：`spec.export.sinks[].webhook.url`、`spec.export.sinks[].webhook.format`、`spec.export.sinks[].webhook.headers`、`spec.export.sinks[].webhook.secretRef`、`spec.export.sinks[].webhook.secretRef.name`、`spec.export.sinks[].webhook.caSecretRef`、`spec.export.sinks[].webhook.caSecretRef.name`、`spec.export.sinks[].webhook.tlsSecretRef`、`spec.export.sinks[].webhook.tlsSecretRef.name`、`spec.export.sinks[].webhook.timeout`、`spec.export.sinks[].webhook.insecureSkipVerify`） |
| `spec.export.sinks[].s3` | object | — | 命名 S3 Sink（字段同 `spec.export.s3`：`spec.export.sinks[].s3.endpoint`、`spec.export.sinks[].s3.region`、`spec.export.sinks[].s3.bucket`、`spec.export.sinks[].s3.prefix`、`spec.export.sinks[].s3.usePathStyle`、`spec.export.sinks[].s3.format`、`spec.export.sinks[].s3.compression`、`spec.export.sinks[].s3.secretRef`、`spec.export.sinks[].s3.secretRef.name`、`spec.export.sinks[].s3.webIdentity`、`spec.export.sinks[].s3.webIdentity.roleARN`、`spec.export.sinks[].s3.webIdentity.tokenFile`、`spec.export.sinks[].s3.webIdentity.roleSessionName`、`spec.export.sinks[].s3.webIdentity.stsEndpoint`、`spec.export.sinks[].s3.caSecretRef`、`spec.export.sinks[].s3.caSecretRef.name`、`spec.export.sinks[].s3.tlsSecretRef`、`spec.export.sinks[].s3.tlsSecretRef.name`、`spec.export.sinks[].s3.timeout`、`spec.export.sinks[].s3.insecureSkipVerify`） |
| `spec.export.sinks[].file` | object | — | 命名 File Sink（字段同 `spec.export.file`：`spec.export.sinks[].file.directory`、`spec.export.sinks[].file.format`、`spec.export.sinks[].file.compression`） |
| `spec.export.sinks[].otlp` | object | — | 命名 OTLP Sink（字段同 `spec.export.otlp`：`spec.export.sinks[].otlp.endpoint`、`spec.export.sinks[].otlp.headers`、`spec.export.sinks[].otlp.secretRef`、`spec.export.sinks[].otlp.secretRef.name`、`spec.export.sinks[].otlp.caSecretRef`、`spec.export.sinks[].otlp.caSecretRef.name`、`spec.export.sinks[].otlp.tlsSecretRef`、`spec.export.sinks[].otlp.tlsSecretRef.name`、`spec.export.sinks[].otlp.compression`、`spec.export.sinks[].otlp.timeout`、`spec.export.sinks[].otlp.insecureSkipVerify`） |
| `spec.export.sinks[].kafka` | object | — | 命名 Kafka Sink（字段同 `spec.export.kafka`：`spec.export.sinks[].kafka.brokers`、`spec.export.sinks[].kafka.topic`、`spec.export.sinks[].kafka.format`、`spec.export.sinks[].kafka.compression`、`spec.export.sinks[].kafka.tls`、`spec.export.sinks[].kafka.insecureSkipVerify`、`spec.export.sinks[].kafka.saslMechanism`、`spec.export.sinks[].kafka.secretRef`、`spec.export.sinks[].kafka.secretRef.name`、`spec.export.sinks[].kafka.caSecretRef`、`spec.export.sinks[].kafka.caSecretRef.name`、`spec.export.sinks[].kafka.tlsSecretRef`、`spec.export.sinks[].kafka.tlsSecretRef.name`、`spec.export.sinks[].kafka.timeout`） |

所有出站连接经过控制器级 SSRF 出口策略：默认拒绝回环、链路本地（含云元数据 `169.254.169.254` / `100.100.100.200` / `fd00:ec2::254`）、RFC1918/ULA 私网、CGNAT 及保留网段（解析后按实际拨号 IP 校验，防 DNS 重绑定），可由 `--export-allow-cidrs` 显式放行（例如集群内 MinIO）。

### `spec.rollup` — 周期汇总

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `spec.rollup` | object | — | 汇总生成 `ResourceUsageSummary` |
| `spec.rollup.enabled` | bool | `false` | 启用汇总；`ledgerMode: SummaryOnly` 时必须为 `true` |
| `spec.rollup.windowDuration` | duration | `24h` | 整秒汇总窗口；`1m`～`720h`、无亚秒余数且必须是 `spec.windowDuration` 的整数倍 |
| `spec.rollup.groupBy` | []enum | `["Workload"]` | 分组键：`Workload`、`ResourceKind`。始终按 Namespace 隔离；显式空列表 `[]` 表示每个 Namespace 每个汇总窗口一条汇总 |
| `spec.rollup.groupByDimensions` | []string | `[]` | 额外按指定维度键的值进行分组聚合（最多 4 个键，例如 `["instanceType", "storageClassName"]`）；超限时自动归入 `_overflow` 桶 |
| `spec.rollup.dimensionKeys` | []string | `[]` | 额外参与分组并保留在汇总 `spec.dimensions` 中的维度键（同样受 `MaxSummaryGroupsPerNS` 基数上限约束） |
| `spec.rollup.retentionPeriod` | duration | `720h` | 已封账汇总自 `windowEnd` 起的保留期（非负，`0s` 关闭自动删除） |

### `status` 字段

| 字段 | 说明 |
|---|---|
| `status.observedGeneration` | 最近一次被控制器处理的 `metadata.generation` |
| `status.observedNamespaces` / `status.observedResources` | 全部分片汇总的命中租户 Namespace 数与活跃被计量资源数 |
| `status.lastSyncTime` | 最近同步时间 |
| `status.overlappingMeters` | 与本策略在 Namespace 与资源类型上存在交集的其他未暂停策略 |
| `status.shards` | 分片水位线与观测统计数组（多 shard 时高频率水位线优先写入各分片专属 `Lease` 注解并按确定性抖动同步至本数组）：`status.shards[].index`、`status.shards[].settledWindowEnd`（该分片已全部封账的窗口边界，重启后不会回补早于此时刻的用量）、`status.shards[].observedNamespaces`、`status.shards[].observedResources`、`status.shards[].lastSyncTime` |
| `status.conditions` | 标准 Kubernetes Conditions 数组（`status.conditions[].type`、`status.conditions[].status`、`status.conditions[].reason`、`status.conditions[].message`、`status.conditions[].lastTransitionTime`、`status.conditions[].observedGeneration`），具体类型见下表 |

| Condition | 状态 / 原因 | 含义 |
|---|---|---|
| `Ready` | `True` | 策略已生效并在计量 |
| `Ready` | `False` | 策略已暂停（`spec.paused=true`）；导出 Sink 配置错误单独由 `ExportConfigured=False` 报告 |
| `Paused` | `True` / `False` | 与 `spec.paused` 一致 |
| `OverlapDetected` | `True` | 与其他策略重叠，同一资源会被重复计量；伴随 `Warning` 事件 `OverlappingMeters` |
| `ExportConfigured` | `True` / `False` | 导出 Sink 配置与凭据校验状态（`SinksReady` / `InvalidSinkConfig`） |
| `DryRun` | `True` | 策略处于 `spec.dryRun=true` 预演模式，不落盘账本、不触发外部导出 |
| `VolumeSnapshotAvailable` | `False` | 策略显式选择了 `VolumeSnapshot` 但集群未安装快照 CRD 或缺少只读 RBAC |
| `GatewayAvailable` | `False` | 策略显式选择了 `Gateway` 但集群未安装 Gateway API CRD 或缺少只读 RBAC |

## 2. ResourceUsage（`Namespaced` 作用域，简称 `rusage`）

由控制器在被计量资源所在的租户 Namespace 内创建（`Node` 记账到其 `tenantNamespaceLabel` 指向的 Namespace），一个资源在一个窗口内对应一条记录。名称格式 `<meter>-<kind>-<name>-<fp16>-<windowStart:YYYYMMDDHHmm>`（其中 `<fp16>` 为 `SHA256("<meter>/<kind>/<name>/<uid>")` 的前 16 个十六进制字符），跨租户/同名重建资源不会碰撞。

### 字段参考

| 字段 | 说明 |
|---|---|
| `spec.meterRef` | 所属 `ResourceMeter` 名称 |
| `spec.clusterName` | 来源集群（`--cluster-name`） |
| `spec.resourceRef` | 被计量资源引用（`spec.resourceRef.apiVersion`、`spec.resourceRef.kind`、`spec.resourceRef.name`、`spec.resourceRef.uid`） |
| `spec.workloadRef` | 递归解析同 Namespace `ownerReferences` 得到的顶层根负载（`spec.workloadRef.apiVersion`、`spec.workloadRef.kind`、`spec.workloadRef.name`、`spec.workloadRef.uid`，无属主时为资源自身） |
| `spec.ownerChain` | 资源与根负载之间的中间控制器链（`spec.ownerChain[].apiVersion`、`spec.ownerChain[].kind`、`spec.ownerChain[].name`、`spec.ownerChain[].uid`） |
| `spec.windowStart` / `spec.windowEnd` | 对齐 UTC 窗口 `[start, end)` |
| `status.requests` | 窗口内最后一段有效请求配额 |
| `status.usage` | 无损资源·秒总量对象 |
| `status.usage.cpuMilliCoreSeconds` | CPU 毫核·秒 |
| `status.usage.memoryByteSeconds` | 内存字节·秒 |
| `status.usage.ephemeralStorageByteSeconds` | 临时存储字节·秒 |
| `status.usage.storageByteSeconds` | PVC 持久存储字节·秒 |
| `status.usage.snapshotStorageByteSeconds` | VolumeSnapshot 存储字节·秒 |
| `status.usage.extendedSeconds` | 扩展资源单位·秒（`nvidia.com/gpu`、`rdma/hca`、`dra.resource.k8s.io/*`、`service.k8s.io/loadbalancer`、`gateway.networking.k8s.io/gateway` 等） |
| `status.observedPeak` | 可选实际资源使用峰值伴生观测（开启 `--enable-peak-usage-observation` 时写入，纯参考信息，不影响确定性 `requests` 积分：`status.observedPeak.cpuMillicores`、`status.observedPeak.memoryBytes`、`status.observedPeak.sampleCount`） |
| `status.activeSeconds` | 窗口内实际计量的秒数 |
| `status.activeRange` | 活跃区间与水位线（`status.activeRange.startTime`、`status.activeRange.endTime`、`status.activeRange.lastSampleTime`） |
| `status.dimensions` | 按 `spec.dimensions` 提取的维度 |
| `status.windowClosed` | 是否已封账 |
| `status.exported` / `status.exportedAt` | 是否已成功导出到全部 Sink 及时间 |
| `status.exportedSinks` | 已成功导出的 Sink 列表（逐 Sink 进度，重试只补发未成功的 Sink） |
| `status.exportAttempts` / `status.lastExportError` | 导出重试次数与最近错误（≤256 字符） |
| `status.lastUpdateTime` | 最近更新时间 |
| `status.conditions` | 见 [Condition 状态机](#4-condition-状态机)（`status.conditions[].type`、`status.conditions[].status`、`status.conditions[].reason`、`status.conditions[].message`、`status.conditions[].lastTransitionTime`、`status.conditions[].observedGeneration`） |

数值字段均为非负 `int64`（含 `extendedSeconds` 的每个值），算术采用饱和运算：溢出时钳制在 `int64` 最大值并递增 `metering_usage_saturated_total`，绝不回绕为负数。

## 3. ResourceUsageSummary（`Namespaced` 作用域，简称 `rusummary`）

| 字段 | 说明 |
|---|---|
| `spec.meterRef` / `spec.clusterName` | 所属策略与来源集群 |
| `spec.windowStart` / `spec.windowEnd` | 对齐 UTC 汇总窗口 |
| `spec.groupBy` | 生成该汇总所用的分组键（空表示按 Namespace 汇总） |
| `spec.workloadRef` | 按 `Workload` 分组时的根负载（`spec.workloadRef.apiVersion`、`spec.workloadRef.kind`、`spec.workloadRef.name`、`spec.workloadRef.uid`） |
| `spec.resourceKind` | 按 `ResourceKind` 分组时的资源类型 |
| `spec.groupByDimensions` | 按 `rollup.groupByDimensions` 分组时的维度键值（超限折叠为 `_overflow`） |
| `spec.dimensions` | 按 `rollup.dimensionKeys` 保留的共享维度 |
| `status.recordCount` | 已汇入的明细窗口数（饱和累加防溢出） |
| `status.activeSeconds` / `status.usage` | 汇总的活跃秒数与资源·秒（子字段同 `ResourceUsage`：`status.usage.cpuMilliCoreSeconds`、`status.usage.memoryByteSeconds`、`status.usage.ephemeralStorageByteSeconds`、`status.usage.storageByteSeconds`、`status.usage.snapshotStorageByteSeconds`、`status.usage.extendedSeconds`） |
| `status.sealedThrough` | 已折叠进本汇总的最新计量窗口边界；早于或等于该时刻的封账不会重复累加（幂等） |
| `status.windowClosed` / `status.exported` / `status.exportedAt` / `status.exportedSinks` / `status.exportAttempts` / `status.lastExportError` / `status.lastUpdateTime` / `status.conditions` | 同 `ResourceUsage` |

汇总在墙钟越过汇总窗口结束边界、且本窗口所有计量窗口均已封账（`sealedThrough >= windowEnd`）时封账；策略删除时会强制折叠并封账尾窗。

## 4. Condition 状态机

账本（`ResourceUsage` 与 `ResourceUsageSummary`）使用两个 Condition：

| Type | Status | Reason | 触发 |
|---|---|---|---|
| `Ready` | `False` | `WindowOpen` | 窗口未封账（仅 `PerResourceOnSeal` 模式的多段累积检查点会以未封账状态落盘） |
| `Ready` | `True` | `WindowClosed` | 到达 UTC 窗口边界、策略暂停或 Namespace 终止时封账 |
| `Ready` | `True` | `ResourceTerminated` | 资源删除或终止（Pod 完成/失败、PVC 解绑等）时提前封账 |
| `Exported` | `False` | `ExportPending` | 封账时已配置 Sink，等待导出（封账即初始化） |
| `Exported` | `True` | `ExportSucceeded` | 已导出至全部 Sink |
| `Exported` | `False` | `ExportFailed` | 导出失败，`exportAttempts` 递增并退避重试；伴随 `Warning` 事件 `ExportFailed` |
| `Exported` | `True` | `ExportNotRequired` | 封账时未配置任何 Sink |

状态迁移：`WindowOpen → WindowClosed | ResourceTerminated`（单向，`windowClosed` 不可回退）；`ExportPending ⇄ ExportFailed → ExportSucceeded`。

控制器事件：`OverlappingMeters`（策略重叠）、`OwnerResolutionForbidden`（缺少读取自定义属主 CRD 的 RBAC，限流发送）、`ExportConfigInvalid`（导出 Sink 配置或 Secret 校验失败）、`SealWriteDropped`（终态错误或耗尽重试后丢弃坏封账）、`NamespaceFlushed`（Namespace 终止时完成封账）、`ExportFailed`（导出失败）。

## 5. 账本模式（`ledgerMode`）

| 模式 | 封账时写入 etcd | 约束 | 适用规模 |
|---|---|---|---|
| `PerResourceOnSeal`（默认） | 每个资源每个窗口一条 `ResourceUsage`（封账时一次性创建；多段配额变动才落盘未封账检查点）；启用汇总时另写 `ResourceUsageSummary` | — | 中小规模，需逐资源明细审计 |
| `SummaryOnly` | 只写按 Namespace + 分组 + 汇总窗口聚合的 `ResourceUsageSummary`，以 `status.sealedThrough` 保证幂等（不写 `ResourceUsage` 检查点） | 必须 `rollup.enabled: true` | 大规模；明细经 Sink 流式导出 |
| `StreamOnly` | 不写任何账本对象与检查点（etcd 零账本） | 必须至少配置一个 Sink | 超大规模；全部记录经 Sink 微批与溢出 WAL 导出 |

三种模式下 Prometheus 用量指标均实时可用；封账记录都会进入异步导出队列。

## 6. 标准标签（`metadata.labels`）

| 标签 | 适用 | 说明 |
|---|---|---|
| `metering.scclabs.dev/meter` | 两类账本 | 所属策略 |
| `metering.scclabs.dev/cluster` | 两类账本 | 来源集群（设置 `--cluster-name` 时） |
| `metering.scclabs.dev/resource-kind` | 两类账本 | 资源类型 |
| `metering.scclabs.dev/workload-kind` / `metering.scclabs.dev/workload-name` | 两类账本 | 根负载 |
| `metering.scclabs.dev/window-start` / `metering.scclabs.dev/window-end` | 两类账本 | UTC 窗口边界（`YYYYMMDDHHmm`） |
| `metering.scclabs.dev/window-closed` | 两类账本 | `"true"` 表示已封账 |
| `metering.scclabs.dev/exported` | 两类账本 | `"true"` 表示已导出 |
| `metering.scclabs.dev/shard` | 两类账本 | 负责计量与封账该记录的分片序号（`0..S-1`），用于重启检查点恢复与后台 GC 的服务端分片过滤 |

后台 GC 以分片级 `PartialObjectMetadata`（每页 500，多 shard 时服务端过滤 `shard=<i>`）扫描账本元数据，客户端按 `window-closed`、`exported`、`window-end` 标签分流执行：导出重试补发未导出记录、修复未同步的封账/导出标签、封闭过期孤立检查点与到期汇总，以及并发 TTL 删除（`shard=0` 额外接管缩容后的孤立高分片账本，历史 `!shard` 记录在全部清理完成前持续扫描）。

## 7. CEL 校验保证（`x-kubernetes-validations`）

| 对象 | 规则 |
|---|---|
| `ResourceMeter.spec` | `windowDuration` 设置后不可变（按 `duration()` 语义比较，`1h` 等价 `1h0m0s`） |
| `ResourceMeter.spec.windowDuration` | 整秒（无亚秒余数）、`1m`～`24h` 且整除 `24h` |
| `ResourceMeter.spec.rollup.windowDuration` | 整秒（无亚秒余数）、`1m`～`720h` 且是 `windowDuration` 的整数倍 |
| `ResourceMeter.spec` | `ledgerMode: SummaryOnly` 要求 `rollup.enabled`；`ledgerMode: StreamOnly` 要求至少一个 Sink |
| `retentionPeriod` / `rollup.retentionPeriod` / `exportMaxHoldPeriod` | 非负；各 Sink `timeout` 必须在 `(0s, 5m]` 区间内 |
| `spec.export.webhook.url` / `s3.endpoint` / `otlp.endpoint` | 合法 `https://` 或 `http://` 方案；`file.directory` 禁止绝对路径与 `..` |
| `spec.export.s3` / `file` | `zstd`/`snappy` 压缩仅允许配合 `format: parquet`；`s3` 要求 `secretRef` 与 `webIdentity` 精确二选一 |
| `spec.export.webhook.headers` / `otlp.headers` / `sinks[].webhook.headers` / `sinks[].otlp.headers` | `k.trim().lowerAscii()` 凭据、路由、协议帧与云元数据请求头黑名单（与运行时和本文档三端一致） |
| `spec.export.sinks[]` | 每项配置且仅配置一个 Sink、`name` 唯一且不与顶层字段重名、`recordTypes` 枚举仅允许 `ResourceUsage`/`ResourceUsageSummary` |
| 账本 `spec` | 整体不可变（`self == oldSelf`），且 `windowEnd > windowStart` |
| 账本 `status` | `status` 与 `status.usage` 一旦写入不可清空；`windowClosed` 不可由 `true` 回退；封账后 `usage`、`activeSeconds`、`dimensions`、`requests`、`activeRange`、`observedPeak`、`recordCount` 与 `sealedThrough` 全部冻结；`usage` 各分量（含 `extendedSeconds[*] >= 0`）、`activeSeconds`、`recordCount` 与 `sealedThrough` 单调不减 |

在此之上，默认开启的两条 `ValidatingAdmissionPolicy`（Kubernetes 1.30+）分别保护：① 仅控制器 ServiceAccount、`exemptUsers` 与 `exemptGroups`（默认 `system:masters`）可创建、修改、删除账本及其 `/status`（Namespace 级联删除不受影响）；② 禁止 `system:nodes`（kubelet）在 Node `CREATE` / `UPDATE` 时设置或修改 `metering.scclabs.dev/tenant-namespace` 租户归属标签。

## 8. TTL 保留与导出保持

后台循环（`--gc-interval`，默认 `15m`）对已封账账本执行：

1. 从**父 `ResourceMeter` 实时读取**保留期：`ResourceUsage` 使用 `spec.retentionPeriod`，`ResourceUsageSummary` 使用 `spec.rollup.retentionPeriod`；父策略已删除时分别回退默认 `168h` / `720h`，且不再施加导出保持。
2. 到期条件：`now >= windowEnd + retention`；保留期为 `0s` 时永不自动删除。
3. 导出保持：若 `spec.export.requireExportBeforeDelete: true`（配置 Sink 时默认）且记录尚未导出（`exported != true`），最多延后到 `windowEnd + retention + exportMaxHoldPeriod` 再删除。
4. 同一循环还会重试未导出的记录（仅补发尚未成功的 Sink）。

## 9. 常用查询命令

```bash
# 全局策略状态
kubectl get rmeter

# 租户查看自身 Namespace 的明细与汇总
kubectl get rusage -n team-a
kubectl get rusummary -n team-a

# 拉取某个 UTC 窗口内已封账且未导出的明细
kubectl get rusage -A -l 'metering.scclabs.dev/window-start=202612061000,metering.scclabs.dev/window-closed=true,metering.scclabs.dev/exported!=true'

# 按来源集群筛选
kubectl get rusage -A -l metering.scclabs.dev/cluster=prod-1
```
