# Metering 常见功能扩展实施方案

本文档基于 `scclabs/metering` 当前主干架构基线，结合多租户云原生与 AI 算力集群的生产实践，系统梳理**除现有核心能力之外最值得实现的 10 项常见功能**，并给出可落地的 API/CRD 设计、模块架构、安全边界、验证门禁与分阶段实施路线图。

---

## 一、现状基线与演进红线

### 1.1 当前已具备的核心基座

在规划新功能之前，先明确项目已经完备实现的能力，避免重复建设：

- **计量引擎与生命周期**：事件驱动无指针槽位积分引擎（窗口内零 etcd 写入）、UTC 对齐窗口、KEP-753 原地扩缩容与 KEP-2837 Pod 级资源、DRA `ResourceClaim`、`PodOverhead`、PVC `WaitForFirstConsumer` 绑定起点修正、`VolumeSnapshot`、LoadBalancer `Service`、租户独占 `Node`、`ResourceQuota`、饱和算术与重启检查点恢复。
- **多租户与防篡改**：`Cluster` 级 `ResourceMeter` + 租户 `Namespace` 就地 `ResourceUsage` / `ResourceUsageSummary`、受保护系统 Namespace 硬排除、多策略重叠检测（`OverlapDetected`）、CRD CEL 不可变与单调约束、`ValidatingAdmissionPolicy`、`--cluster-name` 多集群标识。
- **账本与汇总**：三种账本模式（`PerResourceOnSeal` / `SummaryOnly` / `StreamOnly`）、按 `Workload` / `ResourceKind` 分组的 Rollup 汇总、动态 TTL 与 `requireExportBeforeDelete` 导出保持。
- **导出与安全**：异步微批导出队列、Webhook（Bearer / HMAC）、S3（SigV4 + gzip）、沙箱化 File Sink（`os.Root`）、`json` / `cloudevents` / `focus` 格式、SSRF 出口防护、仅从控制器 Namespace 读取 Secret。
- **可观测与 CLI**：惰性实时 Prometheus 指标、Grafana 看板、`kubectl-metering`（`query`/`summary`、`export`、`version`）。

### 1.2 演进必须遵守的架构红线

所有新增功能必须严格遵守项目核心设计原则（见 `AGENTS.md`）：

1. **职责纯粹（只计量不计费）**：绝不引入单价、货币、折扣、`cost`/`amount` 等计费字段；业务关联元数据统一通过 `spec.dimensions` 输出。
2. **以 Namespace 为租户隔离边界**：账本必须就地落在租户 `Namespace` 中，不引入跨租户聚合写入单一 Namespace 的热点机制。
3. **零业务 Finalizer**：严禁向业务 Pod / PVC / Gateway 等对象注入 Finalizer。
4. **窗口内零 etcd 写入 & 极简低开销**：新特性不得破坏内存槽位引擎的零轮询特性与 `noscan` 内存布局，不得引入大规模周期 List/Watch。
5. **最小权限与零硬耦合**：ClusterRole 严禁包含 `secrets`；新外部资源（如 Gateway API）必须按需懒加载，不强制绑定第三方 CRD；核心包与 CLI 保持极简依赖。
6. **文档与产物强一致**：凡涉及 CRD 字段、命令行参数、Chart `values.yaml` 或 RBAC 变更，必须同步更新文档并通过 `make verify-consistency`。

### 1.3 明确不做（Non-Goals）

为保持项目定位清晰，以下常见外部系统需求**明确不纳入本项目**：

- **内置计费/定价/账单引擎**：应由下游计费系统消费导出流或 `ResourceUsageSummary` 完成。
- **内置 Web Console / 持久化关系型数据库**：集群内只保留轻量级 TTL 账本，长期存储与多维 BI 查询通过 S3 / 数仓 / Prometheus 生态承接。
- **替代集群监控栈**：不构建通用指标采集器或时序数据库。

---

## 二、建议功能全景与优先级矩阵

| 编号 | 领域 | 功能名称 | 优先级 | 核心业务价值 | 主要涉及模块 | 复杂度 |
|---|---|---|---|---|---|---|
| **F1** | 导出与数仓 | **Parquet / CSV 列式导出与分区优化** | **P0** | 支撑数仓（ClickHouse/DuckDB/Spark/Athena）零 ETL 直读，存储体积降 5x~15x | `api/v1alpha1`, `pkg/exporter`, `pkg/cli` | 中 |
| **F2** | 导出与数仓 | **多 Sink 列表、按条件分流与本地磁盘缓冲（Spillover WAL）** | **P0** | 支持双写多下游；彻底消除 `StreamOnly` 模式队列满丢数风险 | `api/v1alpha1`, `pkg/exporter`, `internal/controller` | 中 |
| **F3** | 对账与治理 | **窗口封账对账回执（Window Manifest）与完整性校验和** | **P0** | 解决外部数仓“是否漏导/重复/延迟”的端到端对账痛点 | `pkg/exporter`, `internal/controller`, `pkg/cli` | 低~中 |
| **F4** | 计量覆盖 | **AI 算力与云原生内置维度增强 + 扩展资源过滤** | **P0** | 开箱支持 MIG/vGPU 维度、可用区/机型/Spot 标准维度、过滤噪声扩展资源 | `api/v1alpha1`, `pkg/metering` | 低 |
| **F5** | 汇总能力 | **Rollup 按维度分组聚合（`groupByDimensions`）** | **P1** | 让 `SummaryOnly` 模式能按 GPU 型号、StorageClass、项目等维度分别汇总 | `api/v1alpha1`, `pkg/metering`, `internal/controller` | 中 |
| **F6** | 运维与 CLI | **`kubectl-metering` 诊断自检子命令（`status`/`explain`/`audit`）** | **P1** | 一键排查分片水位、导出积压、资源为何未计量、窗口断层与饱和异常 | `pkg/cli` | 低~中 |
| **F7** | 导出与数仓 | **流式消息与标准化观测 Sink（OTLP/HTTP、Kafka）** | **P1** | 直接融入企业事件总线与 OpenTelemetry 管道，支持按租户有序分区 | `api/v1alpha1`, `pkg/exporter`, `cmd` | 中~高 |
| **F8** | 计量覆盖 | **Gateway API (`Gateway`) 按需计量适配器** | **P1** | 覆盖 K8s 下一代入口网关资源，沿用懒加载零耦合架构 | `api/v1alpha1`, `pkg/metering`, `internal/controller`, `charts` | 低~中 |
| **F9** | 对账与治理 | **策略预演模式（`DryRun` / Shadow Metering）** | **P1** | 新策略上线或调整前评估覆盖规模、基数与吞吐，零污染线上账本与导出 | `api/v1alpha1`, `internal/controller`, `pkg/metering` | 低 |
| **F10** | 观测与弹性 | **可选实际峰值伴生观测（`observedPeak`）与分片均衡度指标** | **P2** | 为容量治理提供 Requests vs Peak 基础数据；指导分片安全扩缩容 | `api/v1alpha1`, `pkg/metering`, `internal/controller` | 中 |

---

## 三、详细实施方案

### 领域一：导出生态与数据湖集成

---

#### F1：Parquet / CSV 列式导出与分区优化（P0）

##### 1. 现状与痛点
- 当前 `ExportFormat` 仅支持 `json`、`cloudevents`、`focus`（均序列化为 JSONL 文本），`pkg/exporter/exporter_test.go` 与 `pkg/cli/cli_test.go` 中均明确拒绝 `parquet`。
- 当大规模集群通过 S3 Sink 将百万级账本归档至数据湖（Athena / Trino / Spark / ClickHouse / DuckDB）时，JSONL 解析 CPU 消耗高、无强类型 Schema、存储占用大。

##### 2. API 与格式设计
- 扩展 `api/v1alpha1.ExportFormat` 枚举：`json;cloudevents;focus;parquet;csv`（Webhook Sink 通过 CEL 限制仅允许 `json;cloudevents;focus`，避免二进制 Parquet 直接推送至普通 HTTP Webhook；S3 与 File Sink 全部支持）。
- 扩展 `ExportCompression` 枚举：`none;gzip;zstd;snappy`（Parquet 默认 `zstd` 或 `snappy`，JSONL/CSV 支持 `none`/`gzip`）。
- 强类型 Parquet Row Schema（扁平展开为**每资源维度一行**，与 FOCUS 纯用量行语义一致，天然适配 SQL `GROUP BY`）：

| Parquet 列名 | 类型 | 说明 |
|---|---|---|
| `record_type` | `BYTE_ARRAY (UTF8)` | `ResourceUsage` / `ResourceUsageSummary` |
| `record_uid` | `BYTE_ARRAY (UTF8)` | 幂等去重主键 |
| `cluster_name` | `BYTE_ARRAY (UTF8)` | 集群标识 |
| `meter_ref` | `BYTE_ARRAY (UTF8)` | `ResourceMeter` 名称 |
| `namespace` | `BYTE_ARRAY (UTF8)` | 租户 Namespace |
| `window_start` / `window_end` | `INT64 (TIMESTAMP_MILLIS)` | UTC 窗口起止 |
| `resource_kind` / `resource_name` | `BYTE_ARRAY (UTF8)` | 被计量资源类型与名称 |
| `workload_kind` / `workload_name` | `BYTE_ARRAY (UTF8)` | 溯源根负载 |
| `resource_name_key` | `BYTE_ARRAY (UTF8)` | 资源名（如 `cpu`、`memory`、`nvidia.com/gpu`） |
| `unit` | `BYTE_ARRAY (UTF8)` | 单位（`millicore-seconds`、`byte-seconds`、`unit-seconds`） |
| `quantity_seconds` | `INT64` | 无损资源·秒整数值 |
| `active_seconds` | `INT64` | 窗口内活跃秒数 |
| `dimensions_json` | `BYTE_ARRAY (UTF8)` | 规范化排序后的 JSON 维度映射 |
| `exported_at` | `INT64 (TIMESTAMP_MILLIS)` | 导出时间戳 |

##### 3. 实现路径
- 选用纯 Go、零 CGO、轻量级 Parquet 写入库（如 `github.com/parquet-go/parquet-go`），仅封装在 `pkg/exporter/parquet.go`，不向上泄漏到 `pkg/metering`。
- S3 对象键沿用现有 Hive 分区风格，按格式自动切换后缀：
  `<prefix>/cluster=<cluster>/date=YYYY-MM-DD/hour=HH/<kind>-<windowStamp>-<batchhash>.parquet`。
- `kubectl-metering export --format parquet` 支持直接将集群内账本流式写出至本地 `.parquet` 文件（校验非 TTY 输出或配合 `-o/--output` 指定文件路径）。

##### 4. 验收标准
- 单测验证 Parquet 文件可被标准 Reader 完整回读，所有数值与 `ExportRecord` 精确无损一致；
- 基准测试：10,000 条记录编码耗时 `< 50ms`，体积较未压缩 JSONL 减少 `≥ 80%`。

---

#### F2：多 Sink 列表、按条件分流与本地磁盘缓冲（Spillover WAL）（P0）

##### 1. 现状与痛点
- `ExportSpec` 当前每种类型仅支持单个配置（`webhook` / `s3` / `file`），无法实现“同时推送至平台 A Webhook 与审计 S3，以及按需将 Summary 推送至平台 B”。
- `StreamOnly` 模式下不落盘 etcd 账本，当外部 Sink 长时间不可用导致内存有界导出队列（`--export-queue-size`）溢出时，记录会被丢弃并仅递增 `metering_export_dropped_total`，对严格无损场景存在风险。

##### 2. API 设计（向后兼容）
在 `ExportSpec` 中新增可选字段 `Sinks []NamedExportSinkSpec`（保留原有 `Webhook` / `S3` / `File` 快捷字段，控制器内部统一归并为 `[]NamedExportSinkSpec`）：

```go
type NamedExportSinkSpec struct {
    // Name 唯一标识该 Sink，写入 status.exportedSinks 与监控标签（长度 1~63）。
    Name string `json:"name"`
    // RecordTypes 可选过滤：["ResourceUsage"]、["ResourceUsageSummary"]，空表示遵循顶层规则。
    RecordTypes []string `json:"recordTypes,omitempty"`
    // Webhook / S3 / File / OTLP / Kafka 五选一（通过 CRD CEL 校验有且仅有一个非空）。
    Webhook *WebhookSinkSpec `json:"webhook,omitempty"`
    S3      *S3SinkSpec      `json:"s3,omitempty"`
    File    *FileSinkSpec    `json:"file,omitempty"`
}
```

##### 3. 本地磁盘缓冲（Spillover WAL）设计
- 仅在控制器显式配置 `--export-spill-dir` 与 `--export-spill-max-bytes`（默认 `0` 关闭，生产推荐 `1GiB`~`4GiB`）时启用。
- 基于 Go 1.24 `os.Root` 沙箱打开缓冲目录，防止符号链接穿越；采用定长分片滚动文件（如每段 `16MiB`，头含 CRC32 校验）。
- 当内存队列水位超过 80% 或 Sink 连续失败进入退避时，溢出的微批以二进制/gzip-JSONL 写入 WAL；后台独立 Replay 协程在 Sink 恢复后按 FIFO 顺序回放并删除已确认段；达到 `--export-spill-max-bytes` 上限时触发告警指标 `metering_export_spill_dropped_total` 并按策略丢弃最旧段，避免打满节点磁盘。

##### 4. 验收标准
- CEL 校验确保 `sinks[].name` 在同一 `ResourceMeter` 内唯一且每个元素有且仅有一个 Sink 类型；
- 故障注入测试：模拟 Webhook 宕机 5 分钟并产生 50,000 条 `StreamOnly` 记录，恢复后 100% 补发成功且不重复丢数。

---

#### F7：流式消息与标准化观测 Sink（OTLP/HTTP、Kafka）（P1）

##### 1. 现状与痛点
- 大中型企业在计量数据接入层通常以 Kafka 作为统一消息总线，或在 OpenTelemetry 体系下通过 OTLP Collector 统一路由与脱敏。当前仅支持 Webhook / S3 / File，接入上述系统需要额外搭建桥接服务。

##### 2. API 与实现设计
- **OTLP/HTTP Sink（优先）**：
  - 复用 `pkg/exporter/egress.go` 现有 SSRF 拨号校验、TLS 与 `SecretRef`（仅控制器 Namespace）机制，将每条 `ExportRecord` 编码为标准 OTLP Logs (`ExportLogsServiceRequest` JSON/Protobuf) 批量发送，零新增重型依赖。
  - 资源属性（`resource.attributes`）携带 `k8s.cluster.name`、`k8s.namespace.name`、`metering.meter.name`，日志体与属性携带无损 `usageSeconds` 与 `dimensions`。
- **Kafka Sink（可选）**：
  - 选用纯 Go 零 CGO 客户端（如 `github.com/twmb/franz-go`），支持 SASL/PLAIN、SASL/SCRAM-SHA-256/512 与 TLS（凭据仅来自控制器 Namespace 的 `SecretRef`）。
  - 消息 Key 固定为 `<cluster>/<namespace>`（保证单租户窗口事件在 Partition 内有序），Header 注入 `x-metering-record-uid` 供下游幂等去重；Broker 地址同样受出口策略约束。

##### 3. 验收标准
- 新增 Sink 与现有 SSRF / 凭据安全测试套件（`pkg/exporter/security_test.go`）全面集成；
- `ClusterRole` 权限零新增，凭据仅从控制器 Namespace 读取。

---

### 领域二：计量覆盖面与云原生 / AI 算力场景增强

---

#### F4：AI 算力与云原生内置维度增强 + 扩展资源过滤（P0）

##### 1. 现状与痛点
- 当前 `DimensionExtractorSpec.BuiltinFields` 仅支持 `priorityClassName`、`runtimeClassName`、`qosClass`、`nodeName` 四项。
- 在 AI 算力与多云集群中，租户与下游几乎必然需要按**可用区（Zone）**、**节点机型（InstanceType）**、**竞价/按量类型**、**调度器（`schedulerName`，如 Volcano / Kueue / YuniKorn）**以及 **GPU 型号 / MIG 规格**区分用量。目前用户需手动逐一配置多个 `nodeLabels` 且不同云厂商标签不统一。
- 此外，某些集群插件会在 Pod 上注入非计量用途的虚拟扩展资源（如 `hugepages-2Mi`、网络端口限额或调度占位资源），目前缺少按规则排除特定扩展资源的能力。

##### 2. API 设计
1. **扩展 `BuiltinFields` 白名单**（严格限定 K8s 标准字段与 `kubernetes.io/*` 标准拓扑标签，绝不硬编码云厂商私有业务标签）：
   - Pod 内置新增：`schedulerName`、`serviceAccountName`、`podIPFamily`（可选）。
   - Node 标准拓扑快捷内置（自动从 Pod 调度节点或被计量 Node 提取）：
     - `topologyZone`（`topology.kubernetes.io/zone`）
     - `topologyRegion`（`topology.kubernetes.io/region`）
     - `instanceType`（`node.kubernetes.io/instance-type`）
     - `arch`（`kubernetes.io/arch`）
   - DRA 增强内置：`draDeviceClasses`（逗号分隔的已分配 `DeviceClassName` 列表）。
2. **扩展 `PodMeteringPolicy.ResourceFilter`**（可选）：
   ```go
   type ResourceFilterSpec struct {
       // IncludePrefixes 非空时仅计量匹配前缀或精确名称的资源（如 ["cpu", "memory", "nvidia.com/"]）。
       IncludePrefixes []string `json:"includePrefixes,omitempty"`
       // ExcludePrefixes 排除匹配前缀或精确名称的资源（如 ["hugepages-", "example.com/dummy"]）。
       ExcludePrefixes []string `json:"excludePrefixes,omitempty"`
   }
   ```

##### 3. 实现路径
- 更新 `pkg/metering/cache.go` 的白名单投影逻辑：当 `BuiltinFields` 包含 `topologyZone` / `topologyRegion` / `instanceType` / `arch` 时，自动将对应 `node.Labels` 键纳入 Node Informer 保留白名单，保持零多余内存驻留。
- 在 `pkg/metering/resources.go` 的 `EffectivePodRequestsWithPolicy` 末尾应用 `ResourceFilterSpec`，过滤后若资源列表为空则不创建空槽位。

##### 4. 验收标准
- 单元测试覆盖各类扩展资源过滤（含 MIG `nvidia.com/mig-*`、vGPU、DRA 场景）与白名单缓存投影；
- 同步更新 `docs/crd.md` 并通过 `make verify-consistency`。

---

#### F5：Rollup 按维度分组聚合（`groupByDimensions`）（P1）

##### 1. 现状与痛点
- 当前 `RollupSpec.GroupBy` 仅支持 `Workload` 与 `ResourceKind`（`api/v1alpha1/resourcemeter_types.go`）。
- 在大规模集群启用 `ledgerMode: SummaryOnly` 时，如果同一 Namespace 下的训练任务同时调度在 A100 与 H100 节点上，或者 PVC 混合使用了 `ssd-nvme` 与 `hdd-standard` 两种 StorageClass，仅按 `Workload` 汇总会把不同规格的 GPU·秒或存储字节·秒混在一起，下游无法区分。

##### 2. API 设计
在 `RollupSpec` 中新增 `GroupByDimensions`：

```go
type RollupSpec struct {
    // ... 现有字段 ...
    // GroupByDimensions 额外按指定维度键的值进行分组聚合（如 ["instanceType", "storageClassName"]）。
    // 为防止基数爆炸，最多允许 4 个键。
    // +optional
    // +kubebuilder:validation:MaxItems=4
    // +listType=set
    GroupByDimensions []string `json:"groupByDimensions,omitempty"`
}
```

- **确定性命名与分组键**：`ResourceUsageSummary` 的分组哈希（用于生成唯一 CR 名称）由 `(meter, namespace, rollupWindowStart, workloadRef?, resourceKind?, sorted(groupByDimensions kv))` 经 FNV-1a/SHA-256 截断生成，确保同一分组在多次窗口封账时严格命中同一个 `ResourceUsageSummary` 并幂等累加。
- **高基数熔断保护**：单 Namespace 单汇总窗口下，不同维度分组数超过上限（默认 `500`，可通过命令行参数 `--max-summary-groups-per-ns` 配置）时，超出的分组自动归入 `_overflow` 桶并递增指标 `metering_rollup_cardinality_overflow_total`，防止误将高基数维度（如 `nodeName`）放入 `groupByDimensions` 撑爆 etcd。

##### 3. 验收标准
- `ResourceUsageSummary` 中 `spec.groupByDimensions` 不可变（CEL 校验），且 `status.dimensions` 必然包含所有分组维度键值对；
- 属性测试验证：无论按何种 `groupByDimensions` 拆分，同一 Namespace 同一窗口内所有 Summary 的资源·秒总和严格等于原始封账明细总和（能量守恒）。

---

#### F8：Gateway API (`Gateway`) 按需计量适配器（P1）

##### 1. 现状与痛点
- Kubernetes 社区正全面向 Gateway API（`gateway.networking.k8s.io/v1`）迁移，多租户平台中租户自建 `Gateway` 对应底层云厂商 L4/L7 负载均衡器实例，但目前仅计量传统 `Service (type: LoadBalancer)`。

##### 2. API 与实现设计
- 扩展 `MeteredResourceKind` 枚举，新增 `Gateway`。
- **零启动耦合懒加载**：完全复用 `VolumeSnapshot` 的按需动态发现机制（不强依赖 `gateway.networking.k8s.io` CRD，默认 Helm `rbac.features.gatewayApi=false`，安装 Gateway API CRD 且开启特性开关后生效）。
- **计量规则**：
  - 起算条件：`Gateway` 存在 `status.addresses` 非空或 `Programmed=True` Condition；
  - 计量资源：`gateway.networking.k8s.io/gateway: 1`（单位 `unit-seconds`）；
  - 自动内置维度：`gatewayClassName`（来自 `spec.gatewayClassName`）。
- 实现标准 `ResourceAdapter` 接口，注册至 `internal/controller` 统一事件管线，零复制代码。

##### 3. 验收标准
- 未安装 Gateway API CRD 的集群下启动零报错、零额外权限；
- envtest 测试覆盖 `Gateway` 创建、未就绪（不计量）、就绪（起算）、删除（立即封账）。

---

### 领域三：可信对账与数据治理

---

#### F3：窗口封账对账回执（Window Manifest）与完整性校验和（P0）

##### 1. 现状与痛点
- 集群内账本有 CEL 与 `ValidatingAdmissionPolicy` 防篡改，但数据导出至 S3 / Webhook / File 后，下游消费方无法确定：“某个集群、某个分片、某个 UTC 窗口（例如 `2026-05-01T10:00Z ~ 11:00Z`）的所有数据是否已经全部到齐？总资源·秒是否与集群侧一致？”。
- 在 `StreamOnly` 或多分片部署下，缺少窗口级水位线与对账摘要（Manifest）会导致下游批处理任务不知道何时可以安全触发 T+1 结算/报表。

##### 2. 设计方案
当某分片在某 `ResourceMeter` 上完成一个 UTC 窗口的**全部封账与导出确认**（即 `settledWindowEnd` 推进过该窗口且本窗口无待重试导出项）时，生成一条确定性 **Window Manifest** 记录：

```json
{
  "manifestVersion": "v1alpha1",
  "clusterName": "prod-us-east",
  "meterRef": "cluster-default",
  "shardIndex": 0,
  "shardTotal": 4,
  "windowStart": "2026-05-01T10:00:00Z",
  "windowEnd": "2026-05-01T11:00:00Z",
  "recordCount": 18420,
  "totals": {
    "cpu": 66312000000,
    "memory": 141733920768000,
    "nvidia.com/gpu": 14400
  },
  "saturatedCount": 0,
  "batchHashes": ["sha256:..."],
  "generatedAt": "2026-05-01T11:00:12Z"
}
```

- **投递位置**：
  - S3 Sink：写入 `<prefix>/_manifests/cluster=<cluster>/meter=<meter>/date=YYYY-MM-DD/hour=HH/shard-<index>-of-<total>.json`；
  - File Sink：写入 `<directory>/_manifests/...`；
  - Webhook Sink：当 `export.emitWindowManifest: true` 时以独立事件类型 `dev.scclabs.metering.window.manifest.v1` 推送。
- **开关控制**：在 `ExportSpec` 中增加 `EmitWindowManifest bool`（默认 `false` 保持向后兼容，推荐生产开启）。

##### 3. 验收标准
- 下游读取全部 `shard-0..S-1` 的 Manifest 即可确认窗口完整性，并核验 `sum(records.usage) == manifest.totals`；
- 故障恢复测试：导出重试延迟完成后仍能补发准确的 Manifest，不会在存在未导出记录时提前宣称窗口完结。

---

#### F9：策略预演模式（`DryRun` / Shadow Metering）（P1）

##### 1. 现状与痛点
- 管理员在生产集群新增 `ResourceMeter` 或修改选择器、维度规则时，若选择器过宽（例如误匹配数万短生命周期 Job Pod）或维度基数过高，可能瞬间制造大量 etcd 写入或污染外部导出流。

##### 2. API 与实现设计
- 在 `ResourceMeterSpec` 中新增可选字段 `DryRun bool`（默认 `false`）。
- 当 `spec.dryRun == true` 时：
  - 内存槽位引擎正常运行，完整执行资源筛选、配额计算、Workload 溯源、维度提取与窗口封账统计；
  - **严格阻断**一切 `ResourceUsage` / `ResourceUsageSummary` 的 etcd 持久化写入与外部 Sink 导出；
  - 在 `ResourceMeter.status` 中持续更新 `observedNamespaces`、`observedResources`、`overlappingMeters`，并在 Condition 中写入 `DryRun=True`；
  - Prometheus 暴露带 `dry_run="true"` 标签的预估指标（或独立 `metering_dryrun_estimated_records_total`），方便管理员在 Grafana 中评估真实流量后再切换 `dryRun: false`。

##### 3. 验收标准
- envtest 验证：`dryRun: true` 期间集群内零 `ResourceUsage` / `ResourceUsageSummary` 创建、Mock Sink 零调用，且 `status` 与预估指标准确反映匹配规模。

---

### 领域四：CLI 运维体验与规模化弹性

---

#### F6：`kubectl-metering` 诊断与审计子命令（`status` / `explain` / `audit`）（P1）

##### 1. 现状与痛点
- `kubectl-metering` 目前只有 `query` 与 `export`，面向“查数”，缺乏面向平台运维的“排障与审计”工具。排查“为什么某 Pod 没被计量”或“为什么导出积压”时操作繁琐。

##### 2. 新增子命令设计（保持零重依赖，纯 `client-go` REST）

1. **`kubectl-metering status`**：
   - 拉取所有 `ResourceMeter`，以表格/JSON 输出：策略名、`ledgerMode`、`paused`/`dryRun`、各分片 `settledWindowEnd` 与当前 UTC 时间的延迟（Lag）、`OverlapDetected` 告警、匹配 Namespace/资源总数，以及（可选 `--check-export`）统计当前集群内 `window-closed=true,exported=false` 的积压数量。
2. **`kubectl-metering explain <kind>/<name> -n <namespace>`**（例如 `kubectl-metering explain pod/train-0 -n team-a`）：
   - 读取目标对象、所在 Namespace、所属 Node 与所有 `ResourceMeter`；
   - 本地复用 `pkg/metering` 的纯函数逻辑（零副作用、只读权限），清晰打印：
     - 匹配/未匹配每个 `ResourceMeter` 的具体原因（如受保护 Namespace、标签不匹配、`resourceTypes` 未包含）；
     - 起算状态（如 Pod 是否已调度/运行、PVC 是否 `Bound`）；
     - 提取出的有效配额（含 KEP-753 / KEP-2837 / Overhead / DRA 明细）；
     - 递归解析出的根 `workloadRef`；
     - 最终提取出的 `dimensions` 键值。
3. **`kubectl-metering audit [-n <ns> | -A] --from 24h`**：
   - 分页扫描指定时间范围内的已封账账本，自动检查并报告四类异常：
     - **窗口断层**：同一长生命周期资源在连续 UTC 窗口中存在缺失；
     - **导出滞留**：已封账超过阈值仍 `exported=false` 的记录与最近错误摘要；
     - **算术饱和**：存在饱和标记/钳制值的异常记录；
     - **策略重叠**：同一 `(namespace, resourceUID, windowStart)` 被多个 `ResourceMeter` 重复计量。

##### 3. 验收标准
- 保持 `cmd/kubectl-metering` 二进制不引入 `controller-runtime`，完全复用 `pkg/metering` 纯函数；
- 为每个子命令提供基于 fake REST server 的完整单测覆盖（`pkg/cli/server_test.go` 风格）。

---

#### F10：可选实际峰值伴生观测（`observedPeak`）与分片均衡度指标（P2）

##### 1. 现状与痛点
- **Requests vs 实际用量视角**：虽然计量主账本必须基于 `requests` 保持确定性无损，但平台容量治理团队经常希望在同一个账本中附带观察“窗口内实际 CPU/Memory 峰值”，用于评估资源申请虚高（Over-provisioning）。
- **分片热点与安全扩缩容**：按 `fnv1a64(ns) % S` 分片时，如果某超大租户 Namespace 承载了集群 50% 的 Pod，单分片会出现内存与封账耗时倾斜；同时运维调整 `--shard-total` 时缺乏可观测依据。

##### 2. 设计方案
1. **可选实际峰值伴生观测（默认关闭，严格解耦）**：
   - 通过独立接口 `PeakMetricsProvider` 按需查询 `metrics.k8s.io/v1beta1`（PodMetrics），仅在显式开启 `--enable-peak-usage-observation` 且集群存在 Metrics Server 时按低频（如 `--peak-sample-interval=60s`）更新槽位中的 `peakCPU` / `peakMemory` 两个整型字段（保持槽位定长无指针）。
   - 封账时写入 `ResourceUsage.status.observedPeak`（可选字段），**严禁参与资源·秒积分**，Metrics Server 不可用时静默降级、不影响主计量链路。
2. **分片均衡度观测指标**：
   - 暴露 `metering_shard_active_slots{cluster, shard}`、`metering_shard_top_namespace_ratio{cluster, shard}`（最大单 Namespace 占本分片槽位比例）与 `metering_shard_seal_lag_seconds{cluster, shard}`；
   - 在 `docs/deployment.md` 中补充基于 `spec.paused` 窗口边界切换的**无损分片扩缩容标准运维手册（Runbook）**。

##### 3. 验收标准
- 关闭开关时零额外 API 请求、零内存增长、零 RBAC 需求；
- 开启开关且 Metrics Server 宕机时主计量引擎 100% 正常工作。

---

## 四、一致性门禁、兼容性与测试策略

### 4.1 API 与向后兼容性保证
- 所有 CRD 变更严格遵守 `v1alpha1` 向后兼容原则：
  - 新增字段全部为 `+optional`，缺失时保持与当前版本完全一致的默认行为；
  - `ExportSpec.Sinks` 与原有 `Webhook`/`S3`/`File` 长期共存，内部统一规范化；
  - `ResourceUsage` / `ResourceUsageSummary` 现有 CEL 不可变与单调校验规则不被弱化。

### 4.2 强制验证与一致性门禁
每项功能合并前必须全部通过以下命令：

```bash
# 1. 重新生成 CRD、RBAC、DeepCopy 并同步 Chart / dist/install.yaml
make manifests generate sync-manifests

# 2. 全量单元测试与 envtest 集成测试（开启竞态检测）
go test -race ./...

# 3. 代码规范检查
make lint

# 4. 代码 / 文档 / Chart / CRD 一致性门禁（必须零 diff）
make verify-consistency

# 5. Helm Chart 校验与模板渲染
make helm-lint helm-template
```

### 4.3 性能与安全回归基线
- **性能回归**：`pkg/metering` 核心槽位积分 Benchmark 维持 `0 B/op, 0 allocs/op`；新增 Parquet 编码、多 Sink 路由与维度分组不得使单分片 10,000 Pod 封账耗时退化超过 20%。
- **安全回归**：所有新增 Sink（OTLP/HTTP、Kafka）与 Spillover WAL 必须补齐 SSRF 阻断、符号链接逃逸防护、凭据脱敏日志与越权 Secret 读取拦截测试。
- **能量守恒属性测试**：F5（维度分组 Rollup）与 F3（Window Manifest）必须通过随机事件序列的能量守恒校验：$\sum \text{Summary} = \sum \text{Detail} = \text{Manifest.Totals}$。

---

## 五、分阶段实施路线图

### Phase 1（P0 — 生产数据湖与 AI 算力刚需，建议 2~3 周）
- **交付项**：
  - **F4**：AI 算力与云原生内置维度增强 + `PodMeteringPolicy.resourceFilter`；
  - **F1**：Parquet / CSV 列式导出格式（S3 / File / CLI）；
  - **F3**：Window Manifest 窗口封账对账回执；
  - **F2**：多 Sink 列表（`export.sinks[]`）与 `StreamOnly` 本地 Spillover WAL。
- **出口条件**：S3 Parquet + Manifest 端到端接入 DuckDB/ClickHouse 验证通过；`StreamOnly` 断网故障注入零丢数；`make verify-consistency` 全绿。

### Phase 2（P1 — 多维汇总、运维自检与生态扩展，建议 3~4 周）
- **交付项**：
  - **F5**：Rollup 按维度分组（`groupByDimensions`）+ 高基数熔断保护；
  - **F6**：`kubectl-metering` 新增 `status` / `explain` / `audit` 运维子命令；
  - **F9**：`ResourceMeter` `dryRun` 策略预演模式；
  - **F8**：Gateway API (`Gateway`) 按需懒加载适配器；
  - **F7**：OTLP/HTTP 与 Kafka Sink。
- **出口条件**：`SummaryOnly` + `groupByDimensions` 在 10k Pod 压测下满足能量守恒与低 etcd 写入；`kubectl-metering explain` 覆盖全部 7 类计量资源。

### Phase 3（P2 — 深度观测与规模弹性，按需推进）
- **交付项**：
  - **F10**：可选 `observedPeak` 实际峰值伴生观测 + 分片均衡度指标与平滑扩缩容 Runbook。
- **出口条件**：默认关闭时零性能与权限开销；完成分片扩缩容演练验证。
