# Metering 项目演进与简化实施方案

> **审计基线**：`v0.7.0`（commit `cc8a3b1` · Go 1.26 / 实测工具链 `go1.27.1 darwin/arm64`）  
> **设计红线**：只计量不计费 · 以 Namespace 为租户隔离边界 · 严禁业务资源 Finalizer · 窗口内零 etcd 写入 · 最小权限与零信任安全 · 代码/文档/Chart/CRD 自动门禁一致

本文档基于对 `scclabs/metering` `v0.7.0` 主干全量源码（26,653 LOC）、`go.mod` 传递依赖、公开 CRD/CLI/Prometheus 接口、Helm Chart、Kustomize 清单（含 `dist/install.yaml`）、CI/Release 流水线与全部现有文档的逐行审计及实测基准编写，作为下一阶段（`v0.8.0`～`v1.0.0`）演进与简化改造的权威实施方案。

---

## 0. `v0.7.0` 现状实测基线

在 Apple M1 Pro（`darwin/arm64`）上对 `cc8a3b1` 实测得到以下基线（替代前版规划中的估算值）：

| 观测维度 | `v0.7.0`（`cc8a3b1`）实测结果 | 根因说明 |
|---|---|---|
| `manager` 体积（`-trimpath -ldflags="-s -w"`） | **`59 MiB`**（1,175 个传递包） | `cmd/main.go` 注册全量 `clientgoscheme`（20+ 无关 K8s API Group）+ `parquet-go` + `franz-go` |
| `kubectl-metering` 体积（strip 后） | **`19 MiB`**（431 个传递包） | 仍无条件链接 `pkg/exporter/parquet`（55+ 包含 `go-geom`/`brotli`/`lz4`）及 `pkg/exporter` 全部服务端 Sink/WAL/SSRF |
| `pkg/exporter` 传递依赖数 | **`279` 个包**（非纯标准库） | 混装 K8s CRD 转换（`api/v1alpha1`/`corev1`）、服务端 Sink、WAL 与纯模型编码 |
| `BenchmarkSlotEngineSingleEvent` | **`60.79 ns/op`**，`0 B/op`，`0 allocs/op` | 较 `v0.6.0`（`31.52 ns/op`）退化 2×：非标准 UUID 路径每次触发 `sha256.Sum256` |
| `BenchmarkSlotEngineIntegrate10000` | **`129.1 µs/op`**，`0 B/op`，`0 allocs/op` | 积分热路径无分配，但全局单 `Engine.mu` 与高水位全量扫描限制多核扩展 |
| `BenchmarkSlotEngineMemory100kPods` | **`21.15 MiB`**，`95.57 MB/op`，`659,880 allocs/op` | `slotMeta` 含 3 个指针（64 B）、`e.slots` 只增不缩、UUID/名称驻留分配未收敛 |
| `BenchmarkBatchExporter10000Records` | **`392,860 records/s`**，`5.40 MB/op`，`324 allocs/op` | 批编码缓冲未复用、`SortFunc` 字符串拼接、`OTLPSink` 仍用反射 `json.Marshal` |
| 单集群实际规模上限（当前架构） | `PerResourceOnSeal` **1万～2万资源**；`StreamOnly` 单分片 **5万～10万资源**，16～32 分片受限于 APIServer 扇出与状态 409 风暴 | 见第三章瓶颈与容量推导 |

---

## 一、 增删评估

### 1.1 建议补齐的常见核心功能（严守“只计量、不计费”边界）

| 编号 | 建议补齐功能 | 场景理由（多租户 K8s / AI 算力集群） | ROI | 复杂度 | 优先级 |
|---|---|---|---|---|---|
| **ADD-01** | **全网络 Sink 自定义 CA 证书束与 mTLS（`caSecretRef`/`tlsSecretRef`）+ 凭据动态轮转** | 企业集群内 MinIO/Ceph RGW、Kafka、OTLP Collector、Webhook 普遍采用私有 CA；当前 `S3Sink` 硬编码 `insecureSkipVerify=false`（`pkg/exporter/convert.go:399`）且不支持自定义 CA，导致内网 HTTPS 对象存储无法接入。同时当前所有 Sink 在构建时一次性快照 `Credentials`（`meter_controller.go:138`），30s `secretCache` 形同虚设，Secret 轮换与 AWS STS 短期 `sessionToken` 必然 401/403。 | **极高** | 低～中 | **P0** |
| **ADD-02** | **按 Sink 隔离的并发导出 Worker + 指数退避 + 逐 Sink Manifest 进度追踪** | 当前单协程 `runExportFlusher`（`internal/controller/ledger.go:475-571`）跨全部 Meter 与 Sink 串行发送，任意一个慢/不可达 Webhook 会阻塞同集群健康 S3/Kafka 导出；`deliverManifest`（`ledger.go:625-650`）不记录逐 Sink 完成态，部分失败重试会向已成功 Sink 重复发回执。 | **极高** | 中 | **P0** |
| **ADD-03** | **Spillover WAL 两阶段 `Peek/Ack` 语义 + Helm PVC 持久化支持** | 当前 `SpilloverWAL.PopOldest`（`pkg/exporter/spill.go:192`）在导出成功前即删除 `.wal` 段，且 Helm 仅提供 `emptyDir`（`charts/metering/templates/manager/manager.yaml:33-36`），Pod 崩溃或驱逐即丢失 `StreamOnly` 溢出数据。需补齐 `PeekOldest`/`Ack` 两阶段确认及 `manager.export.spillover.persistence.*`（Deployment PVC / StatefulSet `volumeClaimTemplates`）。 | **高** | 低 | **P0** |
| **ADD-04** | **S3 无静态密钥身份认证（Projected SA Token / `AssumeRoleWithWebIdentity`）** | EKS/GKE/ACK/MinIO STS 生产环境普遍禁止长期 AK/SK Secret；仅需 ~100 行纯 Go 标准库 HTTP/XML STS 交换即可保持零 SDK 设计，消除静态云密钥泄露面。 | **高** | 中 | **P1** |
| **ADD-05** | **OTLP Logs 富属性补齐 + 字节上限分片** | 当前 `pkg/exporter/otlp.go:147-164` 仅将 CPU/Mem/PVC Storage 提升为 OTLP Attribute，缺失 `extendedSeconds`（GPU/RDMA/DRA/LB/Gateway）、`ephemeralStorage`、`snapshotStorage`、`resourceRef`、`workloadRef` 与 `dimensions`，迫使下游 ClickHouse/Loki 正则解析 JSON Body；且按 10,000 条固定分块无字节上限，易超 Collector 单包限额。 | **高** | 低 | **P1** |
| **ADD-06** | **`VolumeSnapshot`/`Gateway` 精准起算（接入 `FirstSeen`）+ AI 批调度/DRA 维度增强** | 当前 `buildVolumeSnapshot`（`pkg/metering/resources.go:626`）与 `buildGateway`（`internal/controller/resource_controller.go:743`）直接用 `CreationTimestamp`，错误回补上传/未就绪耗时；此外 AI 集群常需提取 DRA 设备属性（如 GPU 型号/MIG 分区）与常见队列标签（通过声明式 `dimensions` 预设而非硬编码私有字段）。 | **中高** | 低～中 | **P1** |
| **ADD-07** | **`kubectl-metering` 诊断与审计闭环 + 可选 `noparquet` 构建标签** | ① 修复前置 `--kubeconfig`/`--context` 被清空及 `--kind gw` 失效；② 补齐 `audit` 承诺但未实现的导出积压检查（涵盖 Usage 与 Summary）与离线 Manifest 对账校验；③ `explain` 补齐 `WorkloadResolver` 溯源、DRA `ResourceClaim`、`loadBalancerClass`；④ `status --check-export` 改用 `PartialObjectMetadata` 并覆盖 `ResourceUsageSummary`；⑤ 为极简 CLI 提供 `-tags noparquet` 编译选项，剥离 ~55 个传递包。 | **高** | 低～中 | **P1** |
| **ADD-08** | **CI 自动化质量门禁、CLI 发布产物与真实功能型 E2E 测试** | 当前 `.github/workflows/` 仅有 `release.yml`，缺乏 PR 级 `ci.yml`（未自动跑 `make verify-consistency`/`go test -race`/`make lint`/`helm-lint`）；`release.yml` 未发布多架构 `kubectl-metering` 二进制且未将发布版本号写入 `dist/install.yaml`；`test/e2e/e2e_test.go` 仅含脚手架且安装已废弃的 `cert-manager`。需补齐完整 CI 与覆盖 Pod/PVC 封账、VAP 防篡改拦截的真实 E2E。 | **极高** | 中 | **P1** |

---

### 1.2 建议移除的冗余功能、历史遗留设计与死代码

| 编号 | 清理类别 | 精确位置 | 现状问题 | 清理动作 |
|---|---|---|---|---|
| **REM-01** | **零调用死代码** | `pkg/metering/cache.go:131-146`（`AnnotationWhitelistCovers`）<br>`pkg/metering/resources.go:314-326`（`ResourceListsEqual`）<br>`pkg/metering/window.go:278-287`（`cloneResourceList`）及 `cache.go:225,228-229,238-239,372,406,452`（全部 `clone bool` 分支）<br>`pkg/exporter/record.go:35`（`type ExportFormat = string`）<br>`pkg/exporter/spill.go:102-109`（`SpilloverWAL.Dropped()`）<br>`pkg/exporter/parquet/parquet.go:92,126`（只写不读字段 `StreamWriter.written`）<br>`pkg/exporter/s3.go:381-402`（`awsCanonicalQuery`） | 全仓生产代码与测试均无有效引用，或参数恒为常量（`clone=false`、PUT 无 query string），徒增维护面与认知噪音。 | 直接删除；`WindowManifest.SaturatedCount`（`pkg/exporter/manifest.go:50`）要么在 `ManifestAccumulator` 中真实统计、要么删除该死字段。 |
| **REM-02** | **仅测试使用的历史冗余包装** | `pkg/metering/engine.go:587,737`（`Has`、`RecordPeak`）<br>`pkg/metering/ledger.go:224-228`（`NewRollupContribution`）<br>`pkg/metering/resources.go:51,350,534`（`EffectivePodRequests`、`PodLifecycle`、`PVCLifecycle`）<br>`pkg/metering/workload.go:106-115`（`Resolve`）<br>`pkg/exporter/record.go:214-276`（`FormatBatch`）<br>`pkg/exporter/manifest.go:137-148`（`BuildWindowManifest`） | 均已被 `*WithPolicy` / `*WithShard` / `*ByName` / `*WithMetadata` / `encodeSegments` / `ManifestAccumulator` 取代，生产零调用。 | 将对应单测迁移至主 API 后删除冗余包装，收敛公开函数面。 |
| **REM-03** | **废弃 E2E 与 Kustomize 残留** | `test/e2e/e2e_suite_test.go:37-38,66-119`<br>`test/utils/utils.go:30-32,62-134,178-226`<br>`config/crd/kustomizeconfig.yaml:1-12` | `cert-manager` 已在 `v0.7.0` 移除（`docs/deployment.md:153`），但 E2E 仍每次安装/卸载 `cert-manager v1.21.1`；项目无 Conversion Webhook，`kustomizeconfig.yaml` 已注释闲置。 | 删除 `cert-manager` 脚手架与 `config/crd/kustomizeconfig.yaml`。 |
| **REM-04** | **重复实现与薄透传层** | `pkg/metering/ledger.go:161-180`（重复 `CompileLabelSelector`/`MatchNamespace`）<br>`pkg/cli/columns.go:110-149`（重复 `SatAdd`/`addUsage` 与 `EscapeCSVCell` 透传）<br>`pkg/cli/ops.go:524-543` vs `filter.go:166-183`（双份 `canonicalKind`）<br>`pkg/exporter/s3.go:89-91,107-116,179-185` vs `file.go:78-80,98-105,167-173`（重复排序/格式分发）<br>`pkg/cli/ops.go:392`（重复创建 `newCoreRESTClient`） | 同一逻辑多处拷贝已引发漂移（如 `filter.go` 漏 `Gateway`、`ops.go` 漏 `loadBalancerClass`）。 | 提炼唯一真源并删去重复函数与无意义透传包装。 |
| **REM-05** | **不可达/冗余控制面分支** | `internal/controller/meter_controller.go:84-90`（`windowDuration` 变长重建分支）<br>`pkg/metering/engine.go:563`（冗余 `s.setMark`）<br>`pkg/metering/uid.go:68`（冗余 `bad != 0xff`）<br>`pkg/metering/window.go:151-202`（恒传 `len(s)` 的 `limit` 参数）<br>`cmd/main.go:307-341` vs `resource_controller.go:113-129`（双重 CRD Discovery） | `windowDuration` 已被 CRD CEL 锁死不可变；双份 CRD 探测机制不一致可能导致缓存未压缩却被 Watch。 | 移除不可达分支与冗余参数；启动期只做一次统一 Discovery 并注入 `Metering`。 |
| **REM-06** | **遗留双轨配置与历史规划退场** | `api/v1alpha1/resourcemeter_types.go:463-486`（顶层 5 个已标记 Deprecated 单 Sink 字段）<br>`config/samples/kustomization.yaml:2-8`（同时 apply 6 个重叠策略） | 顶层单 Sink 字段使 CRD OpenAPI 膨胀 ~400 行且带来同名冲突复杂度；`samples/kustomization.yaml` 直接 apply 会触发全员 `OverlapDetected`。 | 规划在 `v1beta1` 正式移除顶层单 Sink 字段（`v1alpha1` 保持兼容并在 `v0.8.0` 将 `config/samples/` 全部迁移至 `sinks[]`、补齐 `StreamOnly`/OTLP/Kafka/Manifest 示例且消除示例重叠）；用本文档替换已过时的 `v0.6.0` 规划内容。 |

---

## 二、 解耦与简化

### 2.1 依赖剥离与极简模块边界重构路径

当前实测最突出的耦合集中在三处：
1. **`pkg/exporter` 仍是“大单体”**（279 传递包）：把纯记录/编码、K8s CRD 转换、服务端 Sink/SigV4/OTLP/SSRF/WAL 全部塞在同一个包中，导致 `kubectl-metering` 被迫打包全部服务端投递代码与安全策略。
2. **`pkg/cli/export.go:30` 硬导入 `pkg/exporter/parquet`**：将 `parquet-go` 及 55+ 个传递包（含 `twpayne/go-geom`、`andybalholm/brotli`、`pierrec/lz4`、`klauspost/compress`）无条件编进 CLI，使 `kubectl-metering` 体积停留在 `19 MiB`。
3. **`cmd/main.go:35,60` 注册全量 `clientgoscheme`**：引入 20+ 个控制器完全不使用的 K8s API Group，拖累 `manager` 体积至 `59 MiB`。

#### 目标极简模块拓扑

```text
api/v1alpha1                       (仅 k8s.io/api/core/v1 + apimachinery)
    ▲
    ├── pkg/metering               (纯计量计算核心：仅 stdlib + core/v1 + apimachinery；零 controller-runtime / prometheus)
    │     └── pkg/metering/prommetrics   (控制器专用惰性 Prometheus Collector + 统一标签脱敏与去重)
    │
    ├── pkg/exporter               (100% 纯 Go 标准库，零 K8s/第三方依赖！仅 ExportRecord、WindowManifest、零反射 JSON/CloudEvents/FOCUS/安全流式 CSV)
    │     ├── pkg/exporter/k8s           (ResourceUsage/Summary -> ExportRecord 适配，轻依赖 api/v1alpha1)
    │     ├── pkg/exporter/sinks         (服务端投递运行时：Sink/ManifestSink、Webhook、S3 SigV4/STS、File os.Root、OTLP、SpilloverWAL、Egress SSRF、动态 SecretResolver)
    │     ├── pkg/exporter/parquet       (可选列式编码插件：parquet-go，CLI 可通过 `-tags noparquet` 剔除)
    │     └── pkg/exporter/kafka         (可选流式插件：franz-go，仅 cmd/main.go 空白导入)
    │
    ├── pkg/cli                    (极简 CLI：stdlib flag + client-go/rest + pkg/metering + pkg/exporter + pkg/exporter/k8s [+ 可选 parquet])
    │
    └── internal/controller        (精简编排层：仅注册 corev1 + coordinationv1 + meteringv1alpha1，组装 Engine + Sinks + PromMetrics)
```

#### 具体重构步骤
1. **拆分 `pkg/exporter`（第 1 步，零行为破坏）**：
   - 将 `webhook.go`、`s3.go`、`file.go`、`otlp.go`、`egress.go`、`spill.go`、`sink.go`、`errors.go` 及 `convert.go` 中的 `BuildSinksFromExportSpec` / `secretCache` / `validateHeaders` 迁入 `pkg/exporter/sinks`。
   - 将 `FromResourceUsage*` 迁入 `pkg/exporter/k8s`（或保留在 `pkg/metering` 适配层），使 `pkg/exporter` 真正达成 **0 个非标准库导入（`go list -f '{{.Deps}}'` 仅含标准库）**，并在 `internal/consistency` 门禁 `(e)` 中强制验证。
   - 取消 `pkg/exporter/csv.go:51-61` 与 `pkg/exporter/sink.go:37-53` 的包级可变全局注册表，改由调用方显式注入 `ParquetEncoder` / `KafkaBuilder`（保留 `Register*` 仅作可选语法糖或在 `cmd/main.go` 显式装配）。
2. **统一 CSV 格式契约**：
   - 消除 `pkg/exporter/csv.go`（18 列 `snake_case` 展开无损长表、Unix ms）与 `pkg/cli/export.go`（21 列 `camelCase` 聚合浮点宽表、RFC3339）的静默冲突：
   - 方案：`pkg/exporter` 统一提供确定性、零反射流式 `CSVStreamWriter`（默认 RFC3339 UTC + 无损整数 `quantity_seconds` 展开长表，与 Parquet `FlattenedRow` Schema 100% 同构），CLI `--format csv` 默认使用该权威长表规范，另提供 `--format csv-wide`（或 `query -o csv`）面向人类报表宽表，并在文档与 `--help` 清晰区分。
3. **精简 `cmd/main.go` Scheme 与 Discovery**：
   - 将 `clientgoscheme.AddToScheme(scheme)` 替换为 `corev1.AddToScheme(scheme)` + `coordinationv1.AddToScheme(scheme)` + `meteringv1alpha1.AddToScheme(scheme)`，预计直接削减 `manager` 体积 `8～12 MiB` 与启动反射开销。
   - 合并 `cmd/main.go` 与 `internal/controller/resource_controller.go` 的两套 `VolumeSnapshot`/`Gateway` 探测逻辑为单一探测结果并透传，确保 Informer 压缩 Transform 与 Watch 开关严格一致。
4. **CLI 按需裁剪 `parquet-go`**：
   - 在 `pkg/cli` 中用 `export_parquet.go`（`!noparquet`）与 `export_noparquet.go`（`noparquet`）隔离 `parquet` 导入，日常发布默认版（支持 Parquet）与轻量版（`-tags noparquet`，剔除 55+ 包）。
5. **消除控制器内部冗余层**：
   - `pkg/metering/resources.go` 增加直接返回 `(Vec, []ExtEntry)` 的快速计算路径，避免热路径构造临时 `corev1.ResourceList` 再由 `RatesFor` 拆解。
   - `internal/controller/meter_controller.go:370-390` 将 10 次独立加锁调用收敛为一次 `Engine.Stats()` 快照；删除 `pkg/metering/ledger.go` 中重复的 Namespace 选择器与 `pkg/cli/ops.go` 重复的 `canonicalExplainKind`/`newCoreRESTClient`。

---

### 2.2 代码实现、接口设计、部署清单与文档不一致全量修正清单

审计共定位 **29 处** 现有代码、CRD、部署清单、CLI、看板与文档之间的明确不一致：

#### A. CRD / API 契约与实现不一致
| # | 位置 | 现状不一致 | 修正方案 |
|---|---|---|---|
| 1 | `api/v1alpha1/resourcemeter_types.go:432-436` + `pkg/exporter/sink.go:80-115` | `sinks[].recordTypes` 无 OpenAPI `enum`/CEL/运行时校验，拼写错误（如 `ResourceUsages`）静默丢弃全部记录却标 `exported=true` | 改为枚举 `ResourceUsage`/`ResourceUsageSummary`，增补 CRD CEL + 构建期校验 |
| 2 | `internal/controller/ledger.go:109,360,398` + `gc.go:254,390` | 仅配置 `sinks[].recordTypes: ["ResourceUsageSummary"]` 而不设顶层 `includeSummaries: true` 时导出 0 条汇总 | `ExportSpec.ExportsSummaries()` 统一检查 `IncludeSummaries \|\| 任一命名 Sink 允许 ResourceUsageSummary` |
| 3 | `pkg/exporter/convert.go:404-417` + `file.go:112` + `resourcemeter_types.go:303,328` | `S3Sink` 拒绝非 Parquet 的 `zstd`/`snappy`，但 `FileSink` 零校验并静默写成未压缩文件；CRD 均缺跨字段 CEL 校验 | `FileSink` 与 `S3Sink` 共享统一格式/压缩校验并补齐 CRD CEL 规则 |
| 4 | `api/v1alpha1/resourceusage_types.go:185` vs `docs/crd.md:268` | 文档宣称所有数值非负，但 `extendedSeconds` 值缺 `>= 0` CRD 校验 | 在 `UsageQuantities` 增加 `extendedSeconds.all(k, self.extendedSeconds[k] >= 0)` CEL |
| 5 | `api/v1alpha1/resourceusagesummary_types.go:70` + `resourceusage_types.go:252` | 封账后仅冻结 `usage`/`activeSeconds`，未冻结 `recordCount`、`dimensions`、`requests`、`activeRange`、`observedPeak` | 补齐封账后全量计量状态字段冻结 CEL |
| 6 | `api/v1alpha1/resourcemeter_types.go:250,342` vs `pkg/exporter/convert.go:528-534` | CRD CEL 检查 `k.lowerAscii()` 未 `.trim()`，带空白前缀的黑名单头可绕过准入到运行时报错；且 `S3SinkSpec.Bucket`/`Endpoint`、`FileSinkSpec.Directory`、各 `Timeout` 缺准入校验 | CEL 统一 `.trim().lowerAscii()` 并补齐非空/方案/路径/正超时校验 |
| 7 | `api/v1alpha1/resourcemeter_types.go:289,299` + `resourceusage_types.go:202` | 生成的 CRD OpenAPI 描述遗漏 `parquet`/`csv`、`zstd`/`snappy`、`otlp`/`kafka` 与命名 Sink | 更新 Go 字段注释并重跑 `make manifests sync-manifests` |
| 8 | `api/v1alpha1/resourcemeter_types.go:723,747` | CEL `duration(self).getSeconds()` 截断亚秒级时长（如 `1h0m0.5s` 误通过） | 改用纳秒或同时校验无亚秒余数 |

#### B. CLI 与服务端/文档不一致
| # | 位置 | 现状不一致 | 修正方案 |
|---|---|---|---|
| 9 | `pkg/cli/cli.go:43,90-93,124-146` | 帮助文档标明全局 `--kubeconfig`/`--context` 可放子命令前，但子命令重新 `StringVar(..., "")` 会静默清空已解析值 | 改为 `fs.StringVar(&g.kubeconfig, "kubeconfig", g.kubeconfig, ...)` |
| 10 | `pkg/cli/filter.go:46,166-183` vs `docs/deployment.md:241` & `pkg/cli/ops.go:534` | 文档和 `explain` 支持 `--kind gw`/`gateway`/`rq`，但 `query`/`export` 的 `canonicalKind` 遗漏 `Gateway`/`gw`/`pvcs`/`rq` | 合并为单一 `canonicalKind`，全子命令支持全 7 类资源别名 |
| 11 | `pkg/cli/ops.go:68,565-670` & `pkg/cli/cli.go:50` | `audit` 宣称检查 `export backlog`，实际完全未实现；`--max-tracked-resources` 未写入帮助 | 实现 `export backlog`（含 Usage & Summary）检查并更新 `auditUsage` |
| 12 | `pkg/cli/export.go:62-69,186-216` vs `pkg/exporter/csv.go:228-265` | CLI CSV 与 Sink CSV 表头、行粒度、时间戳格式、数值单位完全不兼容；CLI `--compression` 不校验非法值 | 统一 CSV 流式规范并严格校验 `--compression` 与 `-o` 参数 |
| 13 | `pkg/cli/ops.go:168,408,659` | `status`/`explain`/`audit` 对非法 `-o`（如 `-o yaml`）静默降级返回退出码 0 | 与 `query` 对齐，严格拒绝不支持的 `-o` |
| 14 | `pkg/cli/ops.go:118-127,445-520` | `status --check-export` 漏检 `ResourceUsageSummary`；`explain` 漏 `WorkloadResolver`/DRA/`loadBalancerClass` 且传 `-n` 时误覆盖 Node 租户标签 | 补齐上述能力使 `explain`/`status` 与控制器逻辑 100% 同源 |
| 15 | `pkg/exporter/kafka/kafka.go:95-120` vs `pkg/exporter/record.go:182-184` | 文档规定 0 用量 FOCUS 记录跳过，但 `KafkaSink` 仍向 Topic 发送 `"[]"` 空消息 | `produceChunk` 对空/无行 FOCUS 返回跳过不发送 |

#### C. Helm / Kustomize / 构建清单 / 看板不一致
| # | 位置 | 现状不一致 | 修正方案 |
|---|---|---|---|
| 16 | `dist/install.yaml:2692,2727` & `config/default/kustomization.yaml:2` | Kustomize 给集群作用域 `ValidatingAdmissionPolicy*` 注入 `namespace: metering-system`，`kubectl apply` 失败 | 在 Kustomize 配置中对 `ValidatingAdmissionPolicy*` 排除 namespace 变换并重建 `dist/install.yaml` |
| 17 | `dist/install.yaml:2639` & `config/manager/manager.yaml:76` | `dist/install.yaml` 仍写死 `image: controller:latest` 而非发布镜像版本 | `release.yml` 与 `sync-manifests` 统一注入 `ghcr.io/scclabs/metering:<version>` |
| 18 | `Makefile:154` & `Dockerfile:4` | `docker-buildx` 用 `sed` 重复插入 `--platform=${BUILDPLATFORM}` 导致 BuildKit 语法报错；`Dockerfile:24` 使用 `go build -a` 强制重编全标准库 | 移除 `Makefile:154` 的 `sed` 改写并去掉 `Dockerfile:24` 的 `-a` |
| 19 | `charts/metering/templates/manager/manager.yaml:16` 等 5 处 vs `:129,207` | `metrics.secure` 为 `nil` 时半数模板判 `true`、半数判 `false`，导致端口名与 RBAC 错配 | 全 Chart 统一使用 `ne $metrics.secure false` |
| 20 | `charts/metering/templates/pdb.yaml` + `metrics-service.yaml` + `rbac/metrics-*.yaml` | 多处模板漏公共 `metering.labels`（注：`selectorLabels` 保持不变以确保就地 `helm upgrade` 兼容不可变 `spec.selector`） | 统一补齐 `include "metering.labels"`，保留向后兼容的 `selectorLabels` |
| 21 | `config/rbac/role.yaml:86-93` vs `charts/metering/values.yaml:178-181` & `docs/deployment.md:216` | Kustomize 默认开启 `volumesnapshots` 且安装全部 7 个 helper ClusterRole，与 Helm 默认及文档相反 | 对齐 Kustomize 与 Helm 默认最小权限策略，并在文档显式说明差异 |
| 22 | `internal/controller/meter_controller.go:381-385`, `ledger.go:62,83,640` vs `prommetrics/metrics.go:530` | 6 个指标写原始 `ClusterName`/`meter.Name`，而 `DeleteMeterMetrics` 按 `SanitizeLabelValue` 删除，超长名导致幽灵指标 | 所有指标封装进 `prommetrics` 辅助函数，统一脱敏入口 |
| 23 | `examples/dashboards/metering-overview.json` & `prometheus-rule.yaml` | Panel 15 混用 count 与 ops/s；缺 `$cluster` 变量与 10 项已注册新指标面板；告警规则缺 Spill 丢弃、分片滞后、墓碑淘汰、Manifest 失败、基数溢出 | 补齐看板面板/筛选器与 5 条核心运维告警 |

#### D. 文档与现状代码不一致
| # | 文档位置 | 文档描述 | 实际代码 |
|---|---|---|---|
| 24 | `docs/crd.md:144` | `requireExportBeforeDelete` 默认 `false` | 配置任意 Sink 时默认 **`true`**（`resourcemeter_types.go:499,551-559`） |
| 25 | `docs/crd.md:151` | 列出 `True-Client-IP`、`CF-Connecting-IP`、`Proxy-*`、`X-Google-Metadata*`、`X-Azure-*` | 均不在 CEL/运行时黑名单；代码实际拦截 `X-Original-URL`、`X-Rewrite-URL`、`TE`、`Content-MD5`、`Accept-Encoding`、`X-Google-*`（建议文档与黑名单双向补齐！） |
| 26 | `docs/crd.md:312` | `StreamOnly` 写入窗口内多段检查点 | `checkpoint()`（`ledger.go:182`）仅在 `PerResourceOnSeal` 运行，`StreamOnly`/`SummaryOnly` 零检查点 |
| 27 | `docs/crd.md:237` | 账本名 `<uid16>` 指 UID 前 16 位 | `WindowRecordName`（`window.go:51-54`）实际为 `SHA256(meter/kind/name/uid)` 前 16 hex |
| 28 | `docs/architecture.md:11,25,74`、`docs/crd.md:329`、`docs/development.md:14,17,99-104`、`docs/deployment.md:151,227,265`、`AGENTS.md:8-11,20-21,51`、`cmd/main.go:290` | 架构图漏 `Gateway`/`OTLP`/`Kafka`；GC 宣称服务端过滤 `window-closed`/`exported`/`window-end` 但代码仅滤 `shard`；`development.md:99-104` 仅列旧 4 项门禁且宣称 `pkg/exporter` 纯标准库；`deployment.md:227` 称 CLI 仅依赖 `client-go REST`；`deployment.md:265` 称仅 Pod 用 `_standalone`；`cmd/main.go:290` 残留重启注释 | 按本方案逐一对齐代码与文档 |
| 29 | `internal/consistency/consistency_test.go` | 12 项门禁存在 5 处盲区（跳过 `Duration` 默认值、不校验 Helm 默认值、漏 `ResourceMeter.status`、漏 `sinks[].webhook/otlp.headers` CEL、不校验 `dist/install.yaml` 集群对象无 `namespace`） | 扩展至 **16 项门禁**（新增 `(m)` Duration/Helm 默认值双向比对、`(n)` `sinks[]` CEL 与 `docs/crd.md` 三端黑名单对齐、`(o)` `dist/install.yaml` 集群作用域无 `namespace` + 非 `controller:latest` 检查、`(p)` `pkg/exporter` 零非标准库导入断言） |

---

## 三、 极限性能与规模设计

### 3.1 吞吐、延迟、内存/CPU 与并发规模上限的根本瓶颈

#### 瓶颈 1：计量引擎锁竞争、高水位扫描与内存泄漏（`pkg/metering/engine.go`）
1. **全局单 `Engine.mu` 串行化**：`Observe`/`Forget`、1s `Advance`、30s `Checkpoint`、15s Prometheus 抓取（`CollectWorkloadTotals`）、60s `updateStatus`（10 次独立加锁）、60s `samplePodPeaks`（`N_pods × M_meters` 次加锁）、15m `reapMissing` 与 `SealNamespace`（每次 $O(N_{\text{slots}})$ 遍历 `e.index`）全部争抢同一把 `sync.Mutex`。
2. **Prometheus 抓取抖动与内存分配风暴**：`CollectWorkloadTotals`（`engine.go:825-887`）持写锁克隆全部 10,000 条 `sealedWorkloads` + `maps.Clone(v.Ext)`，扫描整个 `e.slots` 高水位数组，并在 `slotWorkloadKeyLocked`（`engine.go:896`）中为每个活跃槽位无条件调用 `FormatUUID`（堆分配 36B 字符串）——100 万槽位下每次 `/metrics` 抓取分配 100 万个字符串并阻塞全部工作协程数十至数百毫秒。
3. **高水位不回收与三处永久泄漏**：
   - `e.slots`/`e.meta` 只增不缩，且 `Advance`/`Checkpoint`/`CollectWorkloadTotals` 遍历 `range e.slots` 而非活跃槽位；
   - `e.nsNames`/`e.nsIDs`（`engine.go:257-268`）永不回收，临时 CI/PR Namespace 持续泄漏；
   - `e.sealedWorkloads`（`engine.go:398`）上限 10,000 永不淘汰，达到 1 万历史 Job 后所有新活跃工作负载永久被折叠入 `_overflow`，且因 `_overflow` 键包含 `Namespace` 仍会随临时 Namespace 无限增长；
   - `mergeExtRates` 保留的 `Rate==0` 扩展资源在窗口切换后只清 `Acc` 不删项，成为僵尸 `ExtEntry`。
4. **内存布局与热路径损耗**：`slotMeta`（64 B）内嵌恒空的 `rawUID string`（含 3 指针，触发全表 GC 扫描）且 `uidKey` 位于未对齐偏移 `7`；`ParseUIDKey` 对非 36 字节 UID 每次执行 `sha256.Sum256`（导致单事件基准从 31 ns 退化至 61 ns）；`extRatesEqual` 为 $O(E^2)$ 嵌套扫描。

#### 瓶颈 2：控制器事件放大、APIServer 扇出与 etcd 写放大（`internal/controller/`）
1. **无字段级 Watch 过滤与无效溯源**：`objectHandler.UpdateFunc`（`resource_controller.go:184`）仅判 `ResourceVersion != ResourceVersion`，导致：① 全集群 Node 心跳（10～40s）在**每个分片**触发全量 Node 调谐（即便未开启 Node 计量！5,000 节点 × 16 分片 ≈ 8,000 次/秒无效调谐）；② `ResourceQuota.status.used` 每次 Pod 启停都触发重算；③ Pending Pod/PVC 与 ClusterIP Service 等非活跃对象仍执行完整 `m.attribution(...)`（发起实时 APIServer owner `GET`！）后被 `Engine.Observe` 直接丢弃。
2. **缓存失效与同步回调 $O(N)$ 阻塞**：
   - `Tombstones.Record`（`pkg/metering/buffers.go:50-63`）在达到 100k 上限时于**同步 Informer 回调**内对 100k Map 做 $O(N)$ 全扫淘汰，批量删 Pod 时直接卡死 Informer DeltaFIFO；
   - `LookupCache.Put`（`pkg/metering/dra.go:124-133`）满 16,384 条未过期项时，每次插入扫描全部 16,384 项只删 1 条，退化为 $O(\text{max})$ 锁内抖动；
   - `WorkloadResolver`（`pkg/metering/workload.go:236,277`）无 `singleflight` 去重且 `prev` 命中不晋升 `curr`，8,192 轮转时引发并发 APIServer `GET` 惊群；
   - `buildPVC`（`resource_controller.go:658`）对已跟踪 PVC 每次更新仍查 PV 创建时间。
3. **etcd 写放大与全表扫描上限**：
   - `PerResourceOnSeal` 模式下单个长生命周期资源每窗口约消耗 **10 次 API 调用**（检查点 2 写 + 封账时 `writeUsage` 忽略 `flagPersisted` 先盲 `Create` 吃 1 次 409 + 1 `Get` + 1 `Patch` + 1 `StatusUpdate` + 导出回写 1 `Get` + 1 `StatusUpdate` + 1 `Patch` + 后续 GC 1 `Delete`）。在默认 `--kube-api-qps=50` 下，单分片 1h 窗口封账上限仅 **~7,500～10,000 资源**；受 8 GiB etcd 配额（7 天 168 窗口 × ~2 KB ≈ 336 KB/资源）制约，全集群 `PerResourceOnSeal` 硬上限约 **15,000～20,000 资源**。
   - `GC()`（`gc.go:106-142`）每 15m 每个分片做 **2 次无索引全表扫描**（`shard=i` 与 `!shard` 历史兜底），不带 `window-closed=true`/`exported=false` 服务端条件且删除串行执行；`restore()`（`meter_controller.go:205-282`）未按 `shard` 过滤，每分片遍历全集群历史账本；`reapMissing`（`gc.go:297-315`）对每槽位分配新对象发 `Get`；`samplePodPeaks`（`peak.go:66-104`）在 `metrics-server` 不支持分页的现实下让 $S$ 个分片每 60s 同时拉全集群 `PodMetrics`（$S \times 300\sim500\text{ MiB}$ 峰值堆）；多 shard 同时每分钟 `Status().Update` 唯一集群对象 `ResourceMeter` 引发 409 风暴（>16 分片耗尽 5 次重试）。
   - 多分片客户端裁剪：`SetCacheObjectFilter` 仍需每分片全集群 Watch + 存储 ~1.1 KB `corev1.Pod` 空壳（200k Pod ≈ 220 MB/分片纯空壳内存），限制分片数扩展至 32+。

#### 瓶颈 3：导出管道与 CLI 内存放大及分配热点（`pkg/exporter/`、`pkg/cli/`）
1. **单协程队头阻塞**：`runExportFlusher` 串行遍历所有 Meter 与 Sink；`WebhookSink.Export` 预编码全批（1M 条占 400 MB～1+ GB RAM）后再逐块 POST。
2. **排序与编码堆分配爆炸**：
   - `s3.go:89-91` 与 `file.go:78-80` 的 `slices.SortFunc` 每次比较分配 2 个拼接字符串（`a.UID+"/"+a.Namespace+"/"+a.Name`），1M 条产生 **~4,000 万次堆分配**；
   - `OTLPSink`（`otlp.go:146,187`）仍用反射 `json.Marshal` 且每条生成 ~15 个逃逸堆对象；
   - `SpilloverWAL` 持锁 `w.mu` 执行 `ReadDir` + `fsync` + 非池化 `gzip.NewWriter`（每次 800 KiB 分配）+ 反射 JSON 编解码；
   - `chunkBufferPool` 无容量上限永久钉死大缓冲；`gzipWriterPool`（`s3.go:215-235`）归还前未 `Reset(io.Discard)` 钉死上次压缩载荷；
   - `EncodeCSV`/`parquet.Encode` 全批物化中间切片（1M 条峰值 >1.5～2 GB RAM）；`BuildFOCUSRows` 对每个指标双重 `maps.Clone`；CLI `jsonlWriter`/`csvRecordWriter`/`Aggregator.Add` 按条分配缓冲与字符串。

---

### 3.2 系统性改造方案

#### 1. 算法复杂度降维
- **Dense-Swap 活跃槽位 + 定期收缩**：将 `Engine` 槽位改为稀疏索引 `index` 指向紧凑连续活跃区 `[0..activeLen)`，释放槽位采用 $O(1)$ 尾部交换（swap-remove），消除高水位空洞扫描；闲时缩容超额切片，并在 `nsCounts[ns]==0` 时回收 `nsIDs`/`nsNames`（或使用带代际回收的字符串池），彻底清零长期内存泄漏。
- **$O(1)$ 数据结构替代 $O(N)$ 扫描**：
  - `Tombstones`（`buffers.go`）改用环形队列/侵入式双向链表 + Map，$O(1)$ 淘汰；
  - `LookupCache`（`dra.go`）改用 `curr`/`prev` 双代轮转表（与 `attrs` 一致），消除满容 $O(16384)$ 扫描；
  - `WorkloadResolver` 接入 `singleflight.Group` 去重并发 miss，并将 `prev` 命中晋升至 `curr`；对正缓存增加 15m TTL 以感知 Workload 标签变更；
  - `Engine` 增加 `byNS map[uint32]slotSet` 或按 `nsID` 桶组织，使 `SealNamespace` 从 $O(N_{\text{all}})$ 降至 $O(N_{\text{ns}})$；`extRatesEqual` 利用有序切片改为 $O(E)$ 单趟比较，窗口滚转同步清理 `Rate==0` 僵尸项。
- **Watch 入口字段级 Predicate + 先判活跃再溯源**：
  - 按已启用策略动态判定是否 Watch `Node`/`Service`/`ResourceQuota`/`VolumeSnapshot`/`Gateway`；在 `UpdateFunc` 对各资源执行零分配语义差异对比（Pod 只关调度/阶段/allocatedResources/requests/limits/overhead/DRA/白名单元数据；Node 只关 `allocatable` + 租户与白名单标签；ResourceQuota 只关 `status.hard`；PVC 只关 `phase`/`capacity`/`requests`/`volumeName`），预计直接削减 **80%～95%** 无效调谐。
  - 在 `build*` 中先判定 `Active` 与起止时间，非活跃对象（ClusterIP Service、Pending Pod/PVC）**跳过** `m.attribution(...)` 与 PV/DRA API 查询；已跟踪且 `Start` 已定型的 PVC 跳过 `LookupPVCreationTime`。
- **服务端精准过滤 GC / 恢复 / 峰值观测**：
  - `GC()` 拆为两个窄查询：① 导出重试查询 `shard=<i>,window-closed=true,exported=false`（稳态返回 0 条）；② TTL 清理查询 `shard=<i>,window-closed=true` 并并行 `Delete`（`Workers×2`）；将 `!shard` 历史兜底设为可选开关（默认仅启动后执行 1 次或经 `--gc-legacy-unsharded` 控制）；
  - `restore()` Phase 1 & Phase 2 强制追加 `shard=<i>` 服务端标签过滤，Phase 2 并行 `Get`；
  - `writeUsage` 利用 `Sealed.Persisted` 标志：已写过检查点的记录直接 `Patch`/`StatusUpdate`，消除每窗口必发的 1 次 409 `Create`；未配置导出时跳过无意义的导出回写。
  - `samplePodPeaks` 在多分片集群下按分片拥有租户 Namespace 逐 NS 请求（`InNamespace(ns)`）或由单选主采集器广播，避免 $S$ 个分片重复拉取全集群 `PodMetrics`。

#### 2. 并发无锁化与批处理改造
- **分桶 `Engine` 锁（Sharded Stripe Locks）**：将单个 `Engine` 内部按 `UIDKey[0] & 31` 划分为 **32 个独立子桶**（各拥独立 `sync.RWMutex`、`index`、`slots`、`meta`、`ext`），将多线程 `Observe`/`Forget`/`RecordPeakByName` 与 15s Prometheus 抓取锁争用降低 **32×**；`CollectWorkloadTotals` 使用读锁逐桶快照，避免阻断全量事件流。
- **`meterState.mu` 剥离全部 I/O**：`configure()` 在锁外完成 `Secret` 读取与 Sink 构建，拿到新切片后仅原子替换指针；Sink 采用引用计数（`atomic.Int32`）管理关闭，确保在途 `Export`/`ExportManifest` 完成后再 `Close()`。
- **按 Sink 隔离的并发导出管道**：将单协程 `runExportFlusher` 拆分为“调度器 + 每 Sink 独立有界队列与协程 + 指数退避（含 `Retry-After` 感知）”，允许 S3/Kafka/Webhook/OTLP/File 并行刷出、互不阻塞；对 `PerResourceOnSeal` 的导出状态回写支持合并状态与标签，并将未持久化 `[]Sealed` 保存在 `meterState.pendingSeals` 队列直至全部成功才推进 `settledWindowEnd`。
- **消除多 Shard `ResourceMeter.status` 409 风暴**：将各分片高频率水位线 `settledWindowEnd` 与统计写入各分片专属 `Lease` 注解（`metering.scclabs.dev-shard-<i>`，分片已天然持有该 Lease！）或使用 Server-Side Apply 按 `shard.index` 合并，`ResourceMeter.status` 仅由 shard-0 周期性汇总（每 60s），使 64 分片零冲突。
- **`SpilloverWAL` 锁外编解码与无锁指标**：`encodeSpillSegment`/`decodeSpillSegment` 及压缩完全移出 `w.mu`，`w.bytes`/`w.dropped` 改用 `atomic.Int64`，维护内存段队列索引避免每次 `Append` 调用 `ReadDir(-1)`。

#### 3. 内存零冗余分配改造
- **紧凑 `slotMeta`（64 B -> 48 B，减少 1/3 指针扫描）**：`uidKey` 置首对齐 8 B，将仅非标准测试 UID 使用的 `rawUID` 移至稀疏 `map[int32]string`；`ParseUIDKey` 对 `<= 15` 字节非 UUID 短串采用内联编码（免 SHA-256），标准 UUID 保持 0 分配；`slotWorkloadKeyLocked` 先判 `w.Kind == kind` 再按需比较 UID，省去 99% 的 `FormatUUID` 堆分配。
- **零分配计算与分片哈希**：
  - `ShardFor`（`pkg/metering/selector.go:68-87`）改用内联 `uint64` FNV-1a 字节循环（`0 B/op`, `0 allocs/op`）；
  - `Effective*Requests` 直接输出 `(Vec, []ExtEntry)` 消除 `corev1.ResourceList` 临时构造；
  - `s3.go`/`file.go` 排序改用 `cmp.Or(cmp.Compare(a.UID, b.UID), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))`（4,000 万次分配 -> **0 次**）。
- **全链路流式与零反射编码**：
  - `OTLPSink` 手写 `AppendOTLPLogsJSON` 零反射流式编码 + 按 4 MiB / 5,000 条双上限分块；
  - `SpilloverWAL` 复用 `ExportRecord.AppendJSON` + 池化 `gzip.Writer`（归还前 `Reset(io.Discard)`）+ 预留 8 字节头单次分配；
  - `chunkBufferPool` 增加 `Cap() <= 1 MiB` 回收阈值；`WebhookSink` 按 8 MiB 分块现编现发不再全批预编码；
  - `S3Sink`/`FileSink` 流式直写 `io.Pipe` / 临时文件（`CSVStreamWriter`、`parquet.StreamWriter`、`gzip.Writer` + `sha256.New()` 边写边算），将 10k～1M 条峰值堆内存压降 **10×～50×**；
  - `BuildFOCUSRows` 共享只读 `rec.Dimensions` 消除双重 `maps.Clone`；`pkg/cli/export.go` 与 `aggregate.go` 复用单块 `[]byte` 缓冲（`bufio.NewWriterSize(opts.Out, 64<<10)`）消除百万级按条分配。

---

### 3.3 可量化压测目标与验收矩阵

| 压测指标 | `v0.7.0` 实测基线 | 改造后量化目标 | 压测方法与验收条件 |
|---|---|---|---|
| **单事件积分热路径**（`BenchmarkSlotEngineSingleEvent`） | `60.79 ns/op`（`0 B/op`） | **`≤ 25 ns/op`**（`0 B/op`, `0 allocs/op`） | `go test ./pkg/metering -bench SlotEngineSingleEvent -benchmem` |
| **32 协程并发混合读写**（新增 `BenchmarkSlotEngineConcurrent`） | 单 `Mutex` 严重竞争（吞吐随核数倒退） | **8 核并发吞吐 ≥ `8,000,000 ops/s`**（P99 < `5 µs`） | 32 worker `Observe` + 并发 `CollectWorkloadTotals` 压测 |
| **100k Pods 引擎常驻内存**（`BenchmarkSlotEngineMemory100kPods`） | `21.15 MiB`（`659,880 allocs`） | **`≤ 13 MiB`**（`≤ 130 B/slot`，分配 **`≤ 250k`**，GC 扫描对象降 ≥ 35%） | `go test ./pkg/metering -bench Memory100kPods -benchmem` |
| **100k 活跃槽位 `/metrics` 抓取延迟**（新增 `BenchmarkUsageCollector100k`） | 每次分配 100k UUID + 全表停顿 | **`≤ 5 ms/scrape`**，UUID 分配 **`0`**，不阻塞写入 | 100k Pod（1k Workload）下测 `Collect` 耗时与 allocs |
| **10k 条微批 JSON/OTLP/CSV/S3 编码吞吐**（`BenchmarkBatchExporter10000Records`） | `392,860 rec/s`，`5.40 MB/op`，`324 allocs/op` | **JSON ≥ `2,500,000 rec/s`**（`≤ 30 allocs/op`）；**OTLP ≥ `1,000,000 rec/s`**（`≤ 50 allocs/op`）；**S3/File 排序 `0 allocs`** | `go test ./pkg/exporter/... -bench . -benchmem` |
| **100 万条记录流式导出峰值堆内存**（S3/File Parquet & CSV、CLI export） | > `1.5 GiB`（全批物化 + 40M 排序分配） | **`≤ 64 MiB` 常驻堆峰值**（常数级流式内存） | `pprof` + 1M 模拟记录流式导出压测 |
| **常态稳态 GC 巡检开销**（100 万已导出历史账本） | 每 15m 全量拉 100 万元数据 × 2 次扫描 | 导出重试查询 **`0` 条**；TTL 查询仅扫到期或单次 `shard` 分页，API 流量降 **> 95%** | envtest / mock apiserver 统计 `List`/`Get` 次数与字节数 |
| **单集群并发资源规模上限** | `PerResourceOnSeal` ~1.5 万；`StreamOnly` ~10 万/分片，≤16 分片 | `StreamOnly`/`SummaryOnly`：**单分片 ≥ 25 万、32 分片 ≥ 500 万活跃资源**，分片状态零 409 冲突，重启恢复 **< 30s** | 32 分片仿真压测 + `pprof` + `-race` 零竞态 |
| **二进制体积**（`-trimpath -ldflags="-s -w"`） | `manager` `59 MiB`；`kubectl-metering` `19 MiB` | `manager` **`≤ 45 MiB`**；`kubectl-metering` 标准版 **`≤ 14 MiB`** / `-tags noparquet` **`≤ 9 MiB`** | `make build build-cli` 产物体积门禁 |

---

## 四、 安全与健壮性审计清单

以下全部条目均经源码逐行核验，按风险维度分类并标注精确位置与修复要求。

### 4.1 权限泄露与访问控制审计

| 编号 | 严重度 | 精确位置 | 隐患描述与利用/触发路径 | 修复方案 |
|---|---|---|---|---|
| **AUTH-01** | **高危** | `config/default/kustomization.yaml:2`<br>`dist/install.yaml:2692,2727` | **Kustomize 破坏账本防篡改策略**：顶层 `namespace: metering-system` 被注入到集群作用域 `ValidatingAdmissionPolicy` 与 `ValidatingAdmissionPolicyBinding`，导致 `kubectl apply -f dist/install.yaml` 失败，集群完全裸奔无防篡改拦截。 | 排除 `ValidatingAdmissionPolicy*` 的 namespace 注入并增加一致性门禁校验。 |
| **AUTH-02** | **高危** | `charts/metering/templates/rbac/resourcemeter-editor-role.yaml`<br>`internal/controller/ledger.go:714-723` | **Confused-Deputy Secret 窃取**：控制器可 `get` `metering-system` 内全部 `Opaque` Secret；任意拥有 `ResourceMeter` 写权限但无 `secrets` 权限的主体，可引用已有导出 Secret 并将其发往攻击者 Webhook/OTLP/Kafka/S3 端点窃取 `bearerToken`/`saslPassword`/`accessKeyId`/`sessionToken`。 | 要求导出凭据 Secret 必须携带显式授权标签 `metering.scclabs.dev/export-secret: "true"`（可选 `allowed-meters`/`allowed-hosts` 注解绑定），并在 RBAC 文档明示 `ResourceMeter` 写权限等价于导出凭据访问权。 |
| **AUTH-03** | **中危** | `api/v1alpha1/resourcemeter_types.go:46,173`<br>`pkg/metering/selector.go:141-157` | **Node 租户标签不受 `NodeRestriction` 保护**：默认标签 `metering.scclabs.dev/tenant-namespace` 允许 kubelet 自行修改；被攻陷节点可删除或改写为 `kube-system`/其他租户 Namespace 以逃避或转嫁独占节点计量。 | 推荐/支持 `node-restriction.kubernetes.io/` 前缀标签，或扩展 `ValidatingAdmissionPolicy` 禁止 `system:nodes` 修改该标签。 |
| **AUTH-04** | **中危** | `pkg/metering/workload.go:259` | **跨作用域属主元数据泄露**：`metaObj.Namespace != "" && metaObj.Namespace != namespace` 放行了 `Namespace == ""` 的集群级对象（`Node`/`PV`/`Namespace`/`ResourceMeter`）；租户 Pod 伪造指向集群对象的 `ownerReference`（若已知 UID）可将集群对象标签/注解注入租户账本 `dimensions`。 | 在 `WorkloadResolver` 中强制拒绝非 Namespaced 属主对象（要求 `metaObj.Namespace == namespace`）。 |
| **AUTH-05** | **低危** | `charts/metering/templates/manager/manager.yaml:19-23`<br>`controller-manager-metrics-monitor.yaml:41`<br>`network-policy/allow-egress.yaml:35-46` | ① 容器安全基线未清除 `capabilities.add` 与强制 `privileged: false`；② 默认 `ServiceMonitor` 在未配 `existingSecret` 时以 `insecureSkipVerify: true` 发送 Prometheus SA Bearer Token；③ `NetworkPolicy` 在 `apiServer.cidrs` 为空时默认放行全网 `443/6443` TCP 出口。 | Helm 模板强制 `unset $caps "add"` + `privileged: false`；`NOTES.txt` 对空 `apiServer.cidrs` 与自签 `ServiceMonitor` 打印显式安全告警。 |

---

### 4.2 安全漏洞与 DoS 攻击面审计

| 编号 | 严重度 | 精确位置 | 隐患描述与利用/触发路径 | 修复方案 |
|---|---|---|---|---|
| **VULN-01** | **高危** | `pkg/metering/resources.go:111,177,194,301,306`<br>`pkg/metering/engine.go:1229`<br>`internal/controller/peak.go:122,127` | **有符号 `int64` 溢出致零用量计费逃逸**：`EffectivePodRequestsWithPolicy` 使用普通 `+`/`+=` 而非饱和加法。在 `MaxRequestsLimits`/`RequestsOrLimits` 策略下，恶意租户创建小 `requests`（可正常调度运行）+ 双容器大 `limits`（如各 `5e18` 字节）的 Pod，求和回绕为负数后被 `if eff > 0`（L112）丢弃，运行期间计量为 **0**！ | 全部资源求和统一替换为 `satAdd` / `SatAddInt64` 并补充溢出回归单测。 |
| **VULN-02** | **高危** | `pkg/metering/prommetrics/metrics.go:363-408`<br>`pkg/metering/window.go:205-238` | **租户可触发全集群 `/metrics` HTTP 500 拒绝服务**：`UsageCollector.Collect` 对 `samples` 逐条做 `SanitizeLabelValue` 却未按脱敏后键聚合；租户 Pod 设置 `ownerReferences` 为 `standalone`（碰撞 `_standalone`）或 `foo:bar` + `foo-bar`，即产生重复 Prometheus 标签组，导致 `Registry.Gather()` 失败使 `/metrics` 返回 **500**，瘫痪全集群监控与告警。 | 在 `Collect` 内按脱敏后 `(cluster, meter, ns, wk, wn)` 饱和聚合后再发送 `MustNewConstMetric`（同时合并多 Meter 同前缀冲突）。 |
| **VULN-03** | **中危** | `internal/controller/ledger.go:206`<br>`pkg/metering/ledger.go:265-280`<br>`internal/controller/resource_controller.go:397-419`<br>`pkg/metering/workload.go:166,262`<br>`pkg/exporter/manifest.go:63-100`<br>`pkg/metering/buffers.go:47-66` | **多处租户可控内存/CPU DoS**：① `rollup.dimensionKeys` 绕过 `MaxSummaryGroupsPerNS` 基数上限（`addPendingWithCap` 仅判 `GroupByDimensions`）；② `m.forbiddenSent` 超 1024 仍无限插入且每次 $O(N)$ 扫描；③ `WorkloadResolver` 对 UID 不匹配的伪造 `ownerRef` 无负缓存，且在校验 UID 前已写入 `chain`；④ `ManifestAccumulator` 缓存全窗口全部记录字符串（24h 窗口易撑爆 256Mi）；⑤ `Tombstones.Record` 满 100k 时在同步 Informer 回调做 $O(100\text{k})$ 扫描；⑥ `s.pending`/`nsGroups`/`manifestAcc` 关闭特性后不清理。 | `addPendingWithCap` 同时覆盖 `dimensionKeys`；`forbiddenSent` 严格封顶淘汰；`WorkloadResolver` 负缓存 UID 失配且校验通过后再追加 `chain`；`ManifestAccumulator` 改用顺序无关流式聚合哈希；`Tombstones` 改 $O(1)$ 队列；特性关闭时清空关联状态。 |
| **VULN-04** | **中危** | `pkg/exporter/kafka/kafka.go:191-194`<br>`pkg/exporter/otlp.go:56-83`<br>`pkg/metering/prommetrics/metrics.go:32,412-427` | ① `KafkaSink` 未用 `maxSinkTimeout`（5m）钳制超时，畸形大超时可卡死整个导出器；② `OTLPSink` 无 `maxBatchBytes` 上限易致 OOM；③ 全局 32 键 `trackedExtNames` 可被单租户通过 `ResourceQuota` 声明 32 个伪扩展资源永久占满，将全集群 `nvidia.com/gpu` 排挤进 `extended_overflow`（且每次抓取重复加 `MetricCardinalityOverflowTotal`）。 | `KafkaSink` 复用 `maxSinkTimeout`；`OTLPSink` 增加 4 MiB 批次上限；`trackedExtNames` 改为按 Meter 有界并优先保留核心/设备插件资源，修复溢出计数按抓取重复累加。 |
| **VULN-05** | **低危** | `pkg/exporter/csv.go:185-197`<br>`pkg/exporter/s3.go:270-283`<br>`pkg/exporter/webhook.go:145-147`<br>`api/v1alpha1/resourcemeter_types.go:250,342` | ① `EscapeCSVCell` 仅裁剪 ASCII 空白，未覆盖 `\v`/`\f`/Unicode 空白(`\u00a0`)/UTF-8 BOM(`\ufeff`)；② `isS3Name` 放行 `"."`/`.foo`/`foo.`；③ Webhook HMAC 签名未绑定时间戳防重放头（如 `X-Metering-Timestamp`）；④ CRD CEL 头黑名单未 `.trim()` 且与 `docs/crd.md` 存在 `True-Client-IP`/`CF-Connecting-IP`/`Proxy-*`/`X-Azure-*` 缺口。 | 补齐 CSV Unicode/BOM 前导裁剪、严格 S3 桶名校验、可选 Webhook 时间戳签名头与三端一致 Header 黑名单。 |

---

### 4.3 并发竞态与资源泄露审计

| 编号 | 严重度 | 精确位置 | 竞态 / 泄露机制 | 修复方案 |
|---|---|---|---|---|
| **RACE-01** | **高危** | `internal/controller/meter_controller.go:135-146,325-343`<br>`internal/controller/ledger.go:536-564,630-648`<br>`internal/controller/runtime.go:362-375`<br>`pkg/exporter/convert.go:155-193` | **Sink Use-After-Close、持锁 I/O 连锁阻塞与永久 `kgo.Client` 泄露**：① `configure`/`removeMeter` 关闭旧 Sink 时 `flushExports`/`deliverManifest` 正并发调用 `Export`；② `configure` 持 `s.mu` 执行网络 Secret `GET` 与阻塞 `kgo.Client.Close()`，而 `readyStates` 持 `m.mu.RLock()` 等 `s.mu`，引发全控制器停顿；③ `BuildSinksFromExportSpec` 第 2 个 Sink 失败时不关闭已建的 `KafkaSink`，因 `s.sinkErr != nil` 每 60s 重试一次持续泄露协程与连接；④ `removeMeter` 若 `handleSeals` 报错则跳过 `closeSinks` 永久泄露。 | 锁外构建 Sink + 引用计数延迟 `Close()`；`BuildSinksFromExportSpec` 失败路径统一 `defer` 关闭已构建 Sink；`removeMeter` 用 `defer closeSinks`。 |
| **RACE-02** | **中危** | `internal/controller/ledger.go:263-307,335-356` | **`foldRollup` 并发删除致零值污染 & `SealedThrough` 丢迟到封账**：① `tickMeter` 与 `removeMeter` 并发执行 `foldRollup` 时，`s.pending[n]` 被删后未判 `ok` 产生零值 `RollupContribution{}`，可提前关闭正常 Summary 或写无效 CR；② Pod 在 `00:59:59` 删除但在 `01:00:01` 完成封账时，因 `SealedThrough` 已推进至 `01:00`，`!c.WindowEnd.After(through)` 静默丢弃该 Pod 整小时汇总。 | `foldRollup` 每 Meter 互斥序列化并校验 `ok`；对晚到但落在汇总窗口内的封账改用幂等记录集/延迟宽限期推进 `SealedThrough`。 |
| **RACE-03** | **中危** | `internal/controller/gc.go:297-315`<br>`internal/controller/resource_controller.go:225-249`<br>`pkg/metering/engine.go:518-525` | **`reapMissing` / `Requeue` 重复封账竞态 + `defer firstSeen.Forget` 错删**：① `Pop(k)` 后到 `observe` 完成期间 `reapMissing` 误判对象失踪提前 `Forget`，随后 `Observe` 对新于 `syncedAt` 的对象重新分配槽位并**双倍封账**；多 Meter 重试时 `Requeue(k, gone)` 也会重跑已成功 Meter；② `defer m.firstSeen.Forget` 在 `observe` 报错重入队时仍执行，抹除 PVC/LB 起算时间导致重试回补。 | 仅在全部 Meter 成功后才调用 `firstSeen.Forget` 且仅重入队未处理项；引入近期已终结 UID 集合（见 `ROB-02`）杜绝重复封账。 |
| **RACE-04** | **低危** | `pkg/metering/engine.go:322-338,974-976` | **StatefulSet 同名 Pod 重建导致 `podByName` 被误删**：新 UID Pod 覆盖 `podByName["ns\x00name"]` 后，旧 UID `release` 无条件 `delete(e.podByName, key)`，永久致盲新 Pod 的峰值采样。 | `release` 前校验 `if e.podByName[key] == i { delete(...) }`。 |

---

### 4.4 异常处理、数据一致性与边界盲区审计

| 编号 | 严重度 | 精确位置 | 盲区与触发后果 | 修复方案 |
|---|---|---|---|---|
| **ROB-01** | **致命** | `internal/controller/runtime.go:395-413`（及 `reconcileNamespace`/`observe`/`Pause`/`ReapUnseen`/`removeMeter`/`reapMissing`） | **破坏性 Pop-Before-Persist 永久丢窗**：`Engine.Advance`/`Forget`/`SealNamespace` 先清零/删除槽位再调 `handleSeals`；任意 1 条写入因 429/超时失败即整批丢弃，下 1 秒 `tickMeter` 再次 `Advance` 返回空切片并推进 `settledWindowEnd`，永久跳过丢失窗口。 | 在 `meterState` 中先暂存未落盘 `pendingSeals`，逐条成功后移除；仅当 `pendingSeals` 为空才推进 `settledWindowEnd` 与发 Manifest。 |
| **ROB-02** | **致命** | `internal/controller/meter_controller.go:176`<br>`pkg/metering/engine.go:432-444,518-525,1043-1056` | **`Engine.floor` 永不推进 + 缺已完成 UID 去重**：① 启动后创建的 Job/Pod 结束后，任何后续 Update（如加 `DeletionTimestamp`）、Delete 墓碑或 `resync` 都会再次触发 `Observe` 重建槽位，造成 **2×～3× 重复计费**、重复导出与 TTL 后僵尸重建；② 启动数日后新匹配 Namespace 的旧 Pod 因 `start >= syncedAt` 且 `floor` 停留在启动日，**倒灌回补数天已封账历史窗口**。 | 每次 `persistSettled` 同步调用 `engine.SetFloor(boundary)`；引擎内维护有界已完成 UID 集合（保留至 `windowEnd + TTL` 或以双代 LRU 缓存）阻断重复计费；`writeUsage` 返回 `alreadyClosed` 信号阻止重复指标与导出。 |
| **ROB-03** | **高危** | `pkg/exporter/spill.go:138-203`<br>`internal/controller/ledger.go:482-516,602-622` | **Spillover WAL 丢数、停机丢失重试、毒丸阻塞与计数错乱**：① `PopOldest` 导出前删段，崩溃即永久丢数；② 优雅停机丢弃 `flushExports` 返回的 `again`；③ `SpillEntry` 丢 `done` 列表致多 Sink 死循环重复推送；④ `listSegmentsInRoot`/`root.Remove` 错被忽略，打不开的旧段成永久毒丸，驱逐按段计数（少算 512×），文件名用墙钟怕 NTP 回拨，崩溃残留 `.tmp` 不清理。 | 拆为 `PeekOldest` + `Ack`；停机将 `again` 全部刷入 WAL；`SpillEntry` 持久化 `Done` 与条目数；单调序号前缀命名、启动清 `.tmp`、毒丸隔离与正确错误检查。 |
| **ROB-04** | **高危** | `pkg/metering/engine.go:540-567,639-665,1010-1040`<br>`internal/controller/meter_controller.go:223-242` | **重启恢复两大边界缺陷**：① 停机期间发生配额变动时，`Observe` 在 `flagRunning == 0` 时先调 `advance` 空推进水位，永久丢失检查点至重启间的用量；② `restore()` 加载早于 `settled` 的陈旧未封账检查点且 `Observe` 恢复时忽略 `e.floor`/`maxBackfill`，引发重复计费或长停机 OOM，且 `Restore` 未钳制 `cp.First`/`cp.Active` 的 `int32` 转换；③ `SealedFromStatus` 未恢复 `ObservedPeak`。 | `Observe` 先处理 restore 恢复再算配额变更；`restore()` 跳过/闭合 `WindowEnd <= settled` 检查点并按 `max(resume, floor)` 钳制；`Restore` 钳制 `int32` 并恢复 `ObservedPeak`。 |
| **ROB-05** | **高危** | `internal/controller/ledger.go:73-96,153-166`<br>`pkg/exporter/s3.go:167-197`, `file.go:158-185`, `record.go:322-325` | **账本状态撕裂与导出幂等失效**：① `writeUsage` 先打 `window-closed=true` 标签再写 `status.windowClosed`，中途崩溃令记录永久卡死；② 初始导出 `u.UID == ""` 而 GC 重试 `u.UID == "<uuid>"`，且 S3/File 键哈希依赖批次成员，导致重试产出重复对象/文件与不同 CloudEvent ID。 | `writeUsage` 严格先更新 `status` 再补标签（失败由 GC 修复）；`writeUsage` 回填创建后的 `UID`，S3/File/CloudEvent 统一使用确定性 `(RecordType, MeterRef, Namespace, Name, WindowStart)` 标识。 |
| **ROB-06** | **高危** | `internal/controller/meter_controller.go:214-216,325-343`<br>`internal/controller/gc.go:97,132-142,217` | **策略删除、分片扩缩容与标签冲突丢数**：① `removeMeter` 先删 `m.meters[name]` 再发最终导出致 100% 报 `"no export sink"`，且 `foldRollup(now)` 因 `WindowEnd > now` 丢掉最后半窗汇总；② `--shard-total` 缩容后 `shard=4..7` 账本永久孤立泄露，扩缩容所有权转移时旧分片 `ReapUnseen` 提前关闭 `ResourceUsage` 导致新分片丢弃剩余半窗；③ `gc.go:97` `byLabel` 在 >63 字符 Meter 名冲突时套用错误保留期直接误删。 | `removeMeter` 排空最终导出并强制折叠尾窗后再删状态；重分片交接基于对象实时所有权而非固定旧 `shard` 标签，孤立分片由 shard-0 接管 GC；`byLabel` 冲突时标记为歧义回退 `reader.Get` 核验 `spec.meterRef`。 |
| **ROB-07** | **中危** | `internal/controller/ledger.go:574-586,316-327,391-396,697-706`<br>`internal/controller/meter_controller.go:81-157,393,397`<br>`internal/controller/gc.go:375-384`<br>`internal/controller/runtime.go:450-455` | **多处静默异常与边界缺陷**：① `WindowManifest` 延迟 5 次后跌落强发不完整回执，且 `exportQ` 满时静默丢弃；② `ResourceMeter` 删后同名重建（`Generation==1`）未比对 `UID` 残留旧状态；③ `upsertSummary` 未重试 `AlreadyExists`；④ `m.recorder.Eventf`（`meter_controller.go:143`）未判空、`closeSummary`（`ledger.go:392`）未判 `Labels==nil` 存在 panic 风险；⑤ `gcSummary` 闭合孤立汇总缺 Condition/重试/标签更新；⑥ `patchExportStatus` 标签补丁失败不自愈；⑦ `updateStatus` 忽略 `List` 错误清空重叠告警；⑧ `Shutdown` 20s + 导出排空 10s = 30s 恰撞 `terminationGracePeriodSeconds: 30` 零裕量；⑨ `pkg/cli/export.go:90` 出错仍 flush CSV 表头/截断 JSON；⑩ `OTLPSink` 零时间输出负数 `UnixNano`、`errors.go` 未将 `io.EOF` 归类为 `ClassNetwork`。 | 逐项按缺陷修复：Manifest 失败保持待发或明确失败告警、比对 `meter.UID`、`RetryOnConflict` 含 `AlreadyExists`、补全空检查与孤立状态修复、停机超时收敛为 12s+8s（留 10s 给 `CloseAllSinks`）或将默认 grace period 升至 `45s`、CLI 延迟写 CSV 表头。 |

---

### 4.5 本轮审计已核实安全项（确认无误报）

- **`UnsafeDisableDeepCopy: new(true)`（`cmd/main.go:221-228`）**：经逐一核验，控制器与 `pkg/metering` 均未原地修改 Informer 缓存中的 `Labels`/`Annotations`/切片。
- **SSRF 拨号校验（`pkg/exporter/egress.go`、`pkg/exporter/kafka/kafka.go`）**：`net.Dialer.Control` 在 `connect(2)` 前拦截全部保留/内网/IMDS（含阿里云 `100.100.100.200`、AWS IPv6 `fd00:ec2::254`、NAT64/6to4/Teredo）及 Kafka 动态 Broker，禁用代理与 HTTP 重定向。
- **`FileSink` 内核沙箱（`pkg/exporter/file.go`）**：所有读写经 `os.Root` 执行，免疫路径穿越与符号链接 TOCTOU。
- **ClusterRole 与受保护系统 Namespace**：ClusterRole 零 `secrets` 权限，`fetchSecret` 强校验 `Opaque` 类型；受保护 Namespace 在缓存裁剪、分片归属、选择器与 Node 归属全链路一致排除。

---

## 五、 分阶段实施路线图与验收门禁

| 阶段 | 目标与范围 | 核心交付项 | 强制退出门禁 |
|---|---|---|---|
| **Phase 1：P0 止血与正确性清零**（`v0.8.0-rc1`） | 根治所有数据丢失、重复计费、高危安全与安装阻断问题 | 修复 `ROB-01`（非破坏性封账队列）、`ROB-02`（推进 `floor` + 完成 UID 去重）、`ROB-03`（`Peek/Ack` WAL + 停机落盘）、`ROB-04`（重启恢复与 `int32` 钳制）、`ROB-05`（先 status 后 label + 幂等键）、`ROB-06`（`removeMeter`/重分片/`byLabel`）、`AUTH-01`（`dist/install.yaml` VAP）、`AUTH-02`（导出 Secret 显式授权）、`VULN-01`（`int64` 溢出逃逸）、`VULN-02`（`/metrics` 500 碰撞）、`RACE-01`/`02`/`03`、`cli.go` 全局参数与 `filter.go` `gw` 修复、`Makefile` `docker-buildx` 修复 | `go test -race ./...` 全绿；新增数学能量守恒属性测试（乱序事件 + 429 注入 + 崩溃重启 + 重复 Delete 100% 守恒）；新增 `VULN-01`/`02`、`AUTH-01` 安全回归测试 |
| **Phase 2：极简解耦、死代码清理与 16 项一致性门禁**（`v0.8.0`） | 达成纯标准库 `pkg/exporter`、统一 CSV 契约、移除全部死代码并消除 29 处漂移 | 拆分 `pkg/exporter` / `pkg/exporter/k8s` / `pkg/exporter/sinks`；CLI 增加 `-tags noparquet`；`cmd/main.go` 精简 Scheme 与单一 Discovery；执行 `REM-01`～`REM-06` 清理；修复全部 29 处代码/CRD/Helm/文档不一致；将 `internal/consistency` 扩展至 **16 项门禁** | `make verify-consistency`、`make lint`、`make helm-lint helm-template` 全绿；`pkg/exporter` 传递非标准库依赖 = `0`；`kubectl-metering` `-tags noparquet` `≤ 9 MiB` |
| **Phase 3：极限性能与超大规模演进**（`v0.9.0`） | 突破锁竞争、GC/etcd 放大与 100 万级内存/导出上限 | 32 分桶 `Engine` + Dense-Swap 紧凑槽位 + 48B `slotMeta`；Watch 字段级 Predicate + 先判活跃再溯源；$O(1)$ `Tombstones` + 双代 `LookupCache` + `WorkloadResolver` `singleflight`；窄条件服务端 GC；按 Sink 隔离并发导出 + 零反射流式 OTLP/CSV/Parquet/WAL；分片水位线迁至分片 `Lease` 消除 `ResourceMeter.status` 409 风暴 | 满足 §3.3 全部 9 项可量化基准与规模压测指标；32 分片仿真压测连续运行无泄漏、无 409 退避、无 `-race` 告警 |
| **Phase 4：高 ROI 特性补齐与发布工程闭环**（`v1.0.0`） | 补齐企业生产级安全认证、可观测性与自动化 CI/E2E | 交付 `ADD-01`（自定义 CA/mTLS + 动态凭据轮转）、`ADD-03`（WAL PVC）、`ADD-04`（S3 WebIdentity STS）、`ADD-05`（OTLP 富属性）、`ADD-06`（`VolumeSnapshot`/`Gateway` `FirstSeen`）、`ADD-07`（CLI `audit`/`explain`/`status` 完备性）、`ADD-08`（`ci.yml` + CLI Release + 真实功能型 E2E + 补齐 Grafana 看板与告警规则） | 全量单元 + envtest + 真实 E2E + 多架构容器/Chart/CLI 产物 CI 自动验证通过 |
