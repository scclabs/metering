# Metering

`Metering`（`scclabs/metering`）是一个面向多租户云原生与 AI 算力集群的 Kubernetes 资源计量算子。算子以 **Kubernetes Namespace 为租户基础**，面向**通用 Workload**（原生控制器、开源框架与自定义 CRD），基于**请求配额（requests）**对计算、存储与平台资源进行无损确定性计量，只产出客观计量数据而不参与定价计费。

## 核心能力

- **以 Namespace 为租户边界的防篡改账本**：`ResourceMeter` 全局声明计量策略（支持 `spec.paused` 与多策略重叠检测 `OverlapDetected`），`ResourceUsage` 与 `ResourceUsageSummary` 就地落盘在各租户自身 `Namespace` 中；受保护系统 Namespace 始终排除。CRD CEL 保证账本 `spec` 不可变、用量单调且封账后冻结，默认开启的 `ValidatingAdmissionPolicy`（K8s 1.30+）阻止租户篡改或删除账本。
- **事件驱动的内存计量引擎**：基于无指针槽位的分段常量积分，窗口内零 etcd 写入；在 UTC 窗口边界、资源删除/终止、Namespace `Terminating` 与策略暂停时封账；重启从检查点与 `settledWindowEnd` 接续，绝不回补历史窗口；支持按 Namespace 一致性哈希水平分片。
- **三种账本模式**：`PerResourceOnSeal`（逐资源明细）、`SummaryOnly`（仅租户汇总）、`StreamOnly`（全部流式导出、etcd 零账本），适配从中小集群到超大规模集群。
- **通用 Workload 溯源与维度提取**：基于 `ownerReferences` 与 `PartialObjectMetadata` 识别顶层根负载（原生控制器、`PyTorchJob`、`RayCluster`、`InferenceService` 及任意自定义 CRD），并按白名单从 Namespace / Workload / Node / 资源标签与注解、内置字段中提取维度。
- **无损多资源计量**：Pod（KEP-753 原地扩缩容、KEP-2837 Pod 级资源、`overhead`、DRA `ResourceClaim`，可配置 `podPolicy`）、已绑定 PVC（修正 `WaitForFirstConsumer` 起点）、`VolumeSnapshot`、LoadBalancer `Service`、Gateway API `Gateway`、租户 `Node` 与 `ResourceQuota`；CPU 毫核·秒、内存/存储字节·秒与任意扩展设备单位·秒，饱和算术杜绝溢出。
- **安全导出管道**：异步有界微批队列推送至 Webhook（Bearer / HMAC）、S3 兼容对象存储（原生 SigV4）、沙箱化 File Sink、OTLP/HTTP Logs 与 Kafka（可选独立插件），支持命名多 Sink 分流（`spec.export.sinks[]`）、`json` / `cloudevents` / `focus` / `parquet` / `csv` 格式、窗口对账回执（Window Manifest）与 `os.Root` 沙箱化本地溢出 WAL；SSRF 出口防护，凭据只从控制器 Namespace 读取；`requireExportBeforeDelete` 保证导出前不被 TTL 回收。
- **CLI 与可观测性**：轻量 `kubectl-metering` 插件（`query`/`summary`、`export` 含流式 Parquet、`status`、`explain`、`audit`），实时 Prometheus 用量与分片/溢出自监控指标、`PrometheusRule` 告警及 Grafana 看板。

## CRD 概览

| 资源 | Group / Version | 作用域 | 简称 | 说明 |
|---|---|---|---|---|
| `ResourceMeter` | `metering.scclabs.dev/v1alpha1` | `Cluster` | `rmeter` | 声明目标租户 Namespace 选择器、UTC 窗口时长、Pod/Node 计量策略、外部导出 Sink、Rollup 汇总与维度提取规则 |
| `ResourceUsage` | `metering.scclabs.dev/v1alpha1` | `Namespaced` | `rusage` | 就地记录单个资源在单个对齐 UTC 窗口内的有效请求快照、无损累计资源·秒、导出状态与顶层 Workload 归属 |
| `ResourceUsageSummary` | `metering.scclabs.dev/v1alpha1` | `Namespaced` | `rusummary` | 按 Namespace、`groupBy` 与 `rollup.windowDuration` 聚合的周期汇总账本（`SummaryOnly` 模式下的唯一落盘账本），支持长期留存与汇总导出 |

## 快速开始

使用 Helm 安装：

```bash
helm install metering oci://ghcr.io/scclabs/charts/metering \
  --namespace metering-system --create-namespace
```

验证安装与查看计量数据：

```bash
kubectl get pods -n metering-system
kubectl get rmeter
kubectl get rusage -A
kubectl get rusummary -A
```

构建并使用 `kubectl-metering` CLI 插件按小时/工作负载汇总或导出（详见 [docs/deployment.md](docs/deployment.md)）：

```bash
make build-cli
./bin/kubectl-metering query -A --from 24h
./bin/kubectl-metering export -A --closed-only --format jsonl > metering.jsonl
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 事件驱动槽位计量引擎、窗口封账、重启恢复与分片、缓存投影、导出管道、TTL 清理与防篡改架构 |
| [docs/crd.md](docs/crd.md) | 三类 CRD 完整字段参考、`ledgerMode`、Condition 状态机、标准标签、CEL 校验保证、受保护 Namespace 与 TTL 导出保持语义 |
| [docs/deployment.md](docs/deployment.md) | Helm / Kustomize 安装、分片、Chart 参数、命令行参数、安全模型、`kubectl-metering` CLI 与 Prometheus 指标参考 |
| [docs/development.md](docs/development.md) | 项目结构、开发测试/基准/模糊测试命令、生成物同步脚本、一致性门禁与发布流程 |
| [docs/implementation-plan.md](docs/implementation-plan.md) | 极简解耦、万倍级性能/降耗/规模引擎演进、接口文档一致性治理与零缺陷零信任安全实施方案 |

## 许可证

Apache License 2.0。
