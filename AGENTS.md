# Metering（`metering`）— 开发与 Agent 指南

完整架构、CRD、部署与开发说明见 [README.md](./README.md) 及 [docs/](./docs/)。本文件只列出开发与 Agent 必须遵守的硬性规则。

## 项目概述

`Metering`（`scclabs/metering`）是一个以 **Kubernetes Namespace 为租户基础**、面向**通用 Workload**（原生、开源、自定义 CRD）的资源计量算子，基于**请求申请量（requests）**进行确定性无损计量（**只计量、不参与计费定价**）：
- **计算资源**：CPU（毫核·秒）、Memory（字节·秒）、EphemeralStorage（字节·秒）及任意扩展设备资源（如 `nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca`、DRA 设备等单位·秒）
- **存储资源**：已绑定（`Bound`）PersistentVolumeClaims、VolumeSnapshot（字节·秒）
- **平台资源**：LoadBalancer Service、Gateway API Gateway、租户独占 Node、ResourceQuota

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go          # ResourceMeter CRD（Cluster 级策略、选择器、UTC 窗口、ledgerMode、维度、导出与汇总）
  resourceusage_types.go          # ResourceUsage CRD（Namespaced 租户本地窗口计量明细账本）
  resourceusagesummary_types.go   # ResourceUsageSummary CRD（Namespaced 租户本地周期汇总账本）
cmd/
  main.go                         # 控制器 Manager 入口（参数见 docs/deployment.md）
  kubectl-metering/main.go        # kubectl-metering CLI 入口
internal/controller/              # ResourceMeter 事件驱动计量、封账落盘、导出重试与 TTL 清理
internal/consistency/             # 16 项代码 / 文档 / Chart / CRD 一致性门禁测试（make verify-consistency）
pkg/metering/                     # 32 分桶槽位计量引擎、配额提取、UTC 窗口、ownerReferences 溯源、选择器、维度与饱和算术（零 controller-runtime / prometheus 依赖）
pkg/metering/prommetrics/         # 惰性实时 Prometheus 用量采集器与控制器监控指标
pkg/exporter/                     # 100% 纯 Go 标准库导出核心（零第三方 / K8s 依赖）：零反射 JSON/CloudEvents/FOCUS/流式无损 CSV 与 WindowManifest
pkg/exporter/k8s/                 # ResourceUsage / ResourceUsageSummary -> ExportRecord 轻量 K8s 适配层
pkg/exporter/sinks/               # 服务端投递运行时：Webhook/S3(SigV4 + WebIdentity STS)/File(os.Root)/OTLP、两阶段 Peek/Ack WAL、动态凭据/CA/mTLS 与 SSRF 策略
pkg/exporter/parquet/             # 可选 Parquet 列式编码独立子包（CLI 支持 -tags noparquet 裁剪）
pkg/exporter/kafka/               # 可选 Kafka 流式导出独立子包
pkg/cli/                          # kubectl-metering 子命令（client-go REST + 标准库 flag + 纯标准库 pkg/exporter）
config/
  crd/bases/                      # 自动生成的 CRD（严禁手动编辑）
  rbac/role.yaml                  # 自动生成的 RBAC（严禁手动编辑）
  samples/                        # 示例 CR 清单（可编辑）
charts/metering/                  # Helm Chart（templates/crd 与 templates/rbac/manager-role.yaml 由同步脚本生成）
hack/sync-manifests.sh            # 从生成物同步 Chart CRD / RBAC / 看板并重建 dist/install.yaml
examples/dashboards/              # Grafana 看板源文件（Chart 内副本由同步脚本生成）
```

## 核心开发规则

### 严禁直接修改自动生成文件
- `config/crd/bases/*.yaml` — 由 `make manifests` 生成
- `config/rbac/role.yaml` — 由 `make manifests` 生成
- `api/v1alpha1/zz_generated.*.go` — 由 `make generate` 生成
- `charts/metering/templates/crd/*.yaml`、`charts/metering/templates/rbac/manager-role.yaml`、`charts/metering/dashboards/*.json`、`dist/install.yaml` — 由 `hack/sync-manifests.sh` 生成

### 修改 API 类型、RBAC 标记、参数或 values 后必须通过一致性门禁
```bash
make manifests generate   # 修改 *_types.go 或 RBAC 标记后重新生成 CRD、RBAC 与 DeepCopy
make sync-manifests       # 同步 Chart CRD / manager-role / 看板并重建 dist/install.yaml
make verify-consistency   # 全量重新生成 + 一致性测试 + git diff --exit-code（提交前必须通过）
```
- 新增或修改 `cmd/main.go` 参数时同步更新 `docs/deployment.md` 参数表与 Chart values / 模板；
- 新增或修改 `charts/metering/values.yaml` 键时同步更新 `docs/deployment.md` 的 Chart 参数表；
- 新增或修改 `ResourceMeter` 字段时同步更新 `docs/crd.md` 字段参考（以 `` `spec.<path>` `` 形式引用）。

## 核心设计原则

1. **职责纯粹（只计量不计费）**：严禁引入货币、单价、`cost` 等计费字段或硬编码私有业务域名标签；关联元数据统一通过 `spec.dimensions`（从 `Namespace`、Workload、被计量资源、`Node` 提取标签/注解）输出至 `status.dimensions`。
2. **以 Namespace 为租户隔离边界**：`ResourceMeter` 为 `Cluster` 作用域，`ResourceUsage` 与 `ResourceUsageSummary` 必须就地创建在被计量资源所在的租户 `Namespace` 中；受保护 Namespace（`kube-system`、`kube-public`、`kube-node-lease`、`metering-system`、控制器自身 Namespace）始终不被计量。
3. **严禁向业务 Pod / PVC 注入 Finalizer**：使用 Informer `DeleteEvent` 在内存引擎中完成被删资源的窗口封账，绝不阻塞集群负载删除。
4. **基于请求配额（Requests）与精准生命周期**：
   - Pod 仅在已调度绑定节点（`spec.nodeName != ""`）后开始计量，优先读取 KEP-753 `status.containerStatuses[].allocatedResources` 回退 `spec.containers[].resources.requests`；
   - PVC 仅在 `ClaimBound` 后开始计量，优先读取 `status.capacity.storage` 回退 `spec.resources.requests.storage`。
5. **通用 `ownerReferences` 负载溯源**：通过 `WorkloadResolver` 递归解析 `ownerReferences` 至顶层根负载写入 `spec.workloadRef`，无需硬编码静态应用标签。
6. **窗口内零 etcd 写入**：用量在内存槽位引擎中积分，仅在封账（或多段累积检查点）时按 `ledgerMode` 落盘；重启恢复不得回补早于 `settledWindowEnd` 的用量。
7. **最小权限**：ClusterRole 不得包含 `secrets`；Sink 凭据与自定义 CA/mTLS Secret 只能从控制器所在 Namespace 读取，且必须显式携带标签 `metering.scclabs.dev/export-secret: "true"`。

## 测试与部署

```bash
# 单元测试与 envtest 集成测试
make test

# 代码规范检查
make lint

# 一致性门禁
make verify-consistency

# Helm Chart 校验与渲染
make helm-lint helm-template
```
