# Metering（`metering`）— 开发与 Agent 指南

完整架构、CRD、部署与开发说明见 [README.md](./README.md) 及 [docs/](./docs/)。本文件只列出开发与 Agent 必须遵守的硬性规则。

## 项目概述

`Metering`（`scclabs/metering`）是一个以 **Kubernetes Namespace 为租户基础**、面向**通用 Workload**（原生、开源、自定义 CRD）的资源计量算子，基于**请求申请量（requests）**进行确定性无损计量（**只计量、不参与计费定价**）：
- **计算资源**：CPU（毫核·秒）、Memory（字节·秒）、EphemeralStorage（字节·秒）及任意扩展设备资源（如 `nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca` 等单位·秒）
- **存储资源**：已绑定（`Bound`）PersistentVolumeClaims（字节·秒）

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go       # ResourceMeter CRD（Cluster 级策略、选择器、UTC 窗口与维度提取规则）
  resourceusage_types.go       # ResourceUsage CRD（Namespaced 租户本地窗口计量账本）
internal/controller/
  resourcemeter_controller.go  # 主计量与 Pod/PVC 事件驱动调谐器
  resourceusage_controller.go  # 已封账窗口 TTL 到期自动回收调谐器
pkg/metering/
  resources.go                 # KEP-753 Pod 请求与 PVC 容量/生命周期提取
  window.go                    # 对齐 UTC 桶切片、UID 防碰撞命名与水位线增量积分
  workload.go                  # 基于 ownerReferences + PartialObjectMetadata 的通用根负载解析器
  dimensions.go                # 声明式 Namespace/Resource/Node 维度提取
  metrics.go                   # 租户维度 Prometheus Counter 导出指标
config/
  crd/bases/                   # 自动生成的 CRD（严禁手动编辑）
  rbac/role.yaml               # 自动生成的 RBAC（严禁手动编辑）
  samples/                     # 示例 CR 清单（可编辑）
charts/metering/               # Helm Chart
```

## 核心开发规则

### 严禁直接修改自动生成文件
- `config/crd/bases/*.yaml` — 由 `make manifests` 生成
- `config/rbac/role.yaml` — 由 `make manifests` 生成
- `api/v1alpha1/zz_generated.*.go` — 由 `make generate` 生成

### 修改 API 类型后必须重新生成并同步清单
```bash
make manifests generate  # 修改 *_types.go 或 RBAC 标记后重新生成 CRD、RBAC 与 DeepCopy
```
修改 CRD / RBAC 后需同步更新 `charts/metering/templates/crd/` 与 `charts/metering/templates/rbac/`。

## 核心设计原则

1. **职责纯粹（只计量不计费）**：严禁引入货币、单价、`cost` 等计费字段或硬编码私有业务域名标签；计费关联元数据统一通过 `spec.dimensions`（从 `Namespace`、`Pod/PVC`、`Node` 提取标签）输出至 `status.dimensions`。
2. **以 Namespace 为租户隔离边界**：`ResourceMeter` 为 `Cluster` 作用域，`ResourceUsage` 必须就地创建在被计量资源所在的租户 `Namespace` 中。
3. **严禁向业务 Pod / PVC 注入 Finalizer**：使用 Informer `DeleteEvent` 内存快照完成被删资源的窗口封账，绝不阻塞集群负载删除。
4. **基于请求配额（Requests）与精准生命周期**：
   - Pod 仅在已调度绑定节点（`spec.nodeName != ""`）后开始计量，优先读取 KEP-753 `status.containerStatuses[].allocatedResources` 回退 `spec.containers[].resources.requests`；
   - PVC 仅在 `ClaimBound` 后开始计量，优先读取 `status.capacity.storage` 回退 `spec.resources.requests.storage`。
5. **通用 `ownerReferences` 负载溯源**：通过 `WorkloadResolver` 递归解析 `ownerReferences` 至顶层根负载写入 `spec.workloadRef`，无需硬编码静态应用标签。

## 测试与部署

```bash
# 单元测试与 envtest 集成测试
make test

# 代码规范检查
make lint

# Helm Chart 校验与渲染
make helm-lint helm-template
```
