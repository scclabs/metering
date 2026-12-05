# Metering（`metering`）— 开发与 Agent 指南

完整架构、CRD、部署与开发说明见 [README.md](./README.md) 及 [docs/](./docs/)。本文件只列出开发与 Agent 必须遵守的硬性规则。

## 项目概述

`Metering`（`scclabs/metering`）是一个面向云原生与 AI 算力集群的 Kubernetes 资源计量算子，基于**请求申请量（requests）**（而非实际瞬时监控利用率）进行计费计量：
- **计算资源**：CPU、Memory、GPU、RDMA
- **存储资源**：PersistentVolumeClaims（PVC）

## 项目结构

```
api/v1alpha1/
  resourcemeter_types.go       # ResourceMeter CRD（计量策略、选择器与 UTC 窗口切片配置）
  resourceusage_types.go       # ResourceUsage CRD（计量结果与用量窗口记录）
internal/controller/
  resourcemeter_controller.go  # 主计量调谐逻辑
  resourceusage_controller.go  # 用量记录生命周期管理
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

### 修改 API 类型后必须重新生成清单
```bash
make manifests  # 修改 *_types.go 或标记后重新生成 CRD 与 RBAC
make generate   # 修改 *_types.go 后重新生成 DeepCopy
```

## 核心设计原则

### 1. 基于请求配额（Requests）计费，而非实际使用量

**计量来源：**
- Pod：`spec.containers[].resources.requests`（配合 KEP-753 原地扩缩容与 Init 容器峰值语义，含 CPU、Memory、GPU、RDMA）
- PVC：`spec.resources.requests.storage`

**不直接计量：**
- 瞬时 CPU/内存利用率（由 Prometheus 监控系统负责）
- `metrics-server` 实时监控采样数据

**原因：**
- 计费模型简洁、确定且可重算对齐
- 零外部监控栈强依赖，符合云原生计费标准

### 2. 多级父资源与 Workspace 归属标签

`ResourceUsage` 支持记录多级 `parentRefs[]` 以及 `Workspace` 维度标签（如 `workspace.scclabs.dev/name`、`instance-type`、`provisioning`、`externalLabelKeys`）：

```yaml
spec:
  resourceRef:
    name: training-job-worker-1
    kind: Pod
  parentRefs:
    - name: training-platform
      kind: worker
      labels:
        project: nlp-research
        team: ai-lab
```

业务计费系统可按项目/Workspace、团队、实例规格、付费模式或父资源名称灵活聚合成本。

## 实现细节

### ResourceMeter 控制器调谐流程
1. 列举匹配 `spec.selector`（命名空间与标签选择器）的 Pod 与 PVC；
2. 抽取 `requests`、运行起止时间，并按 `spec.windowDuration`（如 `1h` UTC 整点对齐窗口）生成或更新幂等 `ResourceUsage`；
3. 为已关闭历史窗口锁止写入，并通过 OwnerReference 在删除 `ResourceMeter` 时级联清理；
4. 按 `spec.collectionInterval` 重新入队调谐。

### 父资源引用提取模式
自动识别并保留常见 Kubernetes 标签模式：
- `app.kubernetes.io/name` + `app.kubernetes.io/component`
- `app` + `component`
- `owner` + `owner-kind`

## 测试与部署

```bash
# 单元测试与 envtest 集成测试
make test

# Helm Chart 校验与渲染
helm lint charts/metering
helm template metering charts/metering --namespace metering-system

# 镜像构建与部署
export IMG=ghcr.io/scclabs/metering:0.2.1
make docker-build docker-push IMG=$IMG
make deploy IMG=$IMG
```

## 与 Prometheus 监控体系的关系

`Metering` 专注**确定性计费账本**，Prometheus 专注**运行时可观测性与利用率监控**，两者互补：
1. `Metering` 基于 `requests` 计算准确公平的计费计量数据；
2. Prometheus 展示真实硬件与计算利用率；
3. 平台与用户结合两侧数据优化资源申请率。

## 参考资料

- **Kubebuilder Book**：<https://book.kubebuilder.io>
- **API 规范约定**：<https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md>
- **仓库地址**：<https://github.com/scclabs/metering>
