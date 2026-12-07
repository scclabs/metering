# 开发与发布

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go           # ResourceMeter CRD（策略、选择器、PodPolicy、NodeMetering、Export、Rollup）
  resourceusage_types.go           # ResourceUsage CRD（租户本地窗口用量账本与导出状态）
  resourceusagesummary_types.go    # ResourceUsageSummary CRD（周期 Rollup 汇总账本）
cmd/
  main.go                          # 控制器 Manager 入口（指标、探测、缓存裁剪、优雅停机刷盘）
  kubectl-metering/main.go         # kubectl-metering CLI 插件入口
internal/controller/
  resourcemeter_controller.go      # 主策略调谐、多策略重叠检测、缓冲淘汰与优雅停机刷盘
  resourcemeter_resources.go       # Pod/PVC/VolumeSnapshot/Service/Node/ResourceQuota 事件与扫描计量
  resourcemeter_flush.go           # Namespace Terminating 立即封账、推送与 archiveNamespace 归档
  resourceusage_controller.go      # ResourceUsage 外部 Sink 导出、退避重试与 TTL/ExportHold 清理
  resourceusagesummary_controller.go # ResourceUsageSummary 周期 Rollup 聚合、源压缩、导出与 TTL 清理
  helpers.go                       # 控制器公共辅助、Secret 解析器、boundedCache 与事件工具
pkg/metering/                      # 配额提取(KEP-753/2837/DRA)、UTC 切片积分、ownerReferences 溯源、9 层维度、缓存裁剪与 Prometheus 指标
pkg/exporter/                      # ExportRecord 转换、JSON/CloudEvents/FOCUS 格式化、Webhook/S3(SigV4)/File Sink
pkg/cli/                           # kubectl-metering 命令实现（root/filter/aggregate/query/export）
config/
  crd/bases/                       # 自动生成的 3 个 CRD（严禁手动编辑）
  rbac/role.yaml                   # 自动生成的 RBAC（严禁手动编辑）
  samples/                         # 示例 CR 清单（可编辑）
charts/metering/                   # Helm Chart（含 3 个 CRD、RBAC、PDB、VAP、PrometheusRule 与 Grafana Dashboard）
dist/install.yaml                  # Kustomize 聚合安装清单
test/e2e/                          # Kind 端到端测试
```

## 常用开发与校验命令

```bash
# 修改 *_types.go 或 kubebuilder 标记后重新生成清单与 DeepCopy
make manifests generate

# 格式化与静态检查
make fmt vet

# 运行单元测试与 envtest 集成测试（排除 e2e）
make test

# 运行 golangci-lint（或自动修复）
make lint
make lint-fix

# 构建控制器二进制与 kubectl-metering CLI 插件（输出至 bin/manager 与 bin/kubectl-metering）
make build
make build-cli

# 校验与渲染 Helm Chart
make helm-lint
make helm-template

# 更新聚合安装清单 dist/install.yaml
make build-installer IMG=ghcr.io/scclabs/metering:latest

# 安装 CRD 并在本地运行 controller（使用当前 kubeconfig）
make install
make run

# 构建并推送镜像
export IMG=<your-registry>/metering:<tag>
make docker-build docker-push IMG=$IMG
```

## 生成物与 Helm Chart 同步约束

以下文件由 `controller-gen` 自动生成，严禁手工修改：

- [`config/crd/bases/*.yaml`](../config/crd/bases/) — 由 `make manifests` 生成
- [`config/rbac/role.yaml`](../config/rbac/role.yaml) — 由 `make manifests` 生成
- [`api/v1alpha1/zz_generated.deepcopy.go`](../api/v1alpha1/zz_generated.deepcopy.go) — 由 `make generate` 生成

修改 API 类型或控制器 `+kubebuilder:rbac` 标记并执行 `make manifests generate` 后，**必须**同步更新 Helm Chart 清单与聚合清单：

1. 将 [`config/crd/bases/`](../config/crd/bases/) 下的**全部 3 个 CRD** 同步至 [`charts/metering/templates/crd/`](../charts/metering/templates/crd/)（剥离开头 `---`，保留 `$crd.enabled` / `$crd.keep` Helm 模板条件包裹，并保持 `spec` 完全一致）：
   - `resourcemeters.metering.scclabs.dev.yaml`
   - `resourceusages.metering.scclabs.dev.yaml`
   - `resourceusagesummaries.metering.scclabs.dev.yaml`
2. 将 [`config/rbac/role.yaml`](../config/rbac/role.yaml) 中的 `rules:` 同步至 [`charts/metering/templates/rbac/manager-role.yaml`](../charts/metering/templates/rbac/manager-role.yaml)（保留 `rbac.namespaced` 与 `rbac.extraRules` 模板逻辑，确保不包含通配符或 `finalizers` 权限）。
3. 运行 `make helm-lint helm-template` 与 `make build-installer` 验证渲染与打包清单。

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或通过 `workflow_dispatch` 指定 `version`）触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建多架构镜像 `ghcr.io/scclabs/metering:<version>`（`linux/amd64,linux/arm64`）并发布 Helm Chart `oci://ghcr.io/scclabs/charts/metering:<version>`。发布前需同步更新 [`charts/metering/Chart.yaml`](../charts/metering/Chart.yaml) 中的版本。
