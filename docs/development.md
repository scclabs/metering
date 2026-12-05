# 开发与发布

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go       # ResourceMeter CRD（计量策略、选择器与 UTC 窗口切片配置）
  resourceusage_types.go       # ResourceUsage CRD（计量结果与用量窗口记录）
internal/controller/
  resourcemeter_controller.go  # 主计量调谐逻辑
  resourceusage_controller.go  # 用量记录生命周期管理
pkg/metering/                  # 资源 requests 提取与 UTC 窗口切片计算
config/
  crd/bases/                   # 自动生成的 CRD（严禁手动编辑）
  rbac/role.yaml               # 自动生成的 RBAC（严禁手动编辑）
  samples/                     # 示例 CR 清单（可编辑）
charts/metering/               # Helm Chart
dist/install.yaml              # Kustomize 聚合安装清单
test/e2e/                      # Kind 端到端测试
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

# 校验与渲染 Helm Chart
make helm-lint
make helm-template

# 安装 CRD 并在本地运行 controller（使用当前 kubeconfig）
make install
make run

# 构建并推送镜像
export IMG=<your-registry>/metering:<tag>
make docker-build docker-push IMG=$IMG
```

## 生成物约束

以下文件由 `controller-gen` 自动生成，严禁手工修改：

- [`config/crd/bases/*.yaml`](../config/crd/bases/) — 由 `make manifests` 生成
- [`config/rbac/role.yaml`](../config/rbac/role.yaml) — 由 `make manifests` 生成
- [`api/v1alpha1/zz_generated.deepcopy.go`](../api/v1alpha1/zz_generated.deepcopy.go) — 由 `make generate` 生成

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或通过 `workflow_dispatch` 指定 `version`）触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建多架构镜像 `ghcr.io/scclabs/metering:<version>`（`linux/amd64,linux/arm64`）并发布 Helm Chart `oci://ghcr.io/scclabs/charts/metering:<version>`。发布前需同步更新 [`charts/metering/Chart.yaml`](../charts/metering/Chart.yaml) 中的版本。
