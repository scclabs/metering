# 开发与发布

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go             # ResourceMeter CRD（策略、选择器、ledgerMode、PodPolicy、NodeMetering、Export、Rollup、分片状态）
  resourceusage_types.go             # ResourceUsage CRD（租户本地窗口明细账本、标签与 Condition 常量）
  resourceusagesummary_types.go      # ResourceUsageSummary CRD（周期汇总账本，sealedThrough 幂等）
cmd/
  main.go                            # 控制器 Manager 入口（最小 Scheme、单一 CRD 探测、缓存投影、分片、选主、优雅停机刷盘）
  kubectl-metering/main.go           # kubectl-metering CLI 入口
internal/controller/                 # 事件驱动计量、非破坏性封账落盘、Lease 水位线、并发导出与服务端窄查询 GC
internal/consistency/                # 16 项一致性门禁测试：参数/默认值/values/三类 CRD/Chart/RBAC/解耦/指标/枚举/安全头/install.yaml/同步产物/文档索引
pkg/metering/                        # 32 分桶 Dense-Swap 槽位引擎、配额提取、UTC 窗口、ownerReferences 溯源、选择器、饱和算术（零 controller-runtime / prometheus 依赖）
pkg/metering/prommetrics/            # 控制器专用惰性实时 Prometheus 用量采集器与自监控指标注册
pkg/exporter/                        # 100% 纯 Go 标准库导出核心（零第三方 / K8s 依赖）：ExportRecord、WindowManifest、零反射 JSON/CloudEvents/FOCUS/流式无损 CSV
pkg/exporter/k8s/                    # ResourceUsage / ResourceUsageSummary -> ExportRecord 轻量 K8s 适配层
pkg/exporter/sinks/                  # 服务端投递运行时：Webhook/S3(SigV4 + WebIdentity STS)/File(os.Root)/OTLP、两阶段 Peek/Ack 溢出 WAL、动态凭据/CA/mTLS 与 SSRF 策略
pkg/exporter/parquet/                # 可选 Apache Parquet 列式编码独立子包（CLI 支持 -tags noparquet 裁剪）
pkg/exporter/kafka/                  # 可选 Apache Kafka / Redpanda 流式导出独立子包（仅 cmd/main.go 空白导入）
pkg/cli/                             # kubectl-metering 子命令（client-go REST 分页 + 标准库 flag + 可选 parquet）
config/
  crd/bases/                         # 自动生成的 3 个 CRD（严禁手动编辑）
  rbac/role.yaml                     # 自动生成的 RBAC（ClusterRole + metering-system Secret Role，严禁手动编辑）
  default/                           # dist/install.yaml 的 Kustomize 入口（含集群级 ValidatingAdmissionPolicy）
  samples/                           # 示例 CR 清单（可编辑）
charts/metering/                     # Helm Chart
hack/sync-manifests.sh               # 生成物同步脚本（调用 hack/syncmanifests）
examples/dashboards/                 # Grafana 看板源文件
dist/install.yaml                    # Kustomize 聚合安装清单（同步脚本生成）
test/e2e/                            # 自动化端到端测试（真实 kube-apiserver+manager+CLI 全链路 + 真实集群 bz1-dev1 验证）
```

## 常用开发与校验命令

```bash
# 修改 *_types.go 或 kubebuilder 标记后重新生成清单与 DeepCopy
make manifests generate

# 同步 Chart CRD / manager-role / 看板并重建 dist/install.yaml
make sync-manifests

# 16 项一致性门禁（CI 与提交前必须通过）
make verify-consistency

# 格式化、静态检查、单元与 envtest 集成测试
make fmt vet
make test
make lint

# 构建控制器、标准 CLI 与极简 CLI（-tags noparquet）
make build
make build-cli
make build-cli-minimal

# 校验与渲染 Helm Chart
make helm-lint
make helm-template

# 本地运行控制器（使用当前 kubeconfig）
make install
make run

# 构建并推送多架构镜像（linux/amd64,linux/arm64）
make docker-buildx IMG=<registry>/metering:<tag>
```

### 基准与模糊测试

```bash
# 计量引擎与导出管道基准
go test ./pkg/metering/ -run '^$' -bench 'SlotEngine' -benchmem
go test ./pkg/exporter/ ./pkg/exporter/sinks/ -run '^$' -bench 'Benchmark' -benchmem
go test ./internal/controller/ -run '^$' -bench . -benchmem

# 模糊测试
go test ./pkg/metering/ -run '^$' -fuzz FuzzSliceAndIntegrate -fuzztime 60s
go test ./pkg/exporter/sinks/ -run '^$' -fuzz FuzzExportURLAndSSRF -fuzztime 60s
go test ./pkg/exporter/sinks/ -run '^$' -fuzz FuzzFileSinkSandbox -fuzztime 60s
```

## 生成物与 16 项一致性门禁

单一事实来源与派生物：

| 来源 | 派生物 | 生成方式 |
|---|---|---|
| `api/v1alpha1/*_types.go` | `config/crd/bases/*.yaml`、`zz_generated.deepcopy.go` | `make manifests generate` |
| `+kubebuilder:rbac` 标记 | `config/rbac/role.yaml` | `make manifests` |
| `config/crd/bases/*.yaml` | `charts/metering/templates/crd/*.yaml`（包裹 `crd.enabled` / `crd.keep`） | `hack/sync-manifests.sh` |
| `config/rbac/role.yaml` | `charts/metering/templates/rbac/manager-role.yaml`（按 `rbac.features.*` 裁剪，追加 `rbac.extraRules`；Role 生成到发布 Namespace） | `hack/sync-manifests.sh` |
| `examples/dashboards/*.json` | `charts/metering/dashboards/*.json` | `hack/sync-manifests.sh` |
| `config/default` | `dist/install.yaml` | `hack/sync-manifests.sh` |

```bash
# 直接运行同步脚本（优先 $KUSTOMIZE，其次 bin/kustomize，最后 PATH 中的 kustomize）
hack/sync-manifests.sh
KUSTOMIZE=$(pwd)/bin/kustomize hack/sync-manifests.sh
```

`make verify-consistency` 依次执行 `manifests generate fmt vet`、同步脚本、`go test ./internal/consistency/...` 与 `git diff --exit-code`。16 项自动化一致性门禁 `(a)`–`(p)` 覆盖：

1. `(a)` `cmd/` 全部命令行参数（含 zap 与 Duration 默认值）与 [deployment.md](deployment.md#算子命令行参数与环境变量) 双向一致；
2. `(b)` `charts/metering/values.yaml` 全部键路径与 [deployment.md](deployment.md#helm-chart-参数chartsmeteringvaluesyaml) 双向一致；
3. `(c)` `ResourceMeter` 的每个 `spec.*` 与 `status.*` 字段路径都在 [crd.md](crd.md) 中以反引号引用；
4. `(d)` Chart CRD 模板与 `config/crd/bases` 去除 Helm 包裹后逐字节一致；
5. `(e)` 架构解耦与最小权限门禁：`pkg/exporter` 100% 纯 Go 标准库（零第三方 / K8s 依赖）、`pkg/metering` 零 `controller-runtime`/`prometheus`、`pkg/cli` 零服务端 `pkg/exporter/sinks`/`franz-go`、`ClusterRole` 零 `secrets`；
6. `(f)` 纯计量边界门禁：API 严禁引入任何价格/货币/计费字段；
7. `(g)` `pkg/cli` 全部已注册子命令均在 [deployment.md](deployment.md#kubectl-metering-cli) 中记录；
8. `(h)` `ResourceUsage` 与 `ResourceUsageSummary` 的全部 `spec.*` / `status.*` 字段均在 [crd.md](crd.md) 中记录；
9. `(i)` Prometheus 指标三端一致：代码注册 ↔ [deployment.md](deployment.md#prometheus-指标) ↔ Grafana 看板与 `PrometheusRule`；
10. `(j)` 全部 `MeteredResourceKind`、内置维度字段与 `ResourceMeter` Condition 均在 [crd.md](crd.md) 中记录；
11. `(k)` 运行时请求头黑名单（`pkg/exporter/sinks`）↔ CRD CEL（`webhook`/`otlp` 与 `sinks[].webhook`/`sinks[].otlp`）↔ [crd.md](crd.md) 三端一致；
12. `(l)` `docs/*.md` 与 `README.md` 文档索引双向一致；
13. `(m)` `cmd/main.go` Duration 参数默认值与 `charts/metering/values.yaml` 标量默认值同 [deployment.md](deployment.md) 一致；
14. `(n)` `ResourceMeter.status.*` 全路径在 [crd.md](crd.md) 中完整覆盖；
15. `(o)` `dist/install.yaml` 校验：集群级 `ValidatingAdmissionPolicy*` 无 `metadata.namespace`、`policyName` 与策略名精确匹配、且不包含 `image: controller:latest`；
16. `(p)` `charts/metering/dashboards/metering-overview.json` 与 `examples/dashboards/metering-overview.json` 逐字节一致，且 `charts/metering/templates/rbac/manager-role.yaml` 与 `config/rbac/role.yaml` 保持同步。

## CI 与发布

- **持续集成**（[`.github/workflows/ci.yml`](../.github/workflows/ci.yml)）：每个 PR 与 `main` 推送自动执行 `make verify-consistency`、`make lint`、`make helm-lint`、多拓扑 `helm template`、全量 `go test -race`（含 envtest 与 `-tags noparquet`）以及标准/极简二进制构建。
- **版本发布**（[`.github/workflows/release.yml`](../.github/workflows/release.yml)）：推送 `v<major>.<minor>.<patch>` 标签（或通过 `workflow_dispatch` 指定 `version`）后先执行全量验证门禁，通过后构建多架构镜像 `ghcr.io/scclabs/metering:<version>`（`linux/amd64,linux/arm64`）、发布 Helm Chart `oci://ghcr.io/scclabs/charts/metering:<version>`，并生成注入正式镜像版本号的 `install-v<version>.yaml` 与多架构 `kubectl-metering`（标准版 + 极简 `-tags noparquet` 版）及 `checksums.txt` 附挂至 GitHub Release。发布前请同步更新 [`charts/metering/Chart.yaml`](../charts/metering/Chart.yaml) 与 [`config/manager/kustomization.yaml`](../config/manager/kustomization.yaml) 的版本号。
