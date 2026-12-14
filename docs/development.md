# 开发与发布

## 项目结构

```text
api/v1alpha1/
  resourcemeter_types.go             # ResourceMeter CRD（策略、选择器、ledgerMode、PodPolicy、NodeMetering、Export、Rollup、分片状态）
  resourceusage_types.go             # ResourceUsage CRD（租户本地窗口明细账本、标签与 Condition 常量）
  resourceusagesummary_types.go      # ResourceUsageSummary CRD（周期汇总账本，sealedThrough 幂等）
cmd/
  main.go                            # 控制器 Manager 入口（参数、缓存投影、分片、选主、优雅停机检查点刷写）
  kubectl-metering/main.go           # kubectl-metering CLI 入口
internal/controller/                 # ResourceMeter 事件驱动计量、封账落盘、Namespace 刷盘、导出重试与 TTL 清理
internal/consistency/                # 12 项一致性门禁测试：参数/values/三类 CRD/Chart/RBAC/解耦/指标/枚举/安全头/文档索引
pkg/metering/                        # 纯净槽位计量引擎、配额提取、UTC 窗口、ownerReferences 溯源、选择器、饱和算术（零 controller-runtime / prometheus 依赖）
pkg/metering/prommetrics/            # 控制器专用惰性实时 Prometheus 用量采集器与自监控指标注册
pkg/exporter/                        # 100% 纯 Go 标准库导出核心：零反射 JSON/CloudEvents/FOCUS/CSV 编码、Webhook/S3/File/OTLP Sink、溢出 WAL 与 SSRF 策略
pkg/exporter/parquet/                # 可选 Apache Parquet 列式编码独立子包
pkg/exporter/kafka/                  # 可选 Apache Kafka / Redpanda 流式导出独立子包
pkg/cli/                             # kubectl-metering 子命令（client-go REST 分页 + 标准库 flag）
config/
  crd/bases/                         # 自动生成的 3 个 CRD（严禁手动编辑）
  rbac/role.yaml                     # 自动生成的 RBAC（ClusterRole + metering-system Secret Role，严禁手动编辑）
  default/                           # dist/install.yaml 的 Kustomize 入口（含 ValidatingAdmissionPolicy）
  samples/                           # 示例 CR 清单（可编辑）
charts/metering/                     # Helm Chart
hack/sync-manifests.sh               # 生成物同步脚本（调用 hack/syncmanifests）
examples/dashboards/                 # Grafana 看板源文件
dist/install.yaml                    # Kustomize 聚合安装清单（同步脚本生成）
test/e2e/                            # Kind 端到端测试
```

## 常用开发与校验命令

```bash
# 修改 *_types.go 或 kubebuilder 标记后重新生成清单与 DeepCopy
make manifests generate

# 同步 Chart CRD / manager-role / 看板并重建 dist/install.yaml
make sync-manifests

# 一致性门禁（CI 与提交前必须通过）
make verify-consistency

# 格式化、静态检查、单元与 envtest 集成测试
make fmt vet
make test
make lint

# 构建控制器与 CLI
make build
make build-cli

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
# 计量引擎与导出队列基准
go test ./pkg/metering/ -run '^$' -bench 'SlotEngine' -benchmem
go test ./pkg/exporter/ -run '^$' -bench 'BatchExporter' -benchmem
go test ./internal/controller/ -run '^$' -bench . -benchmem

# 模糊测试
go test ./pkg/metering/ -run '^$' -fuzz FuzzSliceAndIntegrate -fuzztime 60s
go test ./pkg/exporter/ -run '^$' -fuzz FuzzExportURLAndSSRF -fuzztime 60s
go test ./pkg/exporter/ -run '^$' -fuzz FuzzFileSinkSandbox -fuzztime 60s
```

## 生成物与一致性门禁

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

`make verify-consistency` 依次执行 `manifests generate fmt vet`、同步脚本、`go test ./internal/consistency/...` 与 `git diff --exit-code`。一致性测试校验：

1. `cmd/` 中注册的全部参数（含 zap 日志参数）与 [deployment.md](deployment.md#算子命令行参数与环境变量) 参数表双向一致，字面量默认值一致；
2. `charts/metering/values.yaml` 的每个键都在 [deployment.md](deployment.md#helm-chart-参数chartsmeteringvaluesyaml) 参数表中出现（允许以父键整体说明），且表中不存在已删除的键；
3. `ResourceMeter` 的每个 `spec` 字段路径都以 `` `spec.<path>` `` 形式出现在 [crd.md](crd.md)；
4. Chart CRD 与 `config/crd/bases` 去除 Helm 包裹后逐字节一致。

## 发布

推送 `v<major>.<minor>.<patch>` 标签（或通过 `workflow_dispatch` 指定 `version`）触发 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建多架构镜像 `ghcr.io/scclabs/metering:<version>`（`linux/amd64,linux/arm64`）并发布 Helm Chart `oci://ghcr.io/scclabs/charts/metering:<version>`。发布前同步更新 [`charts/metering/Chart.yaml`](../charts/metering/Chart.yaml) 中的 `version` / `appVersion`。
