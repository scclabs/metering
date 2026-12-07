# 安装与配置

## 前置条件

- Kubernetes 集群 1.20+（若启用 `admissionPolicy.enabled=true` 的 `ValidatingAdmissionPolicy` 防篡改保护，需 Kubernetes 1.30+）
- `kubectl` 配置正确（使用 Helm 安装时需 Helm v3+）

## Helm 安装

```bash
# 从 OCI 仓库安装
helm install metering oci://ghcr.io/scclabs/charts/metering \
  --namespace metering-system --create-namespace

# 或从本地 Chart 安装
helm install metering ./charts/metering --namespace metering-system --create-namespace
```

验证安装：

```bash
kubectl get pods -n metering-system
kubectl get customresourcedefinitions | grep metering.scclabs.dev
```

## Helm Chart 参数（`charts/metering/values.yaml`）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `manager.enabled` | `true` | 是否部署控制器 Manager |
| `manager.replicas` | `1` | 控制器副本数 |
| `manager.image.repository` / `tag` / `pullPolicy` | `ghcr.io/scclabs/metering` / Chart `appVersion` / `IfNotPresent` | 算子镜像配置 |
| `manager.clusterName` | `""` | 集群标识；非空时向控制器注入 `--cluster-name=<value>` |
| `manager.args` | `[--leader-elect]` | 额外传递给 `/manager` 的命令行参数 |
| `manager.healthProbe.port` | `8081` | `/healthz`、`/readyz` 探针端口 |
| `manager.resources` | requests `10m`/`64Mi`，limits `500m`/`128Mi` | 控制器资源配额 |
| `manager.terminationGracePeriodSeconds` | `30` | 优雅停机宽限时间（配合停机 15s 删除快照刷盘） |
| `rbac.namespaced` | `false` | `false` 安装 ClusterRole（全集群计量）；`true` 安装 Role（仅发布命名空间） |
| `rbac.helpers.enabled` | `false` | 是否为 `ResourceMeter`（ClusterRole）及 `ResourceUsage`/`ResourceUsageSummary`（随 `rbac.namespaced` 适配 Scope）安装 admin/editor/viewer 辅助角色 |
| `rbac.extraRules` | `[]` | 可选附加 RBAC 规则（用于多层嵌套第三方自定义 CRD 的元数据读取） |
| `crd.enabled` / `crd.keep` | `true` / `true` | 是否随 Chart 安装 3 个 CRD 并保留 `helm.sh/resource-policy: keep` |
| `metrics.enabled` / `port` / `secure` | `true` / `8443` / `true` | 控制器指标端点及 HTTPS authn/authz 开关 |
| `certManager.enabled` | `false` | 是否启用 cert-manager 为指标端点签发 TLS 证书 |
| `prometheus.enabled` | `false` | 是否创建 Prometheus `ServiceMonitor` |
| `prometheus.rules.enabled` | `false` | 是否安装 `PrometheusRule` 告警规则（支持 `namespace`、`labels`、`annotations` 与 `additionalRules`） |
| `podDisruptionBudget.enabled` | `false` | 是否创建控制器 `PodDisruptionBudget`（默认 `minAvailable: 1`，可选 `maxUnavailable` 与 `unhealthyPodEvictionPolicy`） |
| `admissionPolicy.enabled` | `false` | 是否启用 `ValidatingAdmissionPolicy` 与 Binding（K8s 1.30+），保护 `ResourceUsage`/`ResourceUsageSummary` 及 `/status` 仅允许控制器 SA 与豁免主体写入/删除 |
| `admissionPolicy.failurePolicy` / `validationActions` | `Fail` / `["Deny"]` | 准入策略失败策略与校验动作 |
| `admissionPolicy.exemptUsers` / `exemptGroups` | `[]` / `["system:masters"]` | 豁免的管理员用户或用户组列表 |
| `admissionPolicy.namespaceSelector` | `{}` | 可选限制 `ValidatingAdmissionPolicyBinding` 生效范围的 Namespace 选择器 |
| `grafana.dashboard.enabled` | `false` | 是否创建带 `grafana_dashboard: "1"` 标签的 Grafana Dashboard ConfigMap（支持 `namespace`、`labels`、`annotations`） |
| `networkPolicy.enabled` | `false` | 是否启用入口 `NetworkPolicy` |

## Kustomize / 清单部署

使用预构建或自行生成的 [`dist/install.yaml`](../dist/install.yaml)：

```bash
# 使用仓库内清单或重新生成
make build-installer IMG=ghcr.io/scclabs/metering:latest
kubectl apply -f dist/install.yaml
```

或直接通过 `Makefile` 安装 CRD 并部署控制器：

```bash
make install
make deploy IMG=ghcr.io/scclabs/metering:latest
```

## 算子命令行参数与环境变量

| 参数 / 环境变量 | 默认值 | 说明 |
|---|---|---|
| `--cluster-name` | `""` | 集群标识，写入 `ResourceUsage`/`ResourceUsageSummary`、`ExportRecord` 及 Prometheus `cluster` 标签 |
| `--leader-elect` | `false`（Chart 默认开启） | 启用多副本选主 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` 监听地址 |
| `--metrics-bind-address` | `0`（关闭，Chart 默认 `:8443`） | 指标服务地址（`:8443` HTTPS 或 `:8080` HTTP） |
| `--metrics-secure` | `true` | 指标端点是否启用 HTTPS 与 authn/authz 鉴权过滤 |
| `--enable-http2` | `false` | 是否为指标服务器启用 HTTP/2 |
| `--kube-api-qps` | `50` | Kubernetes API 客户端 QPS 上限 |
| `--kube-api-burst` | `100` | Kubernetes API 客户端突发 Burst 上限 |
| `--resourcemeter-concurrency` | `4` | `ResourceMeter` 与资源事件并发调谐 Worker 数 |
| `--resourceusage-concurrency` | `4` | `ResourceUsage` 与 `ResourceUsageSummary` 导出及 TTL 清理并发 Worker 数 |
| `POD_NAMESPACE`（环境变量） | `"metering-system"` | 当 `export.*.secretRef.namespace` 未指定时，作为读取 Sink Secret 的默认命名空间（Helm Deployment 自动通过 Downward API 注入 Pod 所在命名空间） |

## `kubectl-metering` CLI 安装与使用

`kubectl-metering` 是面向租户自助查询与平台批量导出的 `kubectl` 插件，支持按时间窗口重叠、策略、工作负载、资源类型与维度聚合查询，以及输出标准 JSONL、CSV 与无定价 FinOps FOCUS 格式。

### 构建与安装

```bash
# 本地编译至 bin/kubectl-metering
make build-cli

# 安装至 PATH 后即可直接作为 kubectl metering 插件调用
install -m 0755 bin/kubectl-metering /usr/local/bin/kubectl-metering
```

### 常用子命令与参数

全局参数：`--kubeconfig`、`--context`。

通用筛选参数（`query` 与 `export` 共用）：
- `-n` / `--namespace`：指定租户 Namespace（默认取当前 kubeconfig context 命名空间）
- `-A` / `--all-namespaces`：跨全集群命名空间查询
- `--meter`：按 `spec.meterRef` 筛选策略
- `--workload`：按 `spec.workloadRef` 筛选根负载（支持 `<name>` 或 `<kind>/<name>`）
- `--kind`：按资源类型筛选（如 `Pod`、`PersistentVolumeClaim`/`pvc`、`VolumeSnapshot`/`vs`、`Service`、`Node`、`ResourceQuota`）
- `--from` / `--to`：按 `[from, to)` 窗口重叠范围筛选（支持 RFC3339 时间戳、`now` 或相对时长如 `1h`、`24h`、`7d`、`2w`）
- `--source`：数据源 CRD，`usage`（默认，查询 `ResourceUsage`）或 `summary`（查询 `ResourceUsageSummary`）
- `--closed-only`：仅包含已封账（`windowClosed=true`）窗口

#### 1. `query`（别名 `summary`）— 聚合查询

支持 `--group-by`（默认 `namespace,workload`，可选 `namespace`、`workload`、`kind`、`dimension:<key>`，支持逗号分隔或重复传参）与 `-o` / `--output`（`table`、`json`、`csv`）：

```bash
# 查看全集群过去 24 小时按 namespace 与 workload 聚合的表格汇总
kubectl metering query -A --from 24h

# 按团队维度与资源类型查看已封账汇总记录（ResourceUsageSummary）
kubectl metering summary -A --source summary --closed-only \
  --group-by dimension:team,kind -o table

# 导出 JSON 聚合结果供脚本消费
kubectl metering query -n team-alpha --from 7d -o json
```

#### 2. `export` — 标准化账本导出

支持 `--format`：`jsonl`（默认，每行一条规范化 `ExportRecord`）、`csv`（扁平单条记录 CSV，含 `cpuCoreHours`、`memGiBHours`、`storageGiBHours`、`snapshotGiBHours`、`extendedUnitsHours` 与 JSON 序列化 `dimensions`）、`focus`（纯用量、零单价/零货币字段的 FinOps FOCUS JSONL 行）：

```bash
# 导出过去 7 天已封账明细为 FinOps FOCUS JSONL
kubectl metering export -A --from 7d --closed-only --format focus > usage-focus.jsonl

# 导出指定命名空间汇总数据为 CSV
kubectl metering export -n team-alpha --source summary --format csv > team-alpha.csv
```

## Prometheus 指标与自监控清单

启用 `metrics.enabled=true` 后，算子 `/metrics` 端点暴露以下业务及自监控指标：

| 指标名称 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `metering_tenant_resource_usage_total` | Counter | `cluster`, `meter`, `namespace`, `workload_kind`, `workload_name`, `resource`, `unit` | 租户与根负载累计申请资源·秒增量（受基数上限保护，超限归入 `_overflow` / `extended_overflow`） |
| `metering_open_windows` | Gauge | `cluster`, `meter` | 当前未封账（open）的 `ResourceUsage` 窗口数量 |
| `metering_windows_sealed_total` | Counter | `cluster`, `meter`, `resource_kind` | 累计封账（`windowClosed=true`）的窗口总数（含 `ResourceUsageSummary`） |
| `metering_records_expired_total` | Counter | `cluster`, `resource_kind` | 因 TTL 到期被清理删除的已封账记录总数 |
| `metering_tracked_resources` | Gauge | `cluster`, `meter`, `resource_kind` | 最近一次全量调谐观察到的活跃受计量资源数量 |
| `metering_deleted_buffer_evictions_total` | Counter | `resource_kind` | 在完成最终封账前因容量或 TTL 被淘汰出内存删除快照缓存的条目数 |
| `metering_metric_cardinality_overflow_total` | Counter | `type` | Prometheus 标签基数达到上限（`workload` / `extended_resource`）的溢出触发次数 |
| `metering_reconcile_duration_seconds` | Histogram | `controller`, `result` | 各控制器调谐耗时分布（`resourcemeter`、`resourceusage`、`resourceusagesummary`） |
| `metering_export_total` | Counter | `cluster`, `meter`, `sink`, `result` | 外部 Sink 导出成功/失败计数（`webhook` / `s3` / `file` / `config`） |
| `metering_export_duration_seconds` | Histogram | `sink` | 外部 Sink 导出单次请求耗时分布（秒） |
| `metering_rollup_summaries_total` | Counter | `cluster`, `meter` | 累计生成或更新的 `ResourceUsageSummary` 窗口次数 |
