# 安装与配置

## 前置条件

- Kubernetes 1.30+（默认开启的 `ValidatingAdmissionPolicy` 防篡改保护需要 1.30+；在更低版本上需设置 `admissionPolicy.enabled=false`）
- `kubectl`；使用 Helm 安装时需 Helm v3.8+（OCI 仓库）

## Helm 安装

```bash
# 从 OCI 仓库安装
helm install metering oci://ghcr.io/scclabs/charts/metering \
  --namespace metering-system --create-namespace

# 或从本地 Chart 安装
helm install metering ./charts/metering --namespace metering-system --create-namespace
```

> 建议使用 `metering-system` 作为发布 Namespace：它属于内置受保护 Namespace，且导出 Sink 的凭据与 TLS Secret 只能放在控制器所在 Namespace 并携带标签 `metering.scclabs.dev/export-secret: "true"`。

验证安装：

```bash
kubectl get pods -n metering-system
kubectl get customresourcedefinitions | grep metering.scclabs.dev
```

### 水平分片

```bash
helm upgrade --install metering ./charts/metering -n metering-system \
  --set sharding.shards=3
```

`sharding.shards > 1` 时 Chart 渲染 `StatefulSet`（`replicas = shards`，`podManagementPolicy: Parallel`）与无头 Service `<release>-shards`，并向每个 Pod 传入 `--shard-total=<shards> --shard-index=-1`：控制器从 `POD_NAME` 的 StatefulSet 序号解析自身分片号。分片规则：

- Namespace `ns` 归属分片 `fnv1a64(ns) % shards`，同一租户的全部资源始终由同一分片计量；对于单 Namespace 承载数十万 Pod 的超大租户，可通过 `sharding.subshardNamespaces`（`--subshard-namespaces`，支持逗号分隔列表或 `"*"`）启用对象级子分片（`fnv1a64(ns/kind/name) % shards`），将该租户资源跨全部分片均匀打散；
- `Node` 按其 `tenantNamespaceLabel` 指向的 Namespace 归属分片；
- 每个分片使用独立的选主租约 `metering.scclabs.dev-shard-<i>`（并把高频 `settledWindowEnd` 水位线写入该专属 Lease 注解，避免多分片同时更新 `ResourceMeter.status` 产生 409 冲突）；
- 调整分片数时，各分片在停机前先刷写检查点与待发导出（或落盘溢出 WAL）再释放租约，新拓扑从 `settledWindowEnd` 接续；缩容后的孤立高分片账本由 `shard=0` 自动接管 GC。

## Helm Chart 参数（`charts/metering/values.yaml`）

下表与 `values.yaml` 一一对应（由 `make verify-consistency` 双向校验键与默认值）。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `nameOverride` | `""` | 部分覆盖资源名称前缀 |
| `fullnameOverride` | `""` | 完全覆盖资源名称前缀 |
| `manager.enabled` | `true` | 是否部署控制器 |
| `manager.replicas` | `1` | 非分片模式下的 Deployment 副本数；多余副本仅作选主热备，不提升吞吐 |
| `manager.image.repository` | `ghcr.io/scclabs/metering` | 镜像仓库（可带 `@sha256:` 摘要） |
| `manager.image.tag` | `""` | 镜像标签，空则使用 Chart `appVersion` |
| `manager.image.pullPolicy` | `IfNotPresent` | 镜像拉取策略 |
| `manager.imagePullSecrets` | `[]` | 镜像拉取凭据 |
| `manager.clusterName` | `""` | `--cluster-name`，写入账本、导出记录与指标的集群标识 |
| `manager.leaderElect` | `true` | `--leader-elect` |
| `manager.workers` | `4` | `--workers`，并发资源事件处理 Worker 数 |
| `manager.kubeAPI.qps` | `50` | `--kube-api-qps` |
| `manager.kubeAPI.burst` | `100` | `--kube-api-burst` |
| `manager.gcInterval` | `15m` | `--gc-interval`，导出重试与 TTL 清理后台循环间隔 |
| `manager.maxSummaryGroupsPerNS` | `500` | `--max-summary-groups-per-ns`，单租户单汇总窗口最大维度分组数（超限折叠至 `_overflow`） |
| `manager.peakUsageObservation.enabled` | `false` | `--enable-peak-usage-observation`，开启可选 `metrics.k8s.io` PodMetrics 峰值伴生观测 |
| `manager.peakUsageObservation.interval` | `60s` | `--peak-sample-interval`，峰值伴生观测采样间隔 |
| `manager.export.allowInsecureHTTP` | `false` | `--export-allow-insecure-http`，允许 `http://` Sink 端点（不推荐） |
| `manager.export.allowCIDRs` | `[]` | `--export-allow-cidrs`，SSRF 防护下显式放行的私网网段（如集群内 MinIO） |
| `manager.export.batchSize` | `5000` | `--export-batch-size`，单个导出微批的最大记录数 |
| `manager.export.flushInterval` | `2s` | `--export-flush-interval`，未满批次的最长刷出延迟 |
| `manager.export.spillover.enabled` | `false` | 启用本地导出溢出 WAL（`--export-spill-dir` / `--export-spill-max-bytes`，两阶段 `PeekOldest`/`Ack`） |
| `manager.export.spillover.path` | `/var/lib/metering/spill` | 溢出 WAL 容器挂载目录 |
| `manager.export.spillover.maxBytes` | `1073741824` | 溢出 WAL 最大磁盘字节数（默认 1GiB） |
| `manager.export.spillover.sizeLimit` | `1Gi` | 未启用持久化时溢出 WAL `emptyDir` 容量上限 |
| `manager.export.spillover.persistence.enabled` | `false` | 使用 PVC 持久化溢出 WAL（Deployment 创建 `<release>-spill` PVC；分片 StatefulSet 使用 `volumeClaimTemplates`），防止 Pod 重启丢失 `StreamOnly` 溢出数据 |
| `manager.export.spillover.persistence.existingClaim` | `""` | 溢出 WAL 使用已有 PVC |
| `manager.export.spillover.persistence.storageClassName` | `""` | 溢出 WAL 存储类 |
| `manager.export.spillover.persistence.accessModes` | `[ReadWriteOnce]` | 溢出 WAL 访问模式 |
| `manager.export.spillover.persistence.size` | `2Gi` | 溢出 WAL PVC 容量 |
| `manager.export.fileRoot.enabled` | `false` | 启用 File Sink 沙箱根目录（`--export-file-root`）；关闭时所有 File Sink 被拒绝 |
| `manager.export.fileRoot.path` | `/var/lib/metering/export` | 导出卷在容器内的挂载路径（即 `--export-file-root`） |
| `manager.export.fileRoot.emptyDir.sizeLimit` | `1Gi` | 未启用持久化时使用的 `emptyDir` 容量上限 |
| `manager.export.fileRoot.persistence.enabled` | `false` | 使用 PVC 持久化导出目录（Deployment 创建 `<release>-export` PVC；分片 StatefulSet 使用 `volumeClaimTemplates`） |
| `manager.export.fileRoot.persistence.existingClaim` | `""` | 使用已有 PVC |
| `manager.export.fileRoot.persistence.storageClassName` | `""` | 存储类 |
| `manager.export.fileRoot.persistence.accessModes` | `[ReadWriteOnce]` | 访问模式 |
| `manager.export.fileRoot.persistence.size` | `10Gi` | 容量 |
| `manager.log.level` | `info` | `--zap-log-level` |
| `manager.log.encoder` | `json` | `--zap-encoder` |
| `manager.args` | `[]` | 追加到 `/manager` 的参数，每项经 `tpl` 渲染并加引号 |
| `manager.extraEnv` | `[]` | 额外环境变量（`POD_NAMESPACE`、`POD_NAME` 始终注入） |
| `manager.healthProbe.port` | `8081` | `/healthz`、`/readyz` 端口 |
| `manager.podSecurityContext` | `runAsNonRoot: true`，`seccompProfile: RuntimeDefault` | Pod 安全上下文（`runAsNonRoot` 强制为 `true`） |
| `manager.securityContext` | `seccompProfile: RuntimeDefault` | 容器安全上下文；合并到不可移除基线之上：`privileged: false`、`allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`runAsNonRoot: true`、`capabilities.drop: [ALL]`（并清除 `capabilities.add`） |
| `manager.resources` | requests `10m`/`64Mi`，limits `500m`/`256Mi` | 资源配额 |
| `manager.affinity` | `{}` | 亲和性 |
| `manager.nodeSelector` | `{}` | 节点选择器 |
| `manager.tolerations` | `[]` | 容忍 |
| `manager.strategy` | `{}` | Deployment 更新策略（分片 StatefulSet 忽略） |
| `manager.priorityClassName` | `""` | 优先级类 |
| `manager.topologySpreadConstraints` | `[]` | 拓扑分布约束 |
| `manager.terminationGracePeriodSeconds` | `45` | 优雅停机时长，需覆盖检查点刷写（12s）、导出排空/溢出落盘（10s）与 Sink 关闭 |
| `manager.labels` | `{}` | Deployment / StatefulSet 额外标签 |
| `manager.annotations` | `{}` | Deployment / StatefulSet 额外注解 |
| `manager.pod.labels` | `{}` | Pod 额外标签 |
| `manager.pod.annotations` | `{}` | Pod 额外注解 |
| `manager.extraVolumes` | `[]` | 额外卷 |
| `manager.extraVolumeMounts` | `[]` | 额外挂载 |
| `sharding.shards` | `1` | 分片数；`>1` 渲染 StatefulSet、无头 Service 并传入 `--shard-total`/`--shard-index=-1` |
| `sharding.subshardNamespaces` | `""` | `--subshard-namespaces`，逗号分隔的超大租户 Namespace 列表（或 `"*"`），对其下资源按对象粒度跨全部分片一致性哈希打散 |
| `rbac.features.nodes` | `true` | 授予 `nodes` get/list/watch（Node 计量） |
| `rbac.features.services` | `true` | 授予 `services` get/list/watch（LoadBalancer 计量） |
| `rbac.features.quotas` | `true` | 授予 `resourcequotas` get/list/watch（ResourceQuota 计量） |
| `rbac.features.dra` | `true` | 授予 `resource.k8s.io` `resourceclaims` get（DRA 计量） |
| `rbac.features.snapshots` | `false` | 授予 `snapshot.storage.k8s.io` `volumesnapshots` get/list/watch（VolumeSnapshot 计量） |
| `rbac.features.gatewayApi` | `false` | 授予 `gateway.networking.k8s.io` `gateways` get/list/watch（Gateway API 计量） |
| `rbac.features.podMetrics` | `false` | 授予 `metrics.k8s.io` `pods` get/list（可选实际峰值伴生观测） |
| `rbac.helpers.enabled` | `false` | 安装辅助 ClusterRole：`resourcemeter` admin/editor/viewer 与账本 admin/viewer（租户对账本只读） |
| `rbac.extraRules` | `[]` | 追加到 ClusterRole 的规则（如多层自定义属主 CRD 的 `get` 权限） |
| `serviceAccount.enabled` | `true` | 是否创建 ServiceAccount |
| `serviceAccount.name` | `""` | 使用已有 ServiceAccount（`enabled=false` 时必填） |
| `serviceAccount.annotations` | `{}` | ServiceAccount 注解 |
| `serviceAccount.labels` | `{}` | ServiceAccount 标签 |
| `crd.enabled` | `true` | 随 Chart 安装 3 个 CRD |
| `crd.keep` | `true` | 卸载时保留 CRD（`helm.sh/resource-policy: keep`） |
| `metrics.enabled` | `true` | 启用指标端点与 Service |
| `metrics.port` | `8443` | 指标端口（容器端口名 `https`/`http`） |
| `metrics.secure` | `true` | HTTPS + TokenReview/SubjectAccessReview 鉴权；`false` 为纯 HTTP |
| `metrics.tls.existingSecret` | `""` | 已有 `kubernetes.io/tls` Secret（`tls.crt`/`tls.key`），挂载为指标服务证书并传入 `--metrics-cert-path`；为空时使用 controller-runtime 自签证书 |
| `metrics.tls.caCertKey` | `ca.crt` | `existingSecret` 中供 ServiceMonitor 校验服务端的 CA 键；无 `existingSecret` 时 ServiceMonitor 使用 `insecureSkipVerify`（安装时 `NOTES.txt` 会打印安全提示） |
| `prometheus.enabled` | `false` | 创建 `ServiceMonitor`（Bearer Token + CA，不使用客户端私钥） |
| `prometheus.labels` | `{}` | ServiceMonitor 标签 |
| `prometheus.annotations` | `{}` | ServiceMonitor 注解 |
| `prometheus.rules.enabled` | `false` | 创建 `PrometheusRule`（仅当 `prometheus.enabled=true`） |
| `prometheus.rules.namespace` | `""` | PrometheusRule 所在 Namespace（默认发布 Namespace） |
| `prometheus.rules.labels` | `{}` | PrometheusRule 标签 |
| `prometheus.rules.annotations` | `{}` | PrometheusRule 注解 |
| `prometheus.rules.additionalRules` | `[]` | 追加告警规则 |
| `podDisruptionBudget.enabled` | `false` | 创建 PodDisruptionBudget |
| `podDisruptionBudget.minAvailable` | `1` | 最少可用 |
| `podDisruptionBudget.maxUnavailable` | `null` | 设置后优先于 `minAvailable` |
| `podDisruptionBudget.unhealthyPodEvictionPolicy` | `""` | `IfHealthyBudget` 或 `AlwaysAllow`（空为集群默认） |
| `admissionPolicy.enabled` | `true` | 部署保护账本与 Node 租户标签的 `ValidatingAdmissionPolicy` 与 Binding（K8s 1.30+） |
| `admissionPolicy.failurePolicy` | `Fail` | 失败策略 |
| `admissionPolicy.validationActions` | `[Deny]` | 校验动作 |
| `admissionPolicy.exemptUsers` | `[]` | 豁免用户 |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 豁免用户组 |
| `admissionPolicy.namespaceSelector` | `{}` | 限定账本防篡改 Binding 生效的 Namespace |
| `grafana.dashboard.enabled` | `false` | 创建 Grafana Dashboard ConfigMap（内容同 `examples/dashboards/metering-overview.json`） |
| `grafana.dashboard.namespace` | `""` | ConfigMap 所在 Namespace |
| `grafana.dashboard.labels` | `{}` | Sidecar 发现标签，如 `{grafana_dashboard: "1"}`；默认不设置 |
| `grafana.dashboard.annotations` | `{}` | ConfigMap 注解 |
| `networkPolicy.enabled` | `false` | 创建入口与出口 NetworkPolicy |
| `networkPolicy.metrics.namespaceSelector` | `matchLabels: {metrics: enabled}` | 允许抓取指标的来源 Namespace |
| `networkPolicy.apiServer.cidrs` | `[]` | API Server 地址段；为空时允许访问任意目的地的 `ports`（安装时 `NOTES.txt` 会打印安全提示） |
| `networkPolicy.apiServer.ports` | `[443, 6443]` | API Server 端口 |
| `networkPolicy.egress.dns` | kube-system / `k8s-app: kube-dns` | DNS 出口（53 UDP/TCP）的 `namespaceSelector` 与 `podSelector` |
| `networkPolicy.egress.extraRules` | `[]` | 导出目的地（Webhook / S3 / OTLP / Kafka）的额外出口规则 |

已移除的参数：`rbac.namespaced`（控制器始终使用 ClusterRole + 发布 Namespace 内的 Secret Role）、`certManager.*`（改用 `metrics.tls.existingSecret`）。

## Kustomize / 清单部署

[`dist/install.yaml`](../dist/install.yaml) 由 `config/default` 生成，包含 CRD、RBAC（ClusterRole + `metering-system` 内的 Secret Role）、控制器 Deployment（指向发布镜像而非 `controller:latest`）、指标 Service 与集群级 `ValidatingAdmissionPolicy`（不包含错误 `namespace` 字段）：

```bash
make build-installer IMG=ghcr.io/scclabs/metering:0.8.0
kubectl apply -f dist/install.yaml
```

或：

```bash
make install
make deploy IMG=ghcr.io/scclabs/metering:0.8.0
```

> **Kustomize 与 Helm 的 RBAC 差异说明**：Helm Chart 默认仅开启核心计量权限，将 `rbac.features.snapshots`/`gatewayApi`/`podMetrics` 与辅助 ClusterRole（`rbac.helpers.enabled`）默认设为 `false`（启用 `manager.peakUsageObservation.enabled=true` 时自动授予 `podMetrics` 只读权限）；Kustomize 的 `config/rbac/role.yaml` 包含核心与 `VolumeSnapshot` 控制器 RBAC 规则（不含可选的 Gateway API `gateways` 与 `metrics.k8s.io/pods` 规则），生产环境优先推荐通过 Helm `rbac.features.*` 按需裁剪最小权限。

可选组件在 [`config/default/kustomization.yaml`](../config/default/kustomization.yaml) 中取消注释启用：`../prometheus`（ServiceMonitor）、`../network-policy`（入口与出口 NetworkPolicy）以及 `metrics_tls_patch.yaml`（从 Secret `metrics-server-cert` 挂载指标证书）。

## 算子命令行参数与环境变量

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--metrics-bind-address` | `0`（关闭；Chart 默认 `:8443`） | 指标服务地址 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` 监听地址 |
| `--leader-elect` | `false`（Chart 默认开启） | 启用选主；分片时每个分片使用租约 `metering.scclabs.dev-shard-<i>` |
| `--metrics-secure` | `true` | 指标端点使用 HTTPS 与 authn/authz |
| `--metrics-cert-path` | `""` | 指标证书目录；为空使用自签证书 |
| `--metrics-cert-name` | `tls.crt` | 证书文件名 |
| `--metrics-cert-key` | `tls.key` | 私钥文件名 |
| `--enable-http2` | `false` | 为指标服务启用 HTTP/2 |
| `--kube-api-qps` | `50` | Kubernetes API 客户端 QPS |
| `--kube-api-burst` | `100` | Kubernetes API 客户端 Burst |
| `--cluster-name` | `""` | 集群标识，写入账本 `spec.clusterName`、`metering.scclabs.dev/cluster` 标签、导出记录与指标 `cluster` 标签 |
| `--workers` | `4` | 并发资源事件处理 Worker 数 |
| `--shard-index` | `-1` | 分片序号；`-1` 从 `POD_NAME` 的 StatefulSet 序号解析（非 StatefulSet 时为 `0`） |
| `--shard-total` | `1` | 分片总数 |
| `--subshard-namespaces` | `""` | 逗号分隔的超大租户 Namespace 列表（或 `"*"`），按对象键跨全部分片打散计量 |
| `--export-allow-insecure-http` | `false` | 允许 `http://` Sink 端点 |
| `--export-allow-cidrs` | `""` | 逗号分隔的放行网段（覆盖 SSRF 默认拒绝的私网/保留网段） |
| `--export-file-root` | `""` | File Sink 沙箱根目录；为空时禁用 File Sink |
| `--export-spill-dir` | `""` | 本地导出溢出 WAL 目录（`os.Root` 沙箱）；为空时禁用 |
| `--export-spill-max-bytes` | `0` | 本地导出溢出 WAL 最大磁盘字节数（`0` 表示禁用） |
| `--export-batch-size` | `5000` | 导出微批最大记录数 |
| `--max-summary-groups-per-ns` | `500` | 单 Namespace 单汇总窗口最大维度分组数（超限折叠到 `_overflow` 桶） |
| `--export-flush-interval` | `2s` | 未满批次最长刷出间隔 |
| `--gc-interval` | `15m` | 导出重试与 TTL 清理循环间隔 |
| `--enable-peak-usage-observation` | `false` | 启用可选 `metrics.k8s.io` PodMetrics 峰值伴生观测（不影响确定性请求计量） |
| `--peak-sample-interval` | `60s` | 可选 PodMetrics 峰值伴生观测采样间隔 |
| `--zap-devel` | `false` | 开发模式日志 |
| `--zap-encoder` | `json`（devel 为 `console`） | 日志编码 |
| `--zap-log-level` | `info` | 日志级别（`debug`、`info`、`error` 或整数） |
| `--zap-stacktrace-level` | `error`（devel 为 `warn`） | 输出堆栈的最低级别 |
| `--zap-time-encoding` | `rfc3339` | 时间编码（`epoch`、`millis`、`nano`、`iso8601`、`rfc3339`、`rfc3339nano`） |

| 环境变量 | 说明 |
|---|---|
| `POD_NAMESPACE` | 控制器所在 Namespace（Downward API 注入）：Sink Secret 只从此 Namespace 读取，且此 Namespace 始终不被计量 |
| `POD_NAME` | Pod 名称；`--shard-index=-1` 时据此解析 StatefulSet 序号 |

## 安全模型

- **最小权限 RBAC 与显式 Secret 授权**：ClusterRole 仅包含资源只读（get/list/watch）、账本读写与事件写入；绝不包含 `secrets`。Secret 读取由发布 Namespace 内的 `Role`（仅 `get`）授予，且所有导出凭据/CA/mTLS Secret **必须**显式打标 `metering.scclabs.dev/export-secret: "true"`（可选 `metering.scclabs.dev/allowed-meters` / `allowed-hosts` 注解防 Confused-Deputy），凭据仅接受 `Opaque`（CA/mTLS 接受 `Opaque` 或 `kubernetes.io/tls`）。**注意**：拥有 `ResourceMeter` 写权限等价于可引用带授权标签的导出凭据，请仅授予平台管理员。
- **Secret 非缓存与动态轮转**：控制器对 `Secret`、`ResourceUsage`、`ResourceUsageSummary` 禁用 Informer 缓存；Secret 以 30s TTL（`singleflight` 去重）在导出热路径动态解析，支持无重启密钥轮换与 S3 STS 无静态密钥认证（`webIdentity`）。
- **自定义 CA / mTLS 与出口 SSRF 防护**：Webhook / S3 / OTLP / Kafka Sink 均支持 `caSecretRef` 私有 CA 与 `tlsSecretRef` 双向 TLS；未开启 `--export-allow-insecure-http` 时同时拒绝明文 HTTP 与明文 Kafka；拨号时校验解析出的实际 IP 并为每个 Kafka Broker 动态绑定 SNI，拒绝回环、链路本地（云元数据）、私网、CGNAT 与保留网段，可通过 `--export-allow-cidrs` 显式放行；Webhook HMAC 签名绑定 `X-Metering-Timestamp` 防重放；Webhook / OTLP 请求头受 CRD CEL、运行时与文档三端一致黑名单约束。
- **File Sink 与两阶段溢出 WAL 沙箱**：File Sink 仅在设置 `--export-file-root` 时可用，所有路径经 `os.Root` 解析，拒绝绝对路径、`..` 与越界符号链接，且错误消息脱敏宿主机路径；溢出 WAL 拒绝符号链接目录并以 `0700`/`0600` 最小权限落盘，采用 `PeekOldest`/`Ack` 两阶段确认与持久化 `Done` 状态；所有 CSV 输出（CLI 与导出 Sink）统一防御公式注入（含 Unicode 空白与 UTF-8 BOM）。
- **跨作用域隔离与账本防篡改**：`WorkloadResolver` 强制校验属主与被计量资源同 Namespace，拒绝集群级对象注入租户维度；CRD CEL 保证账本 `spec` 不可变、`status` 单调且封账后全字段冻结；默认开启的两条 `ValidatingAdmissionPolicy` 保护账本不可篡改，并阻止 `system:nodes` 修改节点 `metering.scclabs.dev/tenant-namespace` 标签。
- **容器加固**：`privileged: false`、非 root、只读根文件系统、禁止提权、清除 `capabilities.add` 并丢弃全部 capabilities，且无法通过 values 关闭。
- **NetworkPolicy**：启用后入口仅允许被选中 Namespace 抓取指标；出口仅允许 DNS、API Server 与 `networkPolicy.egress.extraRules` 中声明的导出目的地（`apiServer.cidrs` 为空时 `NOTES.txt` 会提示安全告警）。
- **指标端点**：默认 HTTPS + TokenReview/SubjectAccessReview；ServiceMonitor 使用 ServiceAccount Bearer Token 与 CA 校验，不分发客户端私钥。

## `kubectl-metering` CLI

`kubectl-metering` 是面向租户自助查询、批量导出与平台运维审计的 `kubectl` 插件，基于 `client-go` REST 分页接口、纯标准库 `pkg/exporter` 与 `pkg/metering` 构建（不链接 `controller-runtime`、`prometheus`、`franz-go` 或服务端 Sink），支持常规版（内置 Apache Parquet 流式导出）与极简版（`-tags noparquet` 剔除 Parquet 依赖）：

```bash
# 标准版（含 Parquet 导出）
make build-cli
install -m 0755 bin/kubectl-metering /usr/local/bin/kubectl-metering

# 极简版（-tags noparquet，无第三方压缩/Parquet 依赖）
make build-cli-minimal
```

全局参数（可放在子命令之前或之后）：`--kubeconfig`、`--context`。

通用筛选参数（`query`/`summary`、`export` 与 `audit` 共用）：

- `-n` / `--namespace`、`-A` / `--all-namespaces`
- `--meter`：按策略筛选
- `--workload`：按根负载筛选（`<name>` 或 `<kind>/<name>`）
- `--kind`：资源类型（全子命令统一支持 `Pod`/`po`、`pvc`、`vs`、`svc`、`gw`、`node`/`no`、`quota`/`rq` 等全部 7 类资源别名）
- `--cluster`：按来源集群筛选
- `--from` / `--to`：窗口重叠范围（RFC3339、`now` 或相对时长 `1h`、`24h`、`7d`、`2w`）
- `--source`：`usage`（默认，`ResourceUsage`）或 `summary`（`ResourceUsageSummary`）
- `--closed-only`：仅已封账窗口

```bash
# 聚合查询（--group-by 支持 namespace、workload、kind、dimension:<key>；-o table|json|csv）
kubectl metering query -A --from 24h
kubectl metering summary -A --source summary --closed-only --group-by dimension:team,kind

# 流式导出：
#   --format json|jsonl|cloudevents|focus|parquet|csv|csv-wide
#   其中 csv 为与 S3/File Sink 完全同构的 18 列无损展开长表（RFC3339 + 整数 quantity_seconds）；
#   csv-wide 为与 "query -o csv" 对齐的人类可读宽表（Core·h / GiB·h）；
#   parquet 支持 --compression zstd|snappy|gzip|none
kubectl metering export -A --from 7d --closed-only --format jsonl > usage.jsonl
kubectl metering export -A --from 7d --closed-only --format parquet --compression zstd > usage.parquet
kubectl metering export -n team-a --format csv > team-a-lossless.csv
kubectl metering export -n team-a --source summary --format csv-wide > team-a-wide.csv

# 运维诊断与审计（status / explain / audit）：
#   status --check-export 使用 PartialObjectMetadataList 统计 Usage + Summary 导出积压
#   explain 完整解析 WorkloadResolver 溯源、DRA ResourceClaim、loadBalancerClass 与 Node 租户归属
#   audit 校验窗口缺口、跨时长策略重叠、导出积压与 int64 饱和（支持 --max-tracked-resources）
kubectl metering status --check-export
kubectl metering explain pod/train-0 -n team-a
kubectl metering audit -A --from 24h
```

## Prometheus 指标

启用 `metrics.enabled=true` 后，`/metrics` 暴露以下指标。用量指标直接由 32 分桶内存计量引擎在抓取时惰性推算并按脱敏后的标签键饱和聚合，无需等待封账；无属主的独立资源统一归并为 `workload_name="_standalone"` 以控制基数，扩展资源基数上限（32 键）按 Meter 隔离。

| 指标 | 类型 | 说明 |
|---|---|---|
| `metering_usage_cpu_millicore_seconds_total` | Counter | 租户/根负载累计 CPU 毫核·秒 |
| `metering_usage_memory_byte_seconds_total` | Counter | 内存字节·秒 |
| `metering_usage_ephemeral_storage_byte_seconds_total` | Counter | 临时存储字节·秒 |
| `metering_usage_storage_byte_seconds_total` | Counter | PVC 存储字节·秒 |
| `metering_usage_snapshot_storage_byte_seconds_total` | Counter | VolumeSnapshot 存储字节·秒 |
| `metering_usage_extended_seconds_total` | Counter | 扩展资源单位·秒（`resource` 标签区分） |
| `metering_windows_sealed_total` | Counter | 已封账窗口数 |
| `metering_tracked_resources` | Gauge | 当前被计量的活跃资源数 |
| `metering_deleted_buffer_evictions_total` | Counter | 删除事件墓碑缓冲区满时的淘汰次数（`resource_kind`） |
| `metering_metric_cardinality_overflow_total` | Counter | Prometheus 标签基数达上限折叠至 `_overflow` 的次数（`type`） |
| `metering_records_expired_total` | Counter | TTL 到期删除的账本数 |
| `metering_export_total` | Counter | 导出结果计数（`sink`、`result`） |
| `metering_export_duration_seconds` | Histogram | 单次 Sink 请求耗时 |
| `metering_export_queue_depth` | Gauge | 导出队列积压记录数 |
| `metering_export_dropped_total` | Counter | 导出队列丢弃的记录数（`reason`）；被丢弃记录由后台循环从账本重试 |
| `metering_rollup_summaries_total` | Counter | 汇总窗口创建/封账次数 |
| `metering_engine_seal_duration_seconds` | Histogram | 窗口边界批量封账耗时 |
| `metering_ledger_writes_total` | Counter | 账本 API 写入（`type`、`op`、`result`） |
| `metering_reconcile_duration_seconds` | Histogram | 调谐耗时 |
| `metering_usage_saturated_total` | Counter | 饱和钳制（防 `int64` 溢出）次数 |
| `metering_rollup_cardinality_overflow_total` | Counter | Rollup 维度分组超限折叠至 `_overflow` 桶的次数 |
| `metering_export_spill_dropped_total` | Counter | 本地导出溢出 WAL 达到磁盘上限丢弃的记录数 |
| `metering_export_spill_bytes` | Gauge | 本地导出溢出 WAL 当前占用的磁盘字节数 |
| `metering_window_manifests_total` | Counter | 窗口封账对账回执（Window Manifest）投递计数（`sink`、`result`） |
| `metering_dryrun_estimated_records_total` | Counter | `spec.dryRun=true` 策略预演模式估算的封账记录数 |
| `metering_shard_active_slots` | Gauge | 本分片当前持有的活跃内存槽位数 |
| `metering_shard_top_namespace_ratio` | Gauge | 本分片最大单个 Namespace 占总槽位比例（0~1） |
| `metering_shard_seal_lag_seconds` | Gauge | 本分片 `settledWindowEnd` 相对当前 UTC 时间的延迟秒数 |

Chart 的 `PrometheusRule`（`prometheus.rules.enabled=true`）内置 11 条核心运维告警：`MeteringSealStalled`、`MeteringExportFailures`、`MeteringExportDropped`、`MeteringExportQueueBacklog`、`MeteringUsageSaturated`、`MeteringReconcileErrors`、`MeteringExportSpillDropped`、`MeteringShardSealLag`、`MeteringDeletedBufferEvictions`、`MeteringWindowManifestFailures`、`MeteringCardinalityOverflow`。Grafana 看板见 [`examples/dashboards/metering-overview.json`](../examples/dashboards/metering-overview.json)。
