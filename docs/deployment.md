# 安装与配置

## 前置条件

- Kubernetes 集群 1.20+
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
| `manager.image.repository` / `tag` / `pullPolicy` | `ghcr.io/scclabs/metering` / Chart `appVersion` / `IfNotPresent` | 算子镜像 |
| `manager.args` | `[--leader-elect]` | 额外传递给 `/manager` 的参数 |
| `manager.healthProbe.port` | `8081` | `/healthz`、`/readyz` 端口 |
| `manager.resources` | requests `10m`/`64Mi`，limits `500m`/`128Mi` | 控制器资源配额 |
| `rbac.namespaced` | `false` | `false` 安装 ClusterRole（全集群计量）；`true` 安装 Role（仅发布命名空间） |
| `rbac.helpers.enabled` | `false` | 是否安装 `ResourceMeter`（ClusterRole）/`ResourceUsage` 的 admin/editor/viewer 辅助角色 |
| `rbac.extraRules` | `[]` | 可选附加 RBAC 规则（用于多层嵌套第三方自定义 CRD 的元数据读取） |
| `crd.enabled` / `crd.keep` | `true` / `true` | 是否随 Chart 安装 CRD 并保留 `helm.sh/resource-policy: keep` |
| `metrics.enabled` / `port` / `secure` | `true` / `8443` / `true` | 控制器指标端点及 HTTPS authn/authz 开关 |
| `prometheus.enabled` | `false` | 是否创建 Prometheus `ServiceMonitor` |
| `networkPolicy.enabled` | `false` | 是否启用入口 `NetworkPolicy` |
| `certManager.enabled` | `false` | 是否启用 cert-manager 为指标端点签发 TLS 证书 |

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

## 算子命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--leader-elect` | `false`（Chart 默认开启） | 启用选主 |
| `--health-probe-bind-address` | `:8081` | `/healthz` 与 `/readyz` 监听地址 |
| `--metrics-bind-address` | `0`（关闭） | 指标地址（`:8443` HTTPS 或 `:8080` HTTP） |
| `--metrics-secure` | `true` | 指标端点是否启用 HTTPS 与 authn/authz |
| `--enable-http2` | `false` | 是否为指标服务器启用 HTTP/2 |
| `--kube-api-qps` | `50` | Kubernetes API 客户端 QPS 上限 |
| `--kube-api-burst` | `100` | Kubernetes API 客户端突发 Burst 上限 |
| `--resourcemeter-concurrency` | `4` | `ResourceMeter` / Pod / PVC 事件并发调谐 Worker 数 |
| `--resourceusage-concurrency` | `4` | `ResourceUsage` TTL 清理并发调谐 Worker 数 |
