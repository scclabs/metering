# Changelog

All notable changes to `scclabs/metering` are documented in this file.
This project adheres to [Semantic Versioning](https://semver.org/).

## [v0.8.0] - 2026-12-16

### Breaking Changes
- **Zero-Trust Export Secret Opt-In (`AUTH-02`)**: Every Secret referenced by `secretRef`, `caSecretRef`, or `tlsSecretRef` in the controller Namespace must now explicitly carry label `metering.scclabs.dev/export-secret: "true"`. Credential Secrets only accept `type: Opaque`; CA/mTLS Secrets accept `Opaque` or `kubernetes.io/tls`. Optional annotations `metering.scclabs.dev/allowed-meters` and `metering.scclabs.dev/allowed-hosts` restrict Secret reuse across `ResourceMeter`s and destinations.
- **Pure-Stdlib `pkg/exporter` Package Split**: Moved Kubernetes record adapters to `pkg/exporter/k8s` and server delivery runtime (Webhook/S3/File/OTLP, WAL, SSRF/TLS) to `pkg/exporter/sinks`. Core `pkg/exporter` now has zero third-party or Kubernetes dependencies.
- **Removed Legacy Configuration & Scaffolding**: Removed obsolete `cert-manager` / Kind E2E scaffolding, unused `config/crd/kustomizeconfig.yaml`, and legacy Helm values superseded by structured `manager.export.*` configuration.

### Added
- **Dynamic Secret Rotation & Custom CA/mTLS (`ADD-01`)**: Webhook, S3, OTLP, and Kafka sinks dynamically refresh credentials and CA/mTLS TLS material without restarting the controller (`caSecretRef`, `tlsSecretRef`).
- **Per-Sink Failure Isolation & Two-Phase Spillover WAL (`ADD-02`, `ADD-04`)**: Failing or timing-out sinks never block healthy sinks; exhausted retries spill to a crash-safe two-phase `PeekOldest`/`Ack` disk WAL without duplicating already-acknowledged sinks. Added optional Spillover PVC support (`manager.export.spillover.persistence.*`).
- **S3 WebIdentity STS / IRSA Authentication (`ADD-03`)**: Pure-stdlib `AssumeRoleWithWebIdentity` support via `spec.export.s3.webIdentity` (mutually exclusive with static `secretRef`).
- **Rich OTLP Structured Attributes (`ADD-05`)**: Zero-reflection OTLP/HTTP Logs payloads emit full compute, storage, snapshot, extended device, workload, and dimension attributes with zero-timestamp protection.
- **Node Tenant-Label Anti-Spoofing Admission Policy (`AUTH-03`)**: Cluster-scoped `ValidatingAdmissionPolicy` (`protect-node-tenant-label`) forbids kubelets (`system:nodes`) from modifying `metering.scclabs.dev/tenant-namespace` on Nodes.
- **Minimal CLI Build (`-tags noparquet`)**: `make build-cli-minimal` produces a smaller `kubectl-metering` binary without Parquet dependencies while keeping CSV/JSONL/JSON/FOCUS exports intact.
- **16 Automated Consistency Gates & CI/Release Pipelines**: Expanded `internal/consistency` from 12 to 16 gates (`make verify-consistency`), added `.github/workflows/ci.yml`, and hardened `.github/workflows/release.yml` to publish multi-arch images, Helm OCI charts, stamped `install-v<version>.yaml`, standard/minimal CLI binaries, and `checksums.txt`.
- **Dual-Mode Automated E2E Suite (`test/e2e/`)**: Full real-process control-plane E2E (8 specs across all 7 metered kinds, KEP-753 resize, multi-sink TLS/HMAC/Parquet/OTLP/CSV, WAL isolation, `SIGTERM`/`SIGKILL` crash recovery, 2-shard concurrency, orphan GC) plus live-cluster E2E (`E2E_KUBE_CONTEXT`).

### Changed & Performance
- **10,000x-Scale Slot Engine & Low-Allocation Hot Paths**: 32-stripe dense-swap slot engine (`pkg/metering`), zero-reflection encoders (`pkg/exporter`), bounded buffer pooling, server-side metadata-only GC queries, and annotation cache projection (`--annotation-keys`).
- **In-Place `helm upgrade` Compatibility**: Preserved immutable `metering.selectorLabels` across upgrades while unifying `metering.labels` across PDB, Metrics Service, and RBAC templates.

### Security & Bug Fixes
- **`VULN-01` Saturated `int64` Arithmetic**: Prevented overflow wraparound under `MaxRequestsLimits` and multi-container resource summation.
- **`VULN-02` `/metrics` Collision DoS Guard**: Sanitized and deduplicated Prometheus label sets so colliding owner names never trigger HTTP 500 on `/metrics`.
- **`RACE-01` / `RACE-02` Concurrency Safety**: Atomic reference-counted `sinkSet` hot-swap prevents closing sinks during in-flight exports; per-meter `rollupMu` serializes summary folding.
- **`ROB-01`..`ROB-07` Robustness Fixes**: Restored downtime resize continuity, trailing `SummaryOnly` flush on meter deletion, scale-down `shard-0` orphan GC adoption, `runGC` honoring short `--gc-interval` warm-up delays (`min(30s, GCInterval)`), and incomplete `WindowManifest` suppression while WAL segments remain pending.
- **Included from `#20`**: Pure-stdlib decoupling foundation, dense-swap engine overhaul, and 12 initial consistency gates.

---

## [v0.6.0] - 2026-12-10
- Roadmap features F1–F10: Parquet/CSV export, multi-sink WAL, `WindowManifest`, OTLP/Kafka sinks, Gateway API metering, `DryRun`, dimension rollup, `kubectl-metering` ops commands, peak observation, and DevBox workload resolution RBAC (#13–#19).

## [v0.3.0] - 2026-12-06
- Namespace-scoped tenant metering `v1alpha1` redesign, security hardening, and scale/perf optimization (#11–#12).

## [v0.2.1] - 2026-11-30
- Split documentation into `docs/` and synchronized README API reference and Helm install guides (#9).

## [v0.2.0] - 2026-11-29
- Migrated module & API group to `scclabs/metering` (`metering.scclabs.dev`), added deterministic UTC hourly window slicing and KEP-753 GPU/RDMA metering (#6–#8).

## [v0.1.1] - 2026-11-24
- Pinned verified controller image digest in manager kustomization (#4–#5).

## [v0.1.0] - 2026-11-23
- Initial release of `metering` Kubernetes resource metering operator.

[v0.8.0]: https://github.com/scclabs/metering/compare/v0.6.0...v0.8.0
[v0.6.0]: https://github.com/scclabs/metering/compare/v0.3.0...v0.6.0
[v0.3.0]: https://github.com/scclabs/metering/compare/v0.2.1...v0.3.0
[v0.2.1]: https://github.com/scclabs/metering/compare/v0.2.0...v0.2.1
[v0.2.0]: https://github.com/scclabs/metering/compare/v0.1.1...v0.2.0
[v0.1.1]: https://github.com/scclabs/metering/compare/v0.1.0...v0.1.1
[v0.1.0]: https://github.com/scclabs/metering/releases/tag/v0.1.0
