/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/internal/controller"
	_ "github.com/scclabs/metering/pkg/exporter/kafka"
	_ "github.com/scclabs/metering/pkg/exporter/parquet"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	// Register only the schemes actually used by the manager (avoids linking ~30 unused k8s API groups).
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(eventsv1.AddToScheme(scheme))
	utilruntime.Must(meteringv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

type flags struct {
	metricsAddr, probeAddr                           string
	metricsCertPath, metricsCertName, metricsCertKey string
	enableLeaderElection, secureMetrics, enableHTTP2 bool
	kubeAPIQPS                                       float64
	kubeAPIBurst                                     int
	clusterName                                      string
	workers, shardIndex, shardTotal                  int
	subshardNamespaces                               string
	exportAllowHTTP                                  bool
	exportAllowCIDRs, exportFileRoot, exportSpillDir string
	exportSpillMaxBytes                              int64
	exportBatchSize, maxSummaryGroupsPerNS           int
	exportFlushInterval, gcInterval                  time.Duration
	enablePeakUsageObservation                       bool
	peakSampleInterval                               time.Duration
}

func parseFlags() (*flags, zap.Options) {
	f := &flags{}
	flag.StringVar(&f.metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&f.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&f.enableLeaderElection, "leader-elect", false,
		"Enable leader election (one active replica per shard).")
	flag.BoolVar(&f.secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&f.metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&f.metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&f.metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&f.enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the metrics server.")
	flag.Float64Var(&f.kubeAPIQPS, "kube-api-qps", 50, "Maximum queries per second to the Kubernetes API server.")
	flag.IntVar(&f.kubeAPIBurst, "kube-api-burst", 100, "Maximum burst for throttle to the Kubernetes API server.")
	flag.StringVar(&f.clusterName, "cluster-name", "",
		"Cluster identifier stamped onto usage records, exports, and Prometheus metrics.")
	flag.IntVar(&f.workers, "workers", 4, "Concurrent reconciles and ledger writers per controller.")
	flag.IntVar(&f.shardIndex, "shard-index", -1,
		"Shard index of this replica; -1 derives it from the StatefulSet ordinal of POD_NAME or the hostname.")
	flag.IntVar(&f.shardTotal, "shard-total", 1, "Total number of tenant Namespace shards.")
	flag.StringVar(&f.subshardNamespaces, "subshard-namespaces", "",
		"Comma-separated oversized tenant Namespaces (or '*' for all) sub-sharded across all shards by object key.")
	flag.BoolVar(&f.exportAllowHTTP, "export-allow-insecure-http", false, "Allow plain http:// export destinations.")
	flag.StringVar(&f.exportAllowCIDRs, "export-allow-cidrs", "",
		"Comma separated CIDRs re-allowed as export destinations (private ranges are denied by default).")
	flag.StringVar(&f.exportFileRoot, "export-file-root", "", "Sandbox root for the file sink; empty disables it.")
	flag.StringVar(&f.exportSpillDir, "export-spill-dir", "",
		"Local spillover WAL directory for StreamOnly/queue overflow; empty disables it.")
	flag.Int64Var(&f.exportSpillMaxBytes, "export-spill-max-bytes", 0,
		"Maximum disk bytes for the local export spillover WAL (0 disables it).")
	flag.IntVar(&f.exportBatchSize, "export-batch-size", 5000, "Maximum records per export batch.")
	flag.IntVar(&f.maxSummaryGroupsPerNS, "max-summary-groups-per-ns", 500,
		"Maximum rollup summary groups per Namespace per rollup window before collapsing to _overflow.")
	flag.DurationVar(&f.exportFlushInterval, "export-flush-interval", 2*time.Second, "Export batch flush interval.")
	flag.DurationVar(&f.gcInterval, "gc-interval", 15*time.Minute, "Ledger TTL and export-retry sweep interval.")
	flag.BoolVar(&f.enablePeakUsageObservation, "enable-peak-usage-observation", false,
		"Enable optional PodMetrics peak usage observation (informational only; does not affect request metering).")
	flag.DurationVar(&f.peakSampleInterval, "peak-sample-interval", 60*time.Second,
		"Sampling interval for optional PodMetrics peak usage observation.")
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	return f, opts
}

// shardOrdinal parses the trailing StatefulSet ordinal of POD_NAME (or the hostname).
func shardOrdinal() (int, error) {
	name := strings.TrimSpace(os.Getenv("POD_NAME"))
	if name == "" {
		var err error
		if name, err = os.Hostname(); err != nil {
			return 0, err
		}
	}
	i := strings.LastIndexByte(name, '-')
	if i < 0 {
		return 0, fmt.Errorf("cannot derive shard ordinal from %q", name)
	}
	return strconv.Atoi(name[i+1:])
}

func main() {
	f, zopts := parseFlags()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zopts)))
	if err := run(f); err != nil {
		setupLog.Error(err, "Manager exited with error")
		os.Exit(1)
	}
}

func run(f *flags) error {
	if f.shardTotal < 1 {
		return fmt.Errorf("--shard-total must be >= 1")
	}
	if f.shardIndex < 0 {
		if f.shardTotal == 1 {
			f.shardIndex = 0
		} else {
			idx, err := shardOrdinal()
			if err != nil {
				return err
			}
			f.shardIndex = idx
		}
	}
	if f.shardIndex >= f.shardTotal {
		return fmt.Errorf("--shard-index %d out of range for --shard-total %d", f.shardIndex, f.shardTotal)
	}
	cidrs, err := sinks.ParseCIDRList(f.exportAllowCIDRs)
	if err != nil {
		return fmt.Errorf("--export-allow-cidrs: %w", err)
	}

	var tlsOpts []func(*tls.Config)
	// HTTP/2 stays disabled by default (HTTP/2 Stream Cancellation and Rapid Reset CVEs).
	if !f.enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) { c.NextProtos = []string{"http/1.1"} })
	}
	metricsOpts := metricsserver.Options{BindAddress: f.metricsAddr, SecureServing: f.secureMetrics, TLSOpts: tlsOpts}
	if f.secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	if f.metricsCertPath != "" {
		metricsOpts.CertDir, metricsOpts.CertName = f.metricsCertPath, f.metricsCertName
		metricsOpts.KeyName = f.metricsCertKey
	}

	restConfig := ctrl.GetConfigOrDie()
	if f.kubeAPIQPS > 0 {
		restConfig.QPS = float32(f.kubeAPIQPS)
	}
	if f.kubeAPIBurst > 0 {
		restConfig.Burst = f.kubeAPIBurst
	}
	controllerNS := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	if controllerNS == "" {
		controllerNS = "metering-system"
	}

	ctx := ctrl.SetupSignalHandler()
	loadAnnotationWhitelist(ctx, restConfig)
	protected := append(append([]string(nil), meteringv1alpha1.ProtectedSystemNamespaces...), controllerNS)
	subshard := metering.ParseSubshardNamespaces(f.subshardNamespaces)
	metering.SetCacheObjectFilter(func(ns string, kind meteringv1alpha1.MeteredResourceKind, name string) bool {
		if ns == "" {
			return true
		}
		if slices.Contains(protected, ns) {
			return false
		}
		if f.shardTotal <= 1 {
			return true
		}
		return metering.ShardFor(ns, kind, name, f.shardTotal, subshard) == f.shardIndex
	})

	byObject := map[client.Object]cache.ByObject{
		&corev1.Pod{}:                   {Transform: metering.CompactPodForCache, UnsafeDisableDeepCopy: new(true)},
		&corev1.PersistentVolumeClaim{}: {Transform: metering.CompactPVCForCache, UnsafeDisableDeepCopy: new(true)},
		&corev1.Node{}:                  {Transform: metering.CompactNodeForCache, UnsafeDisableDeepCopy: new(true)},
		&corev1.Namespace{}:             {Transform: metering.CompactNamespaceForCache, UnsafeDisableDeepCopy: new(true)},
		&corev1.Service{}:               {Transform: metering.CompactServiceForCache, UnsafeDisableDeepCopy: new(true)},
		&corev1.ResourceQuota{}:         {Transform: metering.CompactResourceQuotaForCache, UnsafeDisableDeepCopy: new(true)},
	}
	vsServed, gwServed := discoverOptionalAPIs(restConfig)
	if vsServed {
		vs := &unstructured.Unstructured{}
		vs.SetGroupVersionKind(metering.VolumeSnapshotGVK)
		byObject[vs] = cache.ByObject{Transform: metering.CompactVolumeSnapshotForCache}
	}
	if gwServed {
		gw := &unstructured.Unstructured{}
		gw.SetGroupVersionKind(metering.GatewayGVK)
		byObject[gw] = cache.ByObject{Transform: metering.CompactGatewayForCache}
	}

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsOpts,
		HealthProbeBindAddress:        f.probeAddr,
		LeaderElection:                f.enableLeaderElection,
		LeaderElectionID:              fmt.Sprintf("metering.scclabs.dev-shard-%d", f.shardIndex),
		LeaderElectionNamespace:       controllerNS,
		LeaderElectionReleaseOnCancel: true,
		Cache:                         cache.Options{DefaultTransform: metering.StripMetadataForCache, ByObject: byObject},
		Client: client.Options{Cache: &client.CacheOptions{
			// Ledger objects, Leases, and Secrets are never cached: they are read page-wise or on demand.
			DisableFor: []client.Object{
				&meteringv1alpha1.ResourceUsage{}, &meteringv1alpha1.ResourceUsageSummary{},
				&corev1.Secret{}, &coordinationv1.Lease{},
			},
			Unstructured: true,
		}},
	})
	if err != nil {
		return fmt.Errorf("creating manager: %w", err)
	}

	m := controller.New(mgr, controller.Options{
		ClusterName: f.clusterName, Workers: f.workers,
		ShardIndex: f.shardIndex, ShardTotal: f.shardTotal,
		SubshardNamespaces: f.subshardNamespaces, ControllerNamespace: controllerNS,
		ExportPolicy: sinks.Policy{AllowInsecureHTTP: f.exportAllowHTTP, AllowCIDRs: cidrs,
			FileRoot: strings.TrimSpace(f.exportFileRoot)},
		ExportBatchSize: f.exportBatchSize, ExportFlushInterval: f.exportFlushInterval,
		ExportSpillDir: strings.TrimSpace(f.exportSpillDir), ExportSpillMaxBytes: f.exportSpillMaxBytes,
		MaxSummaryGroupsPerNS:      f.maxSummaryGroupsPerNS,
		EnablePeakUsageObservation: f.enablePeakUsageObservation,
		PeakSampleInterval:         f.peakSampleInterval,
		GCInterval:                 f.gcInterval,
		VSEnabled:                  &vsServed,
		GWEnabled:                  &gwServed,
	})
	if err := m.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up controllers: %w", err)
	}
	// +kubebuilder:scaffold:builder
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}

	setupLog.Info("Starting manager", "cluster", f.clusterName, "shard", f.shardIndex, "shards", f.shardTotal)
	return mgr.Start(ctx)
}

// loadAnnotationWhitelist projects only the annotation keys referenced by existing meters into the
// informer caches. New annotation keys added later are hot-widened in-place by reconcileMeter.
func loadAnnotationWhitelist(ctx context.Context, cfg *rest.Config) {
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "Building bootstrap client failed; caching no annotations")
		return
	}
	var meters meteringv1alpha1.ResourceMeterList
	if err := c.List(ctx, &meters); err != nil {
		setupLog.Error(err, "Listing ResourceMeters failed; caching no annotations")
		return
	}
	keys := metering.AnnotationKeysForMeters(meters.Items)
	metering.SetAnnotationWhitelist(keys)
	setupLog.Info("Annotation cache projection configured", "keys", len(keys))
}

func discoverOptionalAPIs(cfg *rest.Config) (vsServed, gwServed bool) {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, false
	}
	hasKind := func(gv, kind string) bool {
		resList, err := dc.ServerResourcesForGroupVersion(gv)
		if err != nil || resList == nil {
			return false
		}
		for i := range resList.APIResources {
			if res := &resList.APIResources[i]; res.Kind == kind && !strings.Contains(res.Name, "/") {
				return true
			}
		}
		return false
	}
	vsServed = hasKind(metering.VolumeSnapshotAPIVersion, "VolumeSnapshot")
	if !vsServed {
		setupLog.Info("VolumeSnapshot API not served; VolumeSnapshot metering disabled")
	}
	gwServed = hasKind(metering.GatewayAPIVersion, "Gateway")
	if !gwServed {
		setupLog.Info("Gateway API not served; Gateway metering disabled")
	}
	return vsServed, gwServed
}
