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
	"os"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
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
	"github.com/scclabs/metering/pkg/metering"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(meteringv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var meterConcurrency int
	var usageConcurrency int
	var clusterName string
	var tlsOpts []func(*tls.Config)

	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server.")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 50, "Maximum queries per second to the Kubernetes API server.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 100, "Maximum burst for throttle to the Kubernetes API server.")
	flag.IntVar(&meterConcurrency, "resourcemeter-concurrency", 4, "Maximum concurrent reconciles for ResourceMeter.")
	flag.IntVar(&usageConcurrency, "resourceusage-concurrency", 4, "Maximum concurrent reconciles for ResourceUsage.")
	flag.StringVar(&clusterName, "cluster-name", "",
		"Cluster identifier stamped onto usage records, exports, and Prometheus metrics.")

	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			setupLog.Info("Disabling HTTP/2")
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	restConfig := ctrl.GetConfigOrDie()
	if kubeAPIQPS > 0 {
		restConfig.QPS = float32(kubeAPIQPS)
	}
	if kubeAPIBurst > 0 {
		restConfig.Burst = kubeAPIBurst
	}

	defaultSecretNamespace := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	if defaultSecretNamespace == "" {
		defaultSecretNamespace = "metering-system"
	}

	enableVolumeSnapshots := detectVolumeSnapshotCRD(restConfig)

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "metering.scclabs.dev",
		Cache: cache.Options{
			DefaultTransform: metering.StripMetadataForCache,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {
					Transform:             metering.CompactPodForCache,
					UnsafeDisableDeepCopy: new(true),
				},
				&corev1.PersistentVolumeClaim{}: {
					Transform:             metering.CompactPVCForCache,
					UnsafeDisableDeepCopy: new(true),
				},
				&corev1.Node{}: {
					Transform:             metering.CompactNodeForCache,
					UnsafeDisableDeepCopy: new(true),
				},
				&corev1.Namespace{}: {
					Transform:             metering.CompactNamespaceForCache,
					UnsafeDisableDeepCopy: new(true),
				},
				&corev1.Service{}: {
					Transform:             metering.CompactServiceForCache,
					UnsafeDisableDeepCopy: new(true),
				},
				&corev1.ResourceQuota{}: {
					Transform:             metering.CompactResourceQuotaForCache,
					UnsafeDisableDeepCopy: new(true),
				},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	recorder := mgr.GetEventRecorder("metering-controller")
	meterReconciler := &controller.ResourceMeterReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: meterConcurrency,
		ClusterName:             clusterName,
		Recorder:                recorder,
		EnableVolumeSnapshots:   enableVolumeSnapshots,
		DefaultSecretNamespace:  defaultSecretNamespace,
	}
	if err := meterReconciler.SetupWithManager(mgr); err != nil {
		logSetupControllerErr(err, "resourcemeter")
		os.Exit(1)
	}
	if err := (&controller.ResourceUsageReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: usageConcurrency,
		ClusterName:             clusterName,
		Recorder:                recorder,
		DefaultSecretNamespace:  defaultSecretNamespace,
	}).SetupWithManager(mgr); err != nil {
		logSetupControllerErr(err, "resourceusage")
		os.Exit(1)
	}
	if err := (&controller.ResourceUsageSummaryReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: usageConcurrency,
		ClusterName:             clusterName,
		Recorder:                recorder,
		DefaultSecretNamespace:  defaultSecretNamespace,
	}).SetupWithManager(mgr); err != nil {
		logSetupControllerErr(err, "resourceusagesummary")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager", "cluster", clusterName, "volumeSnapshots", enableVolumeSnapshots)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := meterReconciler.FlushPendingDeleted(shutdownCtx); err != nil {
		setupLog.Error(err, "Failed to flush pending deleted snapshots during shutdown")
	}
}

func logSetupControllerErr(err error, name string) {
	setupLog.Error(err, "Failed to create controller", "controller", name)
}

func detectVolumeSnapshotCRD(cfg *rest.Config) bool {
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		setupLog.Info("Discovery client unavailable; VolumeSnapshot metering disabled", "reason", err.Error())
		return false
	}
	resList, err := dc.ServerResourcesForGroupVersion("snapshot.storage.k8s.io/v1")
	if err != nil || resList == nil {
		setupLog.Info("VolumeSnapshot API not detected; VolumeSnapshot metering disabled")
		return false
	}
	for i := range resList.APIResources {
		res := &resList.APIResources[i]
		if res.Kind == "VolumeSnapshot" && !strings.Contains(res.Name, "/") {
			setupLog.Info("Detected snapshot.storage.k8s.io/v1 VolumeSnapshot CRD; enabling VolumeSnapshot metering")
			return true
		}
	}
	return false
}
