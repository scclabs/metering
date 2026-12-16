//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	ctrlzap "sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/yaml"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/test/utils"
)

const (
	ctrlNamespace      = "metering-system"
	e2eLabelKey        = "metering.scclabs.dev/e2e-run"
	e2eClusterName     = "e2e-cluster"
	e2eContextKey      = "e2e"
	kindPod            = "Pod"
	rbacRoleUsageWrite = "e2e-sa-usage-writer"
	rbacRoleNodeUpdate = "e2e-node-updater"
	testPauseImage     = "pause:3.2"
	appsV1APIVersion   = "apps/v1"
	secretKeyBearer    = "bearerToken"
	secretKeyCA        = "ca.crt"
	e2eWALCASecret     = "e2e-wal-ca"
	e2eCABundleSecret  = "e2e-ca-bundle"
	labelKeyApp        = "app"
	labelKeyTeam       = "team"
	labelKeyJobID      = "job-id"
	labelKeyAppName    = "app.kubernetes.io/name"
	labelKeyInstType   = "node.kubernetes.io/instance-type"
	unstructuredStatus = "status"
	verbDelete         = "delete"
)

var (
	repoRootDir   string
	suiteTmpDir   string
	managerBin    string
	cliBin        string
	cliMinimalBin string

	// Control-plane mode state (when E2E_KUBE_CONTEXT is empty).
	liveContext    string
	testEnv        *envtest.Environment
	restCfg        *rest.Config
	kubeconfigPath string
	k8sScheme      *runtime.Scheme
	k8sClient      client.Client
	suiteRunID     string
)

// TestE2E runs the full automated end-to-end test suite.
//
// Execution modes:
//   - Default (E2E_KUBE_CONTEXT unset): boots an isolated real Kubernetes kube-apiserver + etcd
//     via envtest, installs the real CRDs and ValidatingAdmissionPolicies, compiles and executes the
//     real manager, kubectl-metering, and kubectl-metering-minimal binaries, and runs all positive,
//     negative/security, fault-injection, crash-recovery, multi-shard, and cleanup scenarios.
//   - Live cluster (E2E_KUBE_CONTEXT=bz1-dev1): runs live-cluster E2E scenarios directly against
//     the named kubeconfig context (real scheduler, kubelet, CSI, VAP, and CLI) without Kind/k3d.
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting metering end-to-end test suite\n")
	RunSpecs(t, "Metering E2E Suite")
}

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(ctrlzap.New(ctrlzap.WriteTo(GinkgoWriter), ctrlzap.UseDevMode(true)))
	SetDefaultEventuallyTimeout(45 * time.Second)
	SetDefaultEventuallyPollingInterval(250 * time.Millisecond)

	var err error
	repoRootDir, err = utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	suiteRunID = fmt.Sprintf("e2e-%d", time.Now().UTC().UnixNano()%1_000_000_000)

	suiteTmpDir, err = os.MkdirTemp("", "metering-e2e-*")
	Expect(err).NotTo(HaveOccurred())

	buildBinaries()

	liveContext = strings.TrimSpace(os.Getenv("E2E_KUBE_CONTEXT"))
	if liveContext != "" {
		_, _ = fmt.Fprintf(GinkgoWriter, "E2E live-cluster mode enabled (context=%s)\n", liveContext)
		return
	}

	setupControlPlane()
})

var _ = AfterSuite(func() {
	if liveContext == "" && testEnv != nil {
		if k8sClient != nil {
			verifyZeroControlPlaneOrphans(context.Background())
		}
		Expect(testEnv.Stop()).To(Succeed())
	}
	if suiteTmpDir != "" {
		_ = os.RemoveAll(suiteTmpDir)
	}
})

func buildBinaries() {
	managerBin = filepath.Join(suiteTmpDir, "manager")
	cliBin = filepath.Join(suiteTmpDir, "kubectl-metering")
	cliMinimalBin = filepath.Join(suiteTmpDir, "kubectl-metering-minimal")

	By("compiling refactored manager, kubectl-metering, and minimal (-tags noparquet) binaries")
	build := func(out string, extra ...string) {
		args := make([]string, 0, 4+len(extra))
		args = append(args, "build", "-trimpath", "-o", out)
		args = append(args, extra...)
		cmd := exec.Command("go", args...)
		cmd.Dir = repoRootDir
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		output, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "go %v failed:\n%s", args, string(output))
	}
	build(managerBin, "./cmd/main.go")
	build(cliBin, "./cmd/kubectl-metering")
	build(cliMinimalBin, "-tags", "noparquet", "./cmd/kubectl-metering")
}

func resolveEnvtestAssets() string {
	if v := strings.TrimSpace(os.Getenv("KUBEBUILDER_ASSETS")); v != "" {
		return v
	}
	setupBin := filepath.Join(repoRootDir, "bin", "setup-envtest")
	if _, err := os.Stat(setupBin); err != nil {
		cmd := exec.Command("make", "setup-envtest")
		cmd.Dir = repoRootDir
		out, mErr := cmd.CombinedOutput()
		Expect(mErr).NotTo(HaveOccurred(), "make setup-envtest failed:\n%s", string(out))
	}
	// Resolve k8s minor version from go.mod to match Makefile's ENVTEST_K8S_VERSION.
	verCmd := exec.Command("go", "list", "-m", "-f", "{{.Version}}", "k8s.io/api")
	verCmd.Dir = repoRootDir
	verOut, err := verCmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "resolve k8s.io/api version: %s", string(verOut))
	k8sVer := parseEnvtestMinor(strings.TrimSpace(string(verOut)))

	cmd := exec.Command(setupBin, "use", k8sVer, "--bin-dir", filepath.Join(repoRootDir, "bin"), "-p", "path")
	cmd.Dir = repoRootDir
	out, err := cmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "setup-envtest use %s failed:\n%s", k8sVer, string(out))
	return strings.TrimSpace(string(out))
}

func parseEnvtestMinor(modVer string) string {
	v := strings.TrimPrefix(modVer, "v")
	parts := strings.Split(v, ".")
	if len(parts) >= 2 {
		return "1." + parts[1]
	}
	return "1.35.0"
}

func setupControlPlane() {
	assets := resolveEnvtestAssets()
	Expect(assets).NotTo(BeEmpty(), "KUBEBUILDER_ASSETS must resolve")

	By("starting real Kubernetes kube-apiserver + etcd with real Metering, VolumeSnapshot, and Gateway CRDs")
	testEnv = &envtest.Environment{
		BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{filepath.Join(repoRootDir, "config", "crd", "bases")},
		CRDs:                  []*apiextensionsv1.CustomResourceDefinition{volumeSnapshotCRD(), gatewayCRD()},
		ErrorIfCRDPathMissing: true,
	}

	var err error
	restCfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(restCfg).NotTo(BeNil())

	k8sScheme = runtime.NewScheme()
	Expect(corev1.AddToScheme(k8sScheme)).To(Succeed())
	Expect(appsv1.AddToScheme(k8sScheme)).To(Succeed())
	Expect(coordinationv1.AddToScheme(k8sScheme)).To(Succeed())
	Expect(admissionregv1.AddToScheme(k8sScheme)).To(Succeed())
	Expect(rbacv1.AddToScheme(k8sScheme)).To(Succeed())
	Expect(meteringv1alpha1.AddToScheme(k8sScheme)).To(Succeed())

	k8sClient, err = client.New(restCfg, client.Options{Scheme: k8sScheme})
	Expect(err).NotTo(HaveOccurred())

	kubeconfigPath = filepath.Join(suiteTmpDir, "kubeconfig")
	writeRestConfigAsKubeconfig(restCfg, kubeconfigPath)

	ctx := context.Background()
	Expect(k8sClient.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: ctrlNamespace},
	})).To(Succeed())

	By("installing real ValidatingAdmissionPolicies (protect-usage-records & protect-node-tenant-label)")
	installAdmissionPolicies(ctx)
	installAdmissionTestRBAC(ctx)
}

// installAdmissionTestRBAC grants RBAC permissions to system:serviceaccounts (on ResourceUsages) and
// system:nodes (on Nodes) in envtest so that authorization passes and our security E2E tests prove
// that the real ValidatingAdmissionPolicy CEL expressions—not missing RBAC—reject forbidden writes
// while allowing kubelets to update unrelated Node labels.
func installAdmissionTestRBAC(ctx context.Context) {
	roles := []*rbacv1.ClusterRole{
		{
			ObjectMeta: metav1.ObjectMeta{Name: rbacRoleUsageWrite},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{meteringv1alpha1.GroupVersion.Group},
				Resources: []string{
					"resourceusages", "resourceusages/status",
					"resourceusagesummaries", "resourceusagesummaries/status",
				},
				Verbs: []string{"get", "list", "create", "update", "patch", verbDelete},
			}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: rbacRoleNodeUpdate},
			Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{""},
				Resources: []string{"nodes"},
				Verbs:     []string{"get", "update", "patch"},
			}},
		},
	}
	for _, r := range roles {
		Expect(k8sClient.Create(ctx, r)).To(Succeed())
	}
	bindings := []*rbacv1.ClusterRoleBinding{
		{
			ObjectMeta: metav1.ObjectMeta{Name: rbacRoleUsageWrite},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:serviceaccounts"}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: rbacRoleUsageWrite},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: rbacRoleNodeUpdate},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "system:nodes"}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: rbacRoleNodeUpdate},
		},
	}
	for _, b := range bindings {
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
	}
}

func writeRestConfigAsKubeconfig(cfg *rest.Config, outPath string) {
	kc := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			e2eContextKey: {
				Server:                   cfg.Host,
				CertificateAuthorityData: cfg.CAData,
			},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"admin": {
				ClientCertificateData: cfg.CertData,
				ClientKeyData:         cfg.KeyData,
				Token:                 cfg.BearerToken,
			},
		},
		Contexts: map[string]*clientcmdapi.Context{
			e2eContextKey: {
				Cluster:   e2eContextKey,
				AuthInfo:  "admin",
				Namespace: "default",
			},
		},
		CurrentContext: e2eContextKey,
	}
	Expect(clientcmd.WriteToFile(kc, outPath)).To(Succeed())
}

func installAdmissionPolicies(ctx context.Context) {
	raw, err := os.ReadFile(filepath.Join(repoRootDir, "config", "admission", "validating-admission-policy.yaml"))
	Expect(err).NotTo(HaveOccurred())
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		doc = strings.TrimSpace(doc)
		if doc == "" {
			continue
		}
		var metaObj struct {
			Kind string `json:"kind"`
		}
		Expect(yaml.Unmarshal([]byte(doc), &metaObj)).To(Succeed())
		switch metaObj.Kind {
		case "ValidatingAdmissionPolicy":
			var pol admissionregv1.ValidatingAdmissionPolicy
			Expect(yaml.Unmarshal([]byte(doc), &pol)).To(Succeed())
			Expect(k8sClient.Create(ctx, &pol)).To(Succeed())
		case "ValidatingAdmissionPolicyBinding":
			var bnd admissionregv1.ValidatingAdmissionPolicyBinding
			Expect(yaml.Unmarshal([]byte(doc), &bnd)).To(Succeed())
			Expect(k8sClient.Create(ctx, &bnd)).To(Succeed())
		}
	}
}

func volumeSnapshotCRD() *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: "volumesnapshots.snapshot.storage.k8s.io",
			Annotations: map[string]string{
				"api-approved.kubernetes.io": "https://github.com/kubernetes-csi/external-snapshotter/pull/139",
			},
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "snapshot.storage.k8s.io",
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "volumesnapshots",
				Singular: "volumesnapshot",
				Kind:     "VolumeSnapshot",
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    "v1",
				Served:  true,
				Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type:                   "object",
						XPreserveUnknownFields: &preserve,
					},
				},
			}},
		},
	}
}

func gatewayCRD() *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gateways.gateway.networking.k8s.io",
			Annotations: map[string]string{
				"api-approved.kubernetes.io": "https://github.com/kubernetes-sigs/gateway-api/pull/2466",
			},
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "gateway.networking.k8s.io",
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "gateways",
				Singular: "gateway",
				Kind:     "Gateway",
			},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    "v1",
				Served:  true,
				Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type:                   "object",
						XPreserveUnknownFields: &preserve,
					},
				},
			}},
		},
	}
}

func verifyZeroControlPlaneOrphans(ctx context.Context) {
	var meters meteringv1alpha1.ResourceMeterList
	Expect(k8sClient.List(ctx, &meters)).To(Succeed())
	Expect(meters.Items).To(BeEmpty(), "orphan ResourceMeters left after E2E suite")

	var usages meteringv1alpha1.ResourceUsageList
	Expect(k8sClient.List(ctx, &usages)).To(Succeed())
	Expect(usages.Items).To(BeEmpty(), "orphan ResourceUsages left after E2E suite")

	var sums meteringv1alpha1.ResourceUsageSummaryList
	Expect(k8sClient.List(ctx, &sums)).To(Succeed())
	Expect(sums.Items).To(BeEmpty(), "orphan ResourceUsageSummaries left after E2E suite")

	var nss corev1.NamespaceList
	Expect(k8sClient.List(ctx, &nss, client.MatchingLabels{e2eLabelKey: suiteRunID})).To(Succeed())
	Expect(nss.Items).To(BeEmpty(), "orphan E2E Namespaces left after E2E suite")

	var secs corev1.SecretList
	Expect(k8sClient.List(ctx, &secs, client.InNamespace(ctrlNamespace),
		client.MatchingLabels{e2eLabelKey: suiteRunID})).To(Succeed())
	Expect(secs.Items).To(BeEmpty(), "orphan E2E Secrets left in metering-system")

	var nodes corev1.NodeList
	Expect(k8sClient.List(ctx, &nodes, client.MatchingLabels{e2eLabelKey: suiteRunID})).To(Succeed())
	Expect(nodes.Items).To(BeEmpty(), "orphan E2E Nodes left after E2E suite")
}

func requireControlPlaneMode() {
	if liveContext != "" {
		Skip("control-plane E2E skipped when E2E_KUBE_CONTEXT is set")
	}
}

func requireLiveClusterMode() {
	if liveContext == "" {
		Skip("live-cluster E2E skipped when E2E_KUBE_CONTEXT is unset")
	}
}
