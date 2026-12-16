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
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	livePauseImage    = "cr.dev1.bz1.paratera.com:7443/prod/pause:3.2"
	liveStorageClass  = "shared-nfs"
	liveGatewayClass  = "e2e-metering-gw"
	liveTeamLabelKey  = "e2e-team"
	liveTeamLabelVal  = "live-qa"
	liveVAPUsageName  = "metering-protect-usage-records"
	liveVAPNodeName   = "metering-protect-node-tenant-label"
	liveKindPVC       = "PersistentVolumeClaim"
	liveKindService   = "Service"
	liveKindQuota     = "ResourceQuota"
	liveKindGateway   = "Gateway"
	liveDeployAppName = "live-web"
	livePVCName       = "live-pvc"
	liveSvcName       = "live-lb"
	liveQuotaName     = "live-quota"
	liveGWName        = "live-gw"
	flagWaitTrue      = "--wait=true"
)

func kubectlLive(stdin string, args ...string) (string, error) {
	full := make([]string, 0, 2+len(args))
	full = append(full, "--context", liveContext)
	full = append(full, args...)
	cmd := exec.Command("kubectl", full...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func runCLILive(bin string, args ...string) (stdout, stderr string, err error) {
	full := make([]string, 0, 2+len(args))
	full = append(full, "--context", liveContext)
	full = append(full, args...)
	cmd := exec.Command(bin, full...)
	cmd.Dir = repoRootDir
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err = cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func waitLiveMeterCondition(meterName, condType, wantStatus string) {
	expr := fmt.Sprintf("jsonpath={.status.conditions[?(@.type=='%s')].status}", condType)
	Eventually(func() string {
		s, gErr := kubectlLive("", "get", "resourcemeter", meterName, "-o", expr)
		if gErr != nil {
			return ""
		}
		return strings.TrimSpace(s)
	}, 45*time.Second, 500*time.Millisecond).Should(Equal(wantStatus),
		"meter %s condition %s did not reach %s", meterName, condType, wantStatus)
}

func cleanupLiveNamespaceAndMeters(ns string, meters ...string) {
	for _, m := range meters {
		_, _ = kubectlLive("", verbDelete, "resourcemeter", m, "--ignore-not-found=true")
	}
	if ns != "" {
		_, _ = kubectlLive("", verbDelete, "namespace", ns, "--ignore-not-found=true", "--wait=false")
	}
	for _, m := range meters {
		Eventually(func() bool {
			_, mErr := kubectlLive("", "get", "resourcemeter", m)
			return mErr != nil
		}, 45*time.Second, 500*time.Millisecond).Should(BeTrue(), "live ResourceMeter %s was not deleted", m)
	}
	if ns != "" {
		Eventually(func() bool {
			_, nsErr := kubectlLive("", "get", "namespace", ns)
			return nsErr != nil
		}, 2*time.Minute, time.Second).Should(BeTrue(), "live Namespace %s was not deleted cleanly", ns)
	}
}

var _ = Describe("Live Cluster E2E (bz1-dev1)", Ordered, func() {
	BeforeAll(func() {
		requireLiveClusterMode()
	})

	It("meters live Pod, PVC, Service, ResourceQuota & Gateway, checks DryRun/Overlap/Paused, runs CLI", func() {
		ns := fmt.Sprintf("e2e-metering-%s-core", suiteRunID)
		meterName := fmt.Sprintf("e2e-live-%s-core", suiteRunID)
		dryMeter := fmt.Sprintf("e2e-live-%s-dry", suiteRunID)

		By("verifying metering-controller-manager, CRDs, and both ValidatingAdmissionPolicies are healthy")
		out, err := kubectlLive("", "get", "deploy", "metering-controller-manager",
			"-n", ctrlNamespace, "-o", "jsonpath={.status.availableReplicas}")
		Expect(err).NotTo(HaveOccurred(), "metering-controller-manager deploy check failed: %s", out)
		Expect(strings.TrimSpace(out)).To(Equal("1"), "expected 1 available metering-controller-manager replica")

		for _, pol := range []string{liveVAPUsageName, liveVAPNodeName} {
			out, err = kubectlLive("", "get", "validatingadmissionpolicy", pol)
			Expect(err).NotTo(HaveOccurred(), "VAP %s missing: %s", pol, out)
		}

		DeferCleanup(func() {
			cleanupLiveNamespaceAndMeters(ns, dryMeter, meterName)
		})

		By("creating isolated tenant Namespace and scoped multi-kind ResourceMeter")
		nsManifest := fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %s
  labels:
    %s: %s
    %s: %s
`, ns, liveTeamLabelKey, liveTeamLabelVal, e2eLabelKey, suiteRunID)
		out, err = kubectlLive(nsManifest, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create live namespace failed: %s", out)

		meterManifest := fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: %s
spec:
  windowDuration: 1m
  selector:
    resourceTypes:
      - Pod
      - PersistentVolumeClaim
      - Service
      - ResourceQuota
      - Gateway
    namespaces:
      - %s
  dimensions:
    namespaceLabels:
      - %s
    workloadLabels:
      - %s
    builtinFields:
      - topologyZone
`, meterName, ns, liveTeamLabelKey, labelKeyAppName)
		out, err = kubectlLive(meterManifest, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create live ResourceMeter failed: %s", out)
		waitLiveMeterCondition(meterName, "Ready", "True")

		By("creating real Deployment, PVC, ResourceQuota, LoadBalancer Service, and Gateway")
		workloadsManifest := fmt.Sprintf(`apiVersion: v1
kind: ResourceQuota
metadata:
  name: %s
  namespace: %s
spec:
  hard:
    requests.cpu: "2"
    requests.memory: 2Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
spec:
  storageClassName: %s
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 100Mi
---
apiVersion: v1
kind: Service
metadata:
  name: %s
  namespace: %s
spec:
  type: LoadBalancer
  loadBalancerClass: e2e.metering.scclabs.dev/test-lb
  selector:
    app: %s
  ports:
    - name: http
      port: 80
      targetPort: 80
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: %s
  namespace: %s
spec:
  gatewayClassName: %s
  listeners:
    - name: http
      protocol: HTTP
      port: 80
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: %s
  namespace: %s
  labels:
    %s: live-web-app
spec:
  replicas: 1
  selector:
    matchLabels:
      app: %s
  template:
    metadata:
      labels:
        app: %s
    spec:
      containers:
        - name: pause
          image: %s
          imagePullPolicy: IfNotPresent
          resources:
            requests:
              cpu: 100m
              memory: 64Mi
            limits:
              cpu: 200m
              memory: 128Mi
`,
			liveQuotaName, ns,
			livePVCName, ns, liveStorageClass,
			liveSvcName, ns, liveDeployAppName,
			liveGWName, ns, liveGatewayClass,
			liveDeployAppName, ns, labelKeyAppName, liveDeployAppName, liveDeployAppName, livePauseImage)
		out, err = kubectlLive(workloadsManifest, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "apply live workloads failed: %s", out)

		By("waiting for Pod Running, PVC Bound, LB Service IP assigned, and Gateway Programmed")
		Eventually(func() string {
			s, gErr := kubectlLive("", "get", "pods", "-n", ns, "-l", "app="+liveDeployAppName,
				"-o", "jsonpath={.items[0].status.phase}")
			if gErr != nil {
				return ""
			}
			return strings.TrimSpace(s)
		}, 90*time.Second, time.Second).Should(Equal("Running"))

		Eventually(func() string {
			s, gErr := kubectlLive("", "get", "pvc", livePVCName, "-n", ns, "-o", "jsonpath={.status.phase}")
			if gErr != nil {
				return ""
			}
			return strings.TrimSpace(s)
		}, 90*time.Second, time.Second).Should(Equal("Bound"))

		// Populate LoadBalancer & Gateway status via subresource so we never consume cluster MetalLB IPs.
		out, err = kubectlLive("", "patch", "svc", liveSvcName, "-n", ns, "--subresource=status",
			"--type=merge", "-p", `{"status":{"loadBalancer":{"ingress":[{"ip":"203.0.113.10"}]}}}`)
		Expect(err).NotTo(HaveOccurred(), "patch LoadBalancer Service status failed: %s", out)

		gwPatch := fmt.Sprintf(
			`{"status":{"addresses":[{"type":"IPAddress","value":"203.0.113.20"}],`+
				`"conditions":[{"type":"Programmed","status":"True","reason":"Programmed",`+
				`"message":"E2E provisioned","lastTransitionTime":%q}]}}`,
			time.Now().UTC().Format(time.RFC3339),
		)
		out, err = kubectlLive("", "patch", "gateway", liveGWName, "-n", ns, "--subresource=status",
			"--type=merge", "-p", gwPatch)
		Expect(err).NotTo(HaveOccurred(), "patch Gateway status failed: %s", out)

		podFinalizers, err := kubectlLive("", "get", "pods", "-n", ns, "-l", "app="+liveDeployAppName,
			"-o", "jsonpath={.items[0].metadata.finalizers}")
		Expect(err).NotTo(HaveOccurred())
		Expect(strings.TrimSpace(podFinalizers)).To(BeEmpty(), "metering must never inject Finalizers on business Pods")

		podNameOut, err := kubectlLive("", "get", "pods", "-n", ns, "-l", "app="+liveDeployAppName,
			"-o", "jsonpath={.items[0].metadata.name}")
		Expect(err).NotTo(HaveOccurred())
		livePodName := strings.TrimSpace(podNameOut)
		Expect(livePodName).NotTo(BeEmpty())

		By("testing DryRun + OverlapDetected shadow meter and kubectl-metering explain")
		dryManifest := fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: %s
spec:
  dryRun: true
  windowDuration: 1m
  selector:
    namespaces:
      - %s
`, dryMeter, ns)
		out, err = kubectlLive(dryManifest, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create dryRun meter failed: %s", out)
		waitLiveMeterCondition(dryMeter, "DryRun", "True")
		waitLiveMeterCondition(dryMeter, "OverlapDetected", "True")

		explainOut, explainErr, err := runCLILive(cliBin, "explain", "pod/"+livePodName, "-n", ns)
		Expect(err).NotTo(HaveOccurred(), "explain pod failed: stdout=%s stderr=%s", explainOut, explainErr)
		Expect(explainOut).To(ContainSubstring(meterName))
		Expect(explainOut).To(ContainSubstring("Deployment/" + liveDeployAppName))

		explainSvcOut, explainSvcErr, err := runCLILive(cliBin, "explain", "svc/"+liveSvcName, "-n", ns)
		Expect(err).NotTo(HaveOccurred(), "explain svc failed: stdout=%s stderr=%s", explainSvcOut, explainSvcErr)
		Expect(explainSvcOut).To(ContainSubstring(meterName))

		// Allow deterministic accumulation across all 5 resource kinds.
		time.Sleep(3500 * time.Millisecond)

		By("deleting all 5 live workloads to trigger immediate DeleteEvent sealing")
		for _, args := range [][]string{
			{verbDelete, "deployment", liveDeployAppName, "-n", ns, flagWaitTrue},
			{verbDelete, "pvc", livePVCName, "-n", ns, flagWaitTrue},
			{verbDelete, "svc", liveSvcName, "-n", ns, flagWaitTrue},
			{verbDelete, "resourcequota", liveQuotaName, "-n", ns, flagWaitTrue},
			{verbDelete, "gateway", liveGWName, "-n", ns, flagWaitTrue},
		} {
			out, err = kubectlLive("", args...)
			Expect(err).NotTo(HaveOccurred(), "kubectl %v failed: %s", args, out)
		}

		By("verifying sealed ResourceUsage ledgers for Pod, PVC, Service, ResourceQuota, and Gateway")
		var usages meteringv1alpha1.ResourceUsageList
		Eventually(func() map[string]bool {
			raw, gErr := kubectlLive("", "get", "resourceusages", "-n", ns, "-o", "json")
			if gErr != nil {
				return nil
			}
			usages = meteringv1alpha1.ResourceUsageList{}
			if uErr := json.Unmarshal([]byte(raw), &usages); uErr != nil {
				return nil
			}
			seen := map[string]bool{}
			for _, u := range usages.Items {
				if u.Spec.MeterRef == meterName && u.Status.WindowClosed {
					seen[u.Spec.ResourceRef.Kind] = true
				}
			}
			return seen
		}, 60*time.Second, time.Second).Should(And(
			HaveKey(kindPod),
			HaveKey(liveKindPVC),
			HaveKey(liveKindService),
			HaveKey(liveKindQuota),
			HaveKey(liveKindGateway),
		), "expected sealed ResourceUsages for all 5 live resource kinds")

		byKind := map[string]*meteringv1alpha1.ResourceUsage{}
		for i := range usages.Items {
			u := &usages.Items[i]
			Expect(u.Spec.MeterRef).NotTo(Equal(dryMeter), "dryRun meter must never persist ResourceUsage CRs")
			if u.Spec.MeterRef != meterName || !u.Status.WindowClosed {
				continue
			}
			if u.Spec.ResourceRef.Kind == kindPod && u.Spec.ResourceRef.Name != livePodName {
				continue
			}
			byKind[u.Spec.ResourceRef.Kind] = u
		}
		Expect(byKind[kindPod].Spec.WorkloadRef.Kind).To(Equal("Deployment"))
		Expect(byKind[kindPod].Spec.WorkloadRef.Name).To(Equal(liveDeployAppName))
		Expect(byKind[kindPod].Status.Dimensions).To(HaveKeyWithValue(liveTeamLabelKey, liveTeamLabelVal))
		Expect(byKind[kindPod].Status.Dimensions).To(HaveKeyWithValue(labelKeyAppName, "live-web-app"))
		Expect(byKind[kindPod].Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">=", 200))
		Expect(byKind[kindPod].Status.Usage.MemoryByteSeconds).To(BeNumerically(">", 0))
		Expect(byKind[liveKindPVC].Status.Usage.StorageByteSeconds).To(BeNumerically(">", 0))
		Expect(byKind[liveKindService].Status.Usage.ExtendedSeconds["service.k8s.io/loadbalancer"]).
			To(BeNumerically(">", 0))
		Expect(byKind[liveKindQuota].Status.Usage.CPUMilliCoreSeconds).To(BeNumerically(">", 0))
		Expect(byKind[liveKindGateway].Status.Usage.ExtendedSeconds["gateway.networking.k8s.io/gateway"]).
			To(BeNumerically(">", 0))

		By("testing spec.paused true -> false transition on live ResourceMeter")
		out, err = kubectlLive("", "patch", "resourcemeter", meterName, "--type=merge", "-p", `{"spec":{"paused":true}}`)
		Expect(err).NotTo(HaveOccurred(), "pause meter failed: %s", out)
		waitLiveMeterCondition(meterName, "Paused", "True")
		waitLiveMeterCondition(meterName, "Ready", "False")

		out, err = kubectlLive("", "patch", "resourcemeter", meterName, "--type=merge", "-p", `{"spec":{"paused":false}}`)
		Expect(err).NotTo(HaveOccurred(), "resume meter failed: %s", out)
		waitLiveMeterCondition(meterName, "Paused", "False")
		waitLiveMeterCondition(meterName, "Ready", "True")

		By("exercising standard and minimal (-tags noparquet) kubectl-metering CLI against live cluster")
		statusOut, statusErr, err := runCLILive(cliBin, "status")
		Expect(err).NotTo(HaveOccurred(), "cli status failed: stderr=%s", statusErr)
		Expect(statusOut).To(ContainSubstring(meterName))

		queryOut, queryErr, err := runCLILive(cliBin, "query", "-n", ns, "--meter", meterName, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "cli query failed: stderr=%s", queryErr)
		Expect(queryOut).To(ContainSubstring("Deployment/" + liveDeployAppName))
		Expect(queryOut).To(ContainSubstring("PersistentVolumeClaim/" + livePVCName))

		queryGW, queryGWErr, err := runCLILive(cliBin, "query", "-n", ns, "--meter", meterName, "--kind", "gw", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "cli query --kind gw failed: stderr=%s", queryGWErr)
		Expect(queryGW).To(ContainSubstring("Gateway/" + liveGWName))

		auditOut, auditErr, err := runCLILive(cliBin, "audit", "-n", ns, "--meter", meterName)
		Expect(err).NotTo(HaveOccurred(), "cli audit failed: stdout=%s stderr=%s", auditOut, auditErr)

		csvData, csvErr, err := runCLILive(cliBin, "export", "-n", ns, "--meter", meterName, "--format", "csv")
		Expect(err).NotTo(HaveOccurred(), "cli export csv failed: stderr=%s", csvErr)
		Expect(csvData).To(ContainSubstring(livePodName))
		Expect(csvData).To(ContainSubstring(livePVCName))

		wideData, wideErr, err := runCLILive(cliBin, "export", "-n", ns, "--meter", meterName, "--format", "csv-wide")
		Expect(err).NotTo(HaveOccurred(), "cli export csv-wide failed: stderr=%s", wideErr)
		Expect(wideData).To(ContainSubstring("cpuCoreHours"))

		pqData, pqErr, err := runCLILive(cliBin, "export", "-n", ns, "--meter", meterName, "--format", "parquet")
		Expect(err).NotTo(HaveOccurred(), "cli export parquet failed: stderr=%s", pqErr)
		Expect(len(pqData)).To(BeNumerically(">", 8))
		Expect(pqData[:4]).To(Equal("PAR1"))

		minCSV, minErr, err := runCLILive(cliMinimalBin, "export", "-n", ns, "--meter", meterName, "--format", "csv")
		Expect(err).NotTo(HaveOccurred(), "minimal cli export csv failed: stderr=%s", minErr)
		Expect(minCSV).To(ContainSubstring(livePodName))
		_, minPqErr, err := runCLILive(cliMinimalBin, "export", "-n", ns, "--meter", meterName, "--format", "parquet")
		Expect(err).To(HaveOccurred())
		Expect(minPqErr).To(ContainSubstring("noparquet"))
	})

	It("supports SummaryOnly trailing flush and StreamOnly zero-etcd mode on live cluster", func() {
		nsSum := fmt.Sprintf("e2e-metering-%s-sum", suiteRunID)
		nsStream := fmt.Sprintf("e2e-metering-%s-stm", suiteRunID)
		sumMeter := fmt.Sprintf("e2e-live-%s-sum", suiteRunID)
		streamMeter := fmt.Sprintf("e2e-live-%s-stm", suiteRunID)

		DeferCleanup(func() {
			cleanupLiveNamespaceAndMeters(nsSum, sumMeter)
			cleanupLiveNamespaceAndMeters(nsStream, streamMeter)
		})

		for _, ns := range []string{nsSum, nsStream} {
			nsYAML := fmt.Sprintf("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n  labels:\n    %s: %s\n",
				ns, e2eLabelKey, suiteRunID)
			out, err := kubectlLive(nsYAML, "apply", "-f", "-")
			Expect(err).NotTo(HaveOccurred(), "create ns %s failed: %s", ns, out)
		}

		metersYAML := fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: %s
spec:
  ledgerMode: SummaryOnly
  windowDuration: 1m
  selector:
    namespaces: [%s]
    resourceTypes: [Pod]
  rollup:
    enabled: true
    windowDuration: 1m
    groupBy: [Workload]
---
apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: %s
spec:
  ledgerMode: StreamOnly
  windowDuration: 1m
  selector:
    namespaces: [%s]
    resourceTypes: [Pod]
  export:
    sinks:
      - name: live-file
        file:
          directory: e2e-%s
          format: csv
`, sumMeter, nsSum, streamMeter, nsStream, suiteRunID)
		out, err := kubectlLive(metersYAML, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "apply SummaryOnly/StreamOnly meters failed: %s", out)
		waitLiveMeterCondition(sumMeter, "Ready", "True")
		waitLiveMeterCondition(streamMeter, "Ready", "True")

		podsYAML := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: sum-pod
  namespace: %s
spec:
  containers:
    - name: pause
      image: %s
      imagePullPolicy: IfNotPresent
      resources:
        requests: {cpu: 100m, memory: 64Mi}
---
apiVersion: v1
kind: Pod
metadata:
  name: stream-pod
  namespace: %s
spec:
  containers:
    - name: pause
      image: %s
      imagePullPolicy: IfNotPresent
      resources:
        requests: {cpu: 100m, memory: 64Mi}
`, nsSum, livePauseImage, nsStream, livePauseImage)
		out, err = kubectlLive(podsYAML, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "apply mode pods failed: %s", out)

		for _, target := range [][2]string{{nsSum, "sum-pod"}, {nsStream, "stream-pod"}} {
			Eventually(func() string {
				s, gErr := kubectlLive("", "get", "pod", target[1], "-n", target[0], "-o", "jsonpath={.status.phase}")
				if gErr != nil {
					return ""
				}
				return strings.TrimSpace(s)
			}, 90*time.Second, time.Second).Should(Equal("Running"))
		}

		time.Sleep(3500 * time.Millisecond)
		out, err = kubectlLive("", verbDelete, "pod", "sum-pod", "-n", nsSum, flagWaitTrue)
		Expect(err).NotTo(HaveOccurred(), "delete sum-pod failed: %s", out)
		out, err = kubectlLive("", verbDelete, "pod", "stream-pod", "-n", nsStream, flagWaitTrue)
		Expect(err).NotTo(HaveOccurred(), "delete stream-pod failed: %s", out)

		// Delete SummaryOnly meter to trigger trailing summary flush (ROB-06).
		out, err = kubectlLive("", verbDelete, "resourcemeter", sumMeter)
		Expect(err).NotTo(HaveOccurred(), "delete sumMeter failed: %s", out)

		Eventually(func() int {
			raw, gErr := kubectlLive("", "get", "resourceusagesummaries", "-n", nsSum, "-o", "json")
			if gErr != nil {
				return 0
			}
			var list meteringv1alpha1.ResourceUsageSummaryList
			if json.Unmarshal([]byte(raw), &list) != nil {
				return 0
			}
			var closed int
			for _, s := range list.Items {
				if s.Spec.MeterRef == sumMeter && s.Status.WindowClosed && s.Status.Usage.CPUMilliCoreSeconds > 0 {
					closed++
				}
			}
			return closed
		}, 60*time.Second, time.Second).Should(BeNumerically(">=", 1),
			"SummaryOnly meter deletion must flush closed ResourceUsageSummary")

		// Verify BOTH SummaryOnly and StreamOnly persisted ZERO ResourceUsage CRs.
		for _, ns := range []string{nsSum, nsStream} {
			raw, gErr := kubectlLive("", "get", "resourceusages", "-n", ns, "-o", "json")
			Expect(gErr).NotTo(HaveOccurred())
			var ul meteringv1alpha1.ResourceUsageList
			Expect(json.Unmarshal([]byte(raw), &ul)).To(Succeed())
			Expect(ul.Items).To(BeEmpty(), "namespace %s must have zero ResourceUsage CRs", ns)
		}
	})

	It("enforces CRD CEL, both ValidatingAdmissionPolicies, and Secret AUTH-02 opt-in on live cluster", func() {
		ns := fmt.Sprintf("e2e-metering-%s-sec", suiteRunID)
		badSecMeter := fmt.Sprintf("e2e-live-%s-unlabeled", suiteRunID)
		unlabeledSec := fmt.Sprintf("e2e-unlabeled-%s", suiteRunID)

		DeferCleanup(func() {
			_, _ = kubectlLive("", verbDelete, "secret", unlabeledSec, "-n", ctrlNamespace, "--ignore-not-found=true")
			Eventually(func() bool {
				_, sErr := kubectlLive("", "get", "secret", unlabeledSec, "-n", ctrlNamespace)
				return sErr != nil
			}, 30*time.Second, 500*time.Millisecond).Should(BeTrue(), "temp secret %s was not deleted", unlabeledSec)
			cleanupLiveNamespaceAndMeters(ns, badSecMeter)
		})

		nsYAML := fmt.Sprintf("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n  labels:\n    %s: %s\n",
			ns, e2eLabelKey, suiteRunID)
		out, err := kubectlLive(nsYAML, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create sec ns failed: %s", out)

		By("verifying live CRD CEL rejects invalid ResourceMeter specs")
		invalidSpecs := []string{
			fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata: {name: e2e-bad-div-%s}
spec: {windowDuration: 7m}
`, suiteRunID),
			fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata: {name: e2e-bad-stm-%s}
spec: {ledgerMode: StreamOnly}
`, suiteRunID),
			fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata: {name: e2e-bad-sum-%s}
spec: {ledgerMode: SummaryOnly}
`, suiteRunID),
			fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata: {name: e2e-bad-hdr-%s}
spec:
  export:
    sinks:
      - name: w
        webhook:
          url: https://ingest.example.com/v1
          headers:
            "  Authorization": "Bearer stolen"
`, suiteRunID),
		}
		for _, bad := range invalidSpecs {
			_, cErr := kubectlLive(bad, "apply", "--dry-run=server", "-f", "-")
			Expect(cErr).To(HaveOccurred(), "expected CRD CEL to reject:\n%s", bad)
		}

		By("verifying metering-protect-usage-records VAP blocks forged ResourceUsage from tenant SA")
		forged := fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceUsage
metadata:
  name: forged-by-tenant
  namespace: %s
spec:
  meterRef: any
  resourceRef: {kind: Pod, name: fake, uid: fake-uid}
  windowStart: "2026-01-01T00:00:00Z"
  windowEnd: "2026-01-01T01:00:00Z"
`, ns)
		out, err = kubectlLive(forged, "apply", "-f", "-",
			"--as=system:serviceaccount:"+ns+":default",
			"--as-group=system:serviceaccounts")
		Expect(err).To(HaveOccurred(), "VAP must reject forged ResourceUsage from tenant SA")
		Expect(out).To(SatisfyAny(
			ContainSubstring("Forbidden"),
			ContainSubstring("immutable metering ledgers"),
		), "unexpected rejection message: %s", out)

		By("verifying metering-protect-node-tenant-label VAP blocks kubelet label spoofing (--dry-run=server)")
		workerOut, err := kubectlLive("", "get", "nodes",
			"-l", "!node-role.kubernetes.io/control-plane", "-o", "jsonpath={.items[0].metadata.name}")
		Expect(err).NotTo(HaveOccurred(), "lookup worker node failed: %s", workerOut)
		workerNode := strings.TrimSpace(workerOut)
		Expect(workerNode).NotTo(BeEmpty())

		patchBody := fmt.Sprintf(`{"metadata":{"labels":{"%s":"%s"}}}`,
			meteringv1alpha1.DefaultTenantNamespaceLabel, ns)
		out, err = kubectlLive("", "patch", "node", workerNode,
			"--dry-run=server", "--type=merge", "-p", patchBody,
			"--as=system:node:"+workerNode, "--as-group=system:nodes")
		Expect(err).To(HaveOccurred(), "VAP must forbid kubelet tenant-namespace label mutation")
		Expect(out).To(SatisfyAny(
			ContainSubstring("Forbidden"),
			ContainSubstring("tenant-namespace"),
		), "unexpected node VAP rejection message: %s", out)

		By("verifying AUTH-02 Confused-Deputy guard rejects unlabeled Secret in metering-system")
		secYAML := fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: %s
  namespace: %s
  labels:
    %s: %s
type: Opaque
stringData:
  bearerToken: unauthorized-probe
`, unlabeledSec, ctrlNamespace, e2eLabelKey, suiteRunID)
		out, err = kubectlLive(secYAML, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create temp unlabeled secret failed: %s", out)

		badMeterYAML := fmt.Sprintf(`apiVersion: metering.scclabs.dev/v1alpha1
kind: ResourceMeter
metadata:
  name: %s
spec:
  selector:
    namespaces: [%s]
  export:
    sinks:
      - name: bad-wh
        webhook:
          url: https://127.0.0.1:9999/v1
          secretRef:
            name: %s
`, badSecMeter, ns, unlabeledSec)
		out, err = kubectlLive(badMeterYAML, "apply", "-f", "-")
		Expect(err).NotTo(HaveOccurred(), "create unlabeled-secret test meter failed: %s", out)
		waitLiveMeterCondition(badSecMeter, "ExportConfigured", "False")
	})
})
