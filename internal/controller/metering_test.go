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

package controller

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	exporterk8s "github.com/scclabs/metering/pkg/exporter/k8s"
	"github.com/scclabs/metering/pkg/exporter/sinks"
	"github.com/scclabs/metering/pkg/metering"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

type harness struct {
	rt   *Metering
	clk  *fakeClock
	base time.Time
	stop context.CancelFunc
	done chan struct{}
	opts Options
}

var nsSeq atomic.Int64

// newHarness creates a fake clock whose base is a future 10-minute boundary so every window of a
// scenario is deterministic and later than all real object timestamps.
func newHarness() *harness {
	base := time.Now().UTC().Truncate(10 * time.Minute).Add(10 * time.Minute)
	clk := &fakeClock{t: base}
	return &harness{clk: clk, base: base, opts: Options{
		Clock: clk.Now, DisableTimer: true, Workers: 2, ExportFlushInterval: 50 * time.Millisecond,
		GCInterval: time.Hour, CheckpointInterval: time.Hour, ControllerNamespace: "metering-system",
		ExportPolicy: sinks.Policy{AllowInsecureHTTP: true, AllowCIDRs: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}},
	}}
}

func (h *harness) at(sec int) { h.clk.Set(h.base.Add(time.Duration(sec) * time.Second)) }

func (h *harness) start() {
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: new(true)},
		Client: client.Options{Cache: &client.CacheOptions{
			DisableFor: []client.Object{&meteringv1alpha1.ResourceUsage{}, &meteringv1alpha1.ResourceUsageSummary{}, &corev1.Secret{}},
		}},
	})
	Expect(err).NotTo(HaveOccurred())
	h.rt = New(mgr, h.opts)
	Expect(h.rt.SetupWithManager(mgr)).To(Succeed())
	runCtx, stop := context.WithCancel(ctx)
	h.stop, h.done = stop, make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(h.done)
		Expect(mgr.Start(runCtx)).To(Succeed())
	}()
	Expect(mgr.GetCache().WaitForCacheSync(ctx)).To(BeTrue())
}

func (h *harness) shutdown() {
	if h.stop != nil {
		h.stop()
		Eventually(h.done, 30*time.Second).Should(BeClosed())
		h.stop = nil
	}
}

func (h *harness) waitReady(meter string) *meterState {
	var s *meterState
	Eventually(func() bool {
		s = h.rt.state(meter)
		return s != nil && s.engine.Synced()
	}, 20*time.Second, 50*time.Millisecond).Should(BeTrue())
	return s
}

// sync waits until the runtime cache sees obj's latest version and reconciles it at the current
// fake time (idempotent with the concurrent controller reconcile).
func (h *harness) sync(kind meteringv1alpha1.MeteredResourceKind, obj client.Object) {
	cur := obj.DeepCopyObject().(client.Object)
	Eventually(func() string {
		_ = h.rt.client.Get(ctx, client.ObjectKeyFromObject(obj), cur)
		return cur.GetResourceVersion()
	}, 10*time.Second, 20*time.Millisecond).Should(Equal(obj.GetResourceVersion()))
	_, err := h.rt.reconcileResource(ctx, resKey{Kind: kind, Namespace: obj.GetNamespace(), Name: obj.GetName()})
	Expect(err).NotTo(HaveOccurred())
}

func tracked(s *meterState, uid string) func() bool { return func() bool { return s.engine.Has(uid) } }

func newNamespace(prefix string) string {
	name := fmt.Sprintf("%s-%d", prefix, nsSeq.Add(1))
	Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	return name
}

func newMeter(name string, mutate func(*meteringv1alpha1.ResourceMeterSpec), namespaces ...string) *meteringv1alpha1.ResourceMeter {
	m := &meteringv1alpha1.ResourceMeter{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: meteringv1alpha1.ResourceMeterSpec{
			WindowDuration: &metav1.Duration{Duration: time.Minute},
			Selector:       meteringv1alpha1.ResourceSelector{Namespaces: namespaces},
		},
	}
	if mutate != nil {
		mutate(&m.Spec)
	}
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
	DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, m)) })
	return m
}

func newPod(ns, name, cpu string) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{
			Name: "c", Image: "busybox",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse("1Mi"),
			}},
		}}},
	}
	Expect(k8sClient.Create(ctx, p)).To(Succeed())
	return p
}

func usages(ns, meter string) []meteringv1alpha1.ResourceUsage {
	var l meteringv1alpha1.ResourceUsageList
	Expect(k8sClient.List(ctx, &l, client.InNamespace(ns))).To(Succeed())
	var out []meteringv1alpha1.ResourceUsage
	for _, u := range l.Items {
		if u.Spec.MeterRef == meter {
			out = append(out, u)
		}
	}
	return out
}

// usageAt returns the record of resource name for the window starting at base+offset seconds.
func (h *harness) usageAt(ns, meter, name string, offset int) func() *meteringv1alpha1.ResourceUsage {
	return func() *meteringv1alpha1.ResourceUsage {
		for _, u := range usages(ns, meter) {
			if u.Spec.ResourceRef.Name == name && u.Spec.WindowStart.Time.Equal(h.base.Add(time.Duration(offset)*time.Second)) {
				return &u
			}
		}
		return nil
	}
}

func closedWith(active int64, reason string) OmegaMatcher {
	return And(Not(BeNil()), WithTransform(func(u *meteringv1alpha1.ResourceUsage) string {
		c := apimetaCondition(u, meteringv1alpha1.ConditionReady)
		return fmt.Sprintf("closed=%v label=%s active=%d reason=%s", u.Status.WindowClosed,
			u.Labels[meteringv1alpha1.LabelWindowClosed], u.Status.ActiveSeconds, c)
	}, Equal(fmt.Sprintf("closed=true label=true active=%d reason=%s", active, reason))))
}

func apimetaCondition(u *meteringv1alpha1.ResourceUsage, t string) string {
	for _, c := range u.Status.Conditions {
		if c.Type == t {
			return c.Reason
		}
	}
	return ""
}

var _ = Describe("Metering runtime", func() {
	var h *harness

	BeforeEach(func() {
		h = newHarness()
		DeferCleanup(func() { h.shutdown() })
	})

	It("seals Pod windows at boundaries, checkpoints open windows and closes completed or deleted Pods", func() {
		ns := newNamespace("pod")
		h.at(10)
		h.start()
		newMeter("pod-meter", nil, ns)
		s := h.waitReady("pod-meter")

		h.at(15)
		done := newPod(ns, "done", "100m")
		gone := newPod(ns, "gone", "200m")
		Eventually(tracked(s, string(done.UID))).Should(BeTrue())
		Eventually(tracked(s, string(gone.UID))).Should(BeTrue())

		h.at(65)
		h.rt.Tick(ctx)
		u := h.usageAt(ns, "pod-meter", "done", 0)()
		Expect(u).To(closedWith(45, meteringv1alpha1.ReasonWindowClosed))
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(100 * 45)))
		Expect(u.Status.Usage.MemoryByteSeconds).To(Equal(int64(1 << 20 * 45)))
		Expect(u.Spec.WorkloadRef.Kind).To(Equal("Pod"))
		// Unchanged running slots are not re-written mid-window (zero mid-window etcd writes).
		Expect(h.usageAt(ns, "pod-meter", "done", 60)()).To(BeNil())

		// The Pod completes at +85 (container finish time is authoritative).
		h.at(90)
		done.Status.Phase = corev1.PodSucceeded
		done.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "c", State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(h.base.Add(85 * time.Second))},
		}}}
		Expect(k8sClient.Status().Update(ctx, done)).To(Succeed())
		h.sync(meteringv1alpha1.MeteredKindPod, done)
		Expect(s.engine.Has(string(done.UID))).To(BeFalse())
		Eventually(h.usageAt(ns, "pod-meter", "done", 60)).Should(closedWith(25, meteringv1alpha1.ReasonResourceTerminated))
		u = h.usageAt(ns, "pod-meter", "done", 60)()
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(100 * 25)))

		// Deletion is observed from the informer's final object (no finalizer on the Pod).
		Expect(k8sClient.Delete(ctx, gone, client.GracePeriodSeconds(0))).To(Succeed())
		Eventually(tracked(s, string(gone.UID))).Should(BeFalse())
		Eventually(func() string {
			if u := h.usageAt(ns, "pod-meter", "gone", 60)(); u != nil && u.Status.WindowClosed {
				return apimetaCondition(u, meteringv1alpha1.ConditionReady)
			}
			return ""
		}).Should(Equal(meteringv1alpha1.ReasonResourceTerminated))
		var p corev1.Pod
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(gone), &p))).To(BeTrue())
	})

	It("closes open windows when the tenant Namespace terminates (BUG-02)", func() {
		ns := newNamespace("term")
		h.at(10)
		h.start()
		newMeter("term-meter", nil, ns)
		s := h.waitReady("term-meter")
		h.at(15)
		p := newPod(ns, "p", "100m")
		Eventually(tracked(s, string(p.UID))).Should(BeTrue())
		h.at(30)
		h.rt.checkpoint(ctx, s, h.clk.Now())
		Expect(h.usageAt(ns, "term-meter", "p", 0)()).NotTo(BeNil())

		h.at(40)
		Expect(k8sClient.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})).To(Succeed())
		Eventually(tracked(s, string(p.UID)), 10*time.Second).Should(BeFalse())
		Eventually(h.usageAt(ns, "term-meter", "p", 0)).Should(closedWith(25, meteringv1alpha1.ReasonResourceTerminated))
	})

	It("integrates ResourceQuota resizes piecewise and closes deleted quotas", func() {
		ns := newNamespace("quota")
		h.at(10)
		h.start()
		newMeter("quota-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Selector.ResourceTypes = []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindResourceQuota}
		}, ns)
		s := h.waitReady("quota-meter")
		h.at(15)
		rq := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rq"},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourceRequestsCPU: resource.MustParse("1")}}}
		Expect(k8sClient.Create(ctx, rq)).To(Succeed())
		Eventually(tracked(s, string(rq.UID))).Should(BeTrue())

		h.at(35)
		rq.Spec.Hard[corev1.ResourceRequestsCPU] = resource.MustParse("2")
		Expect(k8sClient.Update(ctx, rq)).To(Succeed())
		h.sync(meteringv1alpha1.MeteredKindResourceQuota, rq)

		h.at(65)
		h.rt.Tick(ctx)
		u := h.usageAt(ns, "quota-meter", "rq", 0)()
		Expect(u).To(closedWith(45, meteringv1alpha1.ReasonWindowClosed))
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(1000*20 + 2000*25)))

		h.at(80)
		Expect(k8sClient.Delete(ctx, rq)).To(Succeed())
		Eventually(h.usageAt(ns, "quota-meter", "rq", 60)).Should(closedWith(20, meteringv1alpha1.ReasonResourceTerminated))
		u = h.usageAt(ns, "quota-meter", "rq", 60)()
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(2000 * 20)))
	})

	It("stops LoadBalancer accrual on downgrade and resumes on re-provisioning (BUG-07)", func() {
		ns := newNamespace("lb")
		h.at(10)
		h.start()
		newMeter("lb-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Selector.ResourceTypes = []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindService}
		}, ns)
		s := h.waitReady("lb-meter")
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "lb"}, Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeLoadBalancer, Ports: []corev1.ServicePort{{Port: 80}}}}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		setIngress := func(sec int, ip string) {
			h.at(sec)
			svc.Status.LoadBalancer.Ingress = nil
			if ip != "" {
				svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: ip}}
			}
			Expect(k8sClient.Status().Update(ctx, svc)).To(Succeed())
			h.sync(meteringv1alpha1.MeteredKindService, svc)
		}
		setIngress(15, "10.0.0.1")
		Expect(s.engine.Has(string(svc.UID))).To(BeTrue())
		setIngress(25, "")
		setIngress(40, "10.0.0.1")

		h.at(65)
		h.rt.Tick(ctx)
		u := h.usageAt(ns, "lb-meter", "lb", 0)()
		Expect(u).To(closedWith(30, meteringv1alpha1.ReasonWindowClosed))
		Expect(u.Status.Usage.ExtendedSeconds).To(HaveKeyWithValue(string(metering.ResourceLoadBalancer), int64(30)))
	})

	It("re-attributes Node usage when its tenant label moves (BUG-06)", func() {
		nsA, nsB := newNamespace("node-a"), newNamespace("node-b")
		h.at(10)
		h.start()
		newMeter("node-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Selector.ResourceTypes = []meteringv1alpha1.MeteredResourceKind{meteringv1alpha1.MeteredKindNode}
			s.NodeMetering = &meteringv1alpha1.NodeMeteringPolicy{}
		}, nsA, nsB)
		s := h.waitReady("node-meter")
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", nsSeq.Add(1)),
			Labels: map[string]string{meteringv1alpha1.DefaultTenantNamespaceLabel: nsA}}}
		Expect(k8sClient.Create(ctx, node)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, node) })
		h.at(15)
		node.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
		Expect(k8sClient.Status().Update(ctx, node)).To(Succeed())
		h.sync(meteringv1alpha1.MeteredKindNode, node)
		Expect(s.engine.Has(string(node.UID))).To(BeTrue())

		h.at(35)
		node.Labels[meteringv1alpha1.DefaultTenantNamespaceLabel] = nsB
		Expect(k8sClient.Update(ctx, node)).To(Succeed())
		h.sync(meteringv1alpha1.MeteredKindNode, node)
		Eventually(h.usageAt(nsA, "node-meter", node.Name, 0)).Should(closedWith(20, meteringv1alpha1.ReasonResourceTerminated))
		a := h.usageAt(nsA, "node-meter", node.Name, 0)()
		Expect(a.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(4000 * 20)))

		h.at(65)
		h.rt.Tick(ctx)
		Expect(h.usageAt(nsB, "node-meter", node.Name, 0)()).To(closedWith(25, meteringv1alpha1.ReasonWindowClosed))
	})

	It("never meters protected system namespaces", func() {
		h.at(10)
		h.start()
		newMeter("all-meter", nil)
		s := h.waitReady("all-meter")
		p := newPod("kube-system", fmt.Sprintf("sys-%d", nsSeq.Add(1)), "100m")
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0)) })
		h.sync(meteringv1alpha1.MeteredKindPod, p)
		Expect(s.engine.Has(string(p.UID))).To(BeFalse())
		Expect(usages("kube-system", "all-meter")).To(BeEmpty())
	})

	It("folds sealed windows into summaries idempotently in SummaryOnly mode", func() {
		ns := newNamespace("rollup")
		h.at(10)
		h.start()
		meter := newMeter("rollup-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.LedgerMode = meteringv1alpha1.LedgerModeSummaryOnly
			s.Rollup = &meteringv1alpha1.RollupSpec{Enabled: true, WindowDuration: &metav1.Duration{Duration: 2 * time.Minute},
				GroupBy: []meteringv1alpha1.RollupGroupBy{meteringv1alpha1.RollupGroupByWorkload}}
		}, ns)
		s := h.waitReady("rollup-meter")
		h.at(15)
		p := newPod(ns, "p", "100m")
		Eventually(tracked(s, string(p.UID))).Should(BeTrue())

		summary := func() *meteringv1alpha1.ResourceUsageSummary {
			var l meteringv1alpha1.ResourceUsageSummaryList
			Expect(k8sClient.List(ctx, &l, client.InNamespace(ns))).To(Succeed())
			Expect(l.Items).To(HaveLen(1))
			return &l.Items[0]
		}
		h.at(65)
		h.rt.Tick(ctx)
		sum := summary()
		Expect(sum.Status.ActiveSeconds).To(Equal(int64(45)))
		Expect(sum.Status.RecordCount).To(Equal(int32(1)))
		Expect(sum.Status.WindowClosed).To(BeFalse())

		// Replaying an already folded contribution (e.g. after a crash) is a no-op.
		ref := meteringv1alpha1.ObjectReference{APIVersion: "v1", Kind: "Pod", Name: "p", UID: string(p.UID)}
		dup := &meteringv1alpha1.ResourceUsage{ObjectMeta: metav1.ObjectMeta{Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSpec{ResourceRef: ref, WorkloadRef: ref,
				WindowStart: metav1.NewTime(h.base), WindowEnd: metav1.NewTime(h.base.Add(time.Minute))},
			Status: meteringv1alpha1.ResourceUsageStatus{ActiveSeconds: 45}}
		s.addPendingWithCap("dup", metering.NewRollupContributionWithShard(meter, dup, ""), meter.Name, 500)
		Expect(h.rt.foldRollup(ctx, s, h.clk.Now(), false)).To(Succeed())
		Expect(summary().Status.ActiveSeconds).To(Equal(int64(45)))

		h.at(125)
		h.rt.Tick(ctx)
		sum = summary()
		Expect(sum.Status.ActiveSeconds).To(Equal(int64(105)))
		Expect(sum.Status.RecordCount).To(Equal(int32(2)))
		Expect(sum.Status.WindowClosed).To(BeTrue())
		Expect(sum.Labels[meteringv1alpha1.LabelWindowClosed]).To(Equal("true"))
		Expect(usages(ns, "rollup-meter")).To(BeEmpty())
	})

	It("exports sealed records to a webhook and records acknowledgements; StreamOnly writes no ledger", func() {
		var mu sync.Mutex
		bodies := map[string]int{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			for _, m := range []string{"export-meter", "stream-meter"} {
				bodies[m] += strings.Count(string(b), `"meterRef":"`+m+`"`)
			}
			mu.Unlock()
		}))
		DeferCleanup(srv.Close)
		received := func(m string) func() int {
			return func() int { mu.Lock(); defer mu.Unlock(); return bodies[m] }
		}
		nsE, nsS := newNamespace("export"), newNamespace("stream")
		h.at(10)
		h.start()
		hook := func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Export = &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL}}
		}
		newMeter("export-meter", hook, nsE)
		newMeter("stream-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			hook(s)
			s.LedgerMode = meteringv1alpha1.LedgerModeStreamOnly
		}, nsS)
		se, ss := h.waitReady("export-meter"), h.waitReady("stream-meter")
		h.at(15)
		pe, ps := newPod(nsE, "p", "100m"), newPod(nsS, "p", "100m")
		Eventually(tracked(se, string(pe.UID))).Should(BeTrue())
		Eventually(tracked(ss, string(ps.UID))).Should(BeTrue())

		h.at(65)
		h.rt.Tick(ctx)
		Eventually(func() []string {
			u := h.usageAt(nsE, "export-meter", "p", 0)()
			if u == nil || u.Labels[meteringv1alpha1.LabelExported] != "true" || !u.Status.Exported {
				return nil
			}
			return u.Status.ExportedSinks
		}, 10*time.Second).Should(Equal([]string{sinks.SinkWebhook}))
		Eventually(received("stream-meter"), 10*time.Second).Should(Equal(1))
		Expect(received("export-meter")()).To(Equal(1))
		Expect(usages(nsS, "stream-meter")).To(BeEmpty())
	})

	It("expires closed records after their retention period", func() {
		ns := newNamespace("ttl")
		h.at(10)
		h.start()
		newMeter("ttl-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.RetentionPeriod = &metav1.Duration{Duration: time.Minute}
		}, ns)
		s := h.waitReady("ttl-meter")
		h.at(15)
		p := newPod(ns, "p", "100m")
		Eventually(tracked(s, string(p.UID))).Should(BeTrue())
		h.at(65)
		h.rt.Tick(ctx)
		Expect(h.usageAt(ns, "ttl-meter", "p", 0)()).NotTo(BeNil())

		h.at(119) // windowEnd (+60) + retention (60s) not yet passed
		Expect(h.rt.GC(ctx)).To(Succeed())
		Expect(h.usageAt(ns, "ttl-meter", "p", 0)()).NotTo(BeNil())
		h.at(121)
		Expect(h.rt.GC(ctx)).To(Succeed())
		Expect(h.usageAt(ns, "ttl-meter", "p", 0)()).To(BeNil())
	})

	It("resumes losslessly after a restart and closes resources deleted while down (BUG-01/04)", func() {
		ns := newNamespace("restart")
		h.at(10)
		h.start()
		newMeter("restart-meter", nil, ns)
		s := h.waitReady("restart-meter")
		h.at(15)
		keep, drop := newPod(ns, "keep", "100m"), newPod(ns, "drop", "100m")
		Eventually(tracked(s, string(keep.UID))).Should(BeTrue())
		Eventually(tracked(s, string(drop.UID))).Should(BeTrue())

		h.at(30)
		h.shutdown() // the leader shutdown hook checkpoints every dirty slot
		Expect(h.usageAt(ns, "restart-meter", "keep", 0)()).NotTo(BeNil())
		Expect(k8sClient.Delete(ctx, drop, client.GracePeriodSeconds(0))).To(Succeed())

		h.at(40)
		h.start()
		s = h.waitReady("restart-meter")
		Expect(s.engine.Has(string(keep.UID))).To(BeTrue())
		Expect(s.engine.Has(string(drop.UID))).To(BeFalse())
		Eventually(h.usageAt(ns, "restart-meter", "drop", 0)).Should(closedWith(15, meteringv1alpha1.ReasonResourceTerminated))

		h.at(65)
		h.rt.Tick(ctx)
		u := h.usageAt(ns, "restart-meter", "keep", 0)()
		Expect(u).To(closedWith(45, meteringv1alpha1.ReasonWindowClosed))
		Expect(apimetaCondition(u, meteringv1alpha1.ConditionExported)).To(Equal(meteringv1alpha1.ReasonExportNotRequired))
		Expect(u.Status.Usage.CPUMilliCoreSeconds).To(Equal(int64(100 * 45)))
	})

	It("reports Paused and OverlapDetected conditions and clears overlap when paused", func() {
		ns := newNamespace("overlap")
		h.at(10)
		h.start()
		m1 := newMeter("overlap-a", nil, ns)
		m2 := newMeter("overlap-b", nil, ns)
		h.waitReady("overlap-a")
		h.waitReady("overlap-b")

		getMeter := func(name string) *meteringv1alpha1.ResourceMeter {
			var cur meteringv1alpha1.ResourceMeter
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, &cur)).To(Succeed())
			return &cur
		}
		// Trigger fresh reconcile after both meters exist in the cache.
		_, err := h.rt.reconcileMeter(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m1)})
		Expect(err).NotTo(HaveOccurred())
		_, err = h.rt.reconcileMeter(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m2)})
		Expect(err).NotTo(HaveOccurred())

		cur1 := getMeter("overlap-a")
		Expect(cur1.Status.OverlappingMeters).To(Equal([]string{"overlap-b"}))
		oc := apimeta.FindStatusCondition(cur1.Status.Conditions, "OverlapDetected")
		Expect(oc).NotTo(BeNil())
		Expect(oc.Status).To(Equal(metav1.ConditionTrue))
		Expect(oc.Reason).To(Equal("OverlappingMeters"))

		// Pause m2 and verify Paused=True, Ready=False, OverlapDetected=False, and m1 overlap clears.
		cur2 := getMeter("overlap-b")
		cur2.Spec.Paused = true
		Expect(k8sClient.Update(ctx, cur2)).To(Succeed())
		Eventually(func() bool {
			c := getMeter("overlap-b")
			pc := apimeta.FindStatusCondition(c.Status.Conditions, "Paused")
			rc := apimeta.FindStatusCondition(c.Status.Conditions, "Ready")
			oc2 := apimeta.FindStatusCondition(c.Status.Conditions, "OverlapDetected")
			return pc != nil && pc.Status == metav1.ConditionTrue &&
				rc != nil && rc.Status == metav1.ConditionFalse && rc.Reason == "Paused" &&
				oc2 != nil && oc2.Status == metav1.ConditionFalse && len(c.Status.OverlappingMeters) == 0
		}, 10*time.Second, 50*time.Millisecond).Should(BeTrue())

		Eventually(func() []string {
			_, _ = h.rt.reconcileMeter(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m1)})
			return getMeter("overlap-a").Status.OverlappingMeters
		}, 10*time.Second, 50*time.Millisecond).Should(BeEmpty())
	})

	It("sets ExportPending on sealed ledgers and drains pending exports on shutdown", func() {
		var mu sync.Mutex
		var received int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			received += strings.Count(string(b), `"meterRef":"drain-meter"`)
			mu.Unlock()
		}))
		DeferCleanup(srv.Close)

		ns := newNamespace("drain")
		h.opts.ExportFlushInterval = time.Hour // ensure timer never fires; only shutdown drains
		h.at(10)
		h.start()
		newMeter("drain-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.LedgerMode = meteringv1alpha1.LedgerModeStreamOnly
			s.Export = &meteringv1alpha1.ExportSpec{Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL}}
		}, ns)
		s := h.waitReady("drain-meter")
		Expect(s).NotTo(BeNil())

		rec := metering.UsageRecord(metering.LedgerContext{
			Meter: "drain-meter", ClusterName: "c1", TrackExport: true, Now: h.base,
		}, &metering.Sealed{
			ID:          metering.ResourceID{Kind: meteringv1alpha1.MeteredKindPod, Namespace: ns, Name: "p", UID: "u1"},
			WindowStart: h.base.Unix(), WindowEnd: h.base.Add(time.Minute).Unix(),
			First: h.base.Unix(), Last: h.base.Add(time.Minute).Unix(), Active: 60,
		}, true)
		Expect(apimetaCondition(rec, meteringv1alpha1.ConditionExported)).To(Equal(meteringv1alpha1.ReasonExportPending))

		h.rt.enqueueExport(exportItem{meter: "drain-meter", rec: exporterk8s.FromResourceUsage(rec, "c1")})
		h.shutdown()

		mu.Lock()
		got := received
		mu.Unlock()
		Expect(got).To(Equal(1))
	})
})

var _ = Describe("Shard ownership", func() {
	It("assigns every tenant namespace to exactly one shard and none to protected namespaces", func() {
		const total = 3
		shards := make([]*Metering, total)
		for i := range shards {
			shards[i] = &Metering{opts: Options{ShardTotal: total, ShardIndex: i},
				protected: append(meteringv1alpha1.ProtectedSystemNamespaces, "metering-system")}
		}
		for i := range 200 {
			owners := 0
			for _, m := range shards {
				if m.ownsNamespace(fmt.Sprintf("tenant-%d", i)) {
					owners++
				}
			}
			Expect(owners).To(Equal(1))
		}
		for _, m := range shards {
			Expect(m.ownsNamespace("kube-system")).To(BeFalse())
			Expect(m.ownsNamespace("metering-system")).To(BeFalse())
		}
	})
})

var _ = Describe("Roadmap features integration (DryRun, Named Sinks, WindowManifest)", func() {
	It("runs DryRun meters in memory without persisting ledgers or exporting", func() {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		h := newHarness()
		h.opts.ExportPolicy = sinks.Policy{
			AllowInsecureHTTP: true,
			AllowCIDRs:        []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
		}
		h.start()
		defer h.shutdown()

		ns := newNamespace("dryrun")
		meter := newMeter("dryrun-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.DryRun = true
			s.Export = &meteringv1alpha1.ExportSpec{
				Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
			}
		}, ns)
		st := h.waitReady(meter.Name)

		pod := newPod(ns, "dryrun-pod", "500m")
		h.sync(meteringv1alpha1.MeteredKindPod, pod)
		Eventually(tracked(st, string(pod.UID)), 10*time.Second, 50*time.Millisecond).Should(BeTrue())

		h.clk.Set(h.base.Add(time.Minute))
		h.rt.Tick(ctx)

		Expect(usages(ns, meter.Name)).To(BeEmpty())
		Expect(hits.Load()).To(Equal(int64(0)))

		Eventually(func() bool {
			var cur meteringv1alpha1.ResourceMeter
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(meter), &cur); err != nil {
				return false
			}
			c := apimeta.FindStatusCondition(cur.Status.Conditions, meteringv1alpha1.ConditionDryRun)
			return c != nil && c.Status == metav1.ConditionTrue
		}, 10*time.Second, 50*time.Millisecond).Should(BeTrue())
	})

	It("emits WindowManifest and delivers via named export sinks on boundary seal", func() {
		var mu sync.Mutex
		var bodies []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			bodies = append(bodies, string(b))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		h := newHarness()
		h.opts.ExportPolicy = sinks.Policy{
			AllowInsecureHTTP: true,
			AllowCIDRs:        []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
		}
		h.start()
		defer h.shutdown()

		ns := newNamespace("manifest")
		meter := newMeter("manifest-meter", func(s *meteringv1alpha1.ResourceMeterSpec) {
			s.Export = &meteringv1alpha1.ExportSpec{
				EmitWindowManifest: true,
				Sinks: []meteringv1alpha1.NamedExportSinkSpec{{
					Name:    "primary-wh",
					Webhook: &meteringv1alpha1.WebhookSinkSpec{URL: srv.URL},
				}},
			}
		}, ns)
		st := h.waitReady(meter.Name)

		pod := newPod(ns, "manifest-pod", "1")
		h.sync(meteringv1alpha1.MeteredKindPod, pod)
		Eventually(tracked(st, string(pod.UID)), 10*time.Second, 50*time.Millisecond).Should(BeTrue())

		h.clk.Set(h.base.Add(time.Minute))
		h.rt.Tick(ctx)

		Eventually(func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, b := range bodies {
				if strings.Contains(b, exporter.CloudEventTypeManifest) {
					return true
				}
			}
			return false
		}, 10*time.Second, 50*time.Millisecond).Should(BeTrue())
	})
})

var _ = Describe("CRD CEL audit regressions", func() {
	It("rejects sub-second windowDuration and Kubernetes SA tokenFile", func() {
		badDuration := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cel-subsec-%d", nsSeq.Add(1))},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Minute + 500*time.Microsecond},
			},
		}
		Expect(k8sClient.Create(ctx, badDuration)).ToNot(Succeed())

		badNS := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cel-subns-%d", nsSeq.Add(1))},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Hour + time.Nanosecond},
			},
		}
		Expect(k8sClient.Create(ctx, badNS)).ToNot(Succeed())

		badToken := &meteringv1alpha1.ResourceMeter{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cel-satoken-%d", nsSeq.Add(1))},
			Spec: meteringv1alpha1.ResourceMeterSpec{
				WindowDuration: &metav1.Duration{Duration: time.Minute},
				Export: &meteringv1alpha1.ExportSpec{
					S3: &meteringv1alpha1.S3SinkSpec{
						Bucket: "my-bucket",
						Region: "us-east-1",
						WebIdentity: &meteringv1alpha1.S3WebIdentitySpec{
							RoleARN:   "arn:aws:iam::123456789012:role/metering",
							TokenFile: "/var/run/secrets/kubernetes.io/serviceaccount/token",
						},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, badToken)).ToNot(Succeed())
	})

	It("blocks clearing status/usage on closed ResourceUsage and regressing ResourceUsageSummary", func() {
		ns := newNamespace("cel-ledger")
		ws := metav1.NewTime(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
		we := metav1.NewTime(time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC))

		u := &meteringv1alpha1.ResourceUsage{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cel-u-%d", nsSeq.Add(1)), Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSpec{
				MeterRef: "cel-meter",
				ResourceRef: meteringv1alpha1.ObjectReference{
					APIVersion: "v1", Kind: "Pod", Name: "p1", UID: "uid-1",
				},
				WindowStart: ws, WindowEnd: we,
			},
		}
		Expect(k8sClient.Create(ctx, u)).To(Succeed())
		u.Status = meteringv1alpha1.ResourceUsageStatus{
			ActiveSeconds: 3600,
			Usage:         meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 3600000},
			LedgerWindowStatus: meteringv1alpha1.LedgerWindowStatus{
				WindowClosed: true,
			},
		}
		Expect(k8sClient.Status().Update(ctx, u)).To(Succeed())

		// Attempting to wipe status via status subresource merge patch must be rejected.
		Expect(k8sClient.Status().Patch(ctx, u, client.RawPatch(
			types.MergePatchType, []byte(`{"status":null}`),
		))).ToNot(Succeed())
		Expect(k8sClient.Status().Patch(ctx, u, client.RawPatch(
			types.MergePatchType, []byte(`{"status":{"usage":null}}`),
		))).ToNot(Succeed())

		// ResourceUsageSummary sealedThrough monotonicity and closed immutability.
		s := &meteringv1alpha1.ResourceUsageSummary{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cel-s-%d", nsSeq.Add(1)), Namespace: ns},
			Spec: meteringv1alpha1.ResourceUsageSummarySpec{
				MeterRef: "cel-meter", WindowStart: ws, WindowEnd: we,
			},
		}
		Expect(k8sClient.Create(ctx, s)).To(Succeed())
		t1 := metav1.NewTime(ws.Add(30 * time.Minute))
		t0 := metav1.NewTime(ws.Add(15 * time.Minute))
		s.Status = meteringv1alpha1.ResourceUsageSummaryStatus{
			RecordCount:   1,
			ActiveSeconds: 1800,
			SealedThrough: &t1,
			Usage:         meteringv1alpha1.UsageQuantities{CPUMilliCoreSeconds: 1800000},
		}
		Expect(k8sClient.Status().Update(ctx, s)).To(Succeed())

		// Decreasing sealedThrough must be rejected.
		s.Status.SealedThrough = &t0
		Expect(k8sClient.Status().Update(ctx, s)).ToNot(Succeed())

		// Closing summary succeeds, then mutating usage must be rejected.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(s), s)).To(Succeed())
		s.Status.SealedThrough = &we
		s.Status.WindowClosed = true
		Expect(k8sClient.Status().Update(ctx, s)).To(Succeed())

		s.Status.Usage.CPUMilliCoreSeconds = 9999999
		Expect(k8sClient.Status().Update(ctx, s)).ToNot(Succeed())
	})
})
