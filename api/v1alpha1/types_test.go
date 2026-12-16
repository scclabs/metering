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

package v1alpha1

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestMetersKind(t *testing.T) {
	t.Run("empty ResourceTypes defaults to Pod and PVC only", func(t *testing.T) {
		var spec ResourceMeterSpec
		if !spec.MetersKind(MeteredKindPod) {
			t.Fatalf("expected Pod to be metered when ResourceTypes is empty")
		}
		if !spec.MetersKind(MeteredKindPVC) {
			t.Fatalf("expected PersistentVolumeClaim to be metered when ResourceTypes is empty")
		}
		for _, optInKind := range []MeteredResourceKind{
			MeteredKindVolumeSnapshot,
			MeteredKindService,
			MeteredKindNode,
			MeteredKindResourceQuota,
		} {
			if spec.MetersKind(optInKind) {
				t.Fatalf("expected %s to require explicit opt-in when ResourceTypes is empty", optInKind)
			}
		}
	})

	t.Run("explicit ResourceTypes restricts metered kinds", func(t *testing.T) {
		spec := ResourceMeterSpec{
			Selector: ResourceSelector{
				ResourceTypes: []MeteredResourceKind{
					MeteredKindPod,
					MeteredKindVolumeSnapshot,
					MeteredKindNode,
				},
			},
		}
		if !spec.MetersKind(MeteredKindPod) || !spec.MetersKind(MeteredKindVolumeSnapshot) || !spec.MetersKind(MeteredKindNode) {
			t.Fatalf("expected explicitly listed kinds to be metered")
		}
		if spec.MetersKind(MeteredKindPVC) || spec.MetersKind(MeteredKindService) || spec.MetersKind(MeteredKindResourceQuota) {
			t.Fatalf("expected unlisted kinds not to be metered")
		}
	})
}

func TestPodMeteringPolicyHelpers(t *testing.T) {
	var def PodMeteringPolicy
	if got := def.EffectiveStartPolicy(); got != PodStartPolicyScheduled {
		t.Fatalf("EffectiveStartPolicy() = %q, want %q", got, PodStartPolicyScheduled)
	}
	if got := def.EffectiveResourcePolicy(); got != ResourceCalculationPolicyRequests {
		t.Fatalf("EffectiveResourcePolicy() = %q, want %q", got, ResourceCalculationPolicyRequests)
	}
	if !def.EffectiveIncludeDRA() {
		t.Fatalf("EffectiveIncludeDRA() = false, want true by default")
	}

	falseVal := false
	custom := PodMeteringPolicy{
		StartPolicy:     PodStartPolicyRunning,
		ResourcePolicy:  ResourceCalculationPolicyMaxRequestsLimits,
		IncludeOverhead: true,
		IncludeDRA:      &falseVal,
	}
	if got := custom.EffectiveStartPolicy(); got != PodStartPolicyRunning {
		t.Fatalf("EffectiveStartPolicy() = %q, want %q", got, PodStartPolicyRunning)
	}
	if got := custom.EffectiveResourcePolicy(); got != ResourceCalculationPolicyMaxRequestsLimits {
		t.Fatalf("EffectiveResourcePolicy() = %q, want %q", got, ResourceCalculationPolicyMaxRequestsLimits)
	}
	if custom.EffectiveIncludeDRA() {
		t.Fatalf("EffectiveIncludeDRA() = true, want false")
	}

	reqOrLim := PodMeteringPolicy{ResourcePolicy: ResourceCalculationPolicyRequestsOrLimits}
	if got := reqOrLim.EffectiveResourcePolicy(); got != ResourceCalculationPolicyRequestsOrLimits {
		t.Fatalf("EffectiveResourcePolicy() = %q, want %q", got, ResourceCalculationPolicyRequestsOrLimits)
	}
}

func TestNodeMeteringPolicyHelpers(t *testing.T) {
	var nilPolicy *NodeMeteringPolicy
	if got := nilPolicy.EffectiveTenantNamespaceLabel(); got != DefaultTenantNamespaceLabel {
		t.Fatalf("nil EffectiveTenantNamespaceLabel() = %q, want %q", got, DefaultTenantNamespaceLabel)
	}

	empty := &NodeMeteringPolicy{}
	if got := empty.EffectiveTenantNamespaceLabel(); got != DefaultTenantNamespaceLabel {
		t.Fatalf("empty EffectiveTenantNamespaceLabel() = %q, want %q", got, DefaultTenantNamespaceLabel)
	}

	custom := &NodeMeteringPolicy{TenantNamespaceLabel: "tenant.example.io/namespace"}
	if got := custom.EffectiveTenantNamespaceLabel(); got != "tenant.example.io/namespace" {
		t.Fatalf("custom EffectiveTenantNamespaceLabel() = %q, want %q", got, "tenant.example.io/namespace")
	}
}

func TestExportSpecHelpers(t *testing.T) {
	var nilSpec *ExportSpec
	if nilSpec.HasSinks() {
		t.Fatalf("nil HasSinks() = true, want false")
	}
	if nilSpec.EffectiveRequireExportBeforeDelete() {
		t.Fatalf("nil EffectiveRequireExportBeforeDelete() = true, want false")
	}
	if got := nilSpec.EffectiveExportMaxHoldPeriod(); got != 24*time.Hour {
		t.Fatalf("nil EffectiveExportMaxHoldPeriod() = %v, want 24h", got)
	}

	empty := &ExportSpec{}
	if empty.HasSinks() {
		t.Fatalf("empty HasSinks() = true, want false")
	}
	if empty.EffectiveRequireExportBeforeDelete() {
		t.Fatalf("empty EffectiveRequireExportBeforeDelete() = true, want false")
	}
	if got := empty.EffectiveExportMaxHoldPeriod(); got != 24*time.Hour {
		t.Fatalf("empty EffectiveExportMaxHoldPeriod() = %v, want 24h", got)
	}

	withWebhook := &ExportSpec{
		Webhook: &WebhookSinkSpec{URL: "https://example.invalid/ingest"},
	}
	if !withWebhook.HasSinks() {
		t.Fatalf("withWebhook HasSinks() = false, want true")
	}
	if !withWebhook.EffectiveRequireExportBeforeDelete() {
		t.Fatalf("withWebhook EffectiveRequireExportBeforeDelete() = false, want true")
	}

	falseVal := false
	zeroDur := metav1.Duration{Duration: 0}
	overrideFalse := &ExportSpec{
		S3:                        &S3SinkSpec{Bucket: "metering-archive"},
		RequireExportBeforeDelete: &falseVal,
		ExportMaxHoldPeriod:       &zeroDur,
	}
	if !overrideFalse.HasSinks() {
		t.Fatalf("overrideFalse HasSinks() = false, want true")
	}
	if overrideFalse.EffectiveRequireExportBeforeDelete() {
		t.Fatalf("overrideFalse EffectiveRequireExportBeforeDelete() = true, want false")
	}
	if got := overrideFalse.EffectiveExportMaxHoldPeriod(); got != 24*time.Hour {
		t.Fatalf("overrideFalse EffectiveExportMaxHoldPeriod() = %v, want 24h", got)
	}

	trueVal := true
	customDur := metav1.Duration{Duration: 6 * time.Hour}
	fileOnly := &ExportSpec{
		File:                      &FileSinkSpec{Directory: "/var/lib/metering"},
		RequireExportBeforeDelete: &trueVal,
		ExportMaxHoldPeriod:       &customDur,
	}
	if !fileOnly.HasSinks() {
		t.Fatalf("fileOnly HasSinks() = false, want true")
	}
	if !fileOnly.EffectiveRequireExportBeforeDelete() {
		t.Fatalf("fileOnly EffectiveRequireExportBeforeDelete() = false, want true")
	}
	if got := fileOnly.EffectiveExportMaxHoldPeriod(); got != 6*time.Hour {
		t.Fatalf("fileOnly EffectiveExportMaxHoldPeriod() = %v, want 6h", got)
	}
	if fileOnly.ExportsSummaries() {
		t.Fatalf("fileOnly ExportsSummaries() = true, want false when includeSummaries is false")
	}
	fileWithSummaries := &ExportSpec{
		File:             &FileSinkSpec{Directory: "out"},
		IncludeSummaries: true,
	}
	if !fileWithSummaries.ExportsSummaries() {
		t.Fatalf("fileWithSummaries ExportsSummaries() = false, want true")
	}

	const recTypeUsage = "ResourceUsage"
	usageOnly := &ExportSpec{
		Sinks: []NamedExportSinkSpec{{
			Name:        "usage-sink",
			RecordTypes: []string{recTypeUsage},
			Webhook:     &WebhookSinkSpec{URL: "https://example.invalid/usage"},
		}},
	}
	if usageOnly.ExportsSummaries() {
		t.Fatalf("usageOnly ExportsSummaries() = true, want false")
	}
	summaryEnabled := &ExportSpec{
		Sinks: []NamedExportSinkSpec{
			{Name: "u", RecordTypes: []string{recTypeUsage}, Webhook: &WebhookSinkSpec{URL: "https://example.invalid/u"}},
			{Name: "s", RecordTypes: []string{"ResourceUsageSummary"}, Webhook: &WebhookSinkSpec{URL: "https://example.invalid/s"}},
		},
	}
	if !summaryEnabled.ExportsSummaries() {
		t.Fatalf("summaryEnabled ExportsSummaries() = false, want true")
	}
}

func TestRollupSpecHelpers(t *testing.T) {
	var nilSpec *RollupSpec
	if got := nilSpec.EffectiveWindowDuration(); got != 24*time.Hour {
		t.Fatalf("nil EffectiveWindowDuration() = %v, want 24h", got)
	}
	if got := nilSpec.EffectiveGroupBy(); !slices.Equal(got, []RollupGroupBy{RollupGroupByWorkload}) {
		t.Fatalf("nil EffectiveGroupBy() = %v, want [Workload]", got)
	}
	if got := nilSpec.EffectiveRetentionPeriod(); got != 720*time.Hour {
		t.Fatalf("nil EffectiveRetentionPeriod() = %v, want 720h", got)
	}

	smallWin := metav1.Duration{Duration: 10 * time.Second}
	zeroTTL := metav1.Duration{Duration: 0}
	custom := &RollupSpec{
		Enabled:         true,
		WindowDuration:  &smallWin,
		GroupBy:         []RollupGroupBy{RollupGroupByResourceKind, RollupGroupByResourceKind},
		RetentionPeriod: &zeroTTL,
	}
	if got := custom.EffectiveWindowDuration(); got != MinWindowDuration {
		t.Fatalf("clamped EffectiveWindowDuration() = %v, want %v", got, MinWindowDuration)
	}
	if got := custom.EffectiveGroupBy(); !slices.Equal(got, []RollupGroupBy{RollupGroupByResourceKind}) {
		t.Fatalf("custom EffectiveGroupBy() = %v, want [ResourceKind]", got)
	}
	if got := custom.EffectiveRetentionPeriod(); got != 0 {
		t.Fatalf("zero EffectiveRetentionPeriod() = %v, want 0", got)
	}

	sixHours := metav1.Duration{Duration: 6 * time.Hour}
	fortyEightHours := metav1.Duration{Duration: 48 * time.Hour}
	validCustom := &RollupSpec{
		WindowDuration:  &sixHours,
		RetentionPeriod: &fortyEightHours,
	}
	if got := validCustom.EffectiveWindowDuration(); got != 6*time.Hour {
		t.Fatalf("custom EffectiveWindowDuration() = %v, want 6h", got)
	}
	if got := validCustom.EffectiveRetentionPeriod(); got != 48*time.Hour {
		t.Fatalf("custom EffectiveRetentionPeriod() = %v, want 48h", got)
	}
}

func TestSchemeRegistration(t *testing.T) {
	s := runtime.NewScheme()
	if err := AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}
	for _, gvk := range []string{"ResourceMeter", "ResourceMeterList", "ResourceUsage", "ResourceUsageList", "ResourceUsageSummary", "ResourceUsageSummaryList"} {
		if !s.Recognizes(SchemeGroupVersion.WithKind(gvk)) {
			t.Fatalf("scheme does not recognize kind %s", gvk)
		}
	}
}
