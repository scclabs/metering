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

package exporter

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const (
	secretKeyBearerToken     = "bearerToken"
	secretKeyToken           = "token"
	secretKeyHMACSecret      = "hmacSecret"
	secretKeyAccessKeyID     = "accessKeyId"
	secretKeyAccessKeyIDAlt  = "accessKeyID"
	secretKeySecretAccessKey = "secretAccessKey"
	secretKeySessionToken    = "sessionToken"
)

// SecretResolverFunc loads sink authentication credentials referenced by a SecretRef.
type SecretResolverFunc func(ctx context.Context, ref meteringv1alpha1.SecretRef) (Credentials, error)

// FromResourceUsage converts a ResourceUsage object into an ExportRecord.
func FromResourceUsage(u *meteringv1alpha1.ResourceUsage, clusterFallback string) ExportRecord {
	if u == nil {
		return ExportRecord{
			RecordType:  RecordTypeUsage,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	rec := ExportRecord{
		RecordType:      RecordTypeUsage,
		UID:             string(u.UID),
		Name:            u.Name,
		Namespace:       u.Namespace,
		SourceNamespace: u.Spec.SourceNamespace,
		ClusterName:     resolveClusterName(u.Spec.ClusterName, clusterFallback),
		MeterRef:        u.Spec.MeterRef,
		ResourceRef:     toExportObjectRef(u.Spec.ResourceRef),
		WorkloadRef:     toExportObjectRef(u.Spec.WorkloadRef),
		OwnerChain:      toExportOwnerChain(u.Spec.OwnerChain),
		WindowStart:     toUTCTime(u.Spec.WindowStart),
		WindowEnd:       toUTCTime(u.Spec.WindowEnd),
		ActiveSeconds:   u.Status.ActiveSeconds,
		Requests:        stringifyResourceList(u.Status.Requests),
		Usage:           toExportUsage(u.Status.Usage),
		Dimensions:      maps.Clone(u.Status.Dimensions),
		ExportedAt:      resolveExportedAt(u.Status.ExportedAt),
	}

	if u.Status.ActiveRange != nil {
		if !u.Status.ActiveRange.StartTime.IsZero() {
			start := u.Status.ActiveRange.StartTime.UTC()
			rec.ActiveStart = &start
		}
		if u.Status.ActiveRange.EndTime != nil && !u.Status.ActiveRange.EndTime.IsZero() {
			end := u.Status.ActiveRange.EndTime.UTC()
			rec.ActiveEnd = &end
		}
	}

	return rec
}

// FromResourceUsageSummary converts a ResourceUsageSummary object into an ExportRecord.
func FromResourceUsageSummary(s *meteringv1alpha1.ResourceUsageSummary, clusterFallback string) ExportRecord {
	if s == nil {
		return ExportRecord{
			RecordType:  RecordTypeSummary,
			ClusterName: strings.TrimSpace(clusterFallback),
			ExportedAt:  time.Now().UTC(),
		}
	}

	rec := ExportRecord{
		RecordType:    RecordTypeSummary,
		UID:           string(s.UID),
		Name:          s.Name,
		Namespace:     s.Namespace,
		ClusterName:   resolveClusterName(s.Spec.ClusterName, clusterFallback),
		MeterRef:      s.Spec.MeterRef,
		WindowStart:   toUTCTime(s.Spec.WindowStart),
		WindowEnd:     toUTCTime(s.Spec.WindowEnd),
		ActiveSeconds: s.Status.ActiveSeconds,
		RecordCount:   s.Status.RecordCount,
		Usage:         toExportUsage(s.Status.Usage),
		Dimensions:    maps.Clone(s.Spec.Dimensions),
		ExportedAt:    resolveExportedAt(s.Status.ExportedAt),
	}

	if s.Spec.WorkloadRef != nil {
		rec.WorkloadRef = toExportObjectRef(*s.Spec.WorkloadRef)
	}
	if s.Spec.ResourceKind != "" {
		rec.ResourceRef = ObjectReference{
			Kind: string(s.Spec.ResourceKind),
		}
	}

	return rec
}

// BuildSinksFromExportSpec builds configured Webhook, S3, and File sinks from spec,
// resolving any referenced Kubernetes Secrets via resolveSecret.
func BuildSinksFromExportSpec(
	ctx context.Context,
	spec *meteringv1alpha1.ExportSpec,
	resolveSecret SecretResolverFunc,
) ([]Sink, error) {
	if spec == nil {
		return nil, nil
	}

	sinks := make([]Sink, 0, 3)

	if spec.Webhook != nil {
		sink, err := buildWebhookSink(ctx, spec.Webhook, resolveSecret)
		if err != nil {
			return nil, err
		}
		sinks = append(sinks, sink)
	}

	if spec.S3 != nil {
		sink, err := buildS3Sink(ctx, spec.S3, resolveSecret)
		if err != nil {
			return nil, err
		}
		sinks = append(sinks, sink)
	}

	if spec.File != nil {
		sink, err := buildFileSink(spec.File)
		if err != nil {
			return nil, err
		}
		sinks = append(sinks, sink)
	}

	if len(sinks) == 0 {
		return nil, nil
	}
	return sinks, nil
}

// CredentialsFromSecretData extracts sink credentials from Secret data bytes,
// trimming surrounding whitespace from each value.
func CredentialsFromSecretData(data map[string][]byte) Credentials {
	if len(data) == 0 {
		return Credentials{}
	}
	return Credentials{
		BearerToken:     firstNonEmptySecretValue(data, secretKeyBearerToken, secretKeyToken),
		HMACSecret:      firstNonEmptySecretValue(data, secretKeyHMACSecret),
		AccessKeyID:     firstNonEmptySecretValue(data, secretKeyAccessKeyID, secretKeyAccessKeyIDAlt),
		SecretAccessKey: firstNonEmptySecretValue(data, secretKeySecretAccessKey),
		SessionToken:    firstNonEmptySecretValue(data, secretKeySessionToken),
	}
}

func buildWebhookSink(
	ctx context.Context,
	cfg *meteringv1alpha1.WebhookSinkSpec,
	resolveSecret SecretResolverFunc,
) (*WebhookSink, error) {
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, fmt.Errorf("invalid webhook format: %w", err)
	}

	var creds Credentials
	if cfg.SecretRef != nil {
		creds, err = resolveSecretCredentials(ctx, "webhook", *cfg.SecretRef, resolveSecret)
		if err != nil {
			return nil, err
		}
	}

	return &WebhookSink{
		URL:                cfg.URL,
		Format:             format,
		Headers:            maps.Clone(cfg.Headers),
		Timeout:            resolveDuration(cfg.Timeout),
		InsecureSkipVerify: cfg.InsecureSkipVerify,
		Credentials:        creds,
	}, nil
}

func buildS3Sink(
	ctx context.Context,
	cfg *meteringv1alpha1.S3SinkSpec,
	resolveSecret SecretResolverFunc,
) (*S3Sink, error) {
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, fmt.Errorf("invalid s3 format: %w", err)
	}

	var creds Credentials
	if strings.TrimSpace(cfg.SecretRef.Name) != "" {
		creds, err = resolveSecretCredentials(ctx, "s3", cfg.SecretRef, resolveSecret)
		if err != nil {
			return nil, err
		}
	}

	return &S3Sink{
		Endpoint:     cfg.Endpoint,
		Region:       cfg.Region,
		Bucket:       cfg.Bucket,
		Prefix:       cfg.Prefix,
		UsePathStyle: cfg.UsePathStyle,
		Format:       format,
		Credentials:  creds,
		Timeout:      resolveDuration(cfg.Timeout),
	}, nil
}

func buildFileSink(cfg *meteringv1alpha1.FileSinkSpec) (*FileSink, error) {
	format, err := NormalizeFormat(string(cfg.Format))
	if err != nil {
		return nil, fmt.Errorf("invalid file format: %w", err)
	}

	return &FileSink{
		Directory: cfg.Directory,
		Format:    format,
	}, nil
}

func resolveSecretCredentials(
	ctx context.Context,
	sinkKind string,
	ref meteringv1alpha1.SecretRef,
	resolveSecret SecretResolverFunc,
) (Credentials, error) {
	if resolveSecret == nil {
		return Credentials{}, fmt.Errorf("%s secretRef %q configured without secret resolver", sinkKind, ref.Name)
	}
	creds, err := resolveSecret(ctx, ref)
	if err != nil {
		return Credentials{}, fmt.Errorf("resolve %s secret %q: %w", sinkKind, ref.Name, err)
	}
	return creds, nil
}

func firstNonEmptySecretValue(data map[string][]byte, keys ...string) string {
	for _, key := range keys {
		if raw, ok := data[key]; ok {
			if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func resolveClusterName(specCluster, fallback string) string {
	if trimmed := strings.TrimSpace(specCluster); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(fallback)
}

func resolveExportedAt(exportedAt *metav1.Time) time.Time {
	if exportedAt != nil && !exportedAt.IsZero() {
		return exportedAt.UTC()
	}
	return time.Now().UTC()
}

func resolveDuration(d *metav1.Duration) time.Duration {
	if d == nil || d.Duration <= 0 {
		return 0
	}
	return d.Duration
}

func toUTCTime(t metav1.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func toExportObjectRef(ref meteringv1alpha1.ObjectReference) ObjectReference {
	return ObjectReference{
		APIVersion: ref.APIVersion,
		Kind:       ref.Kind,
		Name:       ref.Name,
		UID:        ref.UID,
	}
}

func toExportOwnerChain(chain []meteringv1alpha1.ObjectReference) []ObjectReference {
	if len(chain) == 0 {
		return nil
	}
	out := make([]ObjectReference, 0, len(chain))
	for _, item := range chain {
		out = append(out, toExportObjectRef(item))
	}
	return out
}

func stringifyResourceList(list corev1.ResourceList) map[string]string {
	if len(list) == 0 {
		return nil
	}
	out := make(map[string]string, len(list))
	for name, qty := range list {
		out[string(name)] = qty.String()
	}
	return out
}

func toExportUsage(u meteringv1alpha1.UsageQuantities) UsageQuantities {
	return UsageQuantities{
		CPUMilliCoreSeconds:         u.CPUMilliCoreSeconds,
		MemoryByteSeconds:           u.MemoryByteSeconds,
		EphemeralStorageByteSeconds: u.EphemeralStorageByteSeconds,
		StorageByteSeconds:          u.StorageByteSeconds,
		SnapshotStorageByteSeconds:  u.SnapshotStorageByteSeconds,
		ExtendedSeconds:             maps.Clone(u.ExtendedSeconds),
	}
}
