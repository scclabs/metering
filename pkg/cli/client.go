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

package cli

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
	"github.com/scclabs/metering/pkg/exporter"
	exporterk8s "github.com/scclabs/metering/pkg/exporter/k8s"
)

const (
	defaultKubeNamespace = "default"
	// listPageSize bounds every list request; pages are streamed via the continue token.
	listPageSize = 500

	resourceUsages         = "resourceusages"
	resourceUsageSummaries = "resourceusagesummaries"
)

// ResolveKubeClientConfig loads the REST config and the context namespace honoring --kubeconfig,
// --context, the KUBECONFIG environment variable and the default kubeconfig paths.
func ResolveKubeClientConfig(kubeconfig, kubeContext string) (*rest.Config, string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if trimmed := strings.TrimSpace(kubeconfig); trimmed != "" {
		loadingRules.ExplicitPath = trimmed
	}
	overrides := &clientcmd.ConfigOverrides{CurrentContext: strings.TrimSpace(kubeContext)}

	cc := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	restCfg, err := cc.ClientConfig()
	if err != nil {
		return nil, "", fmt.Errorf("load kubeconfig: %w", err)
	}
	ns, _, err := cc.Namespace()
	if err != nil {
		return nil, "", fmt.Errorf("resolve context namespace: %w", err)
	}
	if strings.TrimSpace(ns) == "" {
		ns = defaultKubeNamespace
	}
	return restCfg, ns, nil
}

// newMeteringRESTClient builds a typed REST client for the metering.scclabs.dev/v1alpha1 group.
func newMeteringRESTClient(base *rest.Config) (rest.Interface, error) {
	sc := runtime.NewScheme()
	if err := meteringv1alpha1.AddToScheme(sc); err != nil {
		return nil, fmt.Errorf("register metering scheme: %w", err)
	}
	cfg := rest.CopyConfig(base)
	gv := meteringv1alpha1.SchemeGroupVersion
	cfg.GroupVersion = &gv
	cfg.APIPath = "/apis"
	cfg.ContentType = runtime.ContentTypeJSON
	cfg.AcceptContentTypes = runtime.ContentTypeJSON
	cfg.NegotiatedSerializer = serializer.NewCodecFactory(sc).WithoutConversion()
	if cfg.UserAgent == "" {
		cfg.UserAgent = "kubectl-metering/" + resolveVersion()
	}
	c, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("create metering REST client: %w", err)
	}
	return c, nil
}

// listedRecord is one converted ledger item; the raw CR is dropped right after conversion.
type listedRecord struct {
	Export       exporter.ExportRecord
	WindowClosed bool
	Exported     bool
	ExportLabel  string
}

// listRequest scopes a paginated list call.
type listRequest struct {
	Source        string // SourceUsage or SourceSummary
	Namespace     string // empty lists across all namespaces
	LabelSelector string
}

// streamRecords lists ResourceUsages or ResourceUsageSummaries page by page (Limit=500 +
// continue token), converts each item via pkg/exporter/k8s and hands it to fn.
func streamRecords(ctx context.Context, c rest.Interface, req listRequest, fn func(listedRecord) error) error {
	resource := resourceUsages
	if req.Source == SourceSummary {
		resource = resourceUsageSummaries
	}
	for cont := ""; ; {
		items, next, err := listPage(ctx, pageRequest(c, req, resource, cont), req.Source)
		if err != nil {
			return fmt.Errorf("list %s: %w", resource, err)
		}
		for _, item := range items {
			if err := fn(item); err != nil {
				return err
			}
		}
		if next == "" {
			return nil
		}
		cont = next
	}
}

func pageRequest(c rest.Interface, req listRequest, resource, cont string) *rest.Request {
	r := c.Get().Resource(resource).Param("limit", strconv.Itoa(listPageSize))
	if req.Namespace != "" {
		r = r.Namespace(req.Namespace)
	}
	if req.LabelSelector != "" {
		r = r.Param("labelSelector", req.LabelSelector)
	}
	if cont != "" {
		r = r.Param("continue", cont)
	}
	return r
}

// listPage fetches one page and converts it; the typed list goes out of scope on return.
func listPage(ctx context.Context, r *rest.Request, source string) ([]listedRecord, string, error) {
	if source == SourceSummary {
		var list meteringv1alpha1.ResourceUsageSummaryList
		if err := r.Do(ctx).Into(&list); err != nil {
			return nil, "", err
		}
		out := make([]listedRecord, len(list.Items))
		for i := range list.Items {
			it := &list.Items[i]
			out[i] = listedRecord{
				Export:       exporterk8s.FromResourceUsageSummary(it, ""),
				WindowClosed: it.Status.WindowClosed,
				Exported:     it.Status.Exported,
				ExportLabel:  it.Labels[meteringv1alpha1.LabelExported],
			}
		}
		return out, list.Continue, nil
	}
	var list meteringv1alpha1.ResourceUsageList
	if err := r.Do(ctx).Into(&list); err != nil {
		return nil, "", err
	}
	out := make([]listedRecord, len(list.Items))
	for i := range list.Items {
		it := &list.Items[i]
		out[i] = listedRecord{
			Export:       exporterk8s.FromResourceUsage(it, ""),
			WindowClosed: it.Status.WindowClosed,
			Exported:     it.Status.Exported,
			ExportLabel:  it.Labels[meteringv1alpha1.LabelExported],
		}
	}
	return out, list.Continue, nil
}
