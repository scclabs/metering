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

// Package cli implements the kubectl-metering Cobra command hierarchy for querying
// and exporting Kubernetes ResourceUsage and ResourceUsageSummary records.
package cli

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	meteringv1alpha1 "github.com/scclabs/metering/api/v1alpha1"
)

const defaultKubeNamespace = "default"

// ClientFactory constructs a controller-runtime Client and returns the default namespace
// resolved from the kubeconfig context.
type ClientFactory func(kubeconfig, kubeContext string) (client.Client, string, error)

// Options configures dependencies and I/O streams for the kubectl-metering CLI.
type Options struct {
	ClientFactory ClientFactory
	Out           io.Writer
	ErrOut        io.Writer
	Now           func() time.Time
}

// DefaultOptions returns production CLI options backed by standard kubeconfig loading
// and process stdio.
func DefaultOptions() Options {
	return Options{
		ClientFactory: DefaultClientFactory,
		Out:           os.Stdout,
		ErrOut:        os.Stderr,
		Now:           time.Now,
	}
}

func (o Options) normalized() Options {
	if o.ClientFactory == nil {
		o.ClientFactory = DefaultClientFactory
	}
	if o.Out == nil {
		o.Out = os.Stdout
	}
	if o.ErrOut == nil {
		o.ErrOut = os.Stderr
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// NewScheme registers standard Kubernetes and metering v1alpha1 types on a new runtime.Scheme.
func NewScheme() (*runtime.Scheme, error) {
	sc := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(sc); err != nil {
		return nil, fmt.Errorf("add client-go scheme: %w", err)
	}
	if err := meteringv1alpha1.AddToScheme(sc); err != nil {
		return nil, fmt.Errorf("add metering v1alpha1 scheme: %w", err)
	}
	return sc, nil
}

// ResolveKubeClientConfig loads the Kubernetes REST configuration and effective context namespace
// honoring --kubeconfig, --context, the KUBECONFIG environment variable, and default kubeconfig paths.
func ResolveKubeClientConfig(kubeconfig, kubeContext string) (*rest.Config, string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if trimmed := strings.TrimSpace(kubeconfig); trimmed != "" {
		loadingRules.ExplicitPath = trimmed
	}

	overrides := &clientcmd.ConfigOverrides{}
	if trimmed := strings.TrimSpace(kubeContext); trimmed != "" {
		overrides.CurrentContext = trimmed
	}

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

// DefaultClientFactory constructs a controller-runtime Client and resolves the kubeconfig
// context default namespace.
func DefaultClientFactory(kubeconfig, kubeContext string) (client.Client, string, error) {
	restCfg, ns, err := ResolveKubeClientConfig(kubeconfig, kubeContext)
	if err != nil {
		return nil, "", err
	}
	sc, err := NewScheme()
	if err != nil {
		return nil, "", err
	}
	kubeClient, err := client.New(restCfg, client.Options{Scheme: sc})
	if err != nil {
		return nil, "", fmt.Errorf("create kubernetes client: %w", err)
	}
	return kubeClient, ns, nil
}

type rootContext struct {
	opts        Options
	kubeconfig  string
	kubeContext string
}

func (r *rootContext) buildClient() (client.Client, string, error) {
	return r.opts.ClientFactory(r.kubeconfig, r.kubeContext)
}

// NewRootCommand creates the root kubectl-metering Cobra command with default production options.
func NewRootCommand() *cobra.Command {
	return NewRootCommandWithOptions(DefaultOptions())
}

// NewRootCommandWithOptions creates the root kubectl-metering Cobra command using the given Options.
func NewRootCommandWithOptions(opts Options) *cobra.Command {
	norm := opts.normalized()
	rc := &rootContext{opts: norm}

	rootCmd := &cobra.Command{
		Use:   "kubectl-metering",
		Short: "Query and export pure Kubernetes resource metering records",
		Long: "kubectl-metering queries and exports deterministic Kubernetes ResourceUsage and " +
			"ResourceUsageSummary records without pricing or billing assumptions.",
	}
	rootCmd.SetOut(norm.Out)
	rootCmd.SetErr(norm.ErrOut)

	pFlags := rootCmd.PersistentFlags()
	pFlags.StringVar(&rc.kubeconfig, "kubeconfig", "", "Path to the kubeconfig file to use for CLI requests")
	pFlags.StringVar(&rc.kubeContext, "context", "", "Name of the kubeconfig context to use")

	rootCmd.AddCommand(newQueryCommand(rc))
	rootCmd.AddCommand(newExportCommand(rc))
	return rootCmd
}
