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

// Package cli implements the kubectl-metering plugin: a small stdlib-flag subcommand dispatcher
// that streams ResourceUsage and ResourceUsageSummary records from the Kubernetes API with
// client-go paginated list calls, then aggregates (query) or serializes (export) them.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"
	"time"

	"k8s.io/client-go/rest"
)

// Version is the kubectl-metering version, overridable at build time with
// -ldflags "-X github.com/scclabs/metering/pkg/cli.Version=v1.2.3".
var Version = ""

const rootUsage = `kubectl-metering queries and exports Kubernetes ResourceUsage and ResourceUsageSummary
metering records (pure resource-time usage, no pricing).

Usage:
  kubectl-metering [--kubeconfig PATH] [--context NAME] <command> [flags]

Commands:
  query    Aggregate records into Core·h / GiB·h / Unit·h (alias: summary)
  export   Stream records as json, jsonl, cloudevents, focus, parquet, csv or csv-wide
  status   Show ResourceMeter health, shard watermark lag, overlaps and export backlog
  explain  Explain how ResourceMeters match a resource and compute its requests and dimensions
  audit    Check sealed windows for gaps, export backlog, policy overlaps and saturated usage
  version  Print the CLI version
  help     Show help for a command

Run "kubectl-metering <command> --help" for command flags.
`

const versionUsage = `Print the kubectl-metering CLI version.

Usage:
  kubectl-metering version
`

// ConfigLoader returns a REST config and the kubeconfig context default namespace.
type ConfigLoader func(kubeconfig, kubeContext string) (*rest.Config, string, error)

// Options configures dependencies and I/O streams of the CLI.
type Options struct {
	LoadConfig ConfigLoader
	Out        io.Writer
	ErrOut     io.Writer
	Now        func() time.Time
}

func (o Options) normalized() Options {
	if o.LoadConfig == nil {
		o.LoadConfig = ResolveKubeClientConfig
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

// globalFlags are accepted both before the subcommand name and within each subcommand.
type globalFlags struct {
	kubeconfig  string
	kubeContext string
}

func (g *globalFlags) register(fs *flag.FlagSet) {
	// Preserve values already parsed on the root FlagSet when re-registering on a subcommand FlagSet.
	fs.StringVar(&g.kubeconfig, "kubeconfig", g.kubeconfig, "Path to the kubeconfig file")
	fs.StringVar(&g.kubeContext, "context", g.kubeContext, "Name of the kubeconfig context to use")
}

type subcommand struct {
	usage string
	run   func(ctx context.Context, opts Options, g *globalFlags, args []string) error
}

var subcommands = map[string]subcommand{
	"query":   {usage: queryUsage, run: runQuery},
	"summary": {usage: queryUsage, run: runQuery},
	"export":  {usage: exportUsage, run: runExport},
	"status":  {usage: statusUsage, run: runStatus},
	"explain": {usage: explainUsage, run: runExplain},
	"audit":   {usage: auditUsage, run: runAudit},
}

// Main runs the CLI with process arguments and returns the process exit code.
func Main(ctx context.Context, args []string) int {
	opts := Options{}.normalized()
	if err := Run(ctx, opts, args); err != nil {
		_, _ = fmt.Fprintf(opts.ErrOut, "error: %v\n", err)
		return 1
	}
	return 0
}

// Run dispatches args (excluding the program name) to the requested subcommand.
func Run(ctx context.Context, opts Options, args []string) error {
	opts = opts.normalized()
	g := &globalFlags{}
	root := newFlagSet("kubectl-metering")
	g.register(root)
	if err := root.Parse(args); err != nil {
		return helpOrErr(err, opts.Out, rootUsage)
	}
	remaining := root.Args()
	if len(remaining) == 0 {
		_, err := io.WriteString(opts.Out, rootUsage)
		return err
	}

	name, subArgs := remaining[0], remaining[1:]
	switch name {
	case "help", "-h", "--help":
		return printHelp(opts.Out, subArgs)
	case "version":
		fs := newFlagSet("version")
		if err := parseSubcommand(fs, subArgs); err != nil {
			return helpOrErr(err, opts.Out, versionUsage)
		}
		_, err := fmt.Fprintf(opts.Out, "kubectl-metering %s\n", resolveVersion())
		return err
	}
	cmd, ok := subcommands[name]
	if !ok {
		return fmt.Errorf("unknown command %q (run \"kubectl-metering help\")", name)
	}
	return cmd.run(ctx, opts, g, subArgs)
}

func printHelp(out io.Writer, args []string) error {
	text := rootUsage
	if len(args) > 0 {
		switch args[0] {
		case "version":
			text = versionUsage
		case "help":
			text = rootUsage
		default:
			cmd, ok := subcommands[args[0]]
			if !ok {
				return fmt.Errorf("unknown help topic %q", args[0])
			}
			text = cmd.usage
		}
	}
	_, err := io.WriteString(out, text)
	return err
}

// newFlagSet returns a ContinueOnError FlagSet whose parse errors are reported via the
// returned error (not printed) and whose -h/--help yields flag.ErrHelp.
func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	return fs
}

// parseSubcommand parses flags after the subcommand name and rejects positional arguments.
func parseSubcommand(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return nil
}

// helpOrErr prints usage and returns nil for -h/--help, otherwise returns err.
func helpOrErr(err error, out io.Writer, usage string) error {
	if errors.Is(err, flag.ErrHelp) {
		_, werr := io.WriteString(out, usage)
		return werr
	}
	return err
}

func resolveVersion() string {
	if Version != "" {
		return Version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "dev"
}
