package main

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"

	"github.com/Veinar/vismo/internal/config"
	"github.com/Veinar/vismo/internal/k8s"
	"github.com/Veinar/vismo/internal/managedfields"
	"github.com/Veinar/vismo/internal/output"
	"github.com/Veinar/vismo/internal/source"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
)

// Version is injected at build time via -ldflags "-X main.Version=<tag>".
var Version = "dev"

//go:embed banner.txt
var bannerText string

func main() {
	cfg := &config.Config{}

	root := &cobra.Command{
		Use:          "vismo",
		Short:        "Kubernetes configuration origin tracer",
		Long:         bannerText + "\nvismo answers: \"Why does this configuration look this way?\"",
		SilenceUsage: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return initLogging(cfg.LogLevel)
		},
	}

	root.PersistentFlags().StringVarP(&cfg.Namespace, "namespace", "n", "", "Kubernetes namespace")
	root.PersistentFlags().BoolVarP(&cfg.AllNamespaces, "all-namespaces", "A", false, "All namespaces")
	root.PersistentFlags().StringVar(&cfg.LogLevel, "log-level", "warn", "Log level (debug, info, warn, error)")
	root.PersistentFlags().StringVar(&cfg.Kubeconfig, "kubeconfig", "", "Path to kubeconfig (default: $KUBECONFIG or ~/.kube/config)")

	root.AddCommand(newGetCmd(cfg))
	root.AddCommand(newBlameCmd(cfg))
	root.AddCommand(newVersionCmd())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := root.ExecuteContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print vismo version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("vismo %s\n", Version)
		},
	}
}

func newGetCmd(cfg *config.Config) *cobra.Command {
	var fieldPath string

	cmd := &cobra.Command{
		Use:   "get <resource>[/<name>]",
		Short: "Get a Kubernetes resource and trace its configuration origin",
		Example: `  vismo get deploy/api -n production
  vismo get deployment/api -n production --field spec.replicas
  vismo get pods -n kube-system`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()

			slog.Debug("get command invoked", "args", args, "namespace", cfg.Namespace, "all_namespaces", cfg.AllNamespaces, "field", fieldPath)

			slog.Info("connecting to Kubernetes cluster", "kubeconfig", cfg.Kubeconfig)
			client, err := k8s.NewClient(cfg.Kubeconfig)
			if err != nil {
				return fmt.Errorf("connect to cluster: %w", err)
			}
			slog.Info("connected to cluster successfully")

			resourceType, name := k8s.ParseResourceArg(args[0])
			slog.Debug("parsed resource argument", "resource_type", resourceType, "name", name)

			slog.Debug("resolving GVR for resource type", "resource_type", resourceType)
			gvr, err := k8s.ResolveGVR(ctx, client.Mapper(), resourceType)
			if err != nil {
				return err
			}
			slog.Info("GVR resolved", "group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)

			ns := cfg.Namespace
			showNamespaceInList := false
			if cfg.AllNamespaces {
				slog.Debug("--all-namespaces flag set, clearing namespace filter")
				ns = ""
				showNamespaceInList = true

				namespaces, err := client.ListAccessibleNamespaces(ctx)
				if err != nil {
					return fmt.Errorf("list accessible namespaces: %w", err)
				}
				if namespaces != nil {
					slog.Info("accessible namespaces discovered", "count", len(namespaces), "namespaces", namespaces)
				} else {
					slog.Info("namespace listing not permitted, will query across all namespaces")
				}
			}

			formatter := output.NewTextFormatter(os.Stdout)

			// Single resource
			if name != "" {
				slog.Info("fetching single resource", "gvr", gvr.String(), "name", name, "namespace", ns)
				obj, err := client.GetResource(ctx, gvr, name, ns)
				if err != nil {
					if k8serrors.IsNotFound(err) {
						fmt.Fprintf(os.Stderr, "%s %q not found\n", gvr.Resource, name)
						os.Exit(1)
					}
					return fmt.Errorf("get %s/%s in %q: %w", gvr.Resource, name, ns, err)
				}
				slog.Info("resource fetched",
					"kind", obj.GetKind(),
					"name", obj.GetName(),
					"namespace", obj.GetNamespace(),
					"resource_version", obj.GetResourceVersion(),
					"managed_fields_count", len(obj.GetManagedFields()),
				)

				slog.Debug("marshalling resource to YAML")
				raw, err := yaml.Marshal(obj.Object)
				if err != nil {
					return fmt.Errorf("marshal YAML: %w", err)
				}
				slog.Debug("YAML marshalled", "bytes", len(raw))
				formatter.RenderResource(raw)

				slog.Info("running source detection analysis")
				result := source.Analyze(obj)
				slog.Info("source detection complete", "sources_found", len(result.Sources))
				formatter.RenderSources(result)

				if fieldPath != "" {
					slog.Info("running managedFields ownership trace", "field", fieldPath)
					trace, err := managedfields.ParseOwners(obj, fieldPath)
					if err != nil {
						return fmt.Errorf("analyze managedFields: %w", err)
					}
					slog.Info("ownership trace complete",
						"field", fieldPath,
						"owners_found", len(trace.Owners),
						"has_note", trace.Note != "",
					)
					formatter.RenderFieldTrace(trace)
				}
				return nil
			}

			// List resources
			slog.Info("listing resources", "gvr", gvr.String(), "namespace", ns)
			list, err := client.ListResources(ctx, gvr, ns)
			if err != nil {
				return err
			}
			slog.Info("list complete", "count", len(list.Items))

			items := make([]output.ResourceListItem, 0, len(list.Items))
			for _, item := range list.Items {
				items = append(items, output.ResourceListItem{
					Namespace: item.GetNamespace(),
					Name:      item.GetName(),
				})
			}
			formatter.RenderResourceList(items, showNamespaceInList)
			return nil
		},
	}

	cmd.Flags().StringVar(&fieldPath, "field", "", "Field path to trace ownership (e.g. spec.replicas)")
	return cmd
}

func newBlameCmd(cfg *config.Config) *cobra.Command {
	var outputFmt string

	cmd := &cobra.Command{
		Use:   "blame <resource>/<name>",
		Short: "Show field-by-field ownership for a resource (git blame for Kubernetes)",
		Example: `  vismo blame deploy/api -n production
  vismo blame deploy/api -n production -o annotated`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()

			if outputFmt != "table" && outputFmt != "annotated" {
				return fmt.Errorf("unknown output format %q - use table or annotated", outputFmt)
			}

			slog.Debug("blame command invoked", "args", args, "namespace", cfg.Namespace, "output", outputFmt)

			client, err := k8s.NewClient(cfg.Kubeconfig)
			if err != nil {
				return fmt.Errorf("connect to cluster: %w", err)
			}

			resourceType, name := k8s.ParseResourceArg(args[0])
			if name == "" {
				return fmt.Errorf("blame requires a resource name, e.g. deploy/api")
			}

			gvr, err := k8s.ResolveGVR(ctx, client.Mapper(), resourceType)
			if err != nil {
				return err
			}

			obj, err := client.GetResource(ctx, gvr, name, cfg.Namespace)
			if err != nil {
				return err
			}
			slog.Info("resource fetched for blame",
				"kind", obj.GetKind(),
				"name", obj.GetName(),
				"namespace", obj.GetNamespace(),
				"managed_fields_count", len(obj.GetManagedFields()),
			)

			blames, err := managedfields.BlameResource(obj)
			if err != nil {
				return fmt.Errorf("blame resource: %w", err)
			}

			note := ""
			if blames == nil {
				note = "managedFields is empty - ownership data unavailable (cluster may have server-side apply disabled)"
			}

			formatter := output.NewTextFormatter(os.Stdout)
			formatter.RenderBlame(blames, obj.Object, note, outputFmt)
			return nil
		},
	}

	cmd.Flags().StringVarP(&outputFmt, "output", "o", "table", "Output format: table or annotated")
	return cmd
}

func initLogging(level string) error {
	var l slog.Level
	switch level {
	case "debug":
		l = slog.LevelDebug
	case "info":
		l = slog.LevelInfo
	case "warn", "":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		return fmt.Errorf("unknown log level %q", level)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l})))

	switch l {
	case slog.LevelDebug:
		fmt.Fprintln(os.Stderr, "# log level: DEBUG - verbose output enabled (all internal steps will be logged)")
	case slog.LevelInfo:
		fmt.Fprintln(os.Stderr, "# log level: INFO - informational output enabled")
	}

	slog.Debug("logging initialized", "level", level)
	return nil
}
