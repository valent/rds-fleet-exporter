// Command rds-fleet-exporter checks RDS backup posture across AWS accounts.
//
//	rds-fleet-exporter serve -config fleet.yml -listen :9187   # Prometheus exporter
//	rds-fleet-exporter audit -config fleet.yml [-json]         # one-off report; exit 1 on violations
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/valent/rds-fleet-exporter/internal/config"
	"github.com/valent/rds-fleet-exporter/internal/exporter"
	"github.com/valent/rds-fleet-exporter/internal/fleet"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "audit":
		var failed bool
		failed, err = audit(os.Args[2:], os.Stdout)
		if err == nil && failed {
			os.Exit(1)
		}
	case "version", "-version", "--version":
		fmt.Println(version)
	case "help", "-h", "--help":
		usage(os.Stdout)
	default:
		usage(os.Stderr)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `rds-fleet-exporter: RDS backup posture across AWS accounts

Usage:
  rds-fleet-exporter serve -config fleet.yml [-listen :9187]
  rds-fleet-exporter audit -config fleet.yml [-json]
  rds-fleet-exporter version

audit exits 0 when every instance is compliant, 1 when any is not, 2 on error.
`)
}

// awsClients builds RDS clients, assuming each account's role through STS.
func awsClients(ctx context.Context) (fleet.ClientFactory, error) {
	base, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, acct config.Account, region string) (fleet.RDSAPI, error) {
		cfg := base.Copy()
		cfg.Region = region
		if acct.RoleARN != "" {
			provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), acct.RoleARN, func(o *stscreds.AssumeRoleOptions) {
				o.RoleSessionName = "rds-fleet-exporter"
				if acct.ExternalID != "" {
					o.ExternalID = aws.String(acct.ExternalID)
				}
			})
			cfg.Credentials = aws.NewCredentialsCache(provider)
		}
		return rds.NewFromConfig(cfg), nil
	}, nil
}

func newScanner(ctx context.Context, path string) (*fleet.Scanner, *config.Config, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return nil, nil, err
	}
	factory, err := awsClients(ctx)
	if err != nil {
		return nil, nil, err
	}
	return &fleet.Scanner{Config: cfg, NewClient: factory, Concurrency: 4}, cfg, nil
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "fleet.yml", "config file")
	listen := fs.String("listen", ":9187", "listen address")
	_ = fs.Parse(args)

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	scanner, cfg, err := newScanner(ctx, *cfgPath)
	if err != nil {
		return err
	}
	exp := exporter.New(scanner, log)
	reg := prometheus.NewRegistry()
	reg.MustRegister(exp, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	go exp.Run(ctx, cfg.ScanInterval)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !exp.Ready() {
			http.Error(w, "first scan not finished", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready")
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	log.Info("listening", "addr", *listen, "version", version, "accounts", len(cfg.Accounts), "interval", cfg.ScanInterval.String())
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type auditRow struct {
	Kind               string   `json:"kind"`
	Account            string   `json:"account"`
	Region             string   `json:"region"`
	Instance           string   `json:"instance"`
	Engine             string   `json:"engine"`
	Priority           string   `json:"priority"`
	RetentionDays      int32    `json:"retention_days"`
	RestoreLagSeconds  float64  `json:"restore_lag_seconds"`
	Encrypted          bool     `json:"encrypted"`
	DeletionProtection bool     `json:"deletion_protection"`
	MultiAZ            bool     `json:"multi_az"`
	Compliant          bool     `json:"compliant"`
	Violations         []string `json:"violations"`
}

func audit(args []string, out io.Writer) (failed bool, err error) {
	fs := flag.NewFlagSet("audit", flag.ExitOnError)
	cfgPath := fs.String("config", "fleet.yml", "config file")
	asJSON := fs.Bool("json", false, "print JSON instead of a table")
	_ = fs.Parse(args)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	scanner, _, err := newScanner(ctx, *cfgPath)
	if err != nil {
		return false, err
	}
	res := scanner.Scan(ctx)
	return writeAudit(out, res, *asJSON)
}

func writeAudit(out io.Writer, res fleet.Result, asJSON bool) (failed bool, err error) {
	rows := make([]auditRow, 0, len(res.Instances))
	for _, in := range res.Instances {
		lag := in.RestoreLag(res.At)
		lagS := -1.0
		if lag >= 0 {
			lagS = lag.Seconds()
		}
		v := in.Violations
		if v == nil {
			v = []string{}
		}
		rows = append(rows, auditRow{in.Kind, in.Account, in.Region, in.ID, in.Engine, in.Priority, in.RetentionDays,
			lagS, in.Encrypted, in.DeletionProtection, in.MultiAZ, in.Compliant(), v})
		if !in.Compliant() {
			failed = true
		}
	}
	if len(res.Errors) > 0 {
		failed = true
	}
	if asJSON {
		errs := make([]string, 0, len(res.Errors))
		for _, e := range res.Errors {
			errs = append(errs, e.Error())
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return failed, enc.Encode(map[string]any{"scanned_at": res.At.UTC(), "instances": rows, "errors": errs, "cluster_members": res.ClusterMembers})
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ACCOUNT\tREGION\tKIND\tNAME\tPRIORITY\tRETENTION\tRESTORE LAG\tENCRYPTED\tDEL PROT\tMULTI-AZ\tRESULT")
	ok := 0
	for i, r := range rows {
		result := "ok"
		if !r.Compliant {
			result = "FAIL: " + strings.Join(r.Violations, ", ")
		} else {
			ok++
		}
		prio := r.Priority
		if prio == "" {
			prio = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%dd\t%s\t%s\t%s\t%s\t%s\n", r.Account, r.Region, r.Kind, r.Instance, prio, r.RetentionDays,
			exporter.FormatLag(res.Instances[i].RestoreLag(res.At)), yn(r.Encrypted), yn(r.DeletionProtection), yn(r.MultiAZ), result)
	}
	if err := tw.Flush(); err != nil {
		return failed, err
	}
	fmt.Fprintf(out, "\n%d of %d checked compliant", ok, len(rows))
	if res.ClusterMembers > 0 {
		fmt.Fprintf(out, " (%d cluster member instances checked through their clusters)", res.ClusterMembers)
	}
	if len(res.Errors) > 0 {
		fmt.Fprintf(out, "; %d account/region reads failed:", len(res.Errors))
		for _, e := range res.Errors {
			fmt.Fprintf(out, "\n  %s", e.Error())
		}
	}
	fmt.Fprintln(out)
	return failed, nil
}

func yn(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}
