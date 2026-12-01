package exporter

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/valent/rds-fleet-exporter/internal/fleet"
)

type staticScanner struct{ res fleet.Result }

func (s staticScanner) Scan(context.Context) fleet.Result { return s.res }

func TestCollect(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	res := fleet.Result{
		At: at, Duration: 2 * time.Second,
		Instances: []fleet.Instance{
			{Kind: "instance", Account: "prod", Region: "eu-west-1", ID: "orders", Priority: "p1", Engine: "postgres", RetentionDays: 14,
				LatestRestorable: at.Add(-5 * time.Minute), Encrypted: true, DeletionProtection: true, MultiAZ: true},
			{Kind: "cluster", Account: "dev", Region: "eu-west-1", ID: "scratch", Priority: "p3", Engine: "mysql", Violations: []string{"retention"}},
		},
		Errors: []fleet.ScanError{{Account: "prod", Region: "us-east-1"}},
	}
	e := New(staticScanner{res}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(e)

	if n, _ := testutil.GatherAndCount(reg); n != 1 { // only the error counter before the first scan
		t.Fatalf("metric families before first scan = %d", n)
	}
	e.ScanOnce(context.Background())

	want := `
# HELP rds_fleet_instance_compliant 1 if the instance meets every rule of its priority tier.
# TYPE rds_fleet_instance_compliant gauge
rds_fleet_instance_compliant{account="dev",instance="scratch",kind="cluster",priority="p3",region="eu-west-1"} 0
rds_fleet_instance_compliant{account="prod",instance="orders",kind="instance",priority="p1",region="eu-west-1"} 1
# HELP rds_fleet_restore_lag_seconds Seconds between now and the latest restorable time (-1 = no restorable point).
# TYPE rds_fleet_restore_lag_seconds gauge
rds_fleet_restore_lag_seconds{account="dev",instance="scratch",kind="cluster",priority="p3",region="eu-west-1"} -1
rds_fleet_restore_lag_seconds{account="prod",instance="orders",kind="instance",priority="p1",region="eu-west-1"} 300
# HELP rds_fleet_policy_violation 1 for each rule the instance breaks.
# TYPE rds_fleet_policy_violation gauge
rds_fleet_policy_violation{account="dev",instance="scratch",kind="cluster",priority="p3",region="eu-west-1",rule="retention"} 1
# HELP rds_fleet_scan_error 1 if the last scan could not read this account/region.
# TYPE rds_fleet_scan_error gauge
rds_fleet_scan_error{account="prod",region="us-east-1"} 1
# HELP rds_fleet_scan_errors_total Account/region reads that failed, summed over all scans.
# TYPE rds_fleet_scan_errors_total counter
rds_fleet_scan_errors_total 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
		"rds_fleet_instance_compliant", "rds_fleet_restore_lag_seconds", "rds_fleet_policy_violation",
		"rds_fleet_scan_error", "rds_fleet_scan_errors_total"); err != nil {
		t.Fatal(err)
	}
	if !e.Ready() {
		t.Fatal("not ready after a scan")
	}
}

func TestFormatLag(t *testing.T) {
	for d, want := range map[time.Duration]string{-1: "none", 4 * time.Minute: "4m", 90 * time.Minute: "1h30m", 26 * time.Hour: "26h0m"} {
		if got := FormatLag(d); got != want {
			t.Errorf("FormatLag(%s) = %q, want %q", d, got, want)
		}
	}
}
