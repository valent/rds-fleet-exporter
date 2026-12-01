// Package exporter turns the latest fleet scan into Prometheus metrics.
//
// Scans run in the background on a fixed interval and the collector serves
// the cached result, so a Prometheus scrape never calls the AWS API and many
// scrapers cannot trigger API throttling.
package exporter

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/valent/rds-fleet-exporter/internal/fleet"
)

const ns = "rds_fleet"

var (
	instLabels = []string{"account", "region", "kind", "instance", "priority"}

	descInfo = prometheus.NewDesc(ns+"_instance_info", "One series per checked DB instance or cluster, carrying its descriptive labels.",
		append(instLabels, "engine", "engine_version", "class", "status"), nil)
	descRetention = prometheus.NewDesc(ns+"_backup_retention_days", "Automated backup retention period in days (0 = backups off).", instLabels, nil)
	descLag       = prometheus.NewDesc(ns+"_restore_lag_seconds", "Seconds between now and the latest restorable time (-1 = no restorable point).", instLabels, nil)
	descEncrypted = prometheus.NewDesc(ns+"_storage_encrypted", "1 if storage is encrypted.", instLabels, nil)
	descDelProt   = prometheus.NewDesc(ns+"_deletion_protection", "1 if deletion protection is on.", instLabels, nil)
	descMultiAZ   = prometheus.NewDesc(ns+"_multi_az", "1 if the instance is Multi-AZ.", instLabels, nil)
	descCompliant = prometheus.NewDesc(ns+"_instance_compliant", "1 if the instance meets every rule of its priority tier.", instLabels, nil)
	descViolation = prometheus.NewDesc(ns+"_policy_violation", "1 for each rule the instance breaks.", append(instLabels, "rule"), nil)
	descScanErr   = prometheus.NewDesc(ns+"_scan_error", "1 if the last scan could not read this account/region.", []string{"account", "region"}, nil)
	descLastScan  = prometheus.NewDesc(ns+"_last_scan_timestamp_seconds", "Unix time the last scan started.", nil, nil)
	descScanDur   = prometheus.NewDesc(ns+"_scan_duration_seconds", "How long the last scan took.", nil, nil)
	descInstances = prometheus.NewDesc(ns+"_checked", "Standalone instances and clusters checked by the last scan.", []string{"kind"}, nil)
	descMembers   = prometheus.NewDesc(ns+"_cluster_members", "Instances that belong to a DB cluster; their backups are checked on the cluster.", nil, nil)
)

// Scanner is what the exporter needs from fleet.Scanner.
type Scanner interface {
	Scan(ctx context.Context) fleet.Result
}

// Exporter caches the latest scan and implements prometheus.Collector.
type Exporter struct {
	scanner Scanner
	log     *slog.Logger

	mu     sync.RWMutex
	last   fleet.Result
	ready  bool
	errCnt prometheus.Counter
}

// New returns an exporter. Call Run to start scanning.
func New(s Scanner, log *slog.Logger) *Exporter {
	return &Exporter{
		scanner: s,
		log:     log,
		errCnt: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: ns, Name: "scan_errors_total",
			Help: "Account/region reads that failed, summed over all scans.",
		}),
	}
}

// Ready reports whether at least one scan has finished.
func (e *Exporter) Ready() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ready
}

// ScanOnce runs one scan and stores it.
func (e *Exporter) ScanOnce(ctx context.Context) fleet.Result {
	res := e.scanner.Scan(ctx)
	for _, err := range res.Errors {
		e.log.Warn("scan failed", "account", err.Account, "region", err.Region, "err", err.Err)
	}
	e.errCnt.Add(float64(len(res.Errors)))
	e.log.Info("scan finished", "instances", len(res.Instances), "errors", len(res.Errors), "took", res.Duration.Round(time.Millisecond).String())
	e.mu.Lock()
	e.last, e.ready = res, true
	e.mu.Unlock()
	return res
}

// Run scans now and then every interval until ctx is done.
func (e *Exporter) Run(ctx context.Context, interval time.Duration) {
	e.ScanOnce(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.ScanOnce(ctx)
		}
	}
}

// Describe implements prometheus.Collector.
func (e *Exporter) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descInfo, descRetention, descLag, descEncrypted, descDelProt,
		descMultiAZ, descCompliant, descViolation, descScanErr, descLastScan, descScanDur, descInstances, descMembers} {
		ch <- d
	}
	e.errCnt.Describe(ch)
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// Collect implements prometheus.Collector, serving the cached scan.
func (e *Exporter) Collect(ch chan<- prometheus.Metric) {
	e.errCnt.Collect(ch)
	e.mu.RLock()
	res, ready := e.last, e.ready
	e.mu.RUnlock()
	if !ready {
		return
	}
	g := prometheus.GaugeValue
	ch <- prometheus.MustNewConstMetric(descLastScan, g, float64(res.At.Unix()))
	ch <- prometheus.MustNewConstMetric(descScanDur, g, res.Duration.Seconds())
	counts := map[string]int{fleet.KindInstance: 0, fleet.KindCluster: 0}
	for _, in := range res.Instances {
		counts[in.Kind]++
	}
	for kind, n := range counts {
		ch <- prometheus.MustNewConstMetric(descInstances, g, float64(n), kind)
	}
	ch <- prometheus.MustNewConstMetric(descMembers, g, float64(res.ClusterMembers))
	for _, se := range res.Errors {
		ch <- prometheus.MustNewConstMetric(descScanErr, g, 1, se.Account, se.Region)
	}
	for _, in := range res.Instances {
		l := []string{in.Account, in.Region, in.Kind, in.ID, in.Priority}
		ch <- prometheus.MustNewConstMetric(descInfo, g, 1, append(l, in.Engine, in.EngineVersion, in.Class, in.Status)...)
		ch <- prometheus.MustNewConstMetric(descRetention, g, float64(in.RetentionDays), l...)
		lag := in.RestoreLag(res.At)
		lagV := -1.0
		if lag >= 0 {
			lagV = lag.Seconds()
		}
		ch <- prometheus.MustNewConstMetric(descLag, g, lagV, l...)
		ch <- prometheus.MustNewConstMetric(descEncrypted, g, b2f(in.Encrypted), l...)
		ch <- prometheus.MustNewConstMetric(descDelProt, g, b2f(in.DeletionProtection), l...)
		ch <- prometheus.MustNewConstMetric(descMultiAZ, g, b2f(in.MultiAZ), l...)
		ch <- prometheus.MustNewConstMetric(descCompliant, g, b2f(in.Compliant()), l...)
		for _, v := range in.Violations {
			ch <- prometheus.MustNewConstMetric(descViolation, g, 1, append(l, v)...)
		}
	}
}

// FormatLag renders a restore lag for the audit table.
func FormatLag(d time.Duration) string {
	if d < 0 {
		return "none"
	}
	if d < time.Hour {
		return strconv.Itoa(int(d.Minutes())) + "m"
	}
	s := d.Round(time.Minute).String()
	return strings.TrimSuffix(s, "0s")
}
