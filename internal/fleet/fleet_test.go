package fleet

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"

	"github.com/valent/rds-fleet-exporter/internal/config"
)

var now = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

const cfgYAML = `
accounts:
  - name: prod
    role_arn: arn:aws:iam::111111111111:role/rds-fleet-read
    regions: [eu-west-1, us-east-1]
  - name: dev
    regions: [eu-west-1]
default_priority: p3
policy:
  p1:
    min_retention_days: 14
    max_restore_lag: 15m
    require_encryption: true
    require_deletion_protection: true
    require_multi_az: true
  p3:
    min_retention_days: 1
`

func mustCfg(t *testing.T) *config.Config {
	t.Helper()
	c, err := config.Parse([]byte(cfgYAML))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fakeRDS serves pages of instances, one page per call, and one page of clusters.
type fakeRDS struct {
	pages      [][]types.DBInstance
	clusters   []types.DBCluster
	err        error
	clusterErr error
}

func (f *fakeRDS) DescribeDBClusters(_ context.Context, _ *rds.DescribeDBClustersInput, _ ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error) {
	if f.clusterErr != nil {
		return nil, f.clusterErr
	}
	return &rds.DescribeDBClustersOutput{DBClusters: f.clusters}, nil
}

func cluster(id, prio string, retention int32, lag time.Duration, enc, delProt, multiAZ bool) types.DBCluster {
	c := types.DBCluster{
		DBClusterIdentifier:   aws.String(id),
		Engine:                aws.String("aurora-postgresql"),
		EngineVersion:         aws.String("16.4"),
		EngineMode:            aws.String("provisioned"),
		Status:                aws.String("available"),
		BackupRetentionPeriod: aws.Int32(retention),
		StorageEncrypted:      aws.Bool(enc),
		DeletionProtection:    aws.Bool(delProt),
		MultiAZ:               aws.Bool(multiAZ),
	}
	if lag >= 0 {
		c.LatestRestorableTime = aws.Time(now.Add(-lag))
	}
	if prio != "" {
		c.TagList = []types.Tag{{Key: aws.String("backup-priority"), Value: aws.String(prio)}}
	}
	return c
}

func (f *fakeRDS) DescribeDBInstances(_ context.Context, in *rds.DescribeDBInstancesInput, _ ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	i := 0
	if in.Marker != nil {
		i = int((*in.Marker)[0] - '0')
	}
	out := &rds.DescribeDBInstancesOutput{DBInstances: f.pages[i]}
	if i+1 < len(f.pages) {
		out.Marker = aws.String(string(rune('0' + i + 1)))
	}
	return out, nil
}

func db(id, prio string, retention int32, lag time.Duration, enc, delProt, multiAZ bool) types.DBInstance {
	d := types.DBInstance{
		DBInstanceIdentifier:  aws.String(id),
		Engine:                aws.String("postgres"),
		EngineVersion:         aws.String("16.4"),
		DBInstanceClass:       aws.String("db.t4g.medium"),
		DBInstanceStatus:      aws.String("available"),
		BackupRetentionPeriod: aws.Int32(retention),
		StorageEncrypted:      aws.Bool(enc),
		DeletionProtection:    aws.Bool(delProt),
		MultiAZ:               aws.Bool(multiAZ),
	}
	if lag >= 0 {
		d.LatestRestorableTime = aws.Time(now.Add(-lag))
	}
	if prio != "" {
		d.TagList = []types.Tag{{Key: aws.String("backup-priority"), Value: aws.String(prio)}}
	}
	return d
}

func TestEvaluate(t *testing.T) {
	cfg := mustCfg(t)
	cases := []struct {
		name string
		inst Instance
		want []string
		tier string
	}{
		{"p1 compliant", Instance{PriorityTagValue: "p1", RetentionDays: 14, LatestRestorable: now.Add(-5 * time.Minute), Encrypted: true, DeletionProtection: true, MultiAZ: true}, nil, "p1"},
		{"p1 everything wrong", Instance{PriorityTagValue: "p1", RetentionDays: 7, Encrypted: false}, []string{"retention", "restore_lag", "encryption", "deletion_protection", "multi_az"}, "p1"},
		{"p1 stale restore point", Instance{PriorityTagValue: "p1", RetentionDays: 30, LatestRestorable: now.Add(-2 * time.Hour), Encrypted: true, DeletionProtection: true, MultiAZ: true}, []string{"restore_lag"}, "p1"},
		{"untagged falls to default", Instance{RetentionDays: 1}, nil, "p3"},
		{"backups off on default tier", Instance{RetentionDays: 0}, []string{"retention"}, "p3"},
		{"typo in tag", Instance{PriorityTagValue: "P1", RetentionDays: 7}, []string{"unknown_priority"}, "p3"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.inst
			Evaluate(&in, cfg, now)
			if in.Priority != tc.tier {
				t.Errorf("tier = %q, want %q", in.Priority, tc.tier)
			}
			if !equal(in.Violations, tc.want) {
				t.Errorf("violations = %v, want %v", in.Violations, tc.want)
			}
			if in.Compliant() != (len(tc.want) == 0) {
				t.Errorf("compliant = %v", in.Compliant())
			}
		})
	}
}

func TestEvaluateNoDefaultIsUnclassified(t *testing.T) {
	cfg := mustCfg(t)
	cfg.DefaultPriority = ""
	in := Instance{RetentionDays: 30}
	Evaluate(&in, cfg, now)
	if in.Priority != "" || !equal(in.Violations, []string{"unclassified"}) || in.Compliant() {
		t.Fatalf("got tier %q violations %v", in.Priority, in.Violations)
	}
}

func TestScanAcrossAccountsWithPagingAndErrors(t *testing.T) {
	cfg := mustCfg(t)
	clients := map[string]RDSAPI{
		"prod/eu-west-1": &fakeRDS{pages: [][]types.DBInstance{
			{db("orders", "p1", 14, 3*time.Minute, true, true, true)},
			{db("reports", "", 7, time.Hour, true, false, false), auroraMember("aurora-1")},
		}},
		"prod/us-east-1": &fakeRDS{err: errors.New("AccessDenied")},
		"dev/eu-west-1":  &fakeRDS{pages: [][]types.DBInstance{{db("scratch", "p1", 1, -1, false, false, false)}}},
	}
	s := &Scanner{
		Config: cfg,
		Now:    func() time.Time { return now },
		NewClient: func(_ context.Context, a config.Account, r string) (RDSAPI, error) {
			return clients[a.Name+"/"+r], nil
		},
	}
	res := s.Scan(context.Background())

	if len(res.Instances) != 3 {
		t.Fatalf("instances = %d, want 3 (paging across 2 pages + 1)", len(res.Instances))
	}
	if res.ClusterMembers != 1 {
		t.Errorf("cluster members = %d, want 1", res.ClusterMembers)
	}
	if len(res.Errors) != 1 || res.Errors[0].Account != "prod" || res.Errors[0].Region != "us-east-1" {
		t.Fatalf("errors = %v", res.Errors)
	}
	got := map[string]Instance{}
	for _, in := range res.Instances {
		got[in.ID] = in
	}
	if !got["orders"].Compliant() {
		t.Errorf("orders should be compliant: %v", got["orders"].Violations)
	}
	if !got["reports"].Compliant() || got["reports"].Priority != "p3" {
		t.Errorf("reports: tier %q violations %v", got["reports"].Priority, got["reports"].Violations)
	}
	if got["scratch"].Compliant() || got["scratch"].RestoreLag(now) != -1 {
		t.Errorf("scratch should fail with no restore point")
	}
	// Sorted: dev before prod.
	if res.Instances[0].Account != "dev" {
		t.Errorf("not sorted: first is %s", res.Instances[0].Account)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func auroraMember(id string) types.DBInstance {
	d := db(id, "p1", 1, -1, true, false, false)
	d.DBClusterIdentifier = aws.String("aurora-cluster")
	return d
}

func TestScanClusters(t *testing.T) {
	cfg := mustCfg(t)
	cfg.Accounts = cfg.Accounts[:1]
	cfg.Accounts[0].Regions = []string{"eu-west-1"}
	fake := &fakeRDS{
		pages: [][]types.DBInstance{{
			db("standalone", "p3", 3, time.Minute, true, false, false),
			auroraMember("ledger-1"), auroraMember("ledger-2"),
		}},
		clusters: []types.DBCluster{
			cluster("ledger", "p1", 14, 2*time.Minute, true, true, true),
			cluster("events", "p1", 1, -1, false, false, false),
		},
	}
	s := &Scanner{Config: cfg, Now: func() time.Time { return now },
		NewClient: func(context.Context, config.Account, string) (RDSAPI, error) { return fake, nil }}
	res := s.Scan(context.Background())

	if len(res.Errors) != 0 {
		t.Fatalf("errors: %v", res.Errors)
	}
	if res.ClusterMembers != 2 {
		t.Errorf("cluster members = %d, want 2", res.ClusterMembers)
	}
	// instances first, then clusters, each by name
	var order []string
	for _, in := range res.Instances {
		order = append(order, in.Kind+":"+in.ID)
	}
	if want := []string{"instance:standalone", "cluster:events", "cluster:ledger"}; !equal(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	ledger, events := res.Instances[2], res.Instances[1]
	if !ledger.Compliant() || ledger.Class != "provisioned" {
		t.Errorf("ledger: violations %v class %q", ledger.Violations, ledger.Class)
	}
	want := []string{"retention", "restore_lag", "encryption", "deletion_protection", "multi_az"}
	if !equal(events.Violations, want) {
		t.Errorf("events violations = %v, want %v", events.Violations, want)
	}
}

func TestClusterAPIErrorFailsTheRegion(t *testing.T) {
	cfg := mustCfg(t)
	cfg.Accounts = cfg.Accounts[:1]
	cfg.Accounts[0].Regions = []string{"eu-west-1"}
	fake := &fakeRDS{pages: [][]types.DBInstance{{db("a", "p3", 3, time.Minute, true, false, false)}},
		clusterErr: errors.New("AccessDenied: rds:DescribeDBClusters")}
	s := &Scanner{Config: cfg, Now: func() time.Time { return now },
		NewClient: func(context.Context, config.Account, string) (RDSAPI, error) { return fake, nil }}
	res := s.Scan(context.Background())
	// A half-read region would under-report, so the whole region is an error.
	if len(res.Errors) != 1 || len(res.Instances) != 0 {
		t.Fatalf("errors %v instances %d", res.Errors, len(res.Instances))
	}
}

func TestMultiAZClusterClass(t *testing.T) {
	c := cluster("maz", "p1", 7, time.Minute, true, true, true)
	c.DBClusterInstanceClass = aws.String("db.m6gd.large")
	if got := clusterClass(c); got != "db.m6gd.large" {
		t.Errorf("class = %q", got)
	}
}
