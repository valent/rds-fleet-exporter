// Package fleet reads RDS instances across accounts and regions and checks
// each one against the backup policy for its priority tier.
package fleet

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"

	"github.com/valent/rds-fleet-exporter/internal/config"
)

// RDSAPI is the slice of the RDS client the scanner uses, so tests can fake it.
type RDSAPI interface {
	DescribeDBInstances(ctx context.Context, in *rds.DescribeDBInstancesInput, opts ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error)
}

// ClientFactory returns an RDS client for one account and region.
type ClientFactory func(ctx context.Context, acct config.Account, region string) (RDSAPI, error)

// Instance is what the exporter knows about one DB instance.
type Instance struct {
	Account            string
	Region             string
	ID                 string
	Engine             string
	EngineVersion      string
	Class              string
	Status             string
	Priority           string // tier the policy was taken from; "" when unclassified
	PriorityTagValue   string // raw tag value, may be empty
	RetentionDays      int32
	LatestRestorable   time.Time // zero when there is no automated backup
	Encrypted          bool
	DeletionProtection bool
	MultiAZ            bool
	Violations         []string
}

// RestoreLag is how far behind now the latest restorable point is.
// It returns -1 when the instance has no restorable point.
func (i Instance) RestoreLag(now time.Time) time.Duration {
	if i.LatestRestorable.IsZero() {
		return -1
	}
	return now.Sub(i.LatestRestorable)
}

// Compliant reports whether the instance met every rule of its tier.
func (i Instance) Compliant() bool { return i.Priority != "" && len(i.Violations) == 0 }

// ScanError records one account/region that could not be read.
type ScanError struct {
	Account, Region string
	Err             error
}

func (e ScanError) Error() string { return fmt.Sprintf("%s/%s: %v", e.Account, e.Region, e.Err) }

// Result is one full scan.
type Result struct {
	At        time.Time
	Duration  time.Duration
	Instances []Instance
	Errors    []ScanError
	// SkippedClusterMembers counts Aurora/Multi-AZ-cluster members, whose
	// backups belong to the cluster and are not read yet.
	SkippedClusterMembers int
}

// Scanner runs scans with bounded concurrency.
type Scanner struct {
	Config      *config.Config
	NewClient   ClientFactory
	Now         func() time.Time
	Concurrency int
}

// Scan reads every account/region in parallel. A failing account/region is
// reported in Result.Errors and does not stop the others.
func (s *Scanner) Scan(ctx context.Context) Result {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	start := now()
	conc := s.Concurrency
	if conc <= 0 {
		conc = 4
	}

	type job struct {
		acct   config.Account
		region string
	}
	var jobs []job
	for _, a := range s.Config.Accounts {
		for _, r := range a.Regions {
			jobs = append(jobs, job{a, r})
		}
	}

	var (
		mu  sync.Mutex
		res = Result{At: start}
		wg  sync.WaitGroup
		sem = make(chan struct{}, conc)
	)
	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func(j job) {
			defer wg.Done()
			defer func() { <-sem }()
			insts, skipped, err := s.scanOne(ctx, j.acct, j.region, start)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				res.Errors = append(res.Errors, ScanError{j.acct.Name, j.region, err})
				return
			}
			res.Instances = append(res.Instances, insts...)
			res.SkippedClusterMembers += skipped
		}(j)
	}
	wg.Wait()

	sort.Slice(res.Instances, func(a, b int) bool {
		x, y := res.Instances[a], res.Instances[b]
		if x.Account != y.Account {
			return x.Account < y.Account
		}
		if x.Region != y.Region {
			return x.Region < y.Region
		}
		return x.ID < y.ID
	})
	sort.Slice(res.Errors, func(a, b int) bool { return res.Errors[a].Error() < res.Errors[b].Error() })
	res.Duration = now().Sub(start)
	return res
}

func (s *Scanner) scanOne(ctx context.Context, acct config.Account, region string, now time.Time) (out []Instance, skipped int, err error) {
	client, err := s.NewClient(ctx, acct, region)
	if err != nil {
		return nil, 0, err
	}
	p := rds.NewDescribeDBInstancesPaginator(client, &rds.DescribeDBInstancesInput{})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, 0, err
		}
		for _, db := range page.DBInstances {
			if db.DBClusterIdentifier != nil {
				skipped++
				continue
			}
			inst := Instance{
				Account:            acct.Name,
				Region:             region,
				ID:                 aws.ToString(db.DBInstanceIdentifier),
				Engine:             aws.ToString(db.Engine),
				EngineVersion:      aws.ToString(db.EngineVersion),
				Class:              aws.ToString(db.DBInstanceClass),
				Status:             aws.ToString(db.DBInstanceStatus),
				RetentionDays:      aws.ToInt32(db.BackupRetentionPeriod),
				Encrypted:          aws.ToBool(db.StorageEncrypted),
				DeletionProtection: aws.ToBool(db.DeletionProtection),
				MultiAZ:            aws.ToBool(db.MultiAZ),
			}
			if db.LatestRestorableTime != nil {
				inst.LatestRestorable = *db.LatestRestorableTime
			}
			for _, t := range db.TagList {
				if aws.ToString(t.Key) == s.Config.PriorityTag {
					inst.PriorityTagValue = aws.ToString(t.Value)
				}
			}
			Evaluate(&inst, s.Config, now)
			out = append(out, inst)
		}
	}
	return out, skipped, nil
}

// Evaluate fills Priority and Violations from the config's policy.
func Evaluate(inst *Instance, cfg *config.Config, now time.Time) {
	inst.Violations = nil
	rule, tier, ok := cfg.RuleFor(inst.PriorityTagValue)
	inst.Priority = tier
	if !ok {
		inst.Violations = append(inst.Violations, "unclassified")
		return
	}
	// A tag value the policy does not know is most likely a typo; the default
	// tier still applies, but the instance is not reported compliant.
	if inst.PriorityTagValue != "" && tier != inst.PriorityTagValue {
		inst.Violations = append(inst.Violations, "unknown_priority")
	}
	if rule.MinRetentionDays > 0 && inst.RetentionDays < rule.MinRetentionDays {
		inst.Violations = append(inst.Violations, "retention")
	}
	if rule.MaxRestoreLag > 0 {
		lag := inst.RestoreLag(now)
		if lag < 0 || lag > rule.MaxRestoreLag {
			inst.Violations = append(inst.Violations, "restore_lag")
		}
	}
	if rule.RequireEncryption && !inst.Encrypted {
		inst.Violations = append(inst.Violations, "encryption")
	}
	if rule.RequireDeletionProtection && !inst.DeletionProtection {
		inst.Violations = append(inst.Violations, "deletion_protection")
	}
	if rule.RequireMultiAZ && !inst.MultiAZ {
		inst.Violations = append(inst.Violations, "multi_az")
	}
}
