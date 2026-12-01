# rds-fleet-exporter

Checks the backup posture of every RDS database (standalone instances, plus Aurora and Multi-AZ DB clusters) across several AWS accounts and regions, and reports it two ways:

- **`serve`**: a Prometheus exporter, so Grafana can show backup health across all accounts in one place and Alertmanager can page on it.
- **`audit`**: a one-off report for a terminal or a CI job. It exits non-zero when any instance breaks policy.

Each database is checked against the rules for its **priority tier**, taken from a tag (`backup-priority=p1` by default). A customer-facing database and a scratch database get different rules.

## Why

With databases spread across several AWS accounts, "are all our production databases actually recoverable?" is hard to answer quickly. The console shows one account and one region at a time. AWS Config can enforce rules, but it doesn't show "how old is the newest restore point for every P1 database, right now" in the Grafana dashboards you already use.

This tool answers that question in one place. It is read-only: it calls `rds:DescribeDBInstances` and `rds:DescribeDBClusters`, and nothing else.

Standalone instances are checked on their own. Aurora and Multi-AZ DB clusters keep their backups at the cluster level, so the **cluster** is checked and its member instances are counted, not checked twice.

## What it checks

| Rule | Fails when |
|---|---|
| `retention` | Automated backup retention is below `min_retention_days`. 0 means backups are off. |
| `restore_lag` | The newest point-in-time restore point is older than `max_restore_lag`, or there is none. This is your real RPO, not the configured one. |
| `encryption` | Storage is not encrypted. |
| `deletion_protection` | Deletion protection is off. |
| `multi_az` | The instance is single-AZ. |
| `unknown_priority` | The tag holds a tier the policy doesn't define. This is usually a typo; the default tier's rules are applied instead. |
| `unclassified` | There is no tag and no `default_priority` is set. |

## Quick start

```bash
go install github.com/valent/rds-fleet-exporter@latest
cp fleet.example.yml fleet.yml   # list your accounts, regions and tiers

rds-fleet-exporter audit -config fleet.yml
```

```
ACCOUNT  REGION     KIND      NAME          PRIORITY  RETENTION  RESTORE LAG  ENCRYPTED  DEL PROT  MULTI-AZ  RESULT
home     eu-west-1  instance  analytics-db  p3        3d         10m          yes        no        no        ok
home     eu-west-1  instance  legacy-db     p2        0d         none         no         no        no        FAIL: retention, restore_lag, encryption
home     eu-west-1  instance  orders-db     p1        14d        4m           yes        yes       yes       ok
home     eu-west-1  instance  payments-db   p1        7d         1h30m        yes        no        yes       FAIL: retention, restore_lag, deletion_protection
home     eu-west-1  cluster   events        p1        1d         45m          yes        no        yes       FAIL: retention, restore_lag, deletion_protection
home     eu-west-1  cluster   ledger        p1        14d        3m           yes        yes       yes       ok

3 of 6 checked compliant (2 cluster member instances checked through their clusters)
```

Add `-json` for machine-readable output. The exit codes are 0 for all compliant, 1 for any violation or unreadable account, and 2 for a config or credentials error.

To run it as an exporter:

```bash
rds-fleet-exporter serve -config fleet.yml -listen :9187
```

It exposes `/metrics`, `/healthz`, and `/readyz` (ready after the first scan).

## Multi-account setup

The exporter runs with credentials in one account (the monitoring or shared-services account) and assumes a read-only role in every other account:

1. In each scanned account, create a role (for example `rds-fleet-read`) with [`deploy/iam-read-role.json`](deploy/iam-read-role.json) as its policy and [`deploy/trust-policy.json`](deploy/trust-policy.json) as its trust policy.
2. Put each role's ARN under `accounts:` in `fleet.yml`. An account with no `role_arn` uses the exporter's own credentials.

Credentials come from the standard AWS chain: environment variables, a profile, an instance role, EKS IRSA or Pod Identity.

## Metrics

All per-database series carry the labels `account`, `region`, `kind` (`instance` or `cluster`), `instance` (the instance or cluster name) and `priority`.

| Metric | Meaning |
|---|---|
| `rds_fleet_instance_info` | Always 1. Adds the `engine`, `engine_version`, `class` and `status` labels. |
| `rds_fleet_backup_retention_days` | Retention period in days. |
| `rds_fleet_restore_lag_seconds` | Age of the newest restore point; -1 if there is none. |
| `rds_fleet_storage_encrypted`, `rds_fleet_deletion_protection`, `rds_fleet_multi_az` | 1 or 0. |
| `rds_fleet_instance_compliant` | 1 if the instance meets every rule of its tier. |
| `rds_fleet_policy_violation{rule=…}` | 1 for each broken rule. |
| `rds_fleet_scan_error{account,region}` | 1 if the last scan couldn't read that account and region. |
| `rds_fleet_scan_errors_total` | Failed reads across all scans. |
| `rds_fleet_checked{kind}` | Standalone instances and clusters checked. |
| `rds_fleet_cluster_members` | Instances covered through their cluster. |
| `rds_fleet_last_scan_timestamp_seconds`, `rds_fleet_scan_duration_seconds` | Health of the exporter itself. |

Scans run in the background every `scan_interval` (5 minutes by default, 1 minute at the lowest), and each scrape returns the latest cached result. Prometheus scrapes never call AWS, however many scrapers there are, so the exporter can't cause RDS API throttling. A failing account or region is reported and skipped; the rest of the scan still runs. If either API call fails for a region, the whole region is reported as failed, not half-read, so a missing permission can't quietly under-count.

Example alert rules are in [`deploy/alerts.yml`](deploy/alerts.yml).

Useful queries:

```promql
# Compliance rate per account
avg by (account) (rds_fleet_instance_compliant)

# P1 databases whose newest restore point is older than 15 minutes
rds_fleet_restore_lag_seconds{priority="p1"} > 900
```

## Docker

```bash
docker build -t rds-fleet-exporter .
docker run -p 9187:9187 -v $PWD/fleet.yml:/etc/rds-fleet/fleet.yml:ro \
  -e AWS_PROFILE -v ~/.aws:/home/nonroot/.aws:ro rds-fleet-exporter
```

## Development

```bash
go test -race ./...
```

The scanner runs against an `RDSAPI` interface, so tests use a fake client, with no AWS account needed. Setting `AWS_ENDPOINT_URL` points the real client at a local stub.

## Limits

- `DescribeDBClusters` also returns DocumentDB and Neptune clusters. They're checked by the same rules and identified by their `engine` label.
- It doesn't check cross-region or cross-account snapshot copies, or AWS Backup vaults.

## License

MIT
