// Package config loads the exporter's YAML configuration: which AWS accounts
// and regions to read, and the backup policy each priority tier must meet.
package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Account is one AWS account to scan. RoleARN is assumed through STS; leave
// it empty to use the caller's own credentials (the "home" account).
type Account struct {
	Name       string   `yaml:"name"`
	RoleARN    string   `yaml:"role_arn"`
	ExternalID string   `yaml:"external_id"`
	Regions    []string `yaml:"regions"`
}

// Rule is the backup policy for one priority tier. A zero value disables
// that check, so a tier only enforces what it names.
type Rule struct {
	MinRetentionDays          int32         `yaml:"min_retention_days"`
	MaxRestoreLag             time.Duration `yaml:"max_restore_lag"`
	RequireEncryption         bool          `yaml:"require_encryption"`
	RequireDeletionProtection bool          `yaml:"require_deletion_protection"`
	RequireMultiAZ            bool          `yaml:"require_multi_az"`
}

// Config is the whole file.
type Config struct {
	Accounts        []Account       `yaml:"accounts"`
	PriorityTag     string          `yaml:"priority_tag"`
	DefaultPriority string          `yaml:"default_priority"`
	Policy          map[string]Rule `yaml:"policy"`
	ScanInterval    time.Duration   `yaml:"scan_interval"`
}

// Load reads and validates a config file.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

// Parse validates YAML bytes and fills defaults.
func Parse(raw []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if c.PriorityTag == "" {
		c.PriorityTag = "backup-priority"
	}
	if c.ScanInterval == 0 {
		c.ScanInterval = 5 * time.Minute
	}
	if c.ScanInterval < time.Minute {
		return nil, fmt.Errorf("config: scan_interval %s is under 1m; the RDS API throttles", c.ScanInterval)
	}
	if len(c.Accounts) == 0 {
		return nil, fmt.Errorf("config: no accounts")
	}
	seen := map[string]bool{}
	for i, a := range c.Accounts {
		if a.Name == "" {
			return nil, fmt.Errorf("config: account %d has no name", i)
		}
		if seen[a.Name] {
			return nil, fmt.Errorf("config: account %q listed twice", a.Name)
		}
		seen[a.Name] = true
		if len(a.Regions) == 0 {
			return nil, fmt.Errorf("config: account %q has no regions", a.Name)
		}
	}
	if c.DefaultPriority != "" {
		if _, ok := c.Policy[c.DefaultPriority]; !ok {
			return nil, fmt.Errorf("config: default_priority %q has no policy entry", c.DefaultPriority)
		}
	}
	return &c, nil
}

// RuleFor returns the rule for a priority value, falling back to the default
// tier. ok is false when neither exists: the instance is unclassified.
func (c *Config) RuleFor(priority string) (rule Rule, tier string, ok bool) {
	if r, found := c.Policy[priority]; found && priority != "" {
		return r, priority, true
	}
	if c.DefaultPriority != "" {
		return c.Policy[c.DefaultPriority], c.DefaultPriority, true
	}
	return Rule{}, "", false
}
