package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseDefaults(t *testing.T) {
	c, err := Parse([]byte("accounts:\n  - name: a\n    regions: [eu-west-1]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if c.PriorityTag != "backup-priority" || c.ScanInterval != 5*time.Minute {
		t.Fatalf("defaults not applied: %+v", c)
	}
}

func TestParseRejects(t *testing.T) {
	for name, y := range map[string]string{
		"no accounts":       "policy: {}\n",
		"no regions":        "accounts:\n  - name: a\n",
		"duplicate account": "accounts:\n  - {name: a, regions: [x]}\n  - {name: a, regions: [y]}\n",
		"unknown field":     "accounts:\n  - {name: a, regions: [x], role: r}\n",
		"bad default":       "accounts:\n  - {name: a, regions: [x]}\ndefault_priority: p9\n",
		"interval too low":  "accounts:\n  - {name: a, regions: [x]}\nscan_interval: 10s\n",
	} {
		if _, err := Parse([]byte(y)); err == nil {
			t.Errorf("%s: expected an error", name)
		} else if !strings.HasPrefix(err.Error(), "config:") {
			t.Errorf("%s: error not prefixed: %v", name, err)
		}
	}
}
