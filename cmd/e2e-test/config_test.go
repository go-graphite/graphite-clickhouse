package main

import (
	"path/filepath"
	"testing"
)

// TestLoadAllConfigs loads every tests/*/test.toml with strict TOML decoding,
// so typos and dead keys are caught.
func TestLoadAllConfigs(t *testing.T) {
	rootDir, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}

	configs, err := filepath.Glob(filepath.Join(rootDir, "tests", "*", "test.toml"))
	if err != nil {
		t.Fatal(err)
	}

	if len(configs) == 0 {
		t.Fatal("no test configs found")
	}

	for _, config := range configs {
		t.Run(filepath.Base(filepath.Dir(config)), func(t *testing.T) {
			if _, err := loadConfig(config, rootDir); err != nil {
				t.Fatal(err)
			}
		})
	}
}
