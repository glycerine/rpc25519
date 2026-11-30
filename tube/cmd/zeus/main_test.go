package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glycerine/rpc25519/tube"
)

func TestFirstRunConfig(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	dir := tube.GetConfigDir()

	// A mistyped explicit path must report the missing file.
	missing := filepath.Join(dir, "missing.cfg")
	if err := run(t.Context(), missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing explicit config: %v", err)
	}

	want := filepath.Join(dir, "zeus.default.cfg")
	if err := run(t.Context(), ""); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("first launch should report the template path %q, got %v", want, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(want) {
		t.Fatalf("unexpected first-launch files: %v", entries)
	}
}
