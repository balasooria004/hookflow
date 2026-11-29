package migrations

import (
	"io/fs"
	"strings"
	"testing"
)

func TestLatestVersion(t *testing.T) {
	v, err := LatestVersion()
	if err != nil {
		t.Fatalf("LatestVersion: %v", err)
	}
	if v < 4 {
		t.Fatalf("LatestVersion = %d, want >= 4", v)
	}
}

// Every up migration must have a matching down migration.
func TestMigrationsArePaired(t *testing.T) {
	entries, err := fs.ReadDir(FS, ".")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name()] = true
	}
	for name := range names {
		if base, ok := strings.CutSuffix(name, ".up.sql"); ok && !names[base+".down.sql"] {
			t.Errorf("%s has no down migration", name)
		}
		if base, ok := strings.CutSuffix(name, ".down.sql"); ok && !names[base+".up.sql"] {
			t.Errorf("%s has no up migration", name)
		}
	}
}
