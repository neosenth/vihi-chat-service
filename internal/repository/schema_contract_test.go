package repository

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

func TestChatSchemaUsesPlainPostgresMessageIdentity(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	initial := mustReadSchemaFile(t, filepath.Join(root, "migrations", "000001_initial_schema.up.sql"))
	deliveries := mustReadSchemaFile(t, filepath.Join(root, "migrations", "000003_workflow_projections_and_deliveries.up.sql"))
	readme := mustReadSchemaFile(t, filepath.Join(root, "README.md"))
	compose := mustReadSchemaFile(t, filepath.Join(root, "docker-compose.yml"))

	if strings.Contains(initial, "PRIMARY KEY (id, created_at)") {
		t.Fatalf("messages should use a single-column primary key")
	}
	if !strings.Contains(initial, "id UUID PRIMARY KEY DEFAULT gen_random_uuid()") {
		t.Fatalf("messages should use id as the only primary key")
	}
	if !strings.Contains(initial, "reply_to_id UUID REFERENCES messages(id) ON DELETE SET NULL") {
		t.Fatalf("messages should enforce reply_to_id integrity")
	}
	if !strings.Contains(initial, "message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE") {
		t.Fatalf("message_reads should reference messages(id)")
	}
	if !strings.Contains(deliveries, "message_id UUID NOT NULL REFERENCES messages(id) ON DELETE CASCADE") {
		t.Fatalf("message_deliveries should reference messages(id)")
	}
	if strings.Contains(readme, "timescaledb") || strings.Contains(readme, "uuid-ossp") {
		t.Fatalf("README should not advertise removed extensions")
	}
	if strings.Contains(compose, "timescale/timescaledb") {
		t.Fatalf("local docker-compose should use standard postgres")
	}
}

func TestChatMigrationsHaveUniquePairedVersions(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	entries, err := os.ReadDir(filepath.Join(root, "migrations"))
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}

	pattern := regexp.MustCompile(`^(\d+)_.*\.(up|down)\.sql$`)
	type parts struct {
		up   string
		down string
	}
	versions := map[string]parts{}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		matches := pattern.FindStringSubmatch(name)
		if matches == nil {
			continue
		}

		version := matches[1]
		direction := matches[2]
		current := versions[version]
		switch direction {
		case "up":
			if current.up != "" {
				t.Fatalf("migration version %s has duplicate up files: %s and %s", version, current.up, name)
			}
			current.up = name
		case "down":
			if current.down != "" {
				t.Fatalf("migration version %s has duplicate down files: %s and %s", version, current.down, name)
			}
			current.down = name
		}
		versions[version] = current
	}

	if len(versions) == 0 {
		t.Fatal("expected at least one migration version")
	}

	ordered := make([]string, 0, len(versions))
	for version, pair := range versions {
		if pair.up == "" || pair.down == "" {
			t.Fatalf("migration version %s must include exactly one up and one down file", version)
		}
		ordered = append(ordered, version)
	}
	sort.Strings(ordered)
}

func mustReadSchemaFile(t *testing.T, path string) string {
	t.Helper()

	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(content)
}
