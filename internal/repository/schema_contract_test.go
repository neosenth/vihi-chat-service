package repository

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestChatSchemaUsesPlainPostgresMessageIdentity(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	initial := mustReadSchemaFile(t, filepath.Join(root, "migrations", "000001_initial_schema.up.sql"))
	deliveries := mustReadSchemaFile(t, filepath.Join(root, "migrations", "000002_workflow_projections_and_deliveries.up.sql"))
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

func mustReadSchemaFile(t *testing.T, path string) string {
	t.Helper()

	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(content)
}
