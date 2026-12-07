// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package main

import (
	"io/fs"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/scylladb/go-log"
	"github.com/scylladb/gocqlx/v2"
	"github.com/scylladb/gocqlx/v2/migrate"
	schemamigrate "github.com/scylladb/scylla-manager/v3/pkg/schema/migrate"
	"github.com/scylladb/scylla-manager/v3/pkg/testutils/db"
	"github.com/scylladb/scylla-manager/v3/schema"
)

// lastSecureV391Migration is the newest migration that a store finalized by the
// v3.9.1 secure build has applied.
const lastSecureV391Migration = "v3.9.1.cql"

func TestInitializeManagerDatabaseMigratesReadyV391StoreForward(t *testing.T) {
	session := db.CreateSessionWithoutMigration(t)
	marker, err := prepareGreenfieldStoreSession(t.Context(), session.Session, greenfieldTestKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	if !marker.Claimed {
		t.Fatal("initial marker was not claimed")
	}

	// Reproduce a store finalized by the v3.9.1 secure build: every migration
	// up to and including v3.9.1.cql, followed by the ready marker.
	schemamigrate.Logger = log.NewDevelopment()
	migrate.Callback = schemamigrate.Callback
	if err := migrate.FromFS(t.Context(), session, migrationsThrough(t, lastSecureV391Migration)); err != nil {
		t.Fatal("apply v3.9.1 secure history:", err)
	}
	if err := finalizeGreenfieldStoreSession(t.Context(), session.Session); err != nil {
		t.Fatal(err)
	}
	db.ExecStmt(t, session, "CREATE TABLE ready_store_sentinel (id int PRIMARY KEY, value text)")
	db.ExecStmt(t, session, "INSERT INTO ready_store_sentinel (id, value) VALUES (1, 'preserved')")
	before := appliedMigrations(t, session)
	if before[len(before)-1].Name != lastSecureV391Migration {
		t.Fatalf("simulated store ends at %q", before[len(before)-1].Name)
	}
	session.Close()

	c := greenfieldIntegrationConfig()
	if err := initializeManagerDatabase(t.Context(), c, log.NewDevelopment()); err != nil {
		t.Fatal("migrate ready v3.9.1 store forward:", err)
	}
	// A second start must be a no-op on the already migrated store.
	if err := initializeManagerDatabase(t.Context(), c, log.NewDevelopment()); err != nil {
		t.Fatal("restart on migrated store:", err)
	}

	session = openGreenfieldIntegrationSession(t, c)
	defer session.Close()
	assertStoredGreenfieldMarker(t, session, greenfieldBootstrapReady)

	after := appliedMigrations(t, session)
	embedded, err := fs.Glob(schema.Files, "*.cql")
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(embedded)
	if len(after) != len(embedded) {
		t.Fatalf("applied %d migrations, embedded %d", len(after), len(embedded))
	}
	for i, info := range after {
		if info.Name != embedded[i] {
			t.Fatalf("applied migration %d is %q, embedded %q", i, info.Name, embedded[i])
		}
		if i < len(before) && (info.Name != before[i].Name || info.Checksum != before[i].Checksum) {
			t.Fatalf("v3.9.1 history entry %d changed from %+v to %+v", i, *before[i], *info)
		}
	}
	if len(after) == len(before) {
		t.Fatal("no migration was applied after v3.9.1.cql")
	}

	for _, col := range []struct{ table, column string }{
		{"backup_run", "retention_lock_mode"},
		{"backup_run", "override_retention_lock"},
		{"backup_run", "retention_days"},
		{"backup_run_progress", "files_count"},
		{"backup_run_progress", "files_skipped_count"},
	} {
		var name string
		if err := session.Query(
			"SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ? AND column_name = ?",
			nil,
		).Bind(greenfieldTestKeyspace, col.table, col.column).Scan(&name); err != nil {
			t.Fatalf("missing forward-migrated column %s.%s: %v", col.table, col.column, err)
		}
	}

	var value string
	if err := session.Query("SELECT value FROM ready_store_sentinel WHERE id = 1", nil).Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "preserved" {
		t.Fatalf("ready store sentinel = %q", value)
	}
}

func migrationsThrough(t *testing.T, last string) fs.FS {
	t.Helper()
	names, err := fs.Glob(schema.Files, "*.cql")
	if err != nil {
		t.Fatal(err)
	}
	out := fstest.MapFS{}
	for _, name := range names {
		if name > last {
			continue
		}
		b, err := schema.Files.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = &fstest.MapFile{Data: b}
	}
	if _, ok := out[last]; !ok {
		t.Fatalf("migration %q is not embedded", last)
	}
	return out
}

func appliedMigrations(t *testing.T, session gocqlx.Session) []*migrate.Info {
	t.Helper()
	infos, err := migrate.List(t.Context(), session)
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) == 0 {
		t.Fatal("no applied migrations")
	}
	return infos
}
