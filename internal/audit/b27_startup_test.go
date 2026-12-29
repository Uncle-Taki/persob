//go:build audit

package audit_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"go.mongodb.org/mongo-driver/bson"
)

func TestB27PostgresCompatibilityGateIsReadOnly(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*testing.T, *postgres.DB)
		want   string
	}{
		{name: "correctly prepared schema", want: ""},
		{name: "missing migration", mutate: func(t *testing.T, db *postgres.DB) {
			if _, err := db.Pool.Exec(context.Background(), `DELETE FROM schema_migrations WHERE name=(SELECT name FROM schema_migrations ORDER BY name DESC LIMIT 1)`); err != nil {
				t.Fatal(err)
			}
		}, want: "missing migrations"},
		{name: "changed checksum", mutate: func(t *testing.T, db *postgres.DB) {
			if _, err := db.Pool.Exec(context.Background(), `UPDATE schema_migrations SET checksum='changed' WHERE name=(SELECT name FROM schema_migrations ORDER BY name LIMIT 1)`); err != nil {
				t.Fatal(err)
			}
		}, want: "checksum mismatch"},
		{name: "unknown ahead migration", mutate: func(t *testing.T, db *postgres.DB) {
			if _, err := db.Pool.Exec(context.Background(), `INSERT INTO schema_migrations(name,checksum) VALUES('migrations/999_ahead.sql','synthetic')`); err != nil {
				t.Fatal(err)
			}
		}, want: "unknown or newer migrations"},
		{name: "missing required table", mutate: func(t *testing.T, db *postgres.DB) {
			if _, err := db.Pool.Exec(context.Background(), `DROP TABLE offers CASCADE`); err != nil {
				t.Fatal(err)
			}
		}, want: "required table offers is missing"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db := database(t, true)
			if tc.mutate != nil {
				tc.mutate(t, db)
			}
			before := b27CompatibilitySnapshot(t, db)
			err := db.VerifyCompatibility(context.Background())
			if tc.want == "" {
				if err != nil {
					t.Fatalf("VerifyCompatibility() = %v", err)
				}
				if after := b27CompatibilitySnapshot(t, db); after != before {
					t.Fatalf("successful runtime check mutated schema state: before=%q after=%q", before, after)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("VerifyCompatibility() = %v, want %q", err, tc.want)
			}
			if after := b27CompatibilitySnapshot(t, db); after != before {
				t.Fatalf("rejected runtime check repaired or otherwise mutated state: before=%q after=%q", before, after)
			}
		})
	}
}

func b27CompatibilitySnapshot(t *testing.T, db *postgres.DB) string {
	t.Helper()
	var ledger string
	if err := db.Pool.QueryRow(context.Background(), `SELECT COALESCE(string_agg(name || ':' || checksum, ',' ORDER BY name), '<missing>') FROM schema_migrations`).Scan(&ledger); err != nil {
		if strings.Contains(err.Error(), `relation "schema_migrations" does not exist`) {
			ledger = "<no-ledger>"
		} else {
			t.Fatal(err)
		}
	}
	var tables string
	if err := db.Pool.QueryRow(context.Background(), `SELECT COALESCE(string_agg(table_name, ',' ORDER BY table_name), '') FROM information_schema.tables WHERE table_schema=current_schema()`).Scan(&tables); err != nil {
		t.Fatal(err)
	}
	return ledger + "|" + tables
}

func TestB27PostgresMissingLedgerIsNotCreatedByRuntimeCheck(t *testing.T) {
	db := database(t, false)
	err := db.VerifyCompatibility(context.Background())
	if err == nil || !strings.Contains(err.Error(), "schema_migrations is missing") {
		t.Fatalf("VerifyCompatibility() = %v", err)
	}
	var ledger *string
	if err := db.Pool.QueryRow(context.Background(), `SELECT to_regclass('schema_migrations')::text`).Scan(&ledger); err != nil {
		t.Fatal(err)
	}
	if ledger != nil {
		t.Fatalf("runtime compatibility check created ledger %q", *ledger)
	}
}

func TestB27MongoPreparedGateDoesNotRepairState(t *testing.T) {
	uri := os.Getenv("PERSO_AUDIT_MONGO_URI")
	if uri == "" {
		t.Skip("PERSO_AUDIT_MONGO_URI unavailable")
	}
	if uri != "mongodb://127.0.0.1:57039" {
		t.Fatal("refusing non-audit MongoDB endpoint")
	}
	ctx := context.Background()
	name := "b27_unprepared_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	db, err := mongodb.Connect(ctx, uri, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Database.Drop(context.Background()); _ = db.Close(context.Background()) })
	if err := db.VerifyPrepared(ctx, 0); err == nil || !strings.Contains(err.Error(), "missing required collections") {
		t.Fatalf("VerifyPrepared() = %v", err)
	}
	collections, err := db.Database.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	if len(collections) != 0 {
		t.Fatalf("read-only verification created collections: %v", collections)
	}

	preparedName := "b27_bad_index_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	prepared, err := mongodb.Connect(ctx, uri, preparedName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Database.Drop(context.Background()); _ = prepared.Close(context.Background()) })
	if err := prepared.Prepare(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := prepared.Database.Collection("telegram_messages").Indexes().DropOne(ctx, "telegram_chat_id_1_telegram_message_id_1"); err != nil {
		t.Fatal(err)
	}
	if err := prepared.VerifyPrepared(ctx, 0); err == nil || !strings.Contains(err.Error(), "missing required index") {
		t.Fatalf("VerifyPrepared() = %v, want missing required index", err)
	}
	indexes, err := prepared.Database.Collection("telegram_messages").Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer indexes.Close(ctx)
	for indexes.Next(ctx) {
		var index bson.M
		if err := indexes.Decode(&index); err != nil {
			t.Fatal(err)
		}
		if index["name"] == "telegram_chat_id_1_telegram_message_id_1" {
			t.Fatal("read-only verification recreated missing index")
		}
	}

	retentionName := "b27_bad_retention_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	retentionDB, err := mongodb.Connect(ctx, uri, retentionName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = retentionDB.Database.Drop(context.Background())
		_ = retentionDB.Close(context.Background())
	})
	if err := retentionDB.Prepare(ctx, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := retentionDB.Database.Collection("telegram_messages").Indexes().DropOne(ctx, "retention_expiry"); err != nil {
		t.Fatal(err)
	}
	if err := retentionDB.VerifyPrepared(ctx, 7); err == nil || !strings.Contains(err.Error(), "requires retention_expiry") {
		t.Fatalf("VerifyPrepared() = %v, want retention mismatch", err)
	}
	indexes, err = retentionDB.Database.Collection("telegram_messages").Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer indexes.Close(ctx)
	for indexes.Next(ctx) {
		var index bson.M
		if err := indexes.Decode(&index); err != nil {
			t.Fatal(err)
		}
		if index["name"] == "retention_expiry" {
			t.Fatal("read-only verification recreated missing retention index")
		}
	}
}

func TestB27WorkerRequiresExplicitRedisPreparation(t *testing.T) {
	addr := os.Getenv("PERSO_AUDIT_REDIS_ADDR")
	if addr == "" {
		t.Skip("PERSO_AUDIT_REDIS_ADDR unavailable")
	}
	if addr != "127.0.0.1:56389" {
		t.Fatal("refusing non-audit Redis endpoint")
	}
	ctx := context.Background()
	client, err := queue.Connect(ctx, addr, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	stream, group := "b27:"+uuid.NewString(), "workers"
	defer client.Rdb.Del(context.Background(), stream)
	err = client.VerifyConsumerGroup(ctx, stream, group)
	if err == nil || !strings.Contains(err.Error(), "run queue-prepare") {
		t.Fatalf("missing group verification = %v", err)
	}
	if exists, err := client.Rdb.Exists(ctx, stream).Result(); err != nil || exists != 0 {
		t.Fatalf("verification initialized stream: exists=%d err=%v", exists, err)
	}
	if err := client.EnsureConsumerGroup(ctx, stream, group); err != nil {
		t.Fatal(err)
	}
	if err := client.VerifyConsumerGroup(ctx, stream, group); err != nil {
		t.Fatalf("prepared group rejected: %v", err)
	}
}

func TestB27MaintenanceLockCoordinatesIndependentPasses(t *testing.T) {
	db := database(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, acquired, err := db.TryMaintenanceLock(ctx)
	if err != nil || !acquired {
		t.Fatalf("first lock acquired=%v err=%v", acquired, err)
	}
	defer first.Release()
	second, acquired, err := db.TryMaintenanceLock(ctx)
	if err != nil || acquired || second != nil {
		t.Fatalf("overlapping lock acquired=%v lock=%v err=%v", acquired, second, err)
	}
	first.Release()
	third, acquired, err := db.TryMaintenanceLock(ctx)
	if err != nil || !acquired {
		t.Fatalf("lock after release acquired=%v err=%v", acquired, err)
	}
	third.Release()
}
