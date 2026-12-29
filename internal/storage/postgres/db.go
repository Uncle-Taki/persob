package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type DB struct {
	Pool *pgxpool.Pool
}

func Connect(ctx context.Context, dsn string) (*DB, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}

	config.MaxConns = 25
	config.MinConns = 5
	config.MaxConnLifetime = 1 * time.Hour
	config.MaxConnIdleTime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create pgxpool: %w", err)
	}

	// Verify connection
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	slog.Info("connected to postgres database successfully")
	return &DB{Pool: pool}, nil
}

func (db *DB) Close() {
	if db.Pool != nil {
		db.Pool.Close()
	}
}

// AdvisoryLock owns session-level PostgreSQL advisory locks on one dedicated
// connection. Verify proves that the same backend still holds them before an
// external effect may start; a terminated session can never pass the fence.
type AdvisoryLock struct {
	db      *DB
	conn    *pgxpool.Conn
	pid     int32
	keys    []string
	shared  bool
	release func()
}

func (l *AdvisoryLock) Verify(ctx context.Context) error {
	if l == nil || l.conn == nil {
		return fmt.Errorf("advisory lock is not held")
	}
	var pid int32
	if err := l.conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		return fmt.Errorf("advisory lock session lost: %w", err)
	}
	if pid != l.pid {
		return fmt.Errorf("advisory lock session changed")
	}
	for _, key := range l.keys {
		var held bool
		if err := l.conn.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM pg_locks
			WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted
			  AND objsubid=1
			  AND classid::bigint=((hashtextextended($1,0)>>32)&4294967295)
			  AND objid::bigint=(hashtextextended($1,0)&4294967295)
		)`, key).Scan(&held); err != nil {
			return fmt.Errorf("verify advisory lock: %w", err)
		}
		if !held {
			return fmt.Errorf("advisory lock ownership lost")
		}
	}
	return nil
}

// Release unlocks and returns the dedicated connection. It is idempotent.
func (l *AdvisoryLock) Release() {
	if l == nil || l.conn == nil {
		return
	}
	conn := l.conn
	l.conn = nil
	l.release()
	conn.Release()
}

func (db *DB) acquireAdvisoryLock(ctx context.Context, keys []string, shared bool) (*AdvisoryLock, error) {
	if len(keys) == 0 {
		return &AdvisoryLock{db: db, release: func() {}}, nil
	}
	conn, err := db.Pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire advisory lock connection: %w", err)
	}
	var pid int32
	if err = conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		conn.Release()
		return nil, fmt.Errorf("identify advisory lock session: %w", err)
	}
	lockSQL, unlockSQL := "pg_advisory_lock", "pg_advisory_unlock"
	if shared {
		lockSQL, unlockSQL = "pg_advisory_lock_shared", "pg_advisory_unlock_shared"
	}
	held := make([]string, 0, len(keys))
	for _, key := range keys {
		if _, err = conn.Exec(ctx, "SELECT "+lockSQL+"(hashtextextended($1,0))", key); err != nil {
			for i := len(held) - 1; i >= 0; i-- {
				_, _ = conn.Exec(context.Background(), "SELECT "+unlockSQL+"(hashtextextended($1,0))", held[i])
			}
			conn.Release()
			return nil, fmt.Errorf("acquire advisory lock %s: %w", key, err)
		}
		held = append(held, key)
	}
	released := false
	return &AdvisoryLock{
		db: db, conn: conn, pid: pid, keys: held, shared: shared,
		release: func() {
			if released {
				return
			}
			released = true
			unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for i := len(held) - 1; i >= 0; i-- {
				if _, err := conn.Exec(unlockCtx, "SELECT "+unlockSQL+"(hashtextextended($1,0))", held[i]); err != nil {
					slog.Warn("advisory lock release failed", "key", held[i], "error", err)
				}
			}
		},
	}, nil
}

// PeerLock serializes send start and seller-stop suppression for one
// authenticated account and peer across processes.
func (db *DB) PeerLock(ctx context.Context, accountID, peerID int64) (*AdvisoryLock, error) {
	return db.acquireAdvisoryLock(ctx, []string{fmt.Sprintf("%d:%d", accountID, peerID)}, false)
}

// SendBoundaryLock coordinates a central halt with the instant an outbox
// transport starts. Dispatch holds the shared form; authority mutations hold
// the exclusive form.
func (db *DB) SendBoundaryLock(ctx context.Context, exclusive bool) (*AdvisoryLock, error) {
	return db.acquireAdvisoryLock(ctx, []string{"persop:outreach-send-boundary"}, !exclusive)
}

// PeerLocks acquires several per-account/per-peer locks in deterministic order.
func (db *DB) PeerLocks(ctx context.Context, peers [][2]int64) (*AdvisoryLock, error) {
	if len(peers) == 0 {
		return &AdvisoryLock{db: db, release: func() {}}, nil
	}
	sorted := append([][2]int64(nil), peers...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i][0] != sorted[j][0] {
			return sorted[i][0] < sorted[j][0]
		}
		return sorted[i][1] < sorted[j][1]
	})
	keys := make([]string, 0, len(sorted))
	for i, pair := range sorted {
		if i > 0 && pair == sorted[i-1] {
			continue
		}
		keys = append(keys, fmt.Sprintf("%d:%d", pair[0], pair[1]))
	}
	return db.acquireAdvisoryLock(ctx, keys, false)
}

// ConversationLock serializes a dispatch outcome with operator pause or cancel.
func (db *DB) ConversationLock(ctx context.Context, conversationID uuid.UUID) (*AdvisoryLock, error) {
	return db.acquireAdvisoryLock(ctx, []string{"conversation:" + conversationID.String()}, false)
}

// TryMaintenanceLock attempts to own the cross-process scheduled-maintenance
// pass. A held lock means another pass is already running; this process must
// skip its pass rather than overlap maintenance work.
func (db *DB) TryMaintenanceLock(ctx context.Context) (*AdvisoryLock, bool, error) {
	const key = "persop:maintenance"
	conn, err := db.Pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquire maintenance lock connection: %w", err)
	}
	var pid int32
	if err := conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("identify maintenance lock session: %w", err)
	}
	var acquired bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", key).Scan(&acquired); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("try maintenance advisory lock: %w", err)
	}
	if !acquired {
		conn.Release()
		return nil, false, nil
	}
	released := false
	return &AdvisoryLock{
		db: db, conn: conn, pid: pid, keys: []string{key},
		release: func() {
			if released {
				return
			}
			released = true
			unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := conn.Exec(unlockCtx, "SELECT pg_advisory_unlock(hashtextextended($1,0))", key); err != nil {
				slog.Warn("maintenance advisory lock release failed", "key", key, "error", err)
			}
		},
	}, true, nil
}

type expectedMigration struct {
	Name     string
	Checksum string
}

func expectedMigrations() ([]expectedMigration, error) {
	names, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	expected := make([]expectedMigration, 0, len(names))
	for _, name := range names {
		body, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, err
		}
		expected = append(expected, expectedMigration{
			Name:     name,
			Checksum: fmt.Sprintf("%x", sha256.Sum256(body)),
		})
	}
	return expected, nil
}

// VerifyCompatibility is a read-only startup gate for normal runtime
// processes. Application roles only have SELECT on schema_migrations; this
// method never creates tables, applies migrations, or repairs the ledger.
// Compatibility is intentionally conservative: the database must contain
// exactly the embedded migration set with matching checksums. A newer schema
// (or any unknown ledger entry) is rejected rather than assumed backward
// compatible.
func (db *DB) VerifyCompatibility(ctx context.Context) error {
	var ledger *string
	if err := db.Pool.QueryRow(ctx, "SELECT to_regclass('schema_migrations')::text").Scan(&ledger); err != nil {
		return fmt.Errorf("inspect postgres migration ledger: %w", err)
	}
	if ledger == nil || *ledger == "" {
		return fmt.Errorf("postgres schema is not prepared: schema_migrations is missing; run the explicit migrate job")
	}

	expected, err := expectedMigrations()
	if err != nil {
		return fmt.Errorf("load embedded migrations: %w", err)
	}
	rows, err := db.Pool.Query(ctx, "SELECT name, checksum FROM schema_migrations")
	if err != nil {
		return fmt.Errorf("read postgres migration ledger: %w", err)
	}
	defer rows.Close()
	applied := make(map[string]string, len(expected))
	for rows.Next() {
		var name, checksum string
		if err := rows.Scan(&name, &checksum); err != nil {
			return fmt.Errorf("decode postgres migration ledger: %w", err)
		}
		applied[name] = checksum
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read postgres migration ledger: %w", err)
	}

	expectedByName := make(map[string]string, len(expected))
	var missing, unknown []string
	for _, migration := range expected {
		expectedByName[migration.Name] = migration.Checksum
		previous, ok := applied[migration.Name]
		if !ok {
			missing = append(missing, migration.Name)
			continue
		}
		if previous != migration.Checksum {
			return fmt.Errorf("postgres schema is incompatible: migration checksum mismatch for %s; run the matching explicit migrate job", migration.Name)
		}
	}
	for name := range applied {
		if _, ok := expectedByName[name]; !ok {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("postgres schema is incompatible: unknown or newer migrations applied: %s; this binary refuses an unsupported schema ahead of its migration set", strings.Join(unknown, ", "))
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("postgres schema is incompatible: missing migrations: %s; run the explicit migrate job", strings.Join(missing, ", "))
	}
	for _, table := range []string{"users", "conversations", "offers"} {
		var present *string
		if err := db.Pool.QueryRow(ctx, "SELECT to_regclass($1)::text", table).Scan(&present); err != nil {
			return fmt.Errorf("inspect required postgres table %s: %w", table, err)
		}
		if present == nil || *present == "" {
			return fmt.Errorf("postgres schema is incompatible: required table %s is missing; run the explicit migrate job", table)
		}
	}
	return nil
}

func requireMigrationPrivilege(ctx context.Context, tx pgx.Tx) error {
	var schema string
	if err := tx.QueryRow(ctx, "SELECT COALESCE(current_schema(), 'public')").Scan(&schema); err != nil {
		return fmt.Errorf("resolve migration schema: %w", err)
	}
	var canCreate bool
	if err := tx.QueryRow(ctx, "SELECT has_schema_privilege(current_user, $1, 'CREATE')", schema).Scan(&canCreate); err != nil {
		return fmt.Errorf("check migration privileges: %w", err)
	}
	if !canCreate {
		return fmt.Errorf("current postgres role lacks CREATE privilege on schema %q; migrations require the explicit migration/owner role", schema)
	}
	return nil
}

// reconcileRuntimeGrants keeps the restricted runtime role (when provisioned)
// able to use newly created application tables/sequences/functions while
// ensuring it can never modify the migration ledger or create schema objects.
func reconcileRuntimeGrants(ctx context.Context, tx pgx.Tx) error {
	var roleExists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='perso_app')").Scan(&roleExists); err != nil {
		return fmt.Errorf("inspect runtime role: %w", err)
	}
	if !roleExists {
		return nil
	}
	var schema string
	if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		return fmt.Errorf("resolve current schema for runtime grants: %w", err)
	}
	ident := pgx.Identifier{schema}.Sanitize()
	statements := []string{
		fmt.Sprintf("REVOKE CREATE ON SCHEMA %s FROM PUBLIC, perso_app", ident),
		fmt.Sprintf("GRANT USAGE ON SCHEMA %s TO perso_app", ident),
		fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %s TO perso_app", ident),
		fmt.Sprintf("REVOKE TRUNCATE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA %s FROM perso_app", ident),
		fmt.Sprintf("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %s TO perso_app", ident),
		fmt.Sprintf("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %s TO perso_app", ident),
		fmt.Sprintf("REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON TABLE %s.schema_migrations FROM perso_app", ident),
		fmt.Sprintf("ALTER DEFAULT PRIVILEGES IN SCHEMA %s GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO perso_app", ident),
		fmt.Sprintf("ALTER DEFAULT PRIVILEGES IN SCHEMA %s GRANT USAGE, SELECT ON SEQUENCES TO perso_app", ident),
		fmt.Sprintf("ALTER DEFAULT PRIVILEGES IN SCHEMA %s GRANT EXECUTE ON FUNCTIONS TO perso_app", ident),
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return fmt.Errorf("reconcile runtime grants: %w", err)
		}
	}
	return nil
}

// Migrate runs embedded SQL migrations safely. It is an explicit
// migration/release operation and requires schema ownership/CREATE privilege.
func (db *DB) Migrate(ctx context.Context) error {
	slog.Info("running postgres migrations...")
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// A release job and any administrative migration invocation may overlap.
	// Serialize schema changes before checking/creating extensions and tables.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(344760767311)"); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	if err := requireMigrationPrivilege(ctx, tx); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		return err
	}
	expected, err := expectedMigrations()
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, "SELECT name, checksum FROM schema_migrations")
	if err != nil {
		return err
	}
	applied := make(map[string]string)
	for rows.Next() {
		var name, checksum string
		if err := rows.Scan(&name, &checksum); err != nil {
			rows.Close()
			return err
		}
		applied[name] = checksum
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	expectedByName := make(map[string]string, len(expected))
	var unknown []string
	for _, migration := range expected {
		expectedByName[migration.Name] = migration.Checksum
		if previous, ok := applied[migration.Name]; ok && previous != migration.Checksum {
			return fmt.Errorf("migration checksum changed: %s", migration.Name)
		}
	}
	for name := range applied {
		if _, ok := expectedByName[name]; !ok {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return fmt.Errorf("database schema has migrations unknown to this binary: %s", strings.Join(unknown, ", "))
	}
	for _, migration := range expected {
		if _, ok := applied[migration.Name]; ok {
			continue
		}
		body, err := migrationFiles.ReadFile(migration.Name)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(body)); err != nil {
			return fmt.Errorf("migration %s: %w", migration.Name, err)
		}
		if _, err = tx.Exec(ctx, "INSERT INTO schema_migrations(name,checksum) VALUES($1,$2)", migration.Name, migration.Checksum); err != nil {
			return err
		}
	}
	if err := reconcileRuntimeGrants(ctx, tx); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migration tx: %w", err)
	}

	slog.Info("postgres migrations completed successfully", "migrations", len(expected))
	return nil
}

func (db *DB) Ping(ctx context.Context) error {
	return db.Pool.Ping(ctx)
}
