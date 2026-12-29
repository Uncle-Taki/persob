package maintenance

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TaskResult is the per-task outcome of one bounded maintenance pass.
type TaskResult struct {
	Name       string         `json:"name"`
	Status     string         `json:"status"`
	DurationMS int64          `json:"duration_ms"`
	Details    map[string]any `json:"details,omitempty"`
	Error      string         `json:"error,omitempty"`
}

// Report is the machine-readable result of a maintenance pass.
type Report struct {
	StartedAt     time.Time    `json:"started_at"`
	FinishedAt    time.Time    `json:"finished_at"`
	Status        string       `json:"status"`
	Reason        string       `json:"reason,omitempty"`
	RetentionDays int          `json:"retention_days"`
	Tasks         []TaskResult `json:"tasks"`
	Errors        []string     `json:"errors,omitempty"`
}

type task struct {
	name string
	run  func(context.Context) (map[string]any, error)
}

// Runner executes the existing scheduled maintenance policy without any
// Telegram collector/session, Redis, or external LLM dependency.
type Runner struct {
	Postgres      *postgres.DB
	Mongo         *mongodb.DB
	RetentionDays int
	TaskTimeout   time.Duration
}

func normalizeDays(days int) int {
	if days < 0 {
		return 0
	}
	return days
}

// RunOnce executes one pass. It attempts a PostgreSQL session advisory lock so
// overlapping passes do not duplicate maintenance work; a held lock is a
// normal skipped_overlap result, not an error. Configuration/prepared-state
// verification happens before any task mutates data.
func (r *Runner) RunOnce(ctx context.Context) (Report, error) {
	days := normalizeDays(r.RetentionDays)
	report := Report{
		StartedAt:     time.Now().UTC(),
		Status:        "completed",
		RetentionDays: days,
		Tasks:         make([]TaskResult, 0, 6),
	}
	finish := func(status string) (Report, error) {
		report.Status = status
		report.FinishedAt = time.Now().UTC()
		return report, nil
	}
	if err := ctx.Err(); err != nil {
		report.Reason = err.Error()
		report.Errors = append(report.Errors, err.Error())
		report.Status = "cancelled"
		report.FinishedAt = time.Now().UTC()
		return report, err
	}
	if r.Postgres == nil {
		report.Errors = append(report.Errors, "postgres is not configured")
		return finish("failed")
	}
	if r.Mongo == nil {
		report.Errors = append(report.Errors, "mongodb is not configured")
		return finish("failed")
	}
	lock, acquired, err := r.Postgres.TryMaintenanceLock(ctx)
	if err != nil {
		report.Errors = append(report.Errors, fmt.Sprintf("maintenance lock: %v", err))
		report.Reason = err.Error()
		if ctx.Err() != nil {
			return finish("cancelled")
		}
		report.Status = "failed"
		report.FinishedAt = time.Now().UTC()
		return report, err
	}
	if !acquired {
		report.Reason = "another maintenance pass holds the persop:maintenance advisory lock"
		return finish("skipped_overlap")
	}
	defer lock.Release()

	timeout := r.TaskTimeout
	if timeout <= 0 {
		timeout = 300 * time.Second
	}
	verifyCtx, verifyCancel := context.WithTimeout(ctx, timeout)
	verifyStart := time.Now()
	verifyErr := r.Mongo.VerifyPrepared(verifyCtx, days)
	verifyCancel()
	verifyTask := TaskResult{
		Name:       "verify_prepared",
		Status:     "succeeded",
		DurationMS: time.Since(verifyStart).Milliseconds(),
	}
	if verifyErr != nil {
		verifyTask.Status = "failed"
		verifyTask.Error = verifyErr.Error()
		if ctx.Err() != nil {
			verifyTask.Status = "cancelled"
			verifyTask.Error = ctx.Err().Error()
			report.Tasks = append(report.Tasks, verifyTask)
			report.Errors = append(report.Errors, "verify_prepared: "+ctx.Err().Error())
			report.Reason = ctx.Err().Error()
			report.FinishedAt = time.Now().UTC()
			return report, ctx.Err()
		}
		report.Tasks = append(report.Tasks, verifyTask)
		report.Errors = append(report.Errors, "verify_prepared: "+verifyErr.Error())
		report.Status = "failed"
		report.FinishedAt = time.Now().UTC()
		return report, verifyErr
	}
	report.Tasks = append(report.Tasks, verifyTask)

	tasks := []task{
		{
			name: "private_data_retention",
			run: func(taskCtx context.Context) (map[string]any, error) {
				receipts, claims, conversations, err := postgres.NewPrivateDataRetentionRepo(r.Postgres).PurgeExpired(taskCtx)
				return map[string]any{
					"inbound_receipts_deleted":    receipts,
					"conversation_claims_deleted": claims,
					"conversations_cleared":       conversations,
				}, err
			},
		},
		{
			name: "offer_retirement",
			run: func(taskCtx context.Context) (map[string]any, error) {
				expired, err := postgres.NewOfferRepo(r.Postgres).RetireExpired(taskCtx)
				return map[string]any{"offers_expired": expired}, err
			},
		},
		{
			name: "abandoned_claim_recovery",
			run: func(taskCtx context.Context) (map[string]any, error) {
				recovered, err := postgres.NewConversationRepo(r.Postgres).RecoverAbandonedClaims(taskCtx)
				details := map[string]any{"claims_recovered": recovered}
				if recovered > 0 {
					// Ambiguous deliveries are converted to reviewed uncertainty;
					// this task never automatically resends uncertain messages.
					details["review_required"] = true
				}
				return details, err
			},
		},
	}
	if days > 0 {
		tasks = append(tasks,
			task{
				name: "mongo_retention_configuration",
				run: func(taskCtx context.Context) (map[string]any, error) {
					err := r.Mongo.ConfigureRetention(taskCtx, days)
					return map[string]any{"days": days}, err
				},
			},
			task{
				name: "postgres_history_retention",
				run: func(taskCtx context.Context) (map[string]any, error) {
					return r.purgeHistory(taskCtx, days)
				},
			},
		)
	}

	for _, current := range tasks {
		if err := ctx.Err(); err != nil {
			report.Tasks = append(report.Tasks, TaskResult{
				Name: current.name, Status: "cancelled", Error: err.Error(),
			})
			report.Errors = append(report.Errors, fmt.Sprintf("%s: %v", current.name, err))
			report.Reason = err.Error()
			report.Status = "cancelled"
			report.FinishedAt = time.Now().UTC()
			return report, err
		}
		result := r.runTask(ctx, timeout, current)
		report.Tasks = append(report.Tasks, result)
		if result.Status == "failed" {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: %s", current.name, result.Error))
		}
		if result.Status == "cancelled" {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: %s", current.name, result.Error))
			report.Reason = result.Error
			report.Status = "cancelled"
			report.FinishedAt = time.Now().UTC()
			return report, ctx.Err()
		}
	}

	if err := ctx.Err(); err != nil {
		report.Reason = err.Error()
		report.Status = "cancelled"
		report.FinishedAt = time.Now().UTC()
		return report, err
	}
	if len(report.Errors) > 0 {
		report.Status = "failed"
		report.FinishedAt = time.Now().UTC()
		return report, fmt.Errorf("maintenance failed: %s", strings.Join(report.Errors, "; "))
	}
	return finish("completed")
}

func (r *Runner) runTask(parent context.Context, timeout time.Duration, current task) (result TaskResult) {
	result = TaskResult{Name: current.name, Status: "succeeded"}
	started := time.Now()
	taskCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	defer func() {
		result.DurationMS = time.Since(started).Milliseconds()
		if recovered := recover(); recovered != nil {
			result.Status = "failed"
			result.Error = fmt.Sprintf("panic: %v", recovered)
		}
	}()
	details, err := current.run(taskCtx)
	result.Details = details
	if err != nil {
		if parent.Err() != nil {
			result.Status = "cancelled"
			result.Error = parent.Err().Error()
			return result
		}
		if taskCtx.Err() == context.DeadlineExceeded {
			result.Status = "failed"
			result.Error = fmt.Sprintf("timed out after %s: %v", timeout, err)
			return result
		}
		result.Status = "failed"
		result.Error = err.Error()
		return result
	}
	if parent.Err() != nil {
		result.Status = "cancelled"
		result.Error = parent.Err().Error()
	}
	return result
}

func (r *Runner) purgeHistory(ctx context.Context, days int) (map[string]any, error) {
	cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
	queries := []struct {
		name  string
		query string
		key   string
	}{
		{"inbound_receipts", `DELETE FROM inbound_receipts WHERE processed_at<$1 AND conversation_id IN(SELECT id FROM conversations WHERE state IN('COMPLETED','DECLINED','OPTED_OUT'))`, "inbound_receipts_deleted"},
		{"outbound_messages", `DELETE FROM outbound_messages WHERE created_at<$1 AND conversation_id IN(SELECT id FROM conversations WHERE state IN('COMPLETED','DECLINED','OPTED_OUT'))`, "outbound_messages_deleted"},
		{"audit_logs", `DELETE FROM audit_logs WHERE created_at<$1`, "audit_logs_deleted"},
	}
	details := map[string]any{"retention_days": days, "cutoff": cutoff.Format(time.RFC3339)}
	var errs []string
	for _, current := range queries {
		tag, err := r.Postgres.Pool.Exec(ctx, current.query, cutoff)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", current.name, err))
			continue
		}
		details[current.key] = tag.RowsAffected()
	}
	if len(errs) > 0 {
		return details, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return details, nil
}

// RunLoop runs one pass immediately and then on the configured interval until
// ctx is canceled. A failed pass is reported and does not terminate the loop;
// the next scheduled pass retries. Cancellation between passes exits cleanly.
func (r *Runner) RunLoop(ctx context.Context, interval time.Duration, observe func(Report)) error {
	if interval <= 0 {
		return fmt.Errorf("maintenance interval must be positive")
	}
	runPass := func() bool {
		report, err := r.RunOnce(ctx)
		if observe != nil {
			observe(report)
		}
		if err != nil && ctx.Err() == nil {
			slog.Error("maintenance pass failed", "status", report.Status, "errors", report.Errors, "error", err)
		} else {
			slog.Info("maintenance pass complete", "status", report.Status, "tasks", len(report.Tasks), "errors", len(report.Errors))
		}
		return ctx.Err() == nil
	}
	if !runPass() {
		return nil
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if !runPass() {
				return nil
			}
		}
	}
}
