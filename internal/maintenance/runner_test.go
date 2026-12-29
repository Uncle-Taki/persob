package maintenance

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRunOnceCancelledBeforeWorkReturnsFailureContract(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	report, err := (&Runner{}).RunOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce error = %v, want context.Canceled", err)
	}
	if report.Status != "cancelled" || len(report.Errors) == 0 || report.FinishedAt.IsZero() {
		t.Fatalf("cancelled report = %+v", report)
	}
}

func TestRunOnceMissingDependencyCannotReportCompletion(t *testing.T) {
	report, err := (&Runner{}).RunOnce(context.Background())
	if report.Status != "failed" || len(report.Errors) == 0 || report.FinishedAt.IsZero() {
		t.Fatalf("missing dependency report=%+v err=%v", report, err)
	}
}

func TestRunLoopCancellationReturnsNonzeroContract(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (&Runner{}).RunLoop(ctx, time.Second, nil); err != nil {
		t.Fatalf("RunLoop cancellation should be handled after reporting: %v", err)
	}
}
