//go:build audit

package telegram

import (
	"context"
	"fmt"
)

// ConfigureSyntheticTransport installs the audit fake-transport ledger on an
// explicitly constructed mock collector. It is unavailable in production builds.
func (c *Collector) ConfigureSyntheticTransport(cfg SyntheticTransportConfig) error {
	if c.mockClient == nil {
		return fmt.Errorf("synthetic transport requires an explicit mock collector")
	}
	return c.mockClient.configureSyntheticTransport(cfg)
}

// RunOutboxAudit runs the production outbox loop until the context ends. Audit
// child processes use it to exercise real dispatcher process termination.
func (c *Collector) RunOutboxAudit(ctx context.Context) error {
	if c.marketDB == nil || !c.cfg.OutreachEnabled {
		return fmt.Errorf("outbox audit loop requires marketplace storage and outreach enabled")
	}
	c.runOutbox(ctx)
	return nil
}

// DispatchOnceAudit invokes one production dispatch cycle for focused tests.
func (c *Collector) DispatchOnceAudit(ctx context.Context) error {
	return c.dispatchOne(ctx)
}
