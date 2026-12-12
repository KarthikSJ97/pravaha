package cadence

import (
	"context"
	"fmt"

	"go.uber.org/cadence/.gen/go/shared"
)

// DescribeDomain checks that the frontend knows this domain (readiness).
func (c *Conn) DescribeDomain(ctx context.Context) error {
	if c == nil || c.Service == nil {
		return fmt.Errorf("cadence connection is nil")
	}
	name := c.Domain
	_, err := c.Service.DescribeDomain(ctx, &shared.DescribeDomainRequest{Name: &name})
	if err != nil {
		return fmt.Errorf("describe domain %q: %w", name, err)
	}
	return nil
}
