package reconcile

import (
	"context"
	"fmt"

	"servicefederator/internal/store"
)

type Controller struct{ store *store.Store }

func New(database *store.Store) *Controller { return &Controller{store: database} }

type Result struct {
	Applied   int              `json:"applied"`
	Blocked   int              `json:"blocked"`
	Expired   int              `json:"expired"`
	Decisions []store.Decision `json:"decisions"`
	Receipts  []store.Receipt  `json:"receipts"`
	Takeovers []store.Decision `json:"takeovers,omitempty"`
}

func (c *Controller) Run(ctx context.Context, limit int) (Result, error) {
	var result Result
	// Release any reservation whose deadline has passed before draining new
	// messages, so a waiting source can take the name in this same pass.
	expired, err := c.store.ExpireHolds(ctx)
	if err != nil {
		return result, err
	}
	result.Expired = len(expired)
	result.Takeovers = expired
	pending, err := c.store.PendingInbox(ctx, limit)
	if err != nil {
		return result, err
	}
	for _, envelope := range pending {
		decision, receipt, err := c.store.ApplyInbox(ctx, envelope.PeerID, envelope.Sequence)
		if err != nil {
			result.Blocked++
			return result, fmt.Errorf("apply %s sequence %d: %w", envelope.PeerID, envelope.Sequence, err)
		}
		result.Applied++
		result.Decisions = append(result.Decisions, decision)
		if receipt != nil {
			result.Receipts = append(result.Receipts, *receipt)
		}
	}
	return result, nil
}
