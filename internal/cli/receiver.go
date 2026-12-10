package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"notification-service/internal/fakereceiver"
)

// ReceiverStats returns what the fake receiver acknowledged since its last reset.
func (c *Client) ReceiverStats(ctx context.Context) (fakereceiver.Stats, error) {
	resp, data, err := c.do(ctx, http.MethodGet, c.Receiver+"/stats", nil, nil)
	if err != nil {
		return fakereceiver.Stats{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return fakereceiver.Stats{}, &APIError{HTTPStatus: resp.StatusCode, Message: "fake receiver /stats failed"}
	}
	var st fakereceiver.Stats
	if err := json.Unmarshal(data, &st); err != nil {
		return st, fmt.Errorf("decode receiver stats: %w", err)
	}
	return st, nil
}

// ReceiverReset clears the fake receiver's counters.
func (c *Client) ReceiverReset(ctx context.Context) error {
	resp, _, err := c.do(ctx, http.MethodPost, c.Receiver+"/reset", nil, nil)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return &APIError{HTTPStatus: resp.StatusCode, Message: "fake receiver /reset failed"}
	}
	return nil
}
