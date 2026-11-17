package run

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
)

// WebhookNotifier returns a Notifier that POSTs the completion message as
// JSON to url, optionally with an "Authorization: Bearer <token>" header.
func WebhookNotifier(url, bearerToken string) func(model.WorkflowCompleteMsg) error {
	return func(m model.WorkflowCompleteMsg) error {
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if bearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+bearerToken)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("webhook %s returned %s", url, resp.Status)
		}
		return nil
	}
}
