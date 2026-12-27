//go:build live

package main

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
)

// TestLiveSend sends one real email through SES using the same handler,
// templates and SES sender the Lambda uses. It is excluded from normal test
// runs by the "live" build tag.
//
//	NOTIFY_SENDER=you@example.com NOTIFY_RECIPIENTS=you@example.com \
//	  go test -tags live -run TestLiveSend -v .
//
// Set NOTIFY_TEST_EVENT to override the default sample alarm payload, e.g.
//
//	NOTIFY_TEST_EVENT='{"source":"aws.events","detail-type":"Scheduled Event"}'
//
// to send the daily digest instead (set ML_S3_BUCKET to include real reports).
func TestLiveSend(t *testing.T) {
	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	ctx := context.Background()
	awsCfg, err := loadAWSConfig(ctx, cfg.Region)
	if err != nil {
		t.Fatalf("load AWS config: %v", err)
	}

	var store ReportStore
	if cfg.Bucket != "" {
		store = NewS3Store(s3.NewFromConfig(awsCfg), cfg.Bucket)
	}

	h := &Handler{
		cfg:    cfg,
		sender: NewSESSender(sesv2.NewFromConfig(awsCfg), cfg.Sender),
		store:  store,
		logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})),
		now:    time.Now,
	}

	event := os.Getenv("NOTIFY_TEST_EVENT")
	if event == "" {
		event = `{
			"AlarmName": "notifications-live-test",
			"AlarmDescription": "Manual test email from notifications/ live test",
			"NewStateValue": "ALARM",
			"NewStateReason": "Manual verification of the Go notification service",
			"Region": "us-east-2",
			"StateChangeTime": "` + time.Now().UTC().Format(time.RFC3339) + `"
		}`
	}

	if err := h.handleRaw(ctx, []byte(event)); err != nil {
		t.Fatalf("send test email: %v", err)
	}
}
