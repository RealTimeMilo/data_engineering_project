package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type fakeSender struct {
	messages []EmailMessage
}

func (f *fakeSender) Send(_ context.Context, msg EmailMessage) (string, error) {
	f.messages = append(f.messages, msg)
	return "msg-" + time.Now().Format("150405"), nil
}

type fakeStore struct {
	objects map[string]*ReportObject
}

func (f *fakeStore) Latest(_ context.Context, prefix string) (*ReportObject, error) {
	if obj, ok := f.objects[prefix]; ok {
		return obj, nil
	}
	return nil, nil
}

func newTestHandler(sender EmailSender, store ReportStore) *Handler {
	return &Handler{
		cfg: Config{
			Sender:         "alerts@example.com",
			Recipients:     []string{"ops@example.com"},
			SubjectPrefix:  "[sde-airflow-dev]",
			Bucket:         "test-bucket",
			FeaturesPrefix: "features/instacart",
			ModelsPrefix:   "models/instacart",
			Region:         "us-east-2",
			SendSuccess:    true,
		},
		sender: sender,
		store:  store,
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:    func() time.Time { return time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC) },
	}
}

func snsEnvelope(t *testing.T, message string) []byte {
	t.Helper()
	payload := map[string]any{
		"Records": []map[string]any{
			{
				"EventSource": "aws:sns",
				"Sns": map[string]any{
					"Message":   message,
					"Subject":   "Amazon CloudWatch Alarm",
					"Timestamp": "2026-12-21T12:00:00.000Z",
					"MessageId": "abc-123",
				},
			},
		},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return data
}

func TestAlarmFromSNS(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})

	alarm := `{
		"AlarmName": "sde-airflow-dev-alb-unhealthy",
		"AlarmDescription": "ALB has unhealthy Airflow targets",
		"NewStateValue": "ALARM",
		"NewStateReason": "Threshold Crossed: 1 out of the last 2 datapoints were greater than 0",
		"Region": "us-east-2",
		"StateChangeTime": "2026-12-21T11:55:00.000+0000"
	}`

	if err := h.handleRaw(context.Background(), snsEnvelope(t, alarm)); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(sender.messages))
	}

	msg := sender.messages[0]
	if msg.Kind != "alarm" {
		t.Errorf("kind = %q, want alarm", msg.Kind)
	}
	if !strings.Contains(msg.Subject, "[ALARM]") {
		t.Errorf("subject = %q, want [ALARM]", msg.Subject)
	}
	if !strings.Contains(msg.Subject, "sde-airflow-dev-alb-unhealthy") {
		t.Errorf("subject = %q, want alarm name", msg.Subject)
	}
	if !strings.Contains(msg.Text, "Threshold Crossed") {
		t.Errorf("text body missing reason: %q", msg.Text)
	}
	if len(msg.To) != 1 || msg.To[0] != "ops@example.com" {
		t.Errorf("to = %v, want [ops@example.com]", msg.To)
	}
}

func TestAlarmResolved(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})

	alarm := `{"AlarmName":"sde-airflow-dev-ec2-cpu","NewStateValue":"OK","NewStateReason":"recovered"}`
	if err := h.handleRaw(context.Background(), snsEnvelope(t, alarm)); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(sender.messages))
	}
	if !strings.Contains(sender.messages[0].Subject, "[RESOLVED]") {
		t.Errorf("subject = %q, want [RESOLVED]", sender.messages[0].Subject)
	}
}

func TestAirflowFailure(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})

	message := `{
		"source": "airflow",
		"dag_id": "instacart_ml_pipeline",
		"task_id": "train_model",
		"run_id": "manual__2026-12-21T12:00:00",
		"state": "failed",
		"log_url": "http://airflow/log?dag_id=instacart_ml_pipeline"
	}`

	if err := h.handleRaw(context.Background(), snsEnvelope(t, message)); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(sender.messages))
	}

	msg := sender.messages[0]
	if msg.Kind != "airflow_failed" {
		t.Errorf("kind = %q, want airflow_failed", msg.Kind)
	}
	if !strings.Contains(msg.Subject, "[FAILED]") {
		t.Errorf("subject = %q, want [FAILED]", msg.Subject)
	}
	if !strings.Contains(msg.Subject, "instacart_ml_pipeline / train_model") {
		t.Errorf("subject = %q, want dag/task", msg.Subject)
	}
	if !strings.Contains(msg.Text, "http://airflow/log") {
		t.Errorf("text body missing log url: %q", msg.Text)
	}
}

func TestAirflowSuccessSuppressed(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})
	h.cfg.SendSuccess = false

	message := `{"source":"airflow","dag_id":"preprocessing","state":"success","run_id":"scheduled__1"}`
	if err := h.handleRaw(context.Background(), snsEnvelope(t, message)); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 0 {
		t.Fatalf("got %d messages, want 0 when NOTIFY_SEND_SUCCESS=false", len(sender.messages))
	}
}

func TestDigestScheduled(t *testing.T) {
	store := &fakeStore{objects: map[string]*ReportObject{
		"features/instacart/quality/": {Key: "features/instacart/quality/run-1.json", Body: []byte(`{
			"run_id": "run-1",
			"stage": "data_quality",
			"splits": {
				"train": {"rows": 120, "positive_rate": 0.5, "max_null_fraction": 0.0},
				"test": {"rows": 30, "positive_rate": 0.48, "max_null_fraction": 0.01}
			},
			"drift": {"max_psi": 0.19, "features_over_threshold": ["times_bought"]},
			"breaches": ["max_psi 0.19 > 0.10"]
		}`)},
		"models/instacart/monitoring/": {Key: "models/instacart/monitoring/run-1.json", Body: []byte(`{
			"run_id": "run-1",
			"stage": "model_monitor",
			"age_hours": 12.5,
			"max_age_hours": 168,
			"metrics": {"roc_auc": 0.8123, "pr_auc": 0.51, "accuracy": 0.73, "log_loss": 0.42},
			"breaches": []
		}`)},
		"models/instacart/batch_scoring/": {Key: "models/instacart/batch_scoring/run-1.json", Body: []byte(`{
			"run_id": "run-1",
			"stage": "batch_score",
			"split": "test",
			"rows_scored": 30,
			"metrics": {"avg_probability": 0.3571, "positive_rate": 0.2}
		}`)},
		"models/instacart/latest/manifest.json": {Key: "models/instacart/latest/manifest.json", Body: []byte(`{
			"job": "instacart_reorder_lightgbm",
			"run_id": "run-1",
			"framework": "lightgbm",
			"metrics": {"roc_auc": 0.8123}
		}`)},
	}}
	sender := &fakeSender{}
	h := newTestHandler(sender, store)

	event := []byte(`{"source":"aws.events","detail-type":"Scheduled Event","detail":{}}`)
	if err := h.handleRaw(context.Background(), event); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(sender.messages))
	}

	msg := sender.messages[0]
	if msg.Kind != "digest" {
		t.Errorf("kind = %q, want digest", msg.Kind)
	}
	if !strings.Contains(msg.Subject, "ATTENTION") {
		t.Errorf("subject = %q, want ATTENTION (quality breach)", msg.Subject)
	}
	for _, want := range []string{
		"max_psi 0.19",
		"instacart_reorder_lightgbm",
		"rows=120",
		"0.8123",
		"rows_scored=30",
	} {
		if !strings.Contains(msg.Text, want) {
			t.Errorf("digest text missing %q\n---\n%s", want, msg.Text)
		}
	}
	if msg.Meta["status"] != "ATTENTION" {
		t.Errorf("meta status = %q, want ATTENTION", msg.Meta["status"])
	}
	if msg.Meta["breaches"] != "1" {
		t.Errorf("meta breaches = %q, want 1", msg.Meta["breaches"])
	}
}

func TestDigestNoReports(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})

	event := []byte(`{"source":"aws.events","detail-type":"Scheduled Event"}`)
	if err := h.handleRaw(context.Background(), event); err != nil {
		t.Fatalf("handleRaw: %v", err)
	}
	if len(sender.messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(sender.messages))
	}
	msg := sender.messages[0]
	if !strings.Contains(msg.Text, "no report found") {
		t.Errorf("expected missing-report warnings, got:\n%s", msg.Text)
	}
	if msg.Meta["status"] != "ATTENTION" {
		t.Errorf("meta status = %q, want ATTENTION", msg.Meta["status"])
	}
}

func TestUnknownMessage(t *testing.T) {
	sender := &fakeSender{}
	h := newTestHandler(sender, &fakeStore{})

	if err := h.handleRaw(context.Background(), []byte(`{"hello":"world"}`)); err == nil {
		t.Fatal("expected error for unrecognized message, got nil")
	}
	if len(sender.messages) != 0 {
		t.Fatalf("got %d messages, want 0", len(sender.messages))
	}
}

func TestLoadConfig(t *testing.T) {
	env := map[string]string{
		"NOTIFY_SENDER":     "alerts@example.com",
		"NOTIFY_RECIPIENTS": "a@example.com, b@example.com",
	}
	getenv := func(key string) string { return env[key] }

	cfg, err := LoadConfig(getenv)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if len(cfg.Recipients) != 2 || cfg.Recipients[1] != "b@example.com" {
		t.Errorf("recipients = %v", cfg.Recipients)
	}
	if cfg.FeaturesPrefix != "features/instacart" || cfg.ModelsPrefix != "models/instacart" {
		t.Errorf("unexpected prefixes: %+v", cfg)
	}
	if cfg.Region != "us-east-2" || !cfg.SendSuccess {
		t.Errorf("unexpected defaults: %+v", cfg)
	}

	if _, err := LoadConfig(func(string) string { return "" }); err == nil {
		t.Error("expected error when required env is missing")
	}
}
