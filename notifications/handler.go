package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"log/slog"
	"path"
	"strconv"
	"strings"
	texttemplate "text/template"
	"time"
)

//go:embed templates/*.tmpl
var templateFS embed.FS

var (
	textTemplates = texttemplate.Must(
		texttemplate.New("").Funcs(textFuncMap()).ParseFS(templateFS, "templates/*.txt.tmpl"),
	)
	htmlTemplates = htmltemplate.Must(
		htmltemplate.New("").Funcs(htmlFuncMap()).ParseFS(templateFS, "templates/*.html.tmpl"),
	)
)

func textFuncMap() texttemplate.FuncMap {
	return texttemplate.FuncMap{
		"fmtFloat": fmtFloat,
		"fmtPct":   fmtPct,
		"metric":   metricValue,
	}
}

func htmlFuncMap() htmltemplate.FuncMap {
	return htmltemplate.FuncMap{
		"fmtFloat": fmtFloat,
		"fmtPct":   fmtPct,
		"metric":   metricValue,
	}
}

func fmtFloat(v *float64, prec int) string {
	if v == nil {
		return "n/a"
	}
	return strconv.FormatFloat(*v, 'f', prec, 64)
}

func fmtPct(v *float64, prec int) string {
	if v == nil {
		return "n/a"
	}
	return strconv.FormatFloat(*v*100, 'f', prec, 64) + "%"
}

func metricValue(metrics map[string]any, key string) string {
	value, ok := metrics[key]
	if !ok || value == nil {
		return "n/a"
	}
	if number, ok := value.(float64); ok {
		return strconv.FormatFloat(number, 'f', 4, 64)
	}
	return fmt.Sprintf("%v", value)
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

type Config struct {
	Sender         string
	Recipients     []string
	SubjectPrefix  string
	Bucket         string
	FeaturesPrefix string
	ModelsPrefix   string
	Region         string
	SendSuccess    bool
}

func LoadConfig(getenv func(string) string) (Config, error) {
	cfg := Config{
		Sender:         strings.TrimSpace(getenv("NOTIFY_SENDER")),
		SubjectPrefix:  strings.TrimSpace(getenv("NOTIFY_SUBJECT_PREFIX")),
		Bucket:         strings.TrimSpace(getenv("ML_S3_BUCKET")),
		FeaturesPrefix: strings.TrimSpace(getenv("ML_FEATURES_PREFIX")),
		ModelsPrefix:   strings.TrimSpace(getenv("ML_MODELS_PREFIX")),
		Region:         strings.TrimSpace(getenv("NOTIFY_REGION")),
		SendSuccess:    true,
	}

	if cfg.Sender == "" {
		return Config{}, errors.New("NOTIFY_SENDER is required")
	}

	rawRecipients := strings.TrimSpace(getenv("NOTIFY_RECIPIENTS"))
	if rawRecipients == "" {
		return Config{}, errors.New("NOTIFY_RECIPIENTS is required")
	}
	for _, part := range strings.Split(rawRecipients, ",") {
		if addr := strings.TrimSpace(part); addr != "" {
			cfg.Recipients = append(cfg.Recipients, addr)
		}
	}
	if len(cfg.Recipients) == 0 {
		return Config{}, errors.New("NOTIFY_RECIPIENTS is required")
	}

	if cfg.SubjectPrefix == "" {
		cfg.SubjectPrefix = "[data-platform]"
	}
	if cfg.FeaturesPrefix == "" {
		cfg.FeaturesPrefix = "features/instacart"
	}
	if cfg.ModelsPrefix == "" {
		cfg.ModelsPrefix = "models/instacart"
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-2"
	}
	cfg.FeaturesPrefix = strings.Trim(cfg.FeaturesPrefix, "/")
	cfg.ModelsPrefix = strings.Trim(cfg.ModelsPrefix, "/")

	if raw := strings.TrimSpace(getenv("NOTIFY_SEND_SUCCESS")); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("NOTIFY_SEND_SUCCESS: %w", err)
		}
		cfg.SendSuccess = parsed
	}

	return cfg, nil
}

// ---------------------------------------------------------------------------
// Event types
// ---------------------------------------------------------------------------

// Event captures the raw Lambda payload; the payload is either an SNS
// envelope, an EventBridge scheduled event, or a direct message.
type Event struct {
	raw json.RawMessage
}

func (e *Event) UnmarshalJSON(data []byte) error {
	e.raw = append(e.raw[:0], data...)
	return nil
}

type EventEnvelope struct {
	Records    []SNSRecord `json:"Records"`
	Source     string      `json:"source"`
	DetailType string      `json:"detail-type"`
}

type SNSRecord struct {
	EventSource string `json:"EventSource"`
	SNS         struct {
		Message   string `json:"Message"`
		Subject   string `json:"Subject"`
		Timestamp string `json:"Timestamp"`
		MessageID string `json:"MessageId"`
	} `json:"Sns"`
}

type Message struct {
	// CloudWatch alarm notification
	AlarmName        string `json:"AlarmName"`
	AlarmDescription string `json:"AlarmDescription"`
	NewStateValue    string `json:"NewStateValue"`
	NewStateReason   string `json:"NewStateReason"`
	Region           string `json:"Region"`
	StateChangeTime  string `json:"StateChangeTime"`

	// Airflow callback payload / generic source tag
	Source      string `json:"source"`
	DagID       string `json:"dag_id"`
	TaskID      string `json:"task_id"`
	RunID       string `json:"run_id"`
	State       string `json:"state"`
	LogicalDate string `json:"logical_date"`
	LogURL      string `json:"log_url"`
	Note        string `json:"note"`
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

type EmailMessage struct {
	Subject string
	HTML    string
	Text    string
	To      []string
	Kind    string
	Meta    map[string]string
}

type EmailSender interface {
	Send(ctx context.Context, msg EmailMessage) (string, error)
}

type ReportObject struct {
	Key          string
	Body         []byte
	LastModified time.Time
}

type ReportStore interface {
	Latest(ctx context.Context, prefix string) (*ReportObject, error)
}

type Handler struct {
	cfg    Config
	sender EmailSender
	store  ReportStore
	logger *slog.Logger
	now    func() time.Time
}

func (h *Handler) Handle(ctx context.Context, event Event) error {
	return h.handleRaw(ctx, event.raw)
}

func (h *Handler) handleRaw(ctx context.Context, raw []byte) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return errors.New("empty event")
	}

	var envelope EventEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}

	if envelope.Source == "aws.events" || strings.EqualFold(envelope.DetailType, "Scheduled Event") {
		return h.handleDigest(ctx)
	}

	if len(envelope.Records) > 0 {
		var errs []error
		handled := 0
		for _, record := range envelope.Records {
			if record.EventSource != "" && record.EventSource != "aws:sns" {
				continue
			}
			handled++
			if err := h.handleMessage(ctx, []byte(record.SNS.Message)); err != nil {
				errs = append(errs, err)
			}
		}
		if handled == 0 {
			return errors.New("no SNS records in event")
		}
		return errors.Join(errs...)
	}

	return h.handleMessage(ctx, raw)
}

func (h *Handler) handleMessage(ctx context.Context, body []byte) error {
	var msg Message
	if err := json.Unmarshal(body, &msg); err != nil {
		return fmt.Errorf("decode message: %w", err)
	}

	switch {
	case msg.AlarmName != "":
		return h.handleAlarm(ctx, msg)
	case strings.EqualFold(msg.Source, "airflow"):
		return h.handleAirflow(ctx, msg)
	case strings.EqualFold(msg.Source, "digest"):
		return h.handleDigest(ctx)
	default:
		return fmt.Errorf("unrecognized notification message: source=%q alarm=%q", msg.Source, msg.AlarmName)
	}
}

func (h *Handler) handleAlarm(ctx context.Context, msg Message) error {
	state := strings.ToUpper(strings.TrimSpace(msg.NewStateValue))
	if state == "" {
		state = "UNKNOWN"
	}
	tag := "ALARM"
	switch state {
	case "OK":
		tag = "RESOLVED"
	case "INSUFFICIENT_DATA":
		tag = "INSUFFICIENT_DATA"
	}

	subject := fmt.Sprintf("%s [%s] %s", h.cfg.SubjectPrefix, tag, msg.AlarmName)
	fields := map[string]string{
		"Alarm":       msg.AlarmName,
		"State":       state,
		"Reason":      msg.NewStateReason,
		"Region":      msg.Region,
		"Changed at":  msg.StateChangeTime,
		"Description": msg.AlarmDescription,
	}
	text, html, err := h.renderEvent("Alarm: "+msg.AlarmName, fields)
	if err != nil {
		return fmt.Errorf("render alarm email: %w", err)
	}

	return h.send(ctx, EmailMessage{
		Subject: subject,
		Text:    text,
		HTML:    html,
		Kind:    "alarm",
		Meta: map[string]string{
			"alarm": msg.AlarmName,
			"state": state,
		},
	})
}

func (h *Handler) handleAirflow(ctx context.Context, msg Message) error {
	state := strings.ToLower(strings.TrimSpace(msg.State))
	if state == "" {
		state = "unknown"
	}
	if state == "success" && !h.cfg.SendSuccess {
		h.logger.Info("notify.skipped", "kind", "airflow_success", "dag_id", msg.DagID, "run_id", msg.RunID)
		return nil
	}

	kind := "airflow_" + state
	tag := strings.ToUpper(state)
	subject := fmt.Sprintf("%s [%s] %s", h.cfg.SubjectPrefix, tag, msg.DagID)
	if msg.TaskID != "" {
		subject = fmt.Sprintf("%s [%s] %s / %s", h.cfg.SubjectPrefix, tag, msg.DagID, msg.TaskID)
	}
	if msg.RunID != "" {
		subject = fmt.Sprintf("%s (%s)", subject, msg.RunID)
	}

	fields := map[string]string{
		"DAG":   msg.DagID,
		"State": state,
	}
	if msg.TaskID != "" {
		fields["Task"] = msg.TaskID
	}
	if msg.RunID != "" {
		fields["Run"] = msg.RunID
	}
	if msg.LogicalDate != "" {
		fields["Logical date"] = msg.LogicalDate
	}
	if msg.LogURL != "" {
		fields["Logs"] = msg.LogURL
	}
	if msg.Note != "" {
		fields["Note"] = msg.Note
	}

	title := fmt.Sprintf("Airflow %s: %s", state, msg.DagID)
	if msg.TaskID != "" {
		title = fmt.Sprintf("Airflow %s: %s / %s", state, msg.DagID, msg.TaskID)
	}
	text, html, err := h.renderEvent(title, fields)
	if err != nil {
		return fmt.Errorf("render airflow email: %w", err)
	}

	return h.send(ctx, EmailMessage{
		Subject: subject,
		Text:    text,
		HTML:    html,
		Kind:    kind,
		Meta: map[string]string{
			"dag_id":  msg.DagID,
			"task_id": msg.TaskID,
			"run_id":  msg.RunID,
			"state":   state,
		},
	})
}

// ---------------------------------------------------------------------------
// Daily digest
// ---------------------------------------------------------------------------

type QualityReport struct {
	RunID    string                 `json:"run_id"`
	Stage    string                 `json:"stage"`
	Splits   map[string]SplitReport `json:"splits"`
	Drift    QualityDrift           `json:"drift"`
	Breaches []string               `json:"breaches"`
}

type SplitReport struct {
	Rows            int      `json:"rows"`
	PositiveRate    *float64 `json:"positive_rate"`
	MaxNullFraction *float64 `json:"max_null_fraction"`
}

type QualityDrift struct {
	MaxPSI                *float64 `json:"max_psi"`
	FeaturesOverThreshold []string `json:"features_over_threshold"`
}

type MonitorReport struct {
	RunID           string         `json:"run_id"`
	Stage           string         `json:"stage"`
	ReferenceRunID  string         `json:"reference_run_id"`
	AgeHours        *float64       `json:"age_hours"`
	MaxAgeHours     *float64       `json:"max_age_hours"`
	MinROCAUC       *float64       `json:"min_roc_auc"`
	Metrics         map[string]any `json:"metrics"`
	PredictionStats map[string]any `json:"prediction_stats"`
	Breaches        []string       `json:"breaches"`
}

type BatchScoreReport struct {
	RunID      string         `json:"run_id"`
	Stage      string         `json:"stage"`
	Split      string         `json:"split"`
	RowsScored int            `json:"rows_scored"`
	Model      string         `json:"model"`
	Metrics    map[string]any `json:"metrics"`
}

type Manifest struct {
	Job       string         `json:"job"`
	RunID     string         `json:"run_id"`
	Framework string         `json:"framework"`
	Metrics   map[string]any `json:"metrics"`
}

type DigestData struct {
	GeneratedAt   string
	Status        string
	HasBreaches   bool
	Breaches      []string
	Warnings      []string
	Quality       *QualityReport
	QualityKey    string
	Monitoring    *MonitorReport
	MonitoringKey string
	Batch         *BatchScoreReport
	BatchKey      string
	Manifest      *Manifest
	ManifestKey   string
}

func (h *Handler) latestReport(ctx context.Context, prefix string) (*ReportObject, error) {
	if h.store == nil {
		return nil, nil
	}
	return h.store.Latest(ctx, prefix)
}

func (h *Handler) handleDigest(ctx context.Context) error {
	data := DigestData{GeneratedAt: h.now().UTC().Format(time.RFC3339)}

	var breaches []string
	var warnings []string
	missing := 0

	addWarning := func(format string, args ...any) {
		warnings = append(warnings, fmt.Sprintf(format, args...))
	}

	qualityPrefix := path.Join(h.cfg.FeaturesPrefix, "quality") + "/"
	obj, err := h.latestReport(ctx, qualityPrefix)
	switch {
	case err != nil:
		addWarning("data quality: %v", err)
		missing++
	case obj == nil:
		addWarning("data quality: no report found under s3://%s/%s", h.cfg.Bucket, qualityPrefix)
		missing++
	default:
		data.QualityKey = obj.Key
		var report QualityReport
		if err := json.Unmarshal(obj.Body, &report); err != nil {
			addWarning("data quality: parse %s: %v", obj.Key, err)
			missing++
		} else {
			data.Quality = &report
			for _, breach := range report.Breaches {
				breaches = append(breaches, "data quality: "+breach)
			}
		}
	}

	monitorPrefix := path.Join(h.cfg.ModelsPrefix, "monitoring") + "/"
	obj, err = h.latestReport(ctx, monitorPrefix)
	switch {
	case err != nil:
		addWarning("model monitor: %v", err)
		missing++
	case obj == nil:
		addWarning("model monitor: no report found under s3://%s/%s", h.cfg.Bucket, monitorPrefix)
		missing++
	default:
		data.MonitoringKey = obj.Key
		var report MonitorReport
		if err := json.Unmarshal(obj.Body, &report); err != nil {
			addWarning("model monitor: parse %s: %v", obj.Key, err)
			missing++
		} else {
			data.Monitoring = &report
			for _, breach := range report.Breaches {
				breaches = append(breaches, "model monitor: "+breach)
			}
		}
	}

	batchPrefix := path.Join(h.cfg.ModelsPrefix, "batch_scoring") + "/"
	obj, err = h.latestReport(ctx, batchPrefix)
	switch {
	case err != nil:
		addWarning("batch scoring: %v", err)
		missing++
	case obj == nil:
		addWarning("batch scoring: no report found under s3://%s/%s", h.cfg.Bucket, batchPrefix)
		missing++
	default:
		data.BatchKey = obj.Key
		var report BatchScoreReport
		if err := json.Unmarshal(obj.Body, &report); err != nil {
			addWarning("batch scoring: parse %s: %v", obj.Key, err)
			missing++
		} else {
			data.Batch = &report
		}
	}

	manifestPrefix := path.Join(h.cfg.ModelsPrefix, "latest", "manifest.json")
	obj, err = h.latestReport(ctx, manifestPrefix)
	switch {
	case err != nil:
		addWarning("model manifest: %v", err)
		missing++
	case obj == nil:
		addWarning("model manifest: no report found under s3://%s/%s", h.cfg.Bucket, manifestPrefix)
		missing++
	default:
		data.ManifestKey = obj.Key
		var manifest Manifest
		if err := json.Unmarshal(obj.Body, &manifest); err != nil {
			addWarning("model manifest: parse %s: %v", obj.Key, err)
			missing++
		} else {
			data.Manifest = &manifest
		}
	}

	data.Breaches = breaches
	data.Warnings = warnings
	data.HasBreaches = len(breaches) > 0
	if len(breaches) > 0 || missing > 0 {
		data.Status = "ATTENTION"
	} else {
		data.Status = "OK"
	}

	text, err := h.renderText("digest.txt.tmpl", data)
	if err != nil {
		return fmt.Errorf("render digest text: %w", err)
	}
	html, err := h.renderHTML("digest.html.tmpl", data)
	if err != nil {
		return fmt.Errorf("render digest html: %w", err)
	}

	subject := fmt.Sprintf(
		"%s daily digest %s - %s",
		h.cfg.SubjectPrefix,
		h.now().UTC().Format("2006-01-02"),
		data.Status,
	)

	return h.send(ctx, EmailMessage{
		Subject: subject,
		Text:    text,
		HTML:    html,
		Kind:    "digest",
		Meta: map[string]string{
			"status":   data.Status,
			"breaches": strconv.Itoa(len(breaches)),
			"warnings": strconv.Itoa(len(warnings)),
		},
	})
}

// ---------------------------------------------------------------------------
// Rendering + sending
// ---------------------------------------------------------------------------

type EventData struct {
	Title       string
	Status      string
	GeneratedAt string
	Fields      map[string]string
}

func (h *Handler) renderEvent(title string, fields map[string]string) (string, string, error) {
	data := EventData{
		Title:       title,
		Status:      strings.ToLower(strings.TrimSpace(fields["State"])),
		GeneratedAt: h.now().UTC().Format(time.RFC3339),
		Fields:      fields,
	}
	text, err := h.renderText("event.txt.tmpl", data)
	if err != nil {
		return "", "", err
	}
	html, err := h.renderHTML("event.html.tmpl", data)
	if err != nil {
		return "", "", err
	}
	return text, html, nil
}

func (h *Handler) renderText(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := textTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func (h *Handler) renderHTML(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := htmlTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func (h *Handler) send(ctx context.Context, msg EmailMessage) error {
	msg.To = append([]string(nil), h.cfg.Recipients...)

	messageID, err := h.sender.Send(ctx, msg)
	if err != nil {
		h.logger.Error("notify.failed",
			"kind", msg.Kind,
			"subject", msg.Subject,
			"error", err.Error(),
		)
		return fmt.Errorf("send %s: %w", msg.Kind, err)
	}

	attrs := []any{
		"kind", msg.Kind,
		"subject", msg.Subject,
		"message_id", messageID,
		"recipients", len(msg.To),
	}
	for key, value := range msg.Meta {
		attrs = append(attrs, key, value)
	}
	h.logger.Info("notify.sent", attrs...)
	return nil
}
