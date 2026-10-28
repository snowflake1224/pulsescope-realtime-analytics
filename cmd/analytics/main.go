package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	ProjectID   string         `json:"project_id,omitempty"`
	ID          string         `json:"event_id"`
	Name        string         `json:"event"`
	UserID      string         `json:"user_id,omitempty"`
	AnonymousID string         `json:"anonymous_id,omitempty"`
	Timestamp   time.Time      `json:"timestamp"`
	Properties  map[string]any `json:"properties,omitempty"`
	Context     map[string]any `json:"context,omitempty"`
	SchemaVer   int            `json:"schema_version"`
	ReceivedAt  time.Time      `json:"received_at"`
	ReplayID    string         `json:"replay_id,omitempty"`
}

type projectContextKey struct{}

type App struct {
	service     string
	kafka       string
	topic       string
	replayTopic string
	ch          *sql.DB
	pg          *sql.DB
	redis       *redis.Client
	writer      *kafka.Writer
	sem         chan struct{}
	apiKey      string
}

var (
	requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "analytics_http_requests_total", Help: "HTTP requests."}, []string{"service", "route", "status"})
	ingested = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "analytics_events_total", Help: "Events handled."}, []string{"result"})
	latency  = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "analytics_request_duration_seconds", Help: "Request latency.", Buckets: prometheus.DefBuckets}, []string{"service", "route"})
	lag      = prometheus.NewGauge(prometheus.GaugeOpts{Name: "analytics_processor_lag_messages", Help: "Approximate consumer lag."})
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		client := http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get("http://127.0.0.1:" + env("PORT", "18082") + env("HEALTH_PATH", "/health/ready"))
		if err != nil || resp.StatusCode != http.StatusOK {
			os.Exit(1)
		}
		_ = resp.Body.Close()
		return
	}
	prometheus.MustRegister(requests, ingested, latency, lag)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	app, err := newApp()
	if err != nil {
		log.Fatal(err)
	}
	defer app.close()
	if app.service == "processor" {
		processorMux := http.NewServeMux()
		processorMux.Handle("/metrics", promhttp.Handler())
		processorMux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
		processorServer := &http.Server{Addr: ":" + env("PORT", "18085"), Handler: security(processorMux), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := processorServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("processor metrics server: %v", err)
			}
		}()
		go func() {
			<-ctx.Done()
			c, x := context.WithTimeout(context.Background(), 5*time.Second)
			defer x()
			_ = processorServer.Shutdown(c)
		}()
		if err := app.process(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Fatal(err)
		}
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("/health/ready", app.ready)
	switch app.service {
	case "ingest":
		mux.HandleFunc("/v1/events", app.auth(app.ingest))
		mux.HandleFunc("/v1/batch", app.auth(app.ingest))
	case "query":
		mux.HandleFunc("/v1/catalog", app.auth(app.catalog))
		mux.HandleFunc("/v1/explorer", app.auth(app.explorer))
		mux.HandleFunc("/v1/active-users", app.auth(app.activeUsers))
		mux.HandleFunc("/v1/funnels", app.auth(app.funnels))
		mux.HandleFunc("/v1/retention", app.auth(app.retention))
	case "replay":
		mux.HandleFunc("/v1/replays", app.auth(app.replays))
	default:
		log.Fatalf("unknown SERVICE %q", app.service)
	}
	srv := &http.Server{Addr: ":" + env("PORT", "18082"), Handler: security(mux), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		<-ctx.Done()
		c, x := context.WithTimeout(context.Background(), 10*time.Second)
		defer x()
		_ = srv.Shutdown(c)
	}()
	log.Printf("%s listening on %s", app.service, srv.Addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func newApp() (*App, error) {
	service := env("SERVICE", "ingest")
	a := &App{service: service, kafka: env("KAFKA_BROKERS", "redpanda:9092"), topic: env("EVENT_TOPIC", "analytics.events.v1"), replayTopic: env("REPLAY_TOPIC", "analytics.replay.v1"), apiKey: env("API_KEY", "dev_analytics_key")}
	maxInflight, err := strconv.Atoi(env("MAX_INFLIGHT", "64"))
	if err != nil || maxInflight < 1 || maxInflight > 10000 {
		return nil, fmt.Errorf("MAX_INFLIGHT must be between 1 and 10000")
	}
	a.sem = make(chan struct{}, maxInflight)
	a.pg, err = sql.Open("pgx", env("POSTGRES_DSN", "postgres://analytics:analytics@postgres:5432/analytics?sslmode=disable"))
	if err != nil {
		return nil, err
	}
	a.ch, err = sql.Open("clickhouse", env("CLICKHOUSE_DSN", "clickhouse://analytics:analytics@clickhouse:9000/analytics"))
	if err != nil {
		return nil, err
	}
	a.redis = redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "redis:6379")})
	a.writer = &kafka.Writer{Addr: kafka.TCP(strings.Split(a.kafka, ",")...), Topic: a.topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 20 * time.Millisecond, BatchSize: 500}
	bootstrapCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	keyHash := sha256.Sum256([]byte(a.apiKey))
	if _, err = a.pg.ExecContext(bootstrapCtx, `INSERT INTO projects(name,api_key_hash) VALUES('local-demo',$1) ON CONFLICT(name) DO UPDATE SET api_key_hash=excluded.api_key_hash`, hex.EncodeToString(keyHash[:])); err != nil {
		a.close()
		return nil, fmt.Errorf("bootstrap local project: %w", err)
	}
	return a, nil
}

func (a *App) close() { _ = a.writer.Close(); _ = a.pg.Close(); _ = a.ch.Close(); _ = a.redis.Close() }
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func (a *App) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.service == "ingest" {
			select {
			case a.sem <- struct{}{}:
				defer func() { <-a.sem }()
			default:
				w.Header().Set("Retry-After", "1")
				writeJSON(w, 429, map[string]string{"error": "backpressure"})
				return
			}
		}
		header := r.Header.Get("Authorization")
		if !strings.HasPrefix(header, "Bearer ") {
			writeJSON(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		got := strings.TrimPrefix(header, "Bearer ")
		if got == "" || len(got) > 512 {
			writeJSON(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		keyHash := sha256.Sum256([]byte(got))
		var projectID string
		if err := a.pg.QueryRowContext(r.Context(), `SELECT id::text FROM projects WHERE api_key_hash=$1`, hex.EncodeToString(keyHash[:])).Scan(&projectID); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				log.Printf("auth lookup: %v", err)
				writeJSON(w, 503, map[string]string{"error": "authentication unavailable"})
				return
			}
			writeJSON(w, 401, map[string]string{"error": "unauthorized"})
			return
		}
		start := time.Now()
		next(w, r.WithContext(context.WithValue(r.Context(), projectContextKey{}, projectID)))
		requests.WithLabelValues(a.service, r.URL.Path, "handled").Inc()
		latency.WithLabelValues(a.service, r.URL.Path).Observe(time.Since(start).Seconds())
	}
}

func projectID(ctx context.Context) string {
	id, _ := ctx.Value(projectContextKey{}).(string)
	return id
}

func (a *App) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]string{}
	if err := a.pg.PingContext(ctx); err != nil {
		checks["postgres"] = err.Error()
	} else {
		checks["postgres"] = "ok"
	}
	if a.service == "query" || a.service == "replay" {
		if err := a.ch.PingContext(ctx); err != nil {
			checks["clickhouse"] = err.Error()
		} else {
			checks["clickhouse"] = "ok"
		}
	}
	if a.service == "ingest" {
		if err := a.redis.Ping(ctx).Err(); err != nil {
			checks["redis"] = err.Error()
		} else {
			checks["redis"] = "ok"
		}
	}
	if a.service == "ingest" || a.service == "replay" {
		conn, err := kafka.DialContext(ctx, "tcp", strings.Split(a.kafka, ",")[0])
		if err != nil {
			checks["broker"] = err.Error()
		} else {
			checks["broker"] = "ok"
			_ = conn.Close()
		}
	}
	code := 200
	for _, v := range checks {
		if v != "ok" {
			code = 503
		}
	}
	writeJSON(w, code, checks)
}

func (a *App) ingest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	var events []Event
	if r.URL.Path == "/v1/events" {
		var e Event
		if decode(r, &e) != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
			return
		}
		events = []Event{e}
	} else {
		var body struct {
			Batch []Event `json:"batch"`
		}
		if decode(r, &body) != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
			return
		}
		events = body.Batch
	}
	if len(events) == 0 || len(events) > 500 {
		writeJSON(w, 400, map[string]string{"error": "batch must contain 1..500 events"})
		return
	}
	now := time.Now().UTC()
	for i := range events {
		e := &events[i]
		if e.ProjectID != "" || !e.ReceivedAt.IsZero() || e.ReplayID != "" {
			writeJSON(w, 422, map[string]any{"error": "server-managed fields are not accepted", "index": i})
			return
		}
		if e.ID == "" {
			e.ID = uuid.NewString()
		}
		if e.Timestamp.IsZero() {
			e.Timestamp = now
		}
		e.ReceivedAt = now
		if e.SchemaVer == 0 {
			e.SchemaVer = 1
		}
		e.ProjectID = projectID(r.Context())
		if len(e.ID) > 128 || len(e.Name) > 128 || e.Name == "" || len(e.UserID) > 256 || len(e.AnonymousID) > 256 || (e.UserID == "" && e.AnonymousID == "") || e.SchemaVer < 1 || e.Timestamp.After(now.Add(5*time.Minute)) {
			writeJSON(w, 422, map[string]any{"error": "invalid event", "index": i})
			return
		}
	}
	msgs := make([]kafka.Message, 0, len(events))
	newKeys := make([]string, 0, len(events))
	accepted, duplicates := 0, 0
	for i := range events {
		e := &events[i]
		dedupKey := "dedup:" + e.ProjectID + ":" + e.ID
		ok, err := a.redis.SetNX(r.Context(), dedupKey, "1", 24*time.Hour).Result()
		if err != nil {
			rollbackDedup(a.redis, newKeys)
			writeJSON(w, 503, map[string]string{"error": "dedup unavailable"})
			return
		}
		if !ok {
			duplicates++
			continue
		}
		newKeys = append(newKeys, dedupKey)
		b, _ := json.Marshal(e)
		msgs = append(msgs, kafka.Message{Key: []byte(partitionKey(*e)), Value: b, Headers: []kafka.Header{{Key: "schema-version", Value: []byte(strconv.Itoa(e.SchemaVer))}}})
		accepted++
	}
	if len(msgs) > 0 {
		if err := a.writer.WriteMessages(r.Context(), msgs...); err != nil {
			rollbackDedup(a.redis, newKeys)
			writeJSON(w, 503, map[string]string{"error": "broker unavailable"})
			return
		}
	}
	ingested.WithLabelValues("accepted").Add(float64(accepted))
	ingested.WithLabelValues("duplicate").Add(float64(duplicates))
	writeJSON(w, 202, map[string]any{"accepted": accepted, "duplicates": duplicates})
}

func rollbackDedup(client *redis.Client, keys []string) {
	if len(keys) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = client.Del(ctx, keys...).Err()
}
func partitionKey(e Event) string {
	prefix := e.ProjectID + ":"
	if e.UserID != "" {
		return prefix + "u:" + e.UserID
	}
	if e.AnonymousID != "" {
		return prefix + "a:" + e.AnonymousID
	}
	sum := sha256.Sum256([]byte(prefix + e.ID))
	return hex.EncodeToString(sum[:8])
}
func decode(r *http.Request, v any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var trailing any
	if err := d.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("request must contain one JSON value")
	}
	return nil
}

func (a *App) process(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 2)
	go func() { errs <- a.processTopic(ctx, a.topic, "analytics-processor-v1") }()
	go func() { errs <- a.processTopic(ctx, a.replayTopic, "analytics-replay-processor-v1") }()
	first := <-errs
	cancel()
	<-errs
	return first
}

func (a *App) processTopic(ctx context.Context, topic, groupID string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: strings.Split(a.kafka, ","), Topic: topic, GroupID: groupID, MinBytes: 1, MaxBytes: 10e6, MaxWait: time.Second, CommitInterval: 0})
	defer reader.Close()
	dlq := &kafka.Writer{Addr: kafka.TCP(strings.Split(a.kafka, ",")...), Topic: "analytics.dlq.v1", Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer dlq.Close()
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		lag.Set(float64(max64(0, msg.HighWaterMark-msg.Offset-1)))
		var e Event
		if err = json.Unmarshal(msg.Value, &e); err != nil || e.ProjectID == "" || e.ID == "" || e.Name == "" {
			if err = dlq.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: msg.Value, Headers: append(msg.Headers, kafka.Header{Key: "error", Value: []byte("validation")})}); err != nil {
				time.Sleep(time.Second)
				continue
			}
			if e.ProjectID != "" {
				_, _ = a.ch.ExecContext(ctx, `INSERT INTO dead_letters(project_id,event_id,reason,payload) VALUES(?,?,?,?)`, e.ProjectID, e.ID, "validation", string(msg.Value))
			}
			_ = reader.CommitMessages(ctx, msg)
			ingested.WithLabelValues("dlq").Inc()
			continue
		}
		if e.UserID == "" && e.AnonymousID != "" {
			_ = a.pg.QueryRowContext(ctx, `SELECT user_id FROM identity_map WHERE project_id=$1 AND anonymous_id=$2`, e.ProjectID, e.AnonymousID).Scan(&e.UserID)
		}
		props, _ := json.Marshal(e.Properties)
		contextJSON, _ := json.Marshal(e.Context)
		late := e.Timestamp.Before(e.ReceivedAt.Add(-24 * time.Hour))
		_, err = a.ch.ExecContext(ctx, `INSERT INTO events_raw (project_id,event_id,event_name,user_id,anonymous_id,event_time,received_at,properties,context,schema_version,is_late,replay_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
			e.ProjectID, e.ID, e.Name, e.UserID, e.AnonymousID, e.Timestamp, e.ReceivedAt, string(props), string(contextJSON), e.SchemaVer, late, e.ReplayID)
		if err != nil {
			log.Printf("clickhouse insert: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if e.UserID != "" && e.AnonymousID != "" {
			_, _ = a.pg.ExecContext(ctx, `INSERT INTO identity_map(project_id,anonymous_id,user_id,last_seen_at) VALUES($1,$2,$3,now()) ON CONFLICT(project_id,anonymous_id) DO UPDATE SET user_id=excluded.user_id,last_seen_at=now()`, e.ProjectID, e.AnonymousID, e.UserID)
		}
		if err = reader.CommitMessages(ctx, msg); err != nil {
			return err
		}
		ingested.WithLabelValues("processed").Inc()
	}
}

func (a *App) catalog(w http.ResponseWriter, r *http.Request) {
	rows, err := a.ch.QueryContext(r.Context(), `
		SELECT event_name, uniqExact(event_id), max(event_time),
			arrayFilter(x -> x != '', groupUniqArray(100)(property))
		FROM
		(
			SELECT event_id, event_name, event_time,
				arrayJoin(arrayConcat(JSONExtractKeys(properties), [''])) AS property
			FROM events_raw FINAL
			WHERE project_id = ?
		)
		GROUP BY event_name
		ORDER BY uniqExact(event_id) DESC`, projectID(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var n string
		var c uint64
		var t time.Time
		var p []string
		if rows.Scan(&n, &c, &t, &p) == nil {
			out = append(out, map[string]any{"event": n, "count": c, "last_seen": t, "properties": p})
		}
	}
	writeJSON(w, 200, out)
}
func (a *App) explorer(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("event")
	user := r.URL.Query().Get("user_id")
	limit := boundedInt(r.URL.Query().Get("limit"), 100, 1, 500)
	rows, err := a.ch.QueryContext(r.Context(), `SELECT event_id,event_name,user_id,anonymous_id,event_time,properties,is_late,replay_id FROM events_raw FINAL WHERE project_id=? AND (?='' OR event_name=?) AND (?='' OR user_id=?) ORDER BY event_time DESC LIMIT ?`, projectID(r.Context()), name, name, user, user, limit)
	if err != nil {
		fail(w, err)
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, n, u, an, p, rid string
		var t time.Time
		var late bool
		if rows.Scan(&id, &n, &u, &an, &t, &p, &late, &rid) == nil {
			var props any
			_ = json.Unmarshal([]byte(p), &props)
			out = append(out, map[string]any{"event_id": id, "event": n, "user_id": u, "anonymous_id": an, "timestamp": t, "properties": props, "late": late, "replay_id": rid})
		}
	}
	writeJSON(w, 200, out)
}
func (a *App) activeUsers(w http.ResponseWriter, r *http.Request) {
	rows, err := a.ch.QueryContext(r.Context(), `SELECT toDate(event_time) d,uniqExact(if(user_id!='',user_id,anonymous_id)) users FROM events_raw FINAL WHERE project_id=? AND event_time>=now()-INTERVAL 30 DAY GROUP BY d ORDER BY d`, projectID(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var d time.Time
		var n uint64
		_ = rows.Scan(&d, &n)
		out = append(out, map[string]any{"date": d.Format("2006-01-02"), "users": n})
	}
	writeJSON(w, 200, out)
}
func (a *App) funnels(w http.ResponseWriter, r *http.Request) {
	rawSteps := r.URL.Query().Get("steps")
	if rawSteps == "" {
		rawSteps = "signup,activation,payment"
	}
	steps := strings.Split(rawSteps, ",")
	if len(steps) < 2 || len(steps) > 8 {
		writeJSON(w, 400, map[string]string{"error": "steps must contain 2..8 event names"})
		return
	}
	conditions := make([]string, len(steps))
	args := make([]any, 0, len(steps)+1)
	for i, s := range steps {
		s = strings.TrimSpace(s)
		if s == "" || len(s) > 128 {
			writeJSON(w, 400, map[string]string{"error": "invalid funnel step"})
			return
		}
		steps[i] = s
		conditions[i] = "event_name = ?"
		args = append(args, s)
	}
	q := fmt.Sprintf(`SELECT funnel_level,count() users FROM (SELECT windowFunnel(2592000)(event_time,%s) funnel_level FROM events_raw FINAL WHERE project_id=? AND event_time>=now()-INTERVAL 30 DAY GROUP BY if(user_id!='',user_id,anonymous_id)) GROUP BY funnel_level`, strings.Join(conditions, ","))
	args = append(args, projectID(r.Context()))
	rows, err := a.ch.QueryContext(r.Context(), q, args...)
	if err != nil {
		fail(w, err)
		return
	}
	defer rows.Close()
	levels := map[uint8]uint64{}
	for rows.Next() {
		var level uint8
		var n uint64
		_ = rows.Scan(&level, &n)
		levels[level] = n
	}
	out := []map[string]any{}
	for i, s := range steps {
		var users uint64
		for level, n := range levels {
			if int(level) >= i+1 {
				users += n
			}
		}
		out = append(out, map[string]any{"step": s, "users": users})
	}
	writeJSON(w, 200, out)
}
func (a *App) retention(w http.ResponseWriter, r *http.Request) {
	rows, err := a.ch.QueryContext(r.Context(), `WITH firsts AS (SELECT if(user_id!='',user_id,anonymous_id) uid,toStartOfWeek(min(event_time),1,'UTC') cohort FROM events_raw FINAL WHERE project_id=? GROUP BY uid), activity AS (SELECT if(user_id!='',user_id,anonymous_id) uid,event_time FROM events_raw FINAL WHERE project_id=?) SELECT cohort,dateDiff('week',cohort,toStartOfWeek(event_time,1,'UTC')) week,uniqExact(uid) users FROM activity INNER JOIN firsts USING uid WHERE dateDiff('week',cohort,toStartOfWeek(event_time,1,'UTC')) BETWEEN 0 AND 8 GROUP BY cohort,week ORDER BY cohort,week`, projectID(r.Context()), projectID(r.Context()))
	if err != nil {
		fail(w, err)
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var c time.Time
		var week int32
		var n uint64
		_ = rows.Scan(&c, &week, &n)
		out = append(out, map[string]any{"cohort": c.Format("2006-01-02"), "week": week, "users": n})
	}
	writeJSON(w, 200, out)
}

func (a *App) replays(w http.ResponseWriter, r *http.Request) {
	pid := projectID(r.Context())
	if r.Method == http.MethodGet {
		rows, err := a.pg.QueryContext(r.Context(), `SELECT id,status,requested_by,reason,created_at,event_count FROM replay_jobs WHERE project_id=$1 ORDER BY created_at DESC LIMIT 100`, pid)
		if err != nil {
			fail(w, err)
			return
		}
		defer rows.Close()
		out := []map[string]any{}
		for rows.Next() {
			var id, status, by, reason string
			var at time.Time
			var n int64
			_ = rows.Scan(&id, &status, &by, &reason, &at, &n)
			out = append(out, map[string]any{"id": id, "status": status, "requested_by": by, "reason": reason, "created_at": at, "event_count": n})
		}
		writeJSON(w, 200, out)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(405)
		return
	}
	var in struct {
		From   time.Time `json:"from"`
		To     time.Time `json:"to"`
		Event  string    `json:"event"`
		Reason string    `json:"reason"`
	}
	if decode(r, &in) != nil || in.From.IsZero() || in.To.IsZero() || !in.To.After(in.From) || in.To.Sub(in.From) > 7*24*time.Hour || len(in.Reason) < 10 {
		writeJSON(w, 400, map[string]string{"error": "ordered from/to (max 7d) and reason required"})
		return
	}
	var sourceCount uint64
	if err := a.ch.QueryRowContext(r.Context(), `SELECT count() FROM events_raw FINAL WHERE project_id=? AND event_time>=? AND event_time<? AND (?='' OR event_name=?)`, pid, in.From, in.To, in.Event, in.Event).Scan(&sourceCount); err != nil {
		fail(w, err)
		return
	}
	if sourceCount > 100000 {
		writeJSON(w, 422, map[string]string{"error": "replay exceeds 100000 event limit"})
		return
	}
	id := uuid.NewString()
	by := r.Header.Get("X-Actor")
	if by == "" {
		by = "api-key"
	}
	_, err := a.pg.ExecContext(r.Context(), `INSERT INTO replay_jobs(id,project_id,status,requested_by,reason,from_time,to_time,event_name) VALUES($1,$2,'running',$3,$4,$5,$6,$7)`, id, pid, by, in.Reason, in.From, in.To, in.Event)
	if err != nil {
		fail(w, err)
		return
	}
	rows, err := a.ch.QueryContext(r.Context(), `SELECT event_id,event_name,user_id,anonymous_id,event_time,received_at,properties,context,schema_version FROM events_raw FINAL WHERE project_id=? AND event_time>=? AND event_time<? AND (?='' OR event_name=?) ORDER BY event_id LIMIT 100000`, pid, in.From, in.To, in.Event, in.Event)
	if err != nil {
		a.failReplay(r.Context(), id, 0)
		fail(w, err)
		return
	}
	defer rows.Close()
	count := 0
	replayWriter := &kafka.Writer{Addr: kafka.TCP(strings.Split(a.kafka, ",")...), Topic: a.replayTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer replayWriter.Close()
	pending := make([]kafka.Message, 0, 500)
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := replayWriter.WriteMessages(r.Context(), pending...); err != nil {
			return err
		}
		count += len(pending)
		pending = pending[:0]
		return nil
	}
	for rows.Next() {
		var e Event
		var p, c string
		if err = rows.Scan(&e.ID, &e.Name, &e.UserID, &e.AnonymousID, &e.Timestamp, &e.ReceivedAt, &p, &c, &e.SchemaVer); err != nil {
			a.failReplay(context.Background(), id, count)
			fail(w, err)
			return
		}
		e.ProjectID = pid
		_ = json.Unmarshal([]byte(p), &e.Properties)
		_ = json.Unmarshal([]byte(c), &e.Context)
		e.ReplayID = id
		b, _ := json.Marshal(e)
		pending = append(pending, kafka.Message{Key: []byte(partitionKey(e)), Value: b, Headers: []kafka.Header{{Key: "replay-id", Value: []byte(id)}}})
		if len(pending) == cap(pending) {
			if err = flush(); err != nil {
				a.failReplay(context.Background(), id, count)
				fail(w, err)
				return
			}
		}
	}
	if err = rows.Err(); err != nil {
		a.failReplay(context.Background(), id, count)
		fail(w, err)
		return
	}
	if err = flush(); err != nil {
		a.failReplay(context.Background(), id, count)
		fail(w, err)
		return
	}
	_, err = a.pg.ExecContext(r.Context(), `UPDATE replay_jobs SET status='completed',event_count=$2,completed_at=now() WHERE id=$1`, id, count)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 202, map[string]any{"id": id, "events": count})
}

func (a *App) failReplay(ctx context.Context, id string, count int) {
	_, _ = a.pg.ExecContext(ctx, `UPDATE replay_jobs SET status='failed',event_count=$2,completed_at=now() WHERE id=$1`, id, count)
}
func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
func boundedInt(raw string, d, min, max int) int {
	v, e := strconv.Atoi(raw)
	if e != nil {
		return d
	}
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}
func fail(w http.ResponseWriter, err error) {
	log.Print(err)
	writeJSON(w, 500, map[string]string{"error": "internal error"})
}
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func security(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}
