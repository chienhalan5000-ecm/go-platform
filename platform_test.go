package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

const canary = "0901234567" // must never reach a log or an answer

func file(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// settings makes the environment of a service that is configured correctly, with the changes in pairs.
func settings(t *testing.T, changes ...string) {
	t.Helper()
	for _, name := range []string{"HTTP_ADDR", "KAFKA_BROKERS", "KAFKA_USERNAME", "KAFKA_PASSWORD_FILE"} {
		t.Setenv(name, "")
	}
	t.Setenv("APP_ENV", "dev")
	t.Setenv("OTEL_SERVICE_NAME", "platform-test")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
	t.Setenv("DATABASE_URL_FILE", file(t, os.Getenv("TEST_DATABASE_URL")+"\n"))
	for i := 0; i < len(changes); i += 2 {
		t.Setenv(changes[i], changes[i+1])
	}
}

func openDatabase(t *testing.T, changes ...string) *pgxpool.Pool {
	t.Helper()
	settings(t, changes...)
	cfg, err := LoadConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	db, closeDB, err := OpenDatabase(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeDB)
	return db
}

func captureLog(t *testing.T) *bytes.Buffer {
	before := slog.Default()
	t.Cleanup(func() { slog.SetDefault(before) })
	var log bytes.Buffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	return &log
}

// ---- settings ----

func TestLoadConfig(t *testing.T) {
	settings(t)
	cfg, err := LoadConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != DefaultHTTPAddr || cfg.Service != "platform-test" || cfg.Database.MaxConns != 5 ||
		cfg.Database.ConnConfig.RuntimeParams["application_name"] != "platform-test" {
		t.Errorf("%+v", cfg)
	}

	settings(t, "KAFKA_BROKERS", "a:1,b:2", "KAFKA_USERNAME", "test", "KAFKA_PASSWORD_FILE", file(t, canary+"\n"))
	cfg, err = LoadConfig(true)
	if err != nil || len(cfg.Kafka.Brokers) != 2 || cfg.Kafka.Username != "test" || cfg.Kafka.Password != canary {
		t.Errorf("%v %v", cfg.Kafka, err)
	}
}

func TestLoadConfigNamesEveryProblemAndNoSecret(t *testing.T) {
	settings(t, "APP_ENV", "staging", "OTEL_SERVICE_NAME", "", "OTEL_EXPORTER_OTLP_ENDPOINT", "otel-collector:4318",
		"DATABASE_URL_FILE", file(t, "postgres://app@host:"+canary+"x/db"),
		"KAFKA_BROKERS", "kafka", "KAFKA_PASSWORD_FILE", file(t, "\n"))
	_, err := LoadConfig(true)
	if err == nil {
		t.Fatal("no error")
	}
	for _, name := range []string{"APP_ENV", "OTEL_SERVICE_NAME", "OTEL_EXPORTER_OTLP_ENDPOINT", "DATABASE_URL_FILE",
		"KAFKA_BROKERS", "KAFKA_USERNAME", "KAFKA_PASSWORD_FILE"} {
		if !strings.Contains(err.Error(), name+": ") {
			t.Errorf("%s is not named: %v", name, err)
		}
	}
	if strings.Contains(err.Error(), canary) {
		t.Errorf("quotes a secret: %v", err)
	}
}

// ---- PostgreSQL ----

// Every error comes from a real server. Those that the data causes do not go away when the same data is tried again.
func TestErrorsOfPostgreSQL(t *testing.T) {
	db := openDatabase(t)
	for sql, want := range map[string]struct {
		code       string
		blamesData bool
	}{
		"INSERT INTO item VALUES (1), (1) ON CONFLICT (id) DO UPDATE SET id = 1":                   {"21000", true},
		"SELECT '" + canary + "x'::int":                                                            {"22P02", true},
		"INSERT INTO item VALUES (7), (7)":                                                         {"23505", true},
		"INSERT INTO small_item VALUES (100)":                                                      {"44000", true},
		"SELECT to_tsvector('simple', string_agg(n::text, ' ')) FROM generate_series(1, 200000) n": {"54000", true},
		"DO $$ BEGIN RAISE EXCEPTION 'no item for " + canary + "'; END $$":                         {"P0001", true},
		"SELECT * FROM missing":                                                                    {"42P01", false},
		"SET LOCAL ROLE pg_monitor; INSERT INTO item VALUES (2)":                                   {"42501", false},
		"SET LOCAL statement_timeout = 50; SELECT pg_sleep(5)":                                     {"57014", false},
		"SET LOCAL transaction_read_only = on; CREATE TABLE never (id int)":                        {"25006", false},
	} {
		t.Run(want.code, func(t *testing.T) {
			tx, err := db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())
			if _, err := tx.Exec(t.Context(), `CREATE TEMP TABLE item (id int PRIMARY KEY) ON COMMIT DROP;
				CREATE TEMP VIEW small_item AS SELECT id FROM item WHERE id < 100 WITH CHECK OPTION`); err != nil {
				t.Fatal(err)
			}
			_, err = tx.Exec(t.Context(), sql)
			var pg *pgconn.PgError
			if !errors.As(err, &pg) || pg.Code != want.code {
				t.Fatalf("error %v, want SQLSTATE %s", err, want.code)
			}
			if got := BlamesData(pg); got != want.blamesData {
				t.Errorf("BlamesData = %t", got)
			}
			if text := ErrorText(err); strings.Contains(text, canary) || !strings.Contains(text, want.code) {
				t.Errorf("ErrorText = %q", text)
			}
		})
	}
}

func TestCloseDoesNotWaitForABusyConnection(t *testing.T) {
	settings(t)
	cfg, err := LoadConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	db, closeDB, err := OpenDatabase(cfg)
	if err != nil {
		t.Fatal(err)
	}
	busy, err := db.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Release()
	closed := make(chan struct{})
	go func() { closeDB(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(closeTimeout + 5*time.Second):
		t.Error("still waits, so the service would be killed instead of stopping")
	}
}

func TestErrorTextHidesValuesThatPgxQuotes(t *testing.T) {
	db := openDatabase(t)
	var into uint64
	for want, err := range map[string]error{
		"encode":   db.QueryRow(t.Context(), "SELECT $1::int", []string{canary}).Scan(&into),
		"column 0": db.QueryRow(t.Context(), "SELECT -"+canary+"::numeric").Scan(&into),
	} {
		if err == nil {
			t.Fatalf("%s: no error", want)
		}
		if text := ErrorText(err); strings.Contains(text, canary) || !strings.Contains(text, want) {
			t.Errorf("ErrorText = %q, want one with %q", text, want)
		}
	}
}

func TestErrorTextHidesRefusedValues(t *testing.T) {
	refused := &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type integer: "0901234567"`}
	if got := ErrorText(errors.Join(refused)); strings.Contains(got, "0901234567") || !strings.Contains(got, "22P02") {
		t.Error(got)
	}
}

// ---- HTTP ----

type answer struct {
	Status  int
	Title   string
	Detail  string
	TraceID string `json:"trace_id"`
}

func ask(t *testing.T, mux *http.ServeMux, method, path string) (*httptest.ResponseRecorder, answer) {
	t.Helper()
	w := httptest.NewRecorder()
	middleware(mux).ServeHTTP(w, httptest.NewRequest(method, path, nil))
	var got answer
	if w.Code >= 400 {
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Status != w.Code || got.Title == "" ||
			w.Header().Get("Content-Type") != "application/problem+json" {
			t.Errorf("%s %s is not a problem: %d %v %s", method, path, w.Code, w.Header(), w.Body)
		}
	}
	return w, got
}

func TestReadinessFollowsTheDatabase(t *testing.T) {
	log := captureLog(t)
	for want, db := range map[int]*pgxpool.Pool{
		200: openDatabase(t),
		503: openDatabase(t, "DATABASE_URL_FILE", file(t, "postgres://app@127.0.0.1:1/db")), // nothing listens there
	} {
		mux := http.NewServeMux()
		HandleHealth(mux, db.Ping)
		Handle(mux, "GET /item", func(http.ResponseWriter, *http.Request) error { return db.Ping(t.Context()) })
		if w, _ := ask(t, mux, "GET", "/readyz"); w.Code != want {
			t.Errorf("readyz = %d, want %d", w.Code, want)
		}
		if w, _ := ask(t, mux, "GET", "/healthz"); w.Code != 200 || w.Body.String() != `{"status":"ok"}` {
			t.Errorf("healthz = %d %s, want 200: a restart does not repair the database", w.Code, w.Body)
		}
		if w, _ := ask(t, mux, "GET", "/item"); w.Code != want {
			t.Errorf("a route that needs the database = %d, want %d", w.Code, want)
		}
	}
	if !strings.Contains(log.String(), "not ready") {
		t.Errorf("the log does not say why: %s", log)
	}
}

func TestErrorsAreProblemsWithoutInternals(t *testing.T) {
	log := captureLog(t)
	mux := http.NewServeMux()
	Handle(mux, "GET /refused", func(http.ResponseWriter, *http.Request) error { return Problem{422, "The id is not a UUID."} })
	Handle(mux, "GET /broken", func(http.ResponseWriter, *http.Request) error { return errors.New("internal detail") })
	Handle(mux, "GET /away", func(http.ResponseWriter, *http.Request) error { return errors.Join(ErrUnavailable) })
	Handle(mux, "GET /list", func(w http.ResponseWriter, r *http.Request) error {
		values, err := Query(r, "page")
		if err != nil {
			return err
		}
		return WriteJSON(w, 200, values.Get("page"))
	})
	for path, want := range map[string]struct {
		status int
		detail string
	}{
		"/refused":         {422, "The id is not a UUID."},
		"/broken":          {500, ""},
		"/away":            {503, "Try again later."},
		"/nothing":         {404, ""},
		"/list?page=2":     {200, ""},
		"/list?colour=red": {422, `Unknown query parameter "colour".`},
		"/list?page=%zz":   {400, "The query string is not valid."},
		"/list?<script>=1": {422, `Unknown query parameter "<script>".`},
	} {
		w, got := ask(t, mux, "GET", path)
		if w.Code != want.status || got.Detail != want.detail || strings.Contains(w.Body.String(), "internal detail") ||
			strings.Contains(w.Body.String(), "<script>") {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	if w, _ := ask(t, mux, "POST", "/list"); w.Code != 405 || w.Header().Get("Allow") != "GET, HEAD" {
		t.Errorf("POST /list: %d %v", w.Code, w.Header())
	}
	if !strings.Contains(log.String(), "internal detail") {
		t.Errorf("the log does not have the cause: %s", log)
	}
}

func TestSlowQueryEndsAtTheTimeLimit(t *testing.T) {
	db := openDatabase(t)
	mux := http.NewServeMux()
	Handle(mux, "GET /slow", func(_ http.ResponseWriter, r *http.Request) error {
		_, err := db.Exec(r.Context(), "SELECT pg_sleep(8)")
		return err
	})
	if w, _ := ask(t, mux, "GET", "/slow"); w.Code != 503 {
		t.Errorf("%d %s, want 503 before the query ends", w.Code, w.Body)
	}
}

func TestClientThatHangsUpIsNotAFailure(t *testing.T) {
	log := captureLog(t)
	mux := http.NewServeMux()
	Handle(mux, "GET /item", func(_ http.ResponseWriter, r *http.Request) error { return r.Context().Err() })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	middleware(mux).ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "GET", "/item", nil))
	if log.Len() > 0 {
		t.Errorf("logged: %s", log)
	}
}

func TestPanicInAnHTTPHandlerIsAProblem(t *testing.T) {
	mux := http.NewServeMux()
	Handle(mux, "GET /panic", func(http.ResponseWriter, *http.Request) error { panic(canary) })
	var log bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	w := httptest.NewRecorder()
	middleware(mux).ServeHTTP(w, httptest.NewRequest("GET", "/panic", nil))
	var got struct{ Status int }
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 500 || got.Status != 500 || strings.Contains(w.Body.String(), canary) {
		t.Errorf("%d %s", w.Code, w.Body)
	}
	if !strings.Contains(log.String(), "panic: string") || strings.Contains(log.String(), canary) {
		t.Errorf("the log must have the type of the panic and not its value: %s", &log)
	}
}

func TestStopFinishesTheRunningRequest(t *testing.T) {
	const addr = "127.0.0.1:18080"
	started := make(chan bool)
	var finished atomic.Bool
	mux := http.NewServeMux()
	Handle(mux, "GET /slow", func(w http.ResponseWriter, _ *http.Request) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		defer finished.Store(true)
		return WriteJSON(w, 200, "done")
	})
	stop, err := Serve(addr, mux)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Serve(addr, mux); err == nil {
		t.Error("a second server on the same address reports no error")
	}
	status := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + addr + "/slow")
		if err != nil {
			t.Error(err)
			status <- 0
			return
		}
		resp.Body.Close()
		status <- resp.StatusCode
	}()
	select {
	case <-started:
	case got := <-status:
		t.Fatalf("the request ended with %d before the handler ran", got)
	}
	stop()
	if !finished.Load() { // the process of a service ends here
		t.Error("stop did not wait for the running request")
	}
	if got := <-status; got != 200 {
		t.Errorf("the running request got %d, want 200", got)
	}
	if _, err := http.Get("http://" + addr + "/slow"); err == nil {
		t.Error("still answers after stop")
	}
}

// ---- telemetry ----

func TestTracesMetricsAndLogsHaveTheService(t *testing.T) {
	var mu sync.Mutex
	received := map[string]string{}
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		received[r.URL.Path] += string(body)
	}))
	defer collector.Close()
	settings(t, "OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	cfg, err := LoadConfig(false)
	if err != nil {
		t.Fatal(err)
	}

	// The logger writes to the standard output of the process.
	stdout, before := os.Stdout, slog.Default()
	defer func() { os.Stdout = stdout; slog.SetDefault(before) }()
	out, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	os.Stdout = out
	flush, err := StartTelemetry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// The package variable stays with the first provider of the process, which go test -count=2 has already shut down.
	defer func(first trace.Tracer) { tracer = first }(tracer)
	tracer = otel.Tracer("ecm/platform")

	mux := http.NewServeMux()
	Handle(mux, "GET /item/{id}", func(w http.ResponseWriter, r *http.Request) error {
		slog.InfoContext(r.Context(), "read")
		return WriteJSON(w, 200, trace.SpanContextFromContext(r.Context()).TraceID().String())
	})
	r := httptest.NewRequest("GET", "/item/"+canary, nil)
	const caller = "0af7651916cd43dd8448eb211c80319c"
	r.Header.Set("traceparent", "00-"+caller+"-b7ad6b7169203331-01")
	w := httptest.NewRecorder()
	middleware(mux).ServeHTTP(w, r)
	counter, err := otel.Meter("test").Int64Counter("test.items")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(t.Context(), 1)
	flush()

	if !strings.Contains(w.Body.String(), caller) {
		t.Errorf("trace %s, want the one of the caller", w.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	spans := received["/v1/traces"]
	if !strings.Contains(spans, "GET /item/{id}") || !strings.Contains(spans, "platform-test") || strings.Contains(spans, canary) {
		t.Errorf("the span must have the route and the service, not the path: %q", spans)
	}
	if metrics := received["/v1/metrics"]; !strings.Contains(metrics, "test.items") || !strings.Contains(metrics, "platform-test") {
		t.Errorf("the metric or its service is missing: %q", metrics)
	}
	line, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	var log map[string]any
	if err := json.Unmarshal(line, &log); err != nil || log["service"] != "platform-test" || log["trace_id"] != caller || log["span_id"] == nil {
		t.Errorf("log line %s: %v", line, err)
	}
}
