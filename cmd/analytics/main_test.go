package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestPartitionKeyStableAndIdentityScoped(t *testing.T) {
	a := Event{ProjectID: "p-1", ID: "one", UserID: "u-1", AnonymousID: "a-1"}
	b := Event{ProjectID: "p-1", ID: "two", UserID: "u-1", AnonymousID: "a-2"}
	if partitionKey(a) != partitionKey(b) {
		t.Fatal("same user must share a partition key")
	}
	if partitionKey(a) != "p-1:u:u-1" {
		t.Fatalf("user must take precedence, got %q", partitionKey(a))
	}
	if got := partitionKey(Event{ProjectID: "p-1", ID: "one", AnonymousID: "a-1"}); got != "p-1:a:a-1" {
		t.Fatalf("unexpected anonymous key %q", got)
	}
	if partitionKey(a) == partitionKey(Event{ProjectID: "p-2", UserID: "u-1"}) {
		t.Fatal("partition keys must be project scoped")
	}
}

func TestPartitionKeyFallsBackToEventHash(t *testing.T) {
	got := partitionKey(Event{ProjectID: "p-1", ID: "evt-only"})
	if got == "" || strings.HasPrefix(got, "p-1:u:") || strings.HasPrefix(got, "p-1:a:") {
		t.Fatalf("expected hashed fallback key, got %q", got)
	}
	if len(got) != 16 {
		t.Fatalf("expected 8-byte hex hash (16 chars), got %q (%d)", got, len(got))
	}
	if partitionKey(Event{ProjectID: "p-1", ID: "evt-only"}) != got {
		t.Fatal("hash fallback must be deterministic")
	}
}

func TestBoundedInt(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int
	}{{"", 100}, {"0", 1}, {"999", 500}, {"42", 42}} {
		if got := boundedInt(tc.raw, 100, 1, 500); got != tc.want {
			t.Errorf("boundedInt(%q)=%d, want %d", tc.raw, got, tc.want)
		}
	}
}

func TestMax64(t *testing.T) {
	if max64(3, 7) != 7 || max64(9, 2) != 9 || max64(-1, -5) != -1 {
		t.Fatal("max64 returned unexpected value")
	}
}

func TestEnvDefaultAndOverride(t *testing.T) {
	t.Setenv("PULSESCOPE_TEST_ENV", "")
	_ = os.Unsetenv("PULSESCOPE_TEST_ENV")
	if got := env("PULSESCOPE_TEST_ENV", "fallback"); got != "fallback" {
		t.Fatalf("expected fallback, got %q", got)
	}
	t.Setenv("PULSESCOPE_TEST_ENV", "set")
	if got := env("PULSESCOPE_TEST_ENV", "fallback"); got != "set" {
		t.Fatalf("expected override, got %q", got)
	}
}

func TestDecodeRejectsUnknownAndTrailing(t *testing.T) {
	var e Event
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"event":"signup","user_id":"u1","extra":true}`))
	if err := decode(req, &e); err == nil {
		t.Fatal("expected unknown-field rejection")
	}

	req = httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"event":"signup","user_id":"u1"}{"event":"x"}`))
	if err := decode(req, &e); err == nil {
		t.Fatal("expected trailing-value rejection")
	}

	req = httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString(`{"event":"signup","user_id":"u1"}`))
	if err := decode(req, &e); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	if e.Name != "signup" || e.UserID != "u1" {
		t.Fatalf("unexpected decode result: %+v", e)
	}
}

func TestWriteJSONAndSecurityHeaders(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusAccepted, map[string]any{"accepted": 1})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type=%q", ct)
	}
	if !strings.Contains(rec.Body.String(), `"accepted":1`) {
		t.Fatalf("body=%s", rec.Body.String())
	}

	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	rec = httptest.NewRecorder()
	security(inner).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	for _, h := range []struct{ k, v string }{
		{"X-Content-Type-Options", "nosniff"},
		{"X-Frame-Options", "DENY"},
		{"Referrer-Policy", "no-referrer"},
	} {
		if got := rec.Header().Get(h.k); got != h.v {
			t.Errorf("header %s=%q, want %q", h.k, got, h.v)
		}
	}
}

func TestFunnelStepsTwoDistinctEvents(t *testing.T) {
	a, b, err := funnelSteps("")
	if err != nil || a != "signup" || b != "payment" {
		t.Fatalf("default steps = %q,%q,%v", a, b, err)
	}
	a, b, err = funnelSteps(" signup , activation ")
	if err != nil || a != "signup" || b != "activation" {
		t.Fatalf("trimmed steps = %q,%q,%v", a, b, err)
	}
	for _, raw := range []string{"signup", "signup,activation,payment", "signup,signup", "signup,", strings.Repeat("x", 129) + ",payment"} {
		if _, _, err := funnelSteps(raw); err == nil {
			t.Errorf("funnelSteps(%q) should fail", raw)
		}
	}
}

func TestProjectIDFromContext(t *testing.T) {
	if projectID(context.Background()) != "" {
		t.Fatal("empty context should yield empty project id")
	}
}
