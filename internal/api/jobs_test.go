package api

import (
	"encoding/json"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestManagement(t *testing.T) {
	s, err := jobs.OpenBound(filepath.Join(t.TempDir(), "q"), 2, "rev", false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := WithInfo(s, func() pool.Snapshot { return pool.Snapshot{Workers: 1} }, Info{Name: "name", Adapter: "command"}, "")
	call := func(path, body string, want int) string {
		t.Helper()
		method := "POST"
		if body == "GET" {
			method = "GET"
			body = ""
		}
		r := httptest.NewRequest(method, "/v1/"+path, strings.NewReader(body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s status %d wanted %d: %s", path, w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	for _, path := range []string{"jobs?limit=0", "events?limit=501", "jobs?after=/bad"} {
		call(path, "GET", 400)
	}
	call("jobs/no/cancel", "", 404)
	call("events?job=no", "GET", 404)
	call("jobs/no/retry", `{"id":"another"}`, 404)
	call("jobs", `{"id":"a","input":"inputs/a"}`, 202)
	call("jobs/a/retry", `{"id":"b"}`, 409)
	call("jobs/a/cancel", "{}", 400)
	call("jobs/a/cancel", "", 200)
	call("jobs/a/retry", `{"id":"a"}`, 400)
	call("jobs/a/retry", `{"id":"b","extra":1}`, 400)
	call("jobs/a/retry", `{"id":"b"}`, 202)
	call("jobs/a/retry", `{"id":"b"}`, 200)
	if body := call("jobs?limit=1", "GET", 200); !strings.Contains(body, `"next":"a"`) {
		t.Fatal(body)
	}
	var events []jobs.Event
	if err = json.Unmarshal([]byte(call("events?job=a", "GET", 200)), &events); err != nil || len(events) != 2 || events[0].State != jobs.Canceled {
		t.Fatal(events, err)
	}
	var view Pool
	if err = json.Unmarshal([]byte(call("pool", "GET", 200)), &view); err != nil || view.Adapter != "command" || view.Name != "name" || view.Revision != "rev" || view.MaxAttempts != 2 {
		t.Fatal(view, err)
	}
	if _, ok, err := s.Claim("one"); err != nil || !ok {
		t.Fatal(err)
	}
	call("jobs/b/cancel", "", 409)
}
