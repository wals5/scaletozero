package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/protocol"
)

func TestHTTPContracts(t *testing.T) {
	store, err := jobs.Open(filepath.Join(t.TempDir(), "db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	h := New(store, func() pool.Snapshot { return pool.Snapshot{Workers: 3} }, "key")
	request := func(method, path, body, token string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: want %d, got %d (%s)", method, path, want, w.Code, w.Body)
		}
		return w
	}
	const path = "/v1/jobs"
	const body = `{"id":"a","input":"inputs/a"}`
	request("GET", "/healthz", "", "", 200)
	request("GET", path+"/a", "", "key", 404)
	request("GET", "/v1/pool", "", "wrong", 401)
	request("POST", path, body, "", 401)
	for _, bad := range []string{"", body + body, body + strings.Repeat(" ", protocol.MaxBody), `{"id":"a","input":"inputs/a","output":"x"}`, `{"id":"a","input":"../a"}`} {
		request("POST", path, bad, "key", 400)
	}
	w := request("POST", path, body, "key", 202)
	if got := w.Header().Get("Location"); got != path+"/a" {
		t.Fatal(got)
	}
	request("POST", path, body, "key", 200)
	request("POST", path, `{"id":"a","input":"inputs/b"}`, "key", 409)
	var job jobs.Job
	if err := json.Unmarshal(request("GET", path+"/a", "", "key", 200).Body.Bytes(), &job); err != nil || job.ID != "a" || job.State != jobs.Queued {
		t.Fatal(job, err)
	}
	var status pool.Snapshot
	if err := json.Unmarshal(request("GET", "/v1/pool", "", "key", 200).Body.Bytes(), &status); err != nil || status.Workers != 3 {
		t.Fatal(status, err)
	}
	request(http.MethodDelete, path+"/a", "", "key", 405)
	store.Close()
	request("POST", path, body, "key", 500)
	request("GET", path+"/a", "", "key", 500)
}
