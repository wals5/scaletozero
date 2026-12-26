package vmapi_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/vmapi"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

type control struct{ moves int }

func (*control) Inventory() []vmruntime.Info { return []vmruntime.Info{{ID: "w", UID: "u", Host: "a"}} }
func (*control) Resources(ctx context.Context, id, uid string) (vmruntime.Resources, error) {
	return vmruntime.Resources{}, vmruntime.ErrMissing
}
func (*control) Resize(ctx context.Context, id, uid string, size vmruntime.Size) (vmruntime.Resources, error) {
	if size != (vmruntime.Size{CPUs: 1, MemoryMiB: 384}) {
		return vmruntime.Resources{}, vmruntime.ErrTarget
	}
	return vmruntime.Resources{Size: size}, nil
}
func (c *control) Migrate(ctx context.Context, id, uid, target string) error {
	if uid != "u" || id != "w" {
		return vmruntime.ErrConflict
	}
	if target != "b" {
		return vmruntime.ErrTarget
	}
	c.moves++
	return nil
}
func TestManagementRoutesAndAuth(t *testing.T) {
	c := &control{}
	h := api.New(nil, nil, "secret", vmapi.Routes(c))
	valid := `{"uid":"u","target":"b"}`
	for _, tc := range []struct {
		path, body string
		auth       bool
		want       int
	}{
		{"", "", false, 401}, {"", "", true, 200},
		{"/w/migrate", valid, false, 401}, {"/w/migrate", valid, true, 204},
		{"/w/migrate", valid + "{}", true, 400}, {"/w/migrate", `{"target":"b","uid":"old"}`, true, 409},
		{"/w/migrate", `{"target":"https://untrusted","uid":"u"}`, true, 400},
		{"/w/migrate", `{"target":"c","uid":"u"}`, true, 400},
		{"/w/resize", `{"uid":"u","cpus":1,"memory_mib":384}`, true, 200},
		{"/w/resize", `{"uid":"u","cpus":1,"memory_mib":384,"extra":"a"}`, true, 400},
		{"/w/resources", "", true, 400}, {"/w/resources?uid=u", "", true, 404},
	} {
		method := "GET"
		if tc.body != "" {
			method = "POST"
		}
		req := httptest.NewRequest(method, "/v1/vms"+tc.path, strings.NewReader(tc.body))
		if tc.auth {
			req.Header.Set("Authorization", "Bearer secret")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%+v: %d", tc, w.Code)
		}
	}
	if c.moves != 1 {
		t.Fatal(c.moves)
	}
	// Other runtimes have no VM endpoints.
	w := httptest.NewRecorder()
	api.New(nil, nil, "").ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/vms", nil))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}
