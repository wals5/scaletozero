package guest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryAlert(t *testing.T) {
	a := fixture(t)
	check := func(threshold string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/memory-pressure?below_mib="+threshold, nil)
		req.Header.Set("Authorization", "Bearer test-token")
		req.Header.Set("X-Worker-ID", "guest")
		a.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	check("0", http.StatusBadRequest)
	check("invalid", http.StatusBadRequest)
	a.template = &template{id: "guest"}
	check("96", http.StatusConflict)
	a.template = nil
	check("44", http.StatusOK)
	if err := os.Remove(filepath.Join(a.procDir, "meminfo")); err != nil {
		t.Fatal(err)
	}
	check("96", http.StatusServiceUnavailable)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	w.Code = 0
	a.memoryAlert(w, httptest.NewRequestWithContext(ctx, "GET", "/memory-pressure?below_mib=90", nil))
	if w.Code != 0 {
		t.Fatal("canceled subscription sent an alert")
	}
}
