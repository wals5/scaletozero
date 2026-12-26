package vmruntime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/vm/guest"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/snapshot"
	"github.com/wals5/scaletozero/internal/workerclient"
)

func TestSnapshotPlan(t *testing.T) {
	spec := func(id string) node.Spec {
		return node.Spec{ID: id, MAC: id, UID: "uid-" + id, Guest: guest.Config{ID: id}}
	}
	var pool template
	first := spec("seed")
	if mode := pool.plan(&first); mode != buildTemplate || !first.Guest.Template || first.Guest.ID == first.ID || first.Incoming {
		t.Fatal(mode, first)
	}
	// A burst is free to cold boot another machine while capture is running.
	during := spec("during")
	if mode := pool.plan(&during); mode != coldBoot || during.Guest.Template || during.Incoming {
		t.Fatal(mode, during)
	}
	pool.ready = true
	for _, id := range []string{"left", "right"} {
		clone := spec(id)
		if mode := pool.plan(&clone); mode != restoreTemplate || !clone.Guest.Template || !clone.Incoming || clone.MAC != first.MAC || clone.Guest.ID != first.Guest.ID || clone.ID != id || clone.UID != "uid-"+id {
			t.Fatal(mode, clone)
		}
	}
	pool.disabled = true
	last := spec("fallback")
	if mode := pool.plan(&last); mode != coldFallback || last.Guest.Template || last.Incoming || last.Guest.ID != last.ID {
		t.Fatal(mode, last)
	}
}

func TestCapacityEventsAreCoalesced(t *testing.T) {
	r, m := testMachine()
	r.changes = make(chan struct{}, 1)
	for _, op := range []string{"sample", "inspect", "boot", "prepare", "reclaim", "restore", "adjust", "migrate"} {
		if _, err := r.begin(context.Background(), m.instance.ID, m.instance.UID, op); err != nil {
			t.Fatal(err)
		}
		r.end(m)
		want := 1
		if op == "sample" || op == "inspect" {
			want = 0
		}
		if len(r.Changes()) != want {
			t.Fatal(op, "unexpected notifications", len(r.Changes()))
		}
	}
}

func TestSlowReadyAndTemplateGate(t *testing.T) {
	// Once the supervisor is reachable, respect its full HTTP readiness
	// timeout. A healthy engine may legitimately need more than 500 ms.
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if n.Add(1) == 1 {
			io.WriteString(w, `{"id":"one","phase":"Starting","slots":1,"active":0}`)
			return
		}
		if n.Load() == 2 {
			time.Sleep(650 * time.Millisecond)
		}
		io.WriteString(w, `{"id":"one","phase":"Ready","slots":1,"active":0,"admission_blocked":true}`)
	}))
	defer srv.Close()
	r := &Runtime{worker: workerclient.New("worker", time.Second)}
	i := runtime.Instance{ID: "one", URL: srv.URL}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := r.waitReady(ctx, i, nil, unassignedGuest); err != nil || n.Load() != 2 {
		t.Fatal("discarded valid probe", err, n.Load())
	}
	if err := r.waitReady(ctx, i, nil, activatedGuest); err == nil {
		t.Fatal("accepted an unassigned template as an active worker")
	}
	exited := make(chan struct{})
	close(exited)
	if err := r.waitReady(ctx, i, exited, unassignedGuest); err == nil || n.Load() != 3 {
		t.Fatal("probed a terminal VM")
	}
}

func TestDisableSnapshotKeepsConcurrentReaders(t *testing.T) {
	img, err := snapshot.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cache := template{image: img, ready: true, mac: "mac", id: "template"}
	for range 2 {
		if mode := cache.plan(&node.Spec{}); mode != restoreTemplate {
			t.Fatal(mode)
		}
	}
	cache.disabled = true
	cache.release()
	if cache.image == nil {
		t.Fatal("closed a concurrent reader")
	}
	if mode := cache.plan(&node.Spec{}); mode != coldFallback {
		t.Fatal("reused failed template")
	}
	cache.release()
	if cache.image != nil || cache.users != 0 {
		t.Fatal("retained a disabled template")
	}
}

func TestActivatedGuestAllowsSlowFirstProbe(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		time.Sleep(700 * time.Millisecond)
		io.WriteString(w, `{"id":"clone","phase":"Ready","slots":1,"active":0}`)
	}))
	defer srv.Close()
	r := &Runtime{worker: workerclient.New("worker", time.Second)}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	i := runtime.Instance{ID: "clone", URL: srv.URL}
	if err := r.waitReady(ctx, i, nil, activatedGuest); err != nil || calls.Load() != 1 {
		t.Fatal("repeated a healthy activation probe", err, calls.Load())
	}
}
