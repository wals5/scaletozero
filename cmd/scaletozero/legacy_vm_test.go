//go:build vmtest

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
)

func TestVMLegacyTCGRejected(t *testing.T) {
	qemu := os.Getenv("STZ_TEST_LEGACY_QEMU")
	if qemu == "" {
		t.Skip("set STZ_TEST_LEGACY_QEMU to a pre-9.0 QEMU executable")
	}
	t.Setenv("STZ_TEST_QEMU", qemu)
	t.Setenv("STZ_TEST_ACCEL", "tcg")
	api := startVMController(t, 1, "--vm-ports=8080", "--vm-hosts="+vmnodes.Start(t), "--max-workers=1")
	vm, first := api.holdFirstJob()

	body := fmt.Sprintf(`{"uid":%q,"target":"b"}`, vm.UID)
	req, err := http.NewRequestWithContext(api.ctx, http.MethodPost, api.url+"vms/"+vm.ID+"/migrate", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer api")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	msg, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusConflict || !strings.Contains(string(msg), "TCG live migration requires QEMU 9.0 or later") {
		t.Fatalf("migration response: %s %q (%v)", resp.Status, msg, err)
	}
	if got := api.onlyVM(); got.Host != vm.Host || got.ID != vm.ID || got.UID != vm.UID || got.Exited || got.Operation != "" || got.LastMigration != nil {
		t.Fatalf("worker changed after rejected migration: %+v", got)
	}
	api.release()
	if got := api.waitResult("held", 1); got.Attempt != first.Attempt || got.Worker != first.Worker || api.reads.Load() != 1 {
		t.Fatalf("request replayed: %+v, GETs %d", got, api.reads.Load())
	}
	api.waitZero()
	checkForwardClosed(t, vm)
}
