package protocol

import (
	"strings"
	"testing"
)

func TestTaskBoundaries(t *testing.T) {
	for _, key := range []string{"", "inputs/", "/inputs/a", "results/a", "inputs/../a", "inputs/./a", "inputs/x//y", "inputs/%2e%2e/a", "inputs/a?b", "inputs/x\\y", "inputs/" + strings.Repeat("x", 1018)} {
		if ValidInput(key) {
			t.Errorf("unsafe key %q", key)
		}
	}
	for _, id := range []string{"", "-a", "a.b", "a/b", strings.Repeat("a", 65)} {
		if ValidID(id) {
			t.Errorf("unsafe ID %q", id)
		}
	}
	a := NewID()
	task := Task{ID: "job_2-A", Attempt: a, Input: "inputs/dt=2024-02-20/p0.txt", Output: OutputKey("job_2-A", a)}
	if !task.Valid() {
		t.Fatal(task)
	}
	task.Output += ".tmp"
	if task.Valid() {
		t.Fatal(task)
	}
}
