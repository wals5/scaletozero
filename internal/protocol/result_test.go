package protocol

import (
	"encoding/json"
	"testing"
)

func TestWorkResponse(t *testing.T) {
	task := Task{Output: "results/expected"}
	for _, body := range []string{
		`{"output":"results/expected"}`,
		`{"output":"results/expected","bytes":null}`,
		`{"output":"results/expected","bytes":-1}`,
		`{"output":"results/expected","bytes":"0"}`,
		`{"output":"results/expected","bytes":0.1}`,
		`{"output":"results/expected","bytes":9223372036854775808}`,
		`{"output":"results/wrong","bytes":0}`,
	} {
		var reply WorkResponse
		if json.Unmarshal([]byte(body), &reply) == nil {
			if _, err := reply.Result(task); err == nil {
				t.Errorf("accepted %s", body)
			}
		}
	}
	for _, n := range []int64{0, 123} {
		want := Result{Output: task.Output, Bytes: n}
		body, err := json.Marshal(want)
		var reply WorkResponse
		if err != nil || json.Unmarshal(body, &reply) != nil {
			t.Fatal(string(body), err)
		}
		if got, err := reply.Result(task); err != nil || got != want {
			t.Fatalf("%s: got %+v, %v", body, got, err)
		}
	}
}

// The wire requirement does not change how existing job records are decoded.
func TestStoredResultCompatibility(t *testing.T) {
	var stored Result
	if err := json.Unmarshal([]byte(`{"output":"results/expected"}`), &stored); err != nil || stored.Output != "results/expected" || stored.Bytes != 0 {
		t.Fatal(stored, err)
	}
}
