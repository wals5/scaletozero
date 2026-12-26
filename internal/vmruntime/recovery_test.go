package vmruntime

import (
	"context"
	"errors"
	"testing"
	"time"
)

type recoveryScript struct {
	progress, state         string
	cancels, reads, resumes int
	stuck                   bool
}

var errLostMonitor = errors.New("lost QMP reply")

func (s *recoveryScript) Cancel(context.Context) error {
	s.cancels++
	if s.cancels == 1 {
		return errLostMonitor
	}
	s.progress = "cancelled"
	return nil
}

func (s *recoveryScript) Migration(context.Context) (string, error) {
	if s.progress == "failed" {
		return "failed", errors.New("target exited")
	}
	return s.progress, nil
}

func (s *recoveryScript) Status(context.Context) (string, error) {
	s.reads++
	if s.reads == 1 {
		return "", errLostMonitor
	}
	return s.state, nil
}

func (s *recoveryScript) Cont(context.Context) error {
	s.resumes++
	if !s.stuck && s.resumes > 1 {
		s.state = "running"
	}
	// Even a successful cont can lose its reply.
	return errLostMonitor
}

func TestSourceRecoveryConfirmsResume(t *testing.T) {
	for _, tc := range []struct {
		progress, state  string
		cancels, resumes int
	}{
		{"active", "running", 2, 0}, {"failed", "paused", 0, 2}, {"completed", "postmigrate", 0, 2}, {"none", "running", 0, 0},
	} {
		s := &recoveryScript{progress: tc.progress, state: tc.state}
		ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
		err := recoverSource(ctx, s)
		stop()
		if err != nil || s.cancels != tc.cancels || s.resumes != tc.resumes || s.state != "running" {
			t.Fatalf("%+v: %+v %v", tc, s, err)
		}
	}
}

func TestSourceRecoveryHasDeadline(t *testing.T) {
	s := &recoveryScript{progress: "completed", state: "postmigrate", stuck: true}
	ctx, stop := context.WithTimeout(t.Context(), 230*time.Millisecond)
	defer stop()
	err := recoverSource(ctx, s)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errLostMonitor) || s.resumes < 2 {
		t.Fatal(err, s)
	}
}
