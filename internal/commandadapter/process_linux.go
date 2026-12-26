package commandadapter

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/objectworker"
	"github.com/wals5/scaletozero/internal/protocol"
)

type command struct {
	argv  []string
	limit int64
}

// Output length is unknown until exit. Unlink immediately so even a killed
// worker leaves no named files behind. Only expose the file after success.
func (c command) process(ctx context.Context, task protocol.Task, input io.ReadCloser, size int64) (io.ReadCloser, int64, error) {
	file, err := os.CreateTemp("", "stz-output-*")
	if err != nil {
		return nil, 0, err
	}
	if err := os.Remove(file.Name()); err != nil {
		file.Close()
		return nil, 0, err
	}
	out := &spool{file: file, limit: c.limit}
	if err := c.run(ctx, task, input, size, out); err != nil {
		file.Close()
		return nil, 0, err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		file.Close()
		return nil, 0, err
	}
	return file, out.size, nil
}

type spool struct {
	file        *os.File
	size, limit int64
	cancel      context.CancelCauseFunc
}

func (s *spool) Write(p []byte) (int, error) {
	if int64(len(p)) > s.limit-s.size {
		s.cancel(objectworker.ErrTooLarge)
		return 0, objectworker.ErrTooLarge
	}
	n, err := s.file.Write(p)
	if err != nil {
		s.cancel(err)
	}
	s.size += int64(n)
	return n, err
}

func (c command) run(ctx context.Context, task protocol.Task, input io.ReadCloser, size int64, out *spool) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	out.cancel = cancel
	cmd := exec.CommandContext(ctx, c.argv[0], c.argv[1:]...)
	cmd.Env = append(os.Environ(), "STZ_JOB_ID="+task.ID, "STZ_ATTEMPT="+task.Attempt,
		"STZ_INPUT="+task.Input, "STZ_OUTPUT="+task.Output)
	cmd.Stdout, cmd.Stderr = out, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	// A descendant may inherit stdout and keep the pipe open after exit.
	cmd.WaitDelay = time.Second
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}

	// Linux delivers Pdeathsig on the death of the creating thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := cmd.Start(); err != nil {
		return err
	}
	// Wait must not depend on the rest of a stalled GET if the child exits
	// early. Own the input copy so we can cancel it as soon as Wait returns.
	fed := make(chan error, 1)
	go func() {
		_, err := io.CopyN(stdin, input, size)
		_ = stdin.Close()
		if err != nil {
			cancel(err)
		}
		fed <- err
	}()
	waitErr := cmd.Wait()
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	_ = input.Close()
	feedErr := <-fed
	return errors.Join(context.Cause(ctx), waitErr, feedErr, reap(cmd.Process.Pid))
}

// The adapter is a child subreaper. Never consume another slot's exit status.
func reap(group int) error {
	for until := time.Now().Add(time.Second); time.Now().Before(until); {
		pid, err := syscall.Wait4(-group, nil, syscall.WNOHANG, nil)
		if err == syscall.ECHILD {
			return nil
		}
		if err != nil && err != syscall.EINTR {
			return err
		}
		if pid == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	return errors.New("command group did not exit")
}
