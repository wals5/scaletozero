package vmruntime

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestBridgeWakesAfterForwardingLastByte(t *testing.T) {
	source, sender := net.Pipe()
	receiver, target := net.Pipe()
	sent, stop := bridge(sender, receiver)
	defer stop()
	defer source.Close()
	defer target.Close()
	deadline := time.Now().Add(2 * time.Second)
	source.SetDeadline(deadline)
	target.SetDeadline(deadline)
	if _, err := source.Write([]byte{42}); err != nil {
		t.Fatal(err)
	}
	source.Close()
	select {
	case <-sent:
		t.Fatal("reported EOF while the last write was blocked")
	default:
	}
	var data [1]byte
	if _, err := target.Read(data[:]); err != nil || data[0] != 42 {
		t.Fatal("last byte lost", data, err)
	}
	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("no EOF notification with reverse stream open")
	}
}

func TestMigrationPollConsumesOneWakeAndHonorsCancel(t *testing.T) {
	// A permanently readable channel must not spin on QMP if migration
	// is still active. Use two buffered signals so reads are observable.
	wake := make(chan struct{}, 2)
	wake <- struct{}{}
	wake <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	err := pollOn(ctx, wake, pollInterval, func() (bool, error) {
		calls++
		if calls == 3 {
			cancel()
		}
		return false, nil
	})
	if !errors.Is(err, context.Canceled) || calls != 3 || len(wake) != 1 {
		t.Fatalf("calls=%d pending=%d err=%v", calls, len(wake), err)
	}
}
