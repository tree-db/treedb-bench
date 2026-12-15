package clusterbench

import (
	"sync"
	"testing"
	"time"
)

func TestFaultyNetwork_SendDelayPartitionHealAndSever(t *testing.T) {
	fn := NewFaultyNetwork(20*time.Millisecond, 0)
	defer func() { _ = fn.Close() }()

	recvCh := make(chan struct {
		from int
		msg  string
		at   time.Time
	}, 16)

	for _, id := range []int{1, 2, 3} {
		nodeID := id
		if _, err := fn.RegisterNode(nodeID, func(from int, payload []byte) {
			recvCh <- struct {
				from int
				msg  string
				at   time.Time
			}{from: from, msg: string(payload), at: time.Now()}
		}); err != nil {
			t.Fatalf("RegisterNode(%d): %v", nodeID, err)
		}
	}

	// 1. Verify one-way propagation delay (~10ms for 20ms RTT) and byte counters.
	start := time.Now()
	if err := fn.Send(1, 2, []byte("hello")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case got := <-recvCh:
		if got.from != 1 || got.msg != "hello" {
			t.Fatalf("unexpected msg: %+v", got)
		}
		elapsed := got.at.Sub(start)
		if elapsed < 7*time.Millisecond {
			t.Fatalf("expected >=7ms one-way delay for 20ms RTT, got %s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for frame")
	}
	if fn.WireBytesSent() == 0 || fn.WireBytesRecv() == 0 {
		t.Fatalf("expected non-zero wire byte counts, sent=%d recv=%d", fn.WireBytesSent(), fn.WireBytesRecv())
	}

	// 2. Verify asymmetric majorities-ring blocks (1 <-> 3) while 2 talks to both.
	fn.SetLinkDelay(0, 0)
	fn.SetMajoritiesRing([]int{1, 2, 3})
	_ = fn.Send(1, 3, []byte("blocked"))
	_ = fn.Send(1, 2, []byte("allowed"))
	select {
	case got := <-recvCh:
		if got.msg != "allowed" {
			t.Fatalf("expected only 'allowed', got %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for allowed ring frame")
	}
	select {
	case got := <-recvCh:
		t.Fatalf("expected (1->3) blocked by majorities ring, received %+v", got)
	case <-time.After(40 * time.Millisecond):
	}

	// 3. Verify HealAll restores (1 -> 3).
	fn.HealAll()
	_ = fn.Send(1, 3, []byte("healed"))
	select {
	case got := <-recvCh:
		if got.msg != "healed" {
			t.Fatalf("expected 'healed', got %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for healed frame")
	}

	// 4. Verify PauseNode blocks delivery until ResumeNode.
	fn.PauseNode(3)
	_ = fn.Send(1, 3, []byte("while-paused"))
	select {
	case got := <-recvCh:
		t.Fatalf("expected paused node to drop msg, got %+v", got)
	case <-time.After(40 * time.Millisecond):
	}
	fn.ResumeNode(3)
	_ = fn.Send(1, 3, []byte("resumed"))
	select {
	case got := <-recvCh:
		if got.msg != "resumed" {
			t.Fatalf("expected 'resumed', got %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for resumed frame")
	}

	// 5. Verify SeverNode drops traffic and ReviveNode restores it.
	fn.SeverNode(2)
	_ = fn.Send(1, 2, []byte("while-killed"))
	select {
	case got := <-recvCh:
		t.Fatalf("expected severed node to drop msg, got %+v", got)
	case <-time.After(40 * time.Millisecond):
	}
	fn.ReviveNode(2)
	_ = fn.Send(1, 2, []byte("revived"))
	select {
	case got := <-recvCh:
		if got.msg != "revived" {
			t.Fatalf("expected 'revived', got %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for revived frame")
	}
}

func TestFaultyNetwork_PipelinedDelayThroughput(t *testing.T) {
	// 10ms RTT -> 5ms one-way delay. Sending 40 concurrent frames should
	// pipeline in ~5-30ms, NOT 40 * 5ms = 200ms!
	fn := NewFaultyNetwork(10*time.Millisecond, 0)
	defer func() { _ = fn.Close() }()

	const count = 40
	var (
		mu   sync.Mutex
		seen int
		done = make(chan struct{})
	)
	if _, err := fn.RegisterNode(1, func(int, []byte) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := fn.RegisterNode(2, func(int, []byte) {
		mu.Lock()
		seen++
		if seen == count {
			close(done)
		}
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	for i := 0; i < count; i++ {
		_ = fn.Send(1, 2, []byte("payload"))
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %d pipelined frames (got %d)", count, seen)
	}
	elapsed := time.Since(start)
	if elapsed > 120*time.Millisecond {
		t.Fatalf("expected pipelined delivery << 200ms, took %s", elapsed)
	}
}

func TestFaultyNetwork_RejectsOversizedFrame(t *testing.T) {
	fn := NewFaultyNetwork(0, 0)
	defer func() { _ = fn.Close() }()

	if _, err := fn.RegisterNode(1, func(int, []byte) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := fn.RegisterNode(2, func(int, []byte) {}); err != nil {
		t.Fatal(err)
	}
	oversized := make([]byte, MaxTransportFrameBytes+1)
	if err := fn.Send(1, 2, oversized); err == nil {
		t.Fatalf("expected Send to reject frame larger than MaxTransportFrameBytes (%d)", MaxTransportFrameBytes)
	}
}
