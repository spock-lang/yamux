package yamux

import (
	"io"
	"net"
	"testing"
	"time"
)

// TestCloseStreamCleansInflightAndSynCh verifies that:
//  1. Resetting an unestablished outgoing stream (e.g. server AcceptBacklog
//     exceeded -> RST) removes the stream ID from s.inflight so it neither leaks
//     memory nor double-drains s.synCh.
//  2. Receiving a duplicate ACK frame on an already-established stream does not
//     drain another concurrent in-flight stream's s.synCh semaphore slot.
func TestCloseStreamCleansInflightAndSynCh(t *testing.T) {
	cConn, sConn := net.Pipe()
	cfg := DefaultConfig()
	cfg.AcceptBacklog = 2
	cfg.EnableKeepAlive = false
	cfg.LogOutput = io.Discard

	client, err := Client(cConn, cfg.Clone())
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	defer client.Close()

	// Use a raw server side that sends RST for stream 1 and duplicate ACK for stream 3.
	done := make(chan struct{})
	go func() {
		defer close(done)
		hdr := header(make([]byte, headerSize))
		// 1. Read SYN for stream 1 and reply with RST (simulating server GoAway / backlog exceeded).
		if _, err := io.ReadFull(sConn, hdr); err != nil {
			return
		}
		rst := header(make([]byte, headerSize))
		rst.encode(typeWindowUpdate, flagRST, hdr.StreamID(), 0)
		_, _ = sConn.Write(rst)

		// 2. Read SYN for stream 3 and reply with TWO ACK frames.
		if _, err := io.ReadFull(sConn, hdr); err != nil {
			return
		}
		ack := header(make([]byte, headerSize))
		ack.encode(typeWindowUpdate, flagACK, hdr.StreamID(), 0)
		_, _ = sConn.Write(ack)

		// 3. Read SYN for stream 5 (keep it un-ACKed so it holds a synCh slot),
		//    then send a duplicate ACK for stream 3!
		if _, err := io.ReadFull(sConn, hdr); err != nil {
			return
		}
		_, _ = sConn.Write(ack)
		// Drain remaining writes until close.
		_, _ = io.Copy(io.Discard, sConn)
	}()

	// Open stream 1 -> receives RST before ACK -> calls closeStream(1).
	st1, err := client.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream 1: %v", err)
	}
	// Wait until RST is processed (Read returns ErrConnectionReset).
	var buf [1]byte
	if _, err := st1.Read(buf[:]); err != ErrConnectionReset {
		t.Fatalf("st1.Read err = %v, want ErrConnectionReset", err)
	}

	client.streamLock.Lock()
	_, leaked := client.inflight[st1.StreamID()]
	client.streamLock.Unlock()
	if leaked {
		t.Fatalf("closeStream(%d) leaked entry in s.inflight after RST", st1.StreamID())
	}

	// Open stream 3 (gets ACKed) and stream 5 (stays un-ACKed in inflight).
	st3, err := client.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream 3: %v", err)
	}
	_ = st3
	st5, err := client.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream 5: %v", err)
	}
	_ = st5

	// Wait briefly for the duplicate ACK on stream 3 to be processed.
	time.Sleep(50 * time.Millisecond)

	// Stream 5 is still un-ACKed in inflight, so synCh MUST still hold 1 token!
	if got := len(client.synCh); got != 1 {
		t.Fatalf("len(client.synCh) = %d after duplicate ACK on stream 3, want 1 (st5's slot was stolen)", got)
	}

	_ = sConn.Close()
	<-done
}
