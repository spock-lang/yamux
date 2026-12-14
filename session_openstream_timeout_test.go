package yamux

import (
	"io"
	"sync"
	"testing"
	"time"
)

type blockingWriteConn struct {
	r       *io.PipeReader
	w       *io.PipeWriter
	mu      sync.Mutex
	blockCh chan struct{}
}

func newBlockingPipePair() (*blockingWriteConn, *blockingWriteConn) {
	r1, w1 := io.Pipe()
	r2, w2 := io.Pipe()
	return &blockingWriteConn{r: r1, w: w2}, &blockingWriteConn{r: r2, w: w1}
}

func (c *blockingWriteConn) BlockWrites(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if on && c.blockCh == nil {
		c.blockCh = make(chan struct{})
	} else if !on && c.blockCh != nil {
		close(c.blockCh)
		c.blockCh = nil
	}
}

func (c *blockingWriteConn) Read(b []byte) (int, error) { return c.r.Read(b) }
func (c *blockingWriteConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	ch := c.blockCh
	c.mu.Unlock()
	if ch != nil {
		<-ch
	}
	return c.w.Write(b)
}
func (c *blockingWriteConn) Close() error {
	c.BlockWrites(false)
	_ = c.r.Close()
	return c.w.Close()
}

// TestOpenStreamWriteTimeoutCleanup verifies that when OpenStream fails with
// ErrConnectionWriteTimeout, the aborted stream is removed from s.streams and
// s.inflight and does not leave a dangling setOpenTimeout goroutine that later
// closes the healthy session.
func TestOpenStreamWriteTimeoutCleanup(t *testing.T) {
	cConn, sConn := newBlockingPipePair()
	cfg := DefaultConfig()
	cfg.EnableKeepAlive = false
	cfg.ConnectionWriteTimeout = 30 * time.Millisecond
	cfg.StreamOpenTimeout = 80 * time.Millisecond
	cfg.LogOutput = io.Discard

	client, err := Client(cConn, cfg.Clone())
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	defer client.Close()

	server, err := Server(sConn, cfg.Clone())
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	defer server.Close()

	// Stall underlying writes and fill sendCh so the subsequent OpenStream fails
	// with ErrConnectionWriteTimeout before its SYN is even queued.
	cConn.BlockWrites(true)
	for i := 0; i < cap(client.sendCh)+1; i++ {
		hdr := header(make([]byte, headerSize))
		hdr.encode(typePing, flagSYN, 0, uint32(i))
		select {
		case client.sendCh <- &sendReady{Hdr: hdr}:
		default:
		}
	}

	_, err = client.OpenStream()
	if err != ErrConnectionWriteTimeout {
		t.Fatalf("OpenStream err = %v, want ErrConnectionWriteTimeout", err)
	}

	// Unstall underlying writes so the session is completely healthy again.
	cConn.BlockWrites(false)

	if n := client.NumStreams(); n != 0 {
		t.Fatalf("NumStreams() = %d after aborted OpenStream, want 0 (stream leaked)", n)
	}

	client.streamLock.Lock()
	inflightLen := len(client.inflight)
	client.streamLock.Unlock()
	if inflightLen != 0 {
		t.Fatalf("len(inflight) = %d after aborted OpenStream, want 0", inflightLen)
	}

	// Wait past StreamOpenTimeout: a dangling setOpenTimeout goroutine must NOT
	// tear down the healthy session.
	time.Sleep(140 * time.Millisecond)
	if client.IsClosed() {
		t.Fatalf("healthy session was closed by dangling setOpenTimeout from aborted OpenStream")
	}
}
