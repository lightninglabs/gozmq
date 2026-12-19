package gozmq

import (
	"io"
	"net"
	"testing"
	"time"
)

// readServerFrame reads one ZMTP frame on the publisher side of the test.
func readServerFrame(c net.Conn) (byte, []byte, error) {
	var flag [1]byte
	if _, err := io.ReadFull(c, flag[:]); err != nil {
		return 0, nil, err
	}

	var size uint64
	if flag[0]&2 == 2 {
		var b [8]byte
		if _, err := io.ReadFull(c, b[:]); err != nil {
			return 0, nil, err
		}
		for _, x := range b {
			size = size<<8 | uint64(x)
		}
	} else {
		var b [1]byte
		if _, err := io.ReadFull(c, b[:]); err != nil {
			return 0, nil, err
		}
		size = uint64(b[0])
	}

	buf := make([]byte, size)
	_, err := io.ReadFull(c, buf)
	return flag[0], buf, err
}

// shortFrame encodes a short form ZMTP frame.
func shortFrame(flag byte, b []byte) []byte {
	return append([]byte{flag, byte(len(b))}, b...)
}

// serverHandshake plays the publisher side of the handshake done by
// Subscribe: greeting, READY command and the subscription message.
func serverHandshake(c net.Conn) error {
	greeting := make([]byte, 64)
	greeting[0], greeting[9], greeting[10] = 0xff, 0x7f, 3
	copy(greeting[12:], "NULL")
	if _, err := c.Write(greeting); err != nil {
		return err
	}

	clientGreeting := make([]byte, 64)
	if _, err := io.ReadFull(c, clientGreeting); err != nil {
		return err
	}

	// The client's READY command.
	if _, _, err := readServerFrame(c); err != nil {
		return err
	}

	ready := append([]byte{byte(len(commandReady))}, commandReady...)
	if _, err := c.Write(shortFrame(4, ready)); err != nil {
		return err
	}

	// The subscription message.
	_, _, err := readServerFrame(c)
	return err
}

// TestReceiveRecoversFromTimeoutMidMessage makes sure that a read timeout in
// the middle of a message does not leave the connection unusable.
//
// Before the fix, the read deadline set for the stalled frame stayed on the
// connection and the partially read message left the stream out of sync, so
// every later Receive failed at once with a timeout error, forever. Callers
// that retry on timeouts (like btcwallet's ZMQ handlers) then spin at full
// CPU while the publisher's data piles up unread. Now Receive reconnects and
// the next message is delivered.
func TestReceiveRecoversFromTimeoutMidMessage(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	go func() {
		// First connection: send half a message and stall, keeping
		// the connection open.
		c1, err := l.Accept()
		if err != nil {
			return
		}
		defer c1.Close()
		if serverHandshake(c1) != nil {
			return
		}
		c1.Write(shortFrame(1, []byte("rawtx")))
		c1.Write([]byte{1}) // Only the flag of the second frame.

		// Second connection, after the reconnect: a full message.
		c2, err := l.Accept()
		if err != nil {
			return
		}
		defer c2.Close()
		if serverHandshake(c2) != nil {
			return
		}
		msg := shortFrame(1, []byte("rawtx"))
		msg = append(msg, shortFrame(1, []byte("payload"))...)
		msg = append(msg, shortFrame(0, []byte{0, 0, 0, 1})...)
		c2.Write(msg)

		time.Sleep(5 * time.Second)
	}()

	conn, err := Subscribe(
		"tcp://"+l.Addr().String(), []string{"rawtx"},
		200*time.Millisecond,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	deadline := time.Now().Add(3 * time.Second)
	failures := 0
	for time.Now().Before(deadline) {
		bufs, err := conn.Receive(nil)
		if err != nil {
			failures++
			continue
		}

		if string(bufs[1]) != "payload" {
			t.Fatalf("unexpected message: %q", bufs[1])
		}
		t.Logf("recovered after %d failed read(s)", failures)
		return
	}

	t.Fatalf("no message received within 3s after %d failed reads",
		failures)
}
