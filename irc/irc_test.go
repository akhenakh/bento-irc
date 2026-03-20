package irc

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/warpstreamlabs/bento/public/service"

	// Import pure components to register the 'mapping' processor
	_ "github.com/warpstreamlabs/bento/public/components/pure"
)

type mockIRCServer struct {
	listener   net.Listener
	connCounts int
	mu         sync.Mutex

	received chan string
	send     chan string
	done     chan struct{}
}

func startMockIRCServer(t *testing.T) *mockIRCServer {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	m := &mockIRCServer{
		listener: l,
		received: make(chan string, 10),
		send:     make(chan string, 10),
		done:     make(chan struct{}),
	}

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}

			m.mu.Lock()
			m.connCounts++
			m.mu.Unlock()

			go m.handleConn(conn)
		}
	}()

	return m
}

func (m *mockIRCServer) handleConn(conn net.Conn) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)

	// Accept naive handshake
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "USER") || strings.HasPrefix(line, "NICK") {
			_, _ = conn.Write([]byte(":mockserver 001 bento_bot :Welcome to the mock IRC server\r\n"))
			break
		}
	}

	go func() {
		for {
			select {
			case msg := <-m.send:
				_, _ = conn.Write([]byte(msg + "\r\n"))
			case <-m.done:
				return
			}
		}
	}()

	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "PRIVMSG") {
			m.received <- line
		}
	}
}

func (m *mockIRCServer) Close() {
	close(m.done)
	_ = m.listener.Close()
}

func TestIRCConnectionReuse(t *testing.T) {
	resetSharedState := func() {
		sharedIRC.mu.Lock()
		sharedIRC.conn = nil
		sharedIRC.refs = 0
		sharedIRC.cfg = nil
		sharedIRC.channel = ""
		sharedIRC.nickserv = ""
		sharedIRC.connecting = false
		sharedIRC.ready = nil
		sharedIRC.mu.Unlock()
	}
	resetSharedState()
	t.Cleanup(resetSharedState)

	srv := startMockIRCServer(t)
	defer srv.Close()

	builder := service.NewStreamBuilder()

	inputYAML := fmt.Sprintf(`
irc:
  server: "%s"
  nickname: "bento_bot"
  channel: "#bento-in"
`, srv.listener.Addr().String())
	err := builder.AddInputYAML(inputYAML)
	require.NoError(t, err)

	err = builder.AddProcessorYAML(`
mapping: |
  root = this
  root.target = "#bento-out"
  root.text = this.text + " (processed by Bento)"
`)
	require.NoError(t, err)

	outputYAML := `
irc:
  reuse_connection: true
`
	err = builder.AddOutputYAML(outputYAML)
	require.NoError(t, err)

	stream, err := builder.Build()
	require.NoError(t, err)

	go func() {
		_ = stream.Run(context.Background())
	}()

	// Allow Benthos to dial
	time.Sleep(200 * time.Millisecond)
	srv.send <- ":remoteuser!user@host PRIVMSG #bento-in :Hello from IRC"

	select {
	case received := <-srv.received:
		require.Contains(t, received, "PRIVMSG #bento-out")
		require.Contains(t, received, "Hello from IRC (processed by Bento)")
	case <-time.After(5 * time.Second):
		t.Fatal("Timed out waiting for message to traverse the Bento pipeline")
	}

	// Verify Connection Reuse (Only exactly 1 TCP dial should have hit the mock server)
	srv.mu.Lock()
	conns := srv.connCounts
	srv.mu.Unlock()
	require.Equal(t, 1, conns, "Expected exactly 1 TCP connection due to connection reuse")

	err = stream.StopWithin(5 * time.Second)
	require.NoError(t, err)
}
