package irc

import (
	"context"
	"fmt"
	"sync"

	"github.com/fluffle/goirc/client"
)

// ircConnectionManager handles the lifecycle of a goirc connection.
// It safely manages concurrent connection attempts, reconnections, and teardowns.
type ircConnectionManager struct {
	mu       sync.Mutex
	refs     int
	conn     *client.Conn
	cfg      *client.Config
	channel  string
	nickserv string

	connecting bool
	ready      chan struct{}
}

func newIRCConnectionManager() *ircConnectionManager {
	return &ircConnectionManager{}
}

var sharedIRC = newIRCConnectionManager()

func (m *ircConnectionManager) addRef() {
	m.mu.Lock()
	m.refs++
	m.mu.Unlock()
}

func (m *ircConnectionManager) removeRef() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refs > 0 {
		m.refs--
		if m.refs == 0 && m.conn != nil {
			m.conn.Quit("Bento shutting down")
			m.conn = nil
			m.cfg = nil // reset config so it can be re-initialized cleanly
		}
	}
}

// Connect ensures the underlying IRC connection is established.
// It handles reconnections automatically if the connection was previously dropped.
func (m *ircConnectionManager) Connect(ctx context.Context, cfg *client.Config, channel, nickserv string) (*client.Conn, string, error) {
	m.mu.Lock()

	// 1. Initialize configuration if provided
	if cfg != nil && m.cfg == nil {
		m.cfg = cfg
		m.channel = channel
		m.nickserv = nickserv
	}

	if m.cfg == nil {
		m.mu.Unlock()
		return nil, "", fmt.Errorf("shared IRC connection not yet configured by an input")
	}

	// 2. Create the client instance if it doesn't exist
	if m.conn == nil {
		m.conn = client.Client(m.cfg)

		m.conn.HandleFunc(client.CONNECTED, func(c *client.Conn, l *client.Line) {
			if m.nickserv != "" {
				c.Privmsg("NickServ", "IDENTIFY "+m.nickserv)
			}
			if m.channel != "" {
				c.Join(m.channel)
			}

			m.mu.Lock()
			if m.connecting {
				close(m.ready)
				m.connecting = false
			}
			m.mu.Unlock()
		})

		m.conn.HandleFunc(client.DISCONNECTED, func(c *client.Conn, l *client.Line) {
			m.mu.Lock()
			// If we drop mid-handshake, unblock any waiters to force a retry
			if m.connecting {
				close(m.ready)
				m.connecting = false
			}
			m.mu.Unlock()
		})
	}

	// 3. If fully connected and not currently dialing, return immediately
	if m.conn.Connected() && !m.connecting {
		m.mu.Unlock()
		return m.conn, m.channel, nil
	}

	// 4. If a connection attempt is already in progress by another component
	if m.connecting {
		ready := m.ready
		m.mu.Unlock()

		select {
		case <-ready:
			if !m.conn.Connected() {
				return nil, "", fmt.Errorf("IRC disconnected during shared connection attempt")
			}
			return m.conn, m.channel, nil
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}

	// 5. We are the elected goroutine to establish the connection
	m.connecting = true
	m.ready = make(chan struct{})
	myReady := m.ready
	m.mu.Unlock()

	if err := m.conn.ConnectContext(ctx); err != nil {
		m.mu.Lock()
		m.connecting = false
		close(myReady) // Unblock waiters so Benthos can safely retry
		m.mu.Unlock()
		return nil, "", fmt.Errorf("failed to dial IRC: %w", err)
	}

	// Wait for the IRC `CONNECTED` event (which happens after RPL_WELCOME 001)
	select {
	case <-myReady:
		if !m.conn.Connected() {
			return nil, "", fmt.Errorf("IRC disconnected during handshake")
		}
		return m.conn, m.channel, nil
	case <-ctx.Done():
		m.mu.Lock()
		m.connecting = false
		close(myReady)
		m.mu.Unlock()
		return nil, "", ctx.Err()
	}
}
