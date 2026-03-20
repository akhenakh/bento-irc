package irc

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"time"

	"github.com/fluffle/goirc/client"
	"github.com/warpstreamlabs/bento/public/service"
)

func ircInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Network").
		Summary("Read messages from an IRC channel.").
		Fields(
			service.NewStringField("server").
				Description("The IRC server to connect to (e.g. irc.libera.chat:6697).").
				Example("irc.libera.chat:6697"),
			service.NewStringField("nickname").
				Description("The nickname to use."),
			service.NewStringField("nickserv").
				Description("The NickServ password to identify with (optional).").
				Optional().
				Secret(),
			service.NewStringField("channel").
				Description("The IRC channel to join and read messages from.").
				Example("#bento"),
			service.NewTLSToggledField("tls").
				Description("Whether to use TLS when connecting to the IRC server."),
		)
}

func init() {
	err := service.RegisterInput("irc", ircInputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			i, err := newIRCInput(conf, mgr.Logger())
			if err != nil {
				return nil, err
			}
			return service.AutoRetryNacks(i), nil
		})
	if err != nil {
		panic(err)
	}
}

type ircInput struct {
	log *service.Logger

	server     string
	nickname   string
	nickserv   string
	channel    string
	tlsEnabled bool
	tlsConf    *tls.Config

	conn         *client.Conn
	msgChan      chan *client.Line
	handlerAdded bool
}

func newIRCInput(conf *service.ParsedConfig, log *service.Logger) (*ircInput, error) {
	i := &ircInput{
		log:     log,
		msgChan: make(chan *client.Line, 1000),
	}

	var err error
	if i.server, err = conf.FieldString("server"); err != nil {
		return nil, err
	}
	if i.nickname, err = conf.FieldString("nickname"); err != nil {
		return nil, err
	}
	if conf.Contains("nickserv") {
		i.nickserv, _ = conf.FieldString("nickserv")
	}
	if i.channel, err = conf.FieldString("channel"); err != nil {
		return nil, err
	}
	if i.tlsConf, i.tlsEnabled, err = conf.FieldTLSToggled("tls"); err != nil {
		return nil, err
	}

	// Tie this component instance to the global connection pool
	sharedIRC.addRef()

	return i, nil
}

func (i *ircInput) Connect(ctx context.Context) error {
	if i.conn != nil && i.conn.Connected() {
		return nil
	}

	cfg := client.NewConfig(i.nickname)
	cfg.Server = i.server

	// Apply TLS Configuration
	if i.tlsEnabled {
		cfg.SSL = true
		cfg.SSLConfig = i.tlsConf
	}

	conn, _, err := sharedIRC.Connect(ctx, cfg, i.channel, i.nickserv)
	if err != nil {
		return err
	}

	i.conn = conn

	if !i.handlerAdded {
		i.conn.HandleBG(client.PRIVMSG, client.HandlerFunc(func(c *client.Conn, l *client.Line) {
			if l.Target() == i.channel {
				select {
				case i.msgChan <- l.Copy():
				default:
					i.log.Warnf("IRC input buffer full, dropping message")
				}
			}
		}))

		i.conn.HandleFunc(client.DISCONNECTED, func(c *client.Conn, l *client.Line) {
			select {
			case i.msgChan <- nil:
			default:
			}
		})

		i.handlerAdded = true
	}

	return nil
}

func (i *ircInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	if i.conn == nil || !i.conn.Connected() {
		return nil, nil, service.ErrNotConnected
	}

	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case line := <-i.msgChan:
		if line == nil {
			return nil, nil, service.ErrNotConnected
		}

		payload := map[string]interface{}{
			"target": line.Target(),
			"nick":   line.Nick,
			"text":   line.Text(),
			"time":   line.Time.Format(time.RFC3339),
		}

		b, err := json.Marshal(payload)
		if err != nil {
			return nil, nil, err
		}

		return service.NewMessage(b), func(context.Context, error) error { return nil }, nil
	}
}

func (i *ircInput) Close(ctx context.Context) error {
	sharedIRC.removeRef()
	return nil
}
