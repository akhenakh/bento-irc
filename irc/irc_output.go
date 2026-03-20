package irc

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"

	"github.com/fluffle/goirc/client"
	"github.com/warpstreamlabs/bento/public/service"
)

func ircOutputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Network").
		Summary("Write messages to an IRC channel.").
		Fields(
			service.NewBoolField("reuse_connection").
				Description("Reuse an existing IRC connection established by the IRC input. When enabled, server, nickname, nickserv, channel, and tls can be omitted.").
				Default(false),
			service.NewStringField("server").
				Description("The IRC server to connect to. Ignored if reuse_connection is true.").
				Optional(),
			service.NewStringField("nickname").
				Description("The nickname to use. Ignored if reuse_connection is true.").
				Optional(),
			service.NewStringField("nickserv").
				Description("The NickServ password to identify with (optional).").
				Optional().
				Secret(),
			service.NewStringField("channel").
				Description("The default IRC channel to join and send messages to. Automatically inherited from input if empty and reuse_connection is true.").
				Optional(),
			service.NewTLSToggledField("tls").
				Description("Whether to use TLS when connecting to the IRC server. Ignored if reuse_connection is true."),
		)
}

func init() {
	err := service.RegisterOutput("irc", ircOutputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Output, int, error) {
			w, err := newIRCOutput(conf, mgr.Logger())
			return w, 1, err
		})
	if err != nil {
		panic(err)
	}
}

type ircOutput struct {
	log *service.Logger

	reuseConnection bool
	server          string
	nickname        string
	nickserv        string
	channel         string
	tlsEnabled      bool
	tlsConf         *tls.Config

	manager *ircConnectionManager
	conn    *client.Conn
}

type ircOutputMessage struct {
	Target string `json:"target"`
	Text   string `json:"text"`
}

func newIRCOutput(conf *service.ParsedConfig, log *service.Logger) (*ircOutput, error) {
	o := &ircOutput{
		log: log,
	}

	var err error
	if o.reuseConnection, err = conf.FieldBool("reuse_connection"); err != nil {
		return nil, err
	}

	if conf.Contains("server") {
		o.server, _ = conf.FieldString("server")
	}
	if conf.Contains("nickname") {
		o.nickname, _ = conf.FieldString("nickname")
	}
	if conf.Contains("nickserv") {
		o.nickserv, _ = conf.FieldString("nickserv")
	}
	if conf.Contains("channel") {
		o.channel, _ = conf.FieldString("channel")
	}
	if o.tlsConf, o.tlsEnabled, err = conf.FieldTLSToggled("tls"); err != nil {
		return nil, err
	}

	if !o.reuseConnection && (o.server == "" || o.nickname == "") {
		return nil, fmt.Errorf("server and nickname are required when reuse_connection is false")
	}

	if o.reuseConnection {
		o.manager = sharedIRC
	} else {
		o.manager = newIRCConnectionManager()
	}

	o.manager.addRef()
	return o, nil
}

func (o *ircOutput) Connect(ctx context.Context) error {
	if o.conn != nil && o.conn.Connected() {
		return nil
	}

	var cfg *client.Config
	if !o.reuseConnection {
		cfg = client.NewConfig(o.nickname)
		cfg.Server = o.server

		// Apply TLS configuration
		if o.tlsEnabled {
			cfg.SSL = true
			cfg.SSLConfig = o.tlsConf
		}
	}

	conn, defaultChan, err := o.manager.Connect(ctx, cfg, o.channel, o.nickserv)
	if err != nil {
		return err
	}

	o.conn = conn
	if o.channel == "" {
		o.channel = defaultChan
	}

	return nil
}

func (o *ircOutput) Write(ctx context.Context, msg *service.Message) error {
	if o.conn == nil || !o.conn.Connected() {
		return service.ErrNotConnected
	}

	rawContent, err := msg.AsBytes()
	if err != nil {
		return err
	}

	target := o.channel
	text := string(rawContent)

	var parsedMsg ircOutputMessage
	if err := json.Unmarshal(rawContent, &parsedMsg); err == nil && parsedMsg.Text != "" {
		if parsedMsg.Target != "" {
			target = parsedMsg.Target
		}
		text = parsedMsg.Text
	}

	if target == "" {
		o.log.Errorf("Failed to send IRC message: no target channel defined")
		return nil
	}

	o.conn.Privmsg(target, text)
	return nil
}

func (o *ircOutput) Close(ctx context.Context) error {
	o.manager.removeRef()
	o.conn = nil
	return nil
}
