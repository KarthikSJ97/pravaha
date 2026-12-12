package cadence

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/client"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/transport/tchannel"
)

// DialConfig is the TChannel frontend address and client identity.
type DialConfig struct {
	Host       string
	Port       int
	ClientName string
	Domain     string
}

// Conn is a live YARPC dispatcher plus Cadence workflow service client.
type Conn struct {
	Dispatcher *yarpc.Dispatcher
	Service    workflowserviceclient.Interface
	Domain     string
}

func (c DialConfig) hostPort() (string, error) {
	host := strings.TrimSpace(c.Host)
	if host == "" {
		return "", fmt.Errorf("cadence host is required")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return "", fmt.Errorf("cadence port must be 1-65535, got %d", c.Port)
	}
	return net.JoinHostPort(host, strconv.Itoa(c.Port)), nil
}

func (c DialConfig) clientName() string {
	name := strings.TrimSpace(c.ClientName)
	if name == "" {
		return DefaultClientName
	}
	return name
}

func (c DialConfig) domain() string {
	d := strings.TrimSpace(c.Domain)
	if d == "" {
		return "pravaha"
	}
	return d
}

// HostPort formats host and port for TChannel (handles IPv6).
func HostPort(host string, port int) string {
	return net.JoinHostPort(strings.TrimSpace(host), strconv.Itoa(port))
}

// Dial starts a YARPC dispatcher to Cadence frontend. Close when finished.
func Dial(cfg DialConfig) (*Conn, error) {
	hostPort, err := cfg.hostPort()
	if err != nil {
		return nil, err
	}
	name := cfg.clientName()
	tchan, err := tchannel.NewChannelTransport(tchannel.ServiceName(name))
	if err != nil {
		return nil, fmt.Errorf("cadence tchannel: %w", err)
	}
	dispatcher := yarpc.NewDispatcher(yarpc.Config{
		Name: name,
		Outbounds: yarpc.Outbounds{
			FrontendService: {Unary: tchan.NewSingleOutbound(hostPort)},
		},
	})
	if err := dispatcher.Start(); err != nil {
		return nil, fmt.Errorf("cadence yarpc start: %w", err)
	}
	return &Conn{
		Dispatcher: dispatcher,
		Service:    workflowserviceclient.New(dispatcher.ClientConfig(FrontendService)),
		Domain:     cfg.domain(),
	}, nil
}

// Close stops the YARPC dispatcher.
func (c *Conn) Close() error {
	if c == nil || c.Dispatcher == nil {
		return nil
	}
	return c.Dispatcher.Stop()
}

// DomainClient is the high-level Cadence client for starting workflows (slice 3+).
func (c *Conn) DomainClient() client.Client {
	return client.NewClient(c.Service, c.Domain, &client.Options{})
}
