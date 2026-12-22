package socks

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks/socks4"
	"github.com/sagernet/sing/protocol/socks/socks5"
)

type Version uint8

const (
	Version4 Version = iota
	Version4A
	Version5
)

func (v Version) String() string {
	switch v {
	case Version4:
		return "4"
	case Version4A:
		return "4a"
	case Version5:
		return "5"
	default:
		return "unknown"
	}
}

func ParseVersion(version string) (Version, error) {
	switch version {
	case "4":
		return Version4, nil
	case "4a":
		return Version4A, nil
	case "5":
		return Version5, nil
	}
	return 0, E.New("unknown socks version: ", version)
}

var _ N.Dialer = (*Client)(nil)

type Client struct {
	version          Version
	dialer           N.Dialer
	serverAddr       M.Socksaddr
	username         string
	password         string
	handshakeTimeout atomic.Int64
	preconnect       *preconnectPool
}

// warmReplyReadHook is a TEST SEAM, nil in production: it runs after a warm command's reply has been
// read and before the cancellation callback is stopped, which is the exact interleaving the
// independent review used to show that a cancelled hand-off could still deliver a closed connection.
var warmReplyReadHook func()

func NewClient(dialer N.Dialer, serverAddr M.Socksaddr, version Version, username string, password string) *Client {
	return &Client{
		version:    version,
		dialer:     dialer,
		serverAddr: serverAddr,
		username:   username,
		password:   password,
	}
}

// EnablePreconnect attaches an authenticated idle connection pool.
//
// It is only valid for SOCKS5 TCP CONNECT. The pool is opt-in: a caller that never
// invokes this keeps the previous behaviour exactly, including starting no
// goroutine and opening no extra socket.
//
// The pool must be closed by the owner, typically from the outbound's Close.
func (c *Client) EnablePreconnect(options PreconnectOptions) error {
	if err := options.Validate(); err != nil {
		return err
	}
	if c.version != Version5 {
		return E.New("socks: tcp_preconnect requires version 5, got ", c.version)
	}
	c.preconnect = newPreconnectPool(c, options)
	return nil
}

// Close stops the preconnect pool, if any.
func (c *Client) Close() error {
	if c.preconnect != nil {
		return c.preconnect.Close()
	}
	return nil
}

func NewClientFromURL(dialer N.Dialer, rawURL string) (*Client, error) {
	var client Client
	if !strings.Contains(rawURL, "://") {
		rawURL = "socks://" + rawURL
	}
	proxyURL, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	client.dialer = dialer
	client.serverAddr = M.ParseSocksaddr(proxyURL.Host)
	switch proxyURL.Scheme {
	case "socks4":
		client.version = Version4
	case "socks4a":
		client.version = Version4A
	case "socks", "socks5", "":
		client.version = Version5
	default:
		return nil, E.New("socks: unknown scheme: ", proxyURL.Scheme)
	}
	if proxyURL.User != nil {
		if client.version == Version5 {
			client.username = proxyURL.User.Username()
			client.password, _ = proxyURL.User.Password()
		} else {
			client.username = proxyURL.User.String()
		}
	}
	return &client, nil
}

func (c *Client) SetHandshakeTimeout(timeout time.Duration) {
	c.handshakeTimeout.Store(int64(timeout))
}

func (c *Client) getHandshakeTimeout() time.Duration {
	return time.Duration(c.handshakeTimeout.Load())
}

func (c *Client) DialContext(ctx context.Context, network string, address M.Socksaddr) (result net.Conn, err error) {
	network = N.NetworkName(network)
	var command byte
	switch network {
	case N.NetworkTCP:
		command = socks4.CommandConnect
	case N.NetworkUDP:
		if c.version != Version5 {
			return nil, E.New("socks4: udp unsupported")
		}
		command = socks5.CommandUDPAssociate
	default:
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
	// A SOCKS5 UDP association is one logical operation made of two dials: the
	// TCP control connection and the UDP relay connection. If the dialer opts
	// into the association extension, give both dials (and any nested dial
	// they perform) one shared scope. On success that scope is owned by the
	// returned packet connection until Close; on every failure path below it
	// is released when this method returns. CONNECT and the other commands do
	// not begin an association.
	var associationRelease func()
	if command == socks5.CommandUDPAssociate {
		if associationDialer, isAssociationDialer := common.Cast[AssociationDialer](c.dialer); isAssociationDialer {
			associationContext, release, associationErr := associationDialer.BeginAssociation(ctx)
			if associationErr != nil {
				return nil, associationErr
			}
			if associationContext != nil {
				ctx = associationContext
			}
			associationRelease = release
		}
	}
	if associationRelease != nil {
		defer func() {
			if associationRelease != nil {
				associationRelease()
			}
		}()
	}
	// A warm, already-authenticated connection moves greeting and authentication off
	// this request's critical path. It is used ONLY for a TCP CONNECT: every other
	// command (UDP ASSOCIATE, BIND) keeps the cold path, because the pool is defined
	// for TCP CONNECT alone.
	//
	// A warm connection can be stale - the proxy's idle timeout, a NAT rebind, a
	// server reset - so a failure BEFORE the command is accepted falls back to
	// exactly one cold attempt. A warm failure must never become a user-visible
	// failure when a cold connection would have worked.
	if c.preconnect != nil && command == socks5.CommandConnect {
		if warm := c.preconnect.acquire(); warm != nil {
			// The warm connection already completed greeting and authentication, so the cold path's
			// handshake budget does not cover the command round-trip. Bound it with the SAME budget
			// AND the caller's own cancellation: closing the warm conn is what unblocks the reply
			// read, so a proxy that reads CONNECT and stays silent cannot hold the caller past either
			// deadline. (A read deadline alone would ignore ctx and could not be cleared safely once
			// the connection is handed off as a tunnel.)
			warmContext := ctx
			cancelWarm := context.CancelFunc(func() {})
			if handshakeTimeout := c.getHandshakeTimeout(); handshakeTimeout > 0 {
				warmContext, cancelWarm = context.WithTimeout(ctx, handshakeTimeout)
			}
			stopWarm := context.AfterFunc(warmContext, func() {
				_ = warm.conn.Close()
			})
			warmResult, warmErr := c.preconnect.commandOnWarm(warm, command, address)
			// The hook is a test seam: it runs exactly where the review's overlay test needed to
			// interleave a cancellation with an already-buffered success reply.
			if warmReplyReadHook != nil {
				warmReplyReadHook()
			}
			stopped := stopWarm()
			cancelWarm()
			if warmErr == nil {
				if stopped {
					return warmResult, nil
				}
				// The cancellation callback ran before it could be stopped, so it already closed the
				// connection. Handing that dead conn to the caller would surface the failure at the
				// first business read instead of here.
				if warmResult != nil {
					_ = warmResult.Close()
				}
				if contextError := ctx.Err(); contextError != nil {
					return nil, contextError
				}
				// The configured budget expired as the reply arrived: stale warm, one cold fallback.
			}
			// The caller's own cancellation is terminal: do not start a cold dial for a request
			// nobody is waiting for. A warm connection that merely failed (stale, reset, slow) still
			// falls back to exactly one cold attempt.
			if contextError := ctx.Err(); contextError != nil {
				return nil, contextError
			}
		}
	}
	tcpConn, err := c.dialer.DialContext(ctx, N.NetworkTCP, c.serverAddr)
	if err != nil {
		return nil, err
	}
	if handshakeTimeout := c.getHandshakeTimeout(); handshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, handshakeTimeout)
		defer cancel()
	}
	if ctx.Done() != nil {
		handshakeConn := tcpConn
		stopContext := context.AfterFunc(ctx, func() {
			_ = handshakeConn.Close()
		})
		defer func() {
			if !stopContext() {
				common.Close(result)
				result = nil
				// Preserve a typed cause from an optional association scope
				// (for example an interrupted setup) instead of flattening it
				// to context.Canceled. Ordinary timeout/cancellation still
				// replaces the follow-up socket error with the context error,
				// as before; a genuine earlier dial error must not be replaced
				// merely because closing the socket invalidated the scope.
				cause := context.Cause(ctx)
				if err == nil || errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					err = cause
				}
			}
		}()
	}
	if c.version == Version4 && address.IsDomain() {
		var tcpAddr *net.TCPAddr
		tcpAddr, err = net.ResolveTCPAddr(network, address.String())
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		address = M.SocksaddrFromNet(tcpAddr)
	}
	switch c.version {
	case Version4, Version4A:
		_, err = ClientHandshake4(tcpConn, command, address, c.username)
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		return tcpConn, nil
	case Version5:
		var response socks5.Response
		response, err = ClientHandshake5(tcpConn, command, address, c.username, c.password)
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		if command == socks5.CommandConnect {
			return tcpConn, nil
		}
		if response.Bind.Addr.IsUnspecified() {
			response.Bind.Addr = c.serverAddr.Addr
			response.Bind.Fqdn = c.serverAddr.Fqdn
		}
		var udpConn net.Conn
		udpConn, err = c.dialer.DialContext(ctx, N.NetworkUDP, response.Bind)
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		packetConn := NewAssociatePacketConn(udpConn, address, tcpConn)
		if associationRelease != nil {
			packetConn.associationRelease = associationRelease
			associationRelease = nil
		}
		return packetConn, nil
	}
	_ = tcpConn.Close()
	return nil, os.ErrInvalid
}

func (c *Client) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	conn, err := c.DialContext(ctx, N.NetworkUDP, destination)
	if err != nil {
		return nil, err
	}
	return conn.(*AssociatePacketConn), nil
}

func (c *Client) BindContext(ctx context.Context, address M.Socksaddr) (result net.Conn, err error) {
	tcpConn, err := c.dialer.DialContext(ctx, N.NetworkTCP, c.serverAddr)
	if err != nil {
		return nil, err
	}
	if handshakeTimeout := c.getHandshakeTimeout(); handshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, handshakeTimeout)
		defer cancel()
	}
	if ctx.Done() != nil {
		handshakeConn := tcpConn
		stopContext := context.AfterFunc(ctx, func() {
			_ = handshakeConn.Close()
		})
		defer func() {
			if !stopContext() {
				common.Close(result)
				result = nil
				err = ctx.Err()
			}
		}()
	}
	switch c.version {
	case Version4, Version4A:
		_, err = ClientHandshake4(tcpConn, socks4.CommandBind, address, c.username)
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		return tcpConn, nil
	case Version5:
		_, err = ClientHandshake5(tcpConn, socks5.CommandBind, address, c.username, c.password)
		if err != nil {
			tcpConn.Close()
			return nil, err
		}
		return tcpConn, nil
	}
	_ = tcpConn.Close()
	return nil, os.ErrInvalid
}
