package socks

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/varbin"
	"github.com/sagernet/sing/protocol/socks/socks5"
)

// PreconnectOptions configures the authenticated idle connection pool.
//
// The pool exists to move SOCKS5 TCP setup and authentication off the critical path
// of a user request. With it enabled, connections are dialled and authenticated
// ahead of time and parked in the state "greeting done, credentials accepted,
// waiting for a command". A user flow then takes one and issues only its CONNECT.
//
// Zero value / nil means DISABLED. A disabled pool starts no goroutine, dials
// nothing, holds no socket and does not alter the handshake in any way.
type PreconnectOptions struct {
	// MinIdle is the number of authenticated connections the pool tries to keep
	// parked. The pool refills towards this value, never towards MaxIdle.
	MinIdle int
	// MaxIdle bounds the number of parked connections, including those still being
	// established. Without it a burst of refills could exceed the intended pool.
	MaxIdle int
	// IdleTimeout closes a parked connection that has waited this long. It is the
	// pool's only health mechanism: no ping is ever written and no read is issued,
	// because after authentication the next frame MUST be a command request. The pool
	// enforces it from its own loop, not only when a later request takes a connection,
	// and replaces the expired connection to keep MinIdle parked.
	IdleTimeout time.Duration
}

func (o PreconnectOptions) enabled() bool {
	return o.MinIdle > 0 || o.MaxIdle > 0 || o.IdleTimeout > 0
}

// Validate reports configuration errors. It is exported so the config layer can
// reject a bad pool at `check` time instead of silently ignoring it.
func (o PreconnectOptions) Validate() error {
	if !o.enabled() {
		return nil
	}
	if o.MinIdle < 0 {
		return E.New("socks: tcp_preconnect min_idle must not be negative: ", o.MinIdle)
	}
	if o.MaxIdle <= 0 {
		return E.New("socks: tcp_preconnect max_idle must be positive: ", o.MaxIdle)
	}
	if o.MinIdle > o.MaxIdle {
		return E.New("socks: tcp_preconnect min_idle (", o.MinIdle,
			") must not exceed max_idle (", o.MaxIdle, ")")
	}
	if o.IdleTimeout <= 0 {
		return E.New("socks: tcp_preconnect idle_timeout must be positive: ", o.IdleTimeout)
	}
	return nil
}

// authenticatedConn is a SOCKS5 connection that has completed negotiation and
// authentication and is parked before its command.
//
// It is SINGLE-USE. Once handed to ClientCommand5 the connection has become a
// tunnel and must never be returned to the pool: a SOCKS5 connection carries
// exactly one command.
type authenticatedConn struct {
	conn   net.Conn
	reader *bufio.Reader
	idleAt time.Time
}

// preconnectPool maintains a small set of authenticated idle SOCKS5 connections.
//
// Lifecycle: created disabled or enabled, started lazily on first use, and stopped
// by Close. Close cancels the refill loop and closes every parked connection, so a
// sing-box reload cannot leave goroutines or sockets behind.
type preconnectPool struct {
	client  *Client
	options PreconnectOptions

	mu      sync.Mutex
	idle    []*authenticatedConn
	closed  bool
	pending int // connections being established, counted against MaxIdle

	startOnce sync.Once
	cancel    context.CancelFunc
	done      chan struct{}
	refill    chan struct{}

	// dial is separated for tests. It must go through the caller's dialer, so every
	// existing DialerOptions (bind_interface, routing_mark, netns, timeouts, detour,
	// socket control, interface selection) apply to pool connections exactly as they
	// do to a cold one.
	dial func(ctx context.Context) (*authenticatedConn, error)
}

const (
	// DefaultPreconnectMinIdle and friends are the conservative defaults used when
	// the operator enables the pool but omits parameters.
	DefaultPreconnectMinIdle     = 2
	DefaultPreconnectMaxIdle     = 4
	DefaultPreconnectIdleTimeout = 20 * time.Second

	// preconnectBackoffMin/Max bound the refill retry delay. Without a bound a
	// residential proxy that is down or rejecting credentials would be retried in a
	// tight loop: log storm, TCP flood, auth flood.
	preconnectBackoffMin = 500 * time.Millisecond
	preconnectBackoffMax = 30 * time.Second

	// preconnectAuthTimeout bounds greeting/authentication after the TCP dial when no
	// Client handshake timeout is configured. Without any bound a proxy that accepts
	// the socket and stays silent would pin the single refill loop and its pending
	// slot forever.
	preconnectAuthTimeout = 30 * time.Second

	// preconnectCloseWait bounds Close's wait for the refill loop. The loop is
	// cancelled through its context and never blocks on a dial itself, so this is a
	// safety net for an unexpected scheduler stall, not the normal exit path.
	preconnectCloseWait = time.Second
)

func newPreconnectPool(client *Client, options PreconnectOptions) *preconnectPool {
	pool := &preconnectPool{
		client:  client,
		options: options,
		done:    make(chan struct{}),
		refill:  make(chan struct{}, 1),
	}
	pool.dial = pool.dialAndAuthenticate
	return pool
}

// dialAndAuthenticate opens a connection through the client's own dialer and takes
// it exactly as far as "authenticated", stopping before any command.
func (p *preconnectPool) dialAndAuthenticate(ctx context.Context) (*authenticatedConn, error) {
	tcpConn, err := p.client.dialer.DialContext(ctx, N.NetworkTCP, p.client.serverAddr)
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		tcpConn.Close()
		return nil, err
	}
	authTimeout := p.client.getHandshakeTimeout()
	if authTimeout <= 0 {
		authTimeout = preconnectAuthTimeout
	}
	authCtx, cancelAuth := context.WithTimeout(ctx, authTimeout)
	defer cancelAuth()
	stopAuth := context.AfterFunc(authCtx, func() {
		_ = tcpConn.Close()
	})
	reader := bufio.NewReader(tcpConn)
	if err = ClientNegotiate5(tcpConn, varbin.StubReader(reader), p.client.username, p.client.password); err != nil {
		stopAuth()
		tcpConn.Close()
		return nil, err
	}
	if !stopAuth() {
		// The callback won the handoff and owns closing the socket; it may already
		// have closed it. Report the cancellation/timeout instead of parking (or
		// returning) a connection that is no longer safe to use.
		tcpConn.Close()
		return nil, authCtx.Err()
	}
	// Any deadline the dialer or context imposed must not leak into the parked
	// state, or an idle connection would be killed by a timer set for a request
	// that has long since finished. The pool manages lifetime through IdleTimeout.
	if err = tcpConn.SetDeadline(time.Time{}); err != nil {
		tcpConn.Close()
		return nil, err
	}
	return &authenticatedConn{conn: tcpConn, reader: reader, idleAt: time.Now()}, nil
}

// take returns a parked connection, or nil when none is available.
//
// It NEVER blocks and never waits for a refill: a caller with no warm connection
// must fall back to the cold path immediately, so an empty pool can never become a
// latency source. It also discards connections whose idle lifetime has expired.
func (p *preconnectPool) take() *authenticatedConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	now := time.Now()
	expired := false
	for len(p.idle) > 0 {
		candidate := p.idle[len(p.idle)-1]
		p.idle = p.idle[:len(p.idle)-1]
		if now.Sub(candidate.idleAt) >= p.options.IdleTimeout {
			// Expired: close it rather than hand a stale socket to a caller.
			candidate.conn.Close()
			expired = true
			continue
		}
		p.requestRefillLocked()
		return candidate
	}
	if expired {
		// Every parked connection was dropped. Wake the loop so MinIdle is restored
		// even when the caller immediately falls back to the cold path.
		p.requestRefillLocked()
	}
	return nil
}

// put returns a connection to the pool.
//
// It exists only for connections that did NOT reach a command, i.e. a refill that
// finished after the pool was closed. A connection that has carried a command must
// never be passed here.
func (p *preconnectPool) put(conn *authenticatedConn) {
	p.mu.Lock()
	if p.closed || len(p.idle) >= p.options.MaxIdle {
		p.mu.Unlock()
		conn.conn.Close()
		return
	}
	p.idle = append(p.idle, conn)
	p.mu.Unlock()
}

// discard closes a connection that must not be reused.
func (p *preconnectPool) discard(conn *authenticatedConn) {
	if conn != nil {
		conn.conn.Close()
	}
}

// start launches the refill loop once. Calling it more than once is safe, and a
// closed pool never publishes a loop: the closed check and the registration of the
// cancel function happen under the same lock Close uses.
func (p *preconnectPool) start() {
	p.mu.Lock()
	if p.closed || p.cancel != nil {
		p.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.startOnce.Do(func() {
		go p.loop(ctx)
	})
	p.mu.Unlock()
}

// Close stops the pool and closes every parked connection. It is idempotent.
func (p *preconnectPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	parked := p.idle
	p.idle = nil
	p.pending = 0
	cancel := p.cancel
	p.mu.Unlock()

	if cancel != nil {
		cancel()
		timer := time.NewTimer(preconnectCloseWait)
		select {
		case <-p.done:
		case <-timer.C:
		}
		timer.Stop()
	}
	for _, conn := range parked {
		conn.conn.Close()
	}
	return nil
}

// requestRefillLocked nudges the loop. Must be called with the lock held.
func (p *preconnectPool) requestRefillLocked() {
	select {
	case p.refill <- struct{}{}:
	default:
	}
}

// loop maintains MinIdle authenticated connections until the context is cancelled.
func (p *preconnectPool) loop(ctx context.Context) {
	defer close(p.done)
	// Refill once immediately so the pool is warm without waiting for a consumer.
	p.requestRefillLocked()
	backoff := preconnectBackoffMin
	var timer *time.Timer
	var timerC <-chan time.Time
	var idleTimer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()
	for {
		// Idle expiry is part of the pool's own lifecycle, not something a consumer
		// has to trigger. Arm one timer for the earliest parked connection and prune
		// before deciding whether a refill is needed.
		if idleTimer != nil {
			idleTimer.Stop()
			idleTimer = nil
		}
		p.expireIdle()
		var idleC <-chan time.Time
		if next, ok := p.nextIdleExpiry(); ok {
			delay := time.Until(next)
			if delay < 0 {
				delay = 0
			}
			idleTimer = time.NewTimer(delay)
			idleC = idleTimer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-p.refill:
		case <-timerC:
			timerC = nil
		case <-idleC:
		}
		p.expireIdle()
		for p.needsRefill(ctx) {
			conn, err := p.dialForLoop(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				// Bounded backoff: a proxy that is down, refusing credentials or
				// unreachable must not be retried in a tight loop.
				p.releasePending()
				if timer == nil {
					timer = time.NewTimer(backoff)
				} else {
					timer.Reset(backoff)
				}
				timerC = timer.C
				backoff *= 2
				if backoff > preconnectBackoffMax {
					backoff = preconnectBackoffMax
				}
				break
			}
			backoff = preconnectBackoffMin
			p.releasePending()
			p.put(conn)
			p.expireIdle()
		}
	}
}

// expireIdle removes and closes every parked connection whose IdleTimeout has
// elapsed. Closing is done after releasing the lock so a slow Close cannot stall
// take/put, and an expired connection is removed before Close is called so it can
// never be handed out concurrently.
func (p *preconnectPool) expireIdle() {
	now := time.Now()
	var expired []*authenticatedConn
	p.mu.Lock()
	kept := make([]*authenticatedConn, 0, len(p.idle))
	for _, conn := range p.idle {
		if now.Sub(conn.idleAt) >= p.options.IdleTimeout {
			expired = append(expired, conn)
		} else {
			kept = append(kept, conn)
		}
	}
	p.idle = kept
	p.mu.Unlock()
	for _, conn := range expired {
		conn.conn.Close()
	}
}

// nextIdleExpiry reports the earliest time at which expireIdle has work to do.
func (p *preconnectPool) nextIdleExpiry() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle) == 0 {
		return time.Time{}, false
	}
	earliest := p.idle[0].idleAt
	for _, conn := range p.idle[1:] {
		if conn.idleAt.Before(earliest) {
			earliest = conn.idleAt
		}
	}
	return earliest.Add(p.options.IdleTimeout), true
}

type preconnectDialResult struct {
	conn *authenticatedConn
	err  error
}

// dialForLoop runs one refill dial without letting the loop - or Close - depend on
// the dialer returning promptly after its context is cancelled. A dialer that
// ignores cancellation is still possible, and Close must remain bounded; the
// goroutine that owns the dial then owns the cleanup of whatever socket it
// eventually produces after the pool was closed.
func (p *preconnectPool) dialForLoop(ctx context.Context) (*authenticatedConn, error) {
	result := make(chan preconnectDialResult)
	go func() {
		conn, err := p.dial(ctx)
		if err != nil {
			select {
			case result <- preconnectDialResult{err: err}:
			case <-ctx.Done():
			}
			return
		}
		select {
		case result <- preconnectDialResult{conn: conn}:
		case <-ctx.Done():
			if conn != nil {
				p.discard(conn)
			}
		}
	}()
	select {
	case dialResult := <-result:
		if dialResult.err != nil {
			return nil, dialResult.err
		}
		if ctx.Err() != nil {
			p.discard(dialResult.conn)
			return nil, ctx.Err()
		}
		return dialResult.conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// needsRefill reports whether another connection should be established, reserving a
// slot against MaxIdle so concurrent refills cannot exceed it.
func (p *preconnectPool) needsRefill(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	if len(p.idle)+p.pending >= p.options.MaxIdle {
		return false
	}
	if len(p.idle)+p.pending >= p.options.MinIdle {
		return false
	}
	p.pending++
	return true
}

func (p *preconnectPool) releasePending() {
	p.mu.Lock()
	if p.pending > 0 {
		p.pending--
	}
	p.mu.Unlock()
}

// acquire returns an authenticated connection for a TCP CONNECT, or nil to signal
// that the caller must use the cold path.
func (p *preconnectPool) acquire() *authenticatedConn {
	if p == nil {
		return nil
	}
	p.start()
	return p.take()
}

// idleCount reports the number of parked connections. Test-only helper.
func (p *preconnectPool) idleCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// commandOnWarm issues the command on an authenticated connection, reporting
// whether the caller should fall back to a cold connection.
//
// A warm connection can be stale for many reasons - the proxy's idle timeout, a NAT
// rebind, a server reset, a broken path - so a failure BEFORE the command is
// accepted closes the connection and asks for exactly one cold retry.
//
// Hand-off contract, which the caller implements and this function's return value drives.
//
// The cancellation callback fires for two different triggers, and the caller distinguishes them by
// checking its OWN context after the callback is stopped:
//
//   - stopWarm() returns true: the reply was read and the callback was stopped in time. Hand off the
//     live connection, and never retry after a live hand-off.
//   - stopWarm() returns false: the callback has fired or is still running, so the warm connection is
//     being closed (the caller also closes the returned result before dropping it), even if a successful
//     reply was already buffered. Check the original caller context:
//   - cancelled -> do not hand off and do NOT retry (nobody is waiting for the request);
//   - still valid (the derived handshake budget expired) -> treat the warm connection as stale and
//     fall back to exactly ONE cold attempt, accepting the duplicate CONNECT the proxy has already
//     seen.
//
// A failure BEFORE the command is accepted (stale, reset, rejected) closes the connection and asks for
// exactly one cold retry for the same reason. A failure AFTER a successful hand-off is never retried,
// because the tunnel is live and retrying would duplicate the command.
func (p *preconnectPool) commandOnWarm(warm *authenticatedConn, command byte, destination M.Socksaddr) (net.Conn, error) {
	response, err := ClientCommand5(warm.conn, varbin.StubReader(warm.reader), command, destination)
	if err != nil {
		p.discard(warm)
		return nil, err
	}
	if response.ReplyCode != socks5.ReplyCodeSuccess {
		p.discard(warm)
		return nil, E.New("socks5: request rejected, code=", response.ReplyCode)
	}
	// The reader may already hold the first bytes the proxy sent after the reply;
	// they belong to the tunnel, so hand the caller the same reader.
	return &warmConn{Conn: warm.conn, reader: warm.reader}, nil
}

// warmConn carries the buffered reader alongside the connection so bytes already
// read past the SOCKS reply are not lost. This mirrors what the cold path does
// with the reader it creates during the handshake.
type warmConn struct {
	net.Conn
	reader io.Reader
}

func (c *warmConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// --- Accessors used by sing-box's configuration tests ------------------------
//
// These exist so the configuration layer can assert the EFFECTIVE pool parameters
// after defaults are applied, and that constructing an outbound does not start the
// loop. They are read-only and add no behaviour.

// PreconnectPoolForTest reports the client's pool, or nil when none is configured.
func (c *Client) PreconnectPoolForTest() *preconnectPool {
	return c.preconnect
}

// MinIdleForTest reports the effective MinIdle.
func (p *preconnectPool) MinIdleForTest() int { return p.options.MinIdle }

// MaxIdleForTest reports the effective MaxIdle.
func (p *preconnectPool) MaxIdleForTest() int { return p.options.MaxIdle }

// IdleTimeoutForTest reports the effective IdleTimeout.
func (p *preconnectPool) IdleTimeoutForTest() time.Duration { return p.options.IdleTimeout }

// StartedForTest reports whether the refill loop has been started.
func (p *preconnectPool) StartedForTest() bool {
	select {
	case <-p.done:
		// Already finished: it must have been started (and closed).
		return true
	default:
	}
	p.mu.Lock()
	cancel := p.cancel
	p.mu.Unlock()
	return cancel != nil
}
