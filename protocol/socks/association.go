package socks

import "context"

// AssociationDialer is the optional extension implemented by a dialer that can
// pin its upstream path for one logical association. It is deliberately kept
// local to the SOCKS package: network.Dialer keeps its existing method set.
//
// A SOCKS5 UDP ASSOCIATE opens a TCP control connection and then a UDP relay
// connection through the same dialer. BeginAssociation is called once before
// the first of those dials. The returned context must derive from ctx and is
// used for both dials, including the handshake timeout and any nested dials;
// the returned release is idempotent and ends the scope when the returned
// association is closed or when setup fails or is cancelled. Dialers without
// this optional method keep the existing behavior.
//
// A dialer may cancel the returned context to abort the remaining setup when
// an already-pinned path is interrupted (for example, a selection change that
// closes the control connection). DialContext must fail instead of returning a
// partially usable association in that case.
type AssociationDialer interface {
	BeginAssociation(ctx context.Context) (context.Context, func(), error)
}
