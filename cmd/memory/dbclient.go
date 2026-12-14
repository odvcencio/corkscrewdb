package main

import (
	"context"
	"fmt"
	"reflect"

	"m31labs.dev/corkscrewdb"
)

// DBClients holds two remote CorkScrewDB connections: one pinned to
// the primary (rw) for writes and read-your-writes, and one pointing
// at the read-load-balancer (ro) for staleness-tolerant reads.
type DBClients struct {
	rw *corkscrewdb.DB
	ro *corkscrewdb.DB
}

// NewDBClients opens both clients and verifies the primary reports the
// expected embedding provider ID. It returns an error if either Connect
// fails or the provider ID does not match.
//
// The context controls connect + Info timeout. On any failure, any
// already-opened client is closed before returning.
//
// No second info round trip is made for the provider check: Connect
// already performs the Info handshake (validating connectivity and
// auth) and retains the server's embedding config on the returned DB,
// so the check below is a local read of that cached config.
func NewDBClients(ctx context.Context, cfg Config) (*DBClients, error) {
	rw, err := dialWithContext(ctx, cfg.AddrRW, cfg.CorkscrewDBToken)
	if err != nil {
		return nil, fmt.Errorf("connect rw: %w", err)
	}
	if actual := connectEmbeddingID(rw); actual != cfg.ExpectedProviderID {
		_ = rw.Close()
		return nil, fmt.Errorf(
			"rw provider ID mismatch: expected %q, got %q",
			cfg.ExpectedProviderID, actual,
		)
	}
	ro, err := dialWithContext(ctx, cfg.AddrRO, cfg.CorkscrewDBToken)
	if err != nil {
		_ = rw.Close()
		return nil, fmt.Errorf("connect ro: %w", err)
	}
	return &DBClients{rw: rw, ro: ro}, nil
}

// connectEmbeddingID returns the embedding provider ID that Connect
// cached on db from its Info handshake (Connect stores the server's
// embedding config in the DB manifest). Reading it here is a local
// operation — no extra round trip — which is why NewDBClients does not
// re-issue an info RPC after dialing: Connect already validated
// connectivity and authentication with that handshake.
//
// The corkscrewdb package does not yet export an accessor for the
// cached embedding config (an exported EmbeddingID() on *DB would be
// the clean long-term shape), so this reads the manifest field by
// reflection. The read happens immediately after dialWithContext
// returns, before the client is published to other goroutines, and a
// remote client's manifest embedding config is never mutated after
// Connect. Any shape change (renamed field, non-string ID) yields "",
// which fails the caller's provider check closed rather than silently
// accepting a mismatched primary.
func connectEmbeddingID(db *corkscrewdb.DB) string {
	if db == nil {
		return ""
	}
	manifest := reflect.ValueOf(db).Elem().FieldByName("manifest")
	if !manifest.IsValid() {
		return ""
	}
	embedding := manifest.FieldByName("Embedding")
	if !embedding.IsValid() {
		return ""
	}
	id := embedding.FieldByName("ID")
	if !id.IsValid() || id.Kind() != reflect.String {
		return ""
	}
	return id.String()
}

// newLocalClients wraps a directly-opened (non-remote) *corkscrewdb.DB in a
// *DBClients with rw and ro pointing at the same instance. Used in tests that
// open a local DB to avoid going through the gRPC transport layer (which Phase
// 1 gates for write/pull paths).
func newLocalClients(db *corkscrewdb.DB) *DBClients {
	return &DBClients{rw: db, ro: db}
}

// dialWithContext calls corkscrewdb.Connect with the given token and
// honors ctx cancellation by racing the blocking call against ctx.Done.
// If ctx fires first, a drain goroutine closes any *DB that arrives
// after the timeout so we do not leak a connection.
//
// Connect itself performs an Info RPC as its handshake, so a nil error
// here already proves the server is reachable and the token is
// accepted; callers must not pay a second info round trip to
// re-validate connectivity.
func dialWithContext(ctx context.Context, addr, token string) (*corkscrewdb.DB, error) {
	type result struct {
		db  *corkscrewdb.DB
		err error
	}
	ch := make(chan result, 1)
	go func() {
		db, err := corkscrewdb.Connect(addr, corkscrewdb.WithToken(token))
		ch <- result{db, err}
	}()
	select {
	case r := <-ch:
		return r.db, r.err
	case <-ctx.Done():
		go func() {
			r := <-ch
			if r.db != nil {
				_ = r.db.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

// WriteClient returns the rw (primary-pinned) client. Use for writes
// and for reads that need read-your-own-writes consistency.
func (c *DBClients) WriteClient() *corkscrewdb.DB { return c.rw }

// ReadClient returns a client suitable for reads. When staleOK is true
// the caller is explicitly opting into possibly-stale replica reads,
// so the ro client is returned; otherwise reads go to rw for
// read-your-writes.
func (c *DBClients) ReadClient(staleOK bool) *corkscrewdb.DB {
	if staleOK {
		return c.ro
	}
	return c.rw
}

// Close closes both underlying clients, returning the first non-nil
// error encountered so a caller sees one failure and both clients are
// released.
func (c *DBClients) Close() error {
	var firstErr error
	if c.rw != nil {
		if err := c.rw.Close(); err != nil {
			firstErr = err
		}
	}
	if c.ro != nil {
		if err := c.ro.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
