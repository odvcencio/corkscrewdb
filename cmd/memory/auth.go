package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"
)

// agentContextKey is the context key under which AgentAuth stores the
// matched agent identity on an authenticated request.
type agentContextKey struct{}

// AgentFromContext returns the matched agent name on a request that
// passed through AgentAuth. The second return value is false if the
// request was not agent-authenticated.
func AgentFromContext(ctx context.Context) (string, bool) {
	name, ok := ctx.Value(agentContextKey{}).(string)
	return name, ok && name != ""
}

// adminContextKey marks a request that passed AdminAuth. Admin-scoped
// handlers check for this marker as a defense against mis-wired middleware.
type adminContextKey struct{}

// IsAdminContext reports whether ctx was annotated by AdminAuth.
func IsAdminContext(ctx context.Context) bool {
	v, _ := ctx.Value(adminContextKey{}).(bool)
	return v
}

// AgentAuth returns a middleware that rejects requests whose bearer
// token does not match any entry in tokens. On success it injects the
// matched agent name into the request context.
//
// Token lookup is O(1): the index (random HMAC key, precomputed token
// byte slices, and keyed HMAC-SHA256 digests) is built once here at
// middleware construction time, so the per-request path performs no
// per-token []byte conversions or linear scan over agents.
func AgentAuth(next http.Handler, tokens map[string]string) http.Handler {
	index := newAgentTokenIndex(tokens)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bearer, ok := bearerToken(r)
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		agent, ok := index.lookup(bearer)
		if !ok || agent == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ctx := context.WithValue(r.Context(), agentContextKey{}, agent)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// AdminAuth returns a middleware that rejects requests whose bearer
// token does not equal admin (constant-time compare). Agent tokens are
// rejected because they won't match the admin constant.
func AdminAuth(next http.Handler, admin string) http.Handler {
	adminBytes := []byte(admin)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bearer, ok := bearerToken(r)
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if len(admin) == 0 || subtle.ConstantTimeCompare([]byte(bearer), adminBytes) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ctx := context.WithValue(r.Context(), adminContextKey{}, true)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// bearerToken extracts the bearer token from an Authorization header.
// Returns ("", false) if the header is missing or not a well-formed
// "Bearer <token>" value with a non-empty token.
func bearerToken(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	if h == "" {
		return "", false
	}
	const prefix = "Bearer "
	if !strings.HasPrefix(h, prefix) {
		return "", false
	}
	token := strings.TrimSpace(h[len(prefix):])
	if token == "" {
		return "", false
	}
	return token, true
}

// agentTokenEntry is one precomputed agent credential: the token bytes
// (converted once at construction, never per request) plus its keyed
// HMAC-SHA256 digest used as the O(1) index key.
type agentTokenEntry struct {
	name  string
	token []byte
	mac   [32]byte
}

// agentTokenIndex is an immutable lookup table built by AgentAuth at
// construction time. The HMAC key is random per middleware instance so
// the digests in byMAC are not usable as an offline dictionary against
// the token set if the map alone were ever exposed.
type agentTokenIndex struct {
	key   [32]byte
	byMAC map[[32]byte]agentTokenEntry
}

// newAgentTokenIndex precomputes token byte slices and HMAC-SHA256
// digests for every agent. Empty tokens are skipped: they could never
// match because bearerToken rejects an empty bearer. If two agents
// are configured with the same token, construction panics (fail
// closed at startup) rather than silently attributing the token to
// one of them. It panics if crypto/rand is
// unavailable rather than falling back to a predictable key (fail
// closed at startup, before the handler can serve traffic).
func newAgentTokenIndex(tokens map[string]string) agentTokenIndex {
	idx := agentTokenIndex{byMAC: make(map[[32]byte]agentTokenEntry, len(tokens))}
	if _, err := rand.Read(idx.key[:]); err != nil {
		panic(fmt.Sprintf("memory: AgentAuth: generate token index key: %v", err))
	}
	for name, tok := range tokens {
		if tok == "" {
			continue
		}
		entry := agentTokenEntry{name: name, token: []byte(tok)}
		entry.mac = idx.mac(entry.token)
		if existing, dup := idx.byMAC[entry.mac]; dup {
			panic(fmt.Sprintf("memory: AgentAuth: duplicate token configured for agents %q and %q", existing.name, name))
		}
		idx.byMAC[entry.mac] = entry
	}
	return idx
}

// mac returns the keyed HMAC-SHA256 digest of token under the index key.
func (idx agentTokenIndex) mac(token []byte) [32]byte {
	m := hmac.New(sha256.New, idx.key[:])
	m.Write(token)
	var sum [32]byte
	m.Sum(sum[:0])
	return sum
}

// lookup returns the agent name whose precomputed token equals
// candidate. It is a single HMAC computation plus one map lookup,
// followed by a constant-time comparison against the looked-up entry's
// precomputed token bytes, so an unknown or colliding digest still
// fails closed. Zero per-token []byte allocations occur per request;
// candidateBytes is the single conversion for the presented token.
func (idx agentTokenIndex) lookup(candidate string) (string, bool) {
	candidateBytes := []byte(candidate)
	computed := idx.mac(candidateBytes)
	entry, ok := idx.byMAC[computed]
	if !ok {
		return "", false
	}
	if subtle.ConstantTimeCompare(entry.mac[:], computed[:]) != 1 ||
		subtle.ConstantTimeCompare(entry.token, candidateBytes) != 1 {
		return "", false
	}
	return entry.name, true
}
