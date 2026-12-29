package transport

import (
	"context"
	"net/http"
)

type principalKey struct{}
type Principal struct {
	id         string
	configured bool
}

// AuthenticatedPrincipal is set only by the authentication middleware. A
// loopback exception or a client-provided session name confers no identity.
func AuthenticatedPrincipal(ctx context.Context) Principal {
	p, _ := ctx.Value(principalKey{}).(Principal)
	return p
}
func (p Principal) ID() string       { return p.id }
func (p Principal) Configured() bool { return p.configured && p.id != "" }
func authenticatedRequest(r *http.Request, key string, configured bool) *http.Request {
	if key == "" {
		return r
	}
	p := Principal{id: CredentialBucketKey(key), configured: configured}
	return r.WithContext(context.WithValue(r.Context(), principalKey{}, p))
}
