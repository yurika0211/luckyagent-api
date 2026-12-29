package transport

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAuthenticatedPrincipal(t *testing.T) {
	for _, tc := range []struct {
		keys              []string
		key               string
		known, configured bool
	}{
		{nil, "unverified", false, false}, {nil, "paired", true, false}, {[]string{"configured"}, "configured", true, true}, {[]string{"configured"}, "paired", true, false},
	} {
		m := NewMiddleware(Config{APIKeys: tc.keys}, nil, func(k string) bool { return k == "paired" }, nil)
		r := httptest.NewRequest("GET", "http://localhost/api/v1/approvals", nil)
		r.RemoteAddr = "127.0.0.1:2000"
		r.Header.Set("Authorization", "Bearer "+tc.key)
		called := false
		m.Authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			p := AuthenticatedPrincipal(r.Context())
			if p.Configured() != tc.configured || (p.ID() != "") != tc.known || tc.known && p.ID() != CredentialBucketKey(tc.key) {
				t.Error("incorrect identity")
			}
			b, _ := json.Marshal(p)
			if string(b) != "{}" {
				t.Error("identity serialized")
			}
		})).ServeHTTP(httptest.NewRecorder(), r)
		if !called {
			t.Error("fixture rejected")
		}
	}
}
