package worker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.sia.tech/renterd/v2/api"
)

func TestServeContent(t *testing.T) {
	const body = "<script>alert(1)</script>"

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/object/foo.html", http.NoBody)
		serveContent(rec, req, "foo.html", strings.NewReader(body), api.HeadObjectResponse{
			ContentType: "text/html",
			Range:       &api.ContentRange{Length: int64(len(body)), Size: int64(len(body))},
			Size:        int64(len(body)),
		})

		if rec.Code != http.StatusOK {
			t.Fatal("unexpected", rec.Code)
		} else if ct := rec.Header().Get("Content-Type"); ct != "text/html" {
			t.Fatal("unexpected", ct)
		} else if csp := rec.Header().Get("Content-Security-Policy"); csp != "sandbox" {
			t.Fatal("unexpected", csp)
		} else if cto := rec.Header().Get("X-Content-Type-Options"); cto != "nosniff" {
			t.Fatal("unexpected", cto)
		}
	}
}
