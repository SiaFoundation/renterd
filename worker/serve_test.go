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

		resp := rec.Result()
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatal("unexpected", resp.StatusCode)
		} else if ct := resp.Header.Get("Content-Type"); ct != "text/html" {
			t.Fatal("unexpected", ct)
		} else if csp := resp.Header.Get("Content-Security-Policy"); csp != "sandbox" {
			t.Fatal("unexpected", csp)
		} else if cto := resp.Header.Get("X-Content-Type-Options"); cto != "nosniff" {
			t.Fatal("unexpected", cto)
		} else if method == http.MethodGet && rec.Body.String() != body {
			t.Fatal("unexpected", rec.Body.String())
		} else if method == http.MethodHead && rec.Body.Len() != 0 {
			t.Fatal("unexpected", rec.Body.Len())
		}
	}
}
