package s3

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.sia.tech/gofakes3"
	"go.sia.tech/gofakes3/signature"
)

func TestWriteResponseContentType(t *testing.T) {
	apiErr := signature.APIError{
		Code:           string(gofakes3.ErrAccessDenied),
		Description:    "no authentication provided",
		HTTPStatusCode: http.StatusForbidden,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeResponse(w, apiErr)
	}))
	defer srv.Close()

	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected status %d, got %d", http.StatusForbidden, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/xml" {
		t.Fatalf("expected Content-Type %q, got %q", "application/xml", ct)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read body: %v", err)
	}
	if !strings.Contains(string(body), string(gofakes3.ErrAccessDenied)) {
		t.Fatalf("expected body to contain %q, got %q", gofakes3.ErrAccessDenied, string(body))
	}
}
