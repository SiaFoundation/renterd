package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	rhpv4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/renterd/v2/api"
)

func TestFundAccountResponseLoss(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&api.AccountsFundRequest{}); err != nil {
			t.Error(err)
			return
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()

	_, err := New(srv.URL, "").FundAccount(t.Context(), rhpv4.Account{1}, types.FileContractID{1}, types.Siacoins(1))
	if !errors.Is(err, api.ErrDepositUnconfirmed) {
		t.Fatal("unexpected", err)
	}
}
