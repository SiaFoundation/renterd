package client

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	rhpv4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/renterd/v2/api"
)

func TestFundAccountErrors(t *testing.T) {
	closeConn := func(reset bool) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			if reset {
				if err := conn.(*net.TCPConn).SetLinger(0); err != nil {
					t.Error(err)
				}
			}
		}
	}

	amount := types.Siacoins(1)
	assertDeposit := func(url string, expected types.Currency, unconfirmed bool) {
		t.Helper()
		deposit, err := New(url, "").FundAccount(t.Context(), rhpv4.Account{1}, types.FileContractID{1}, amount)
		if err == nil {
			t.Fatal("expected error")
		} else if errors.Is(err, api.ErrDepositUnconfirmed) != unconfirmed {
			t.Fatal("unexpected", err)
		} else if !deposit.Equals(expected) {
			t.Fatal("unexpected", deposit)
		}
	}

	assertResponse := func(handler http.HandlerFunc, expected types.Currency, unconfirmed bool) {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				t.Error(err)
				return
			}
			handler(w, r)
		}))
		defer srv.Close()
		assertDeposit(srv.URL, expected, unconfirmed)
	}

	// connection closed
	assertResponse(closeConn(false), amount, true)

	// connection reset
	assertResponse(closeConn(true), amount, true)

	// invalid response
	assertResponse(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("{"))
	}, amount, true)

	// unconfirmed by the host
	assertResponse(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, api.ErrDepositUnconfirmed.Error(), http.StatusInternalServerError)
	}, amount, true)

	// failed before the payment
	assertResponse(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "failed to fetch contract revision", http.StatusInternalServerError)
	}, types.ZeroCurrency, false)

	// bus unreachable
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	assertDeposit(srv.URL, types.ZeroCurrency, false)
}
