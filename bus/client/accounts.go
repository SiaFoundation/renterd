package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"

	rhpv4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/renterd/v2/api"
	"go.sia.tech/renterd/v2/internal/utils"
)

// Accounts returns all accounts.
func (c *Client) Accounts(ctx context.Context, owner string) (accounts []api.Account, err error) {
	values := url.Values{}
	values.Set("owner", owner)
	err = c.c.GET(ctx, "/accounts?"+values.Encode(), &accounts)
	return
}

// FundAccount funds an account and returns the deposited amount. If the deposit
// may have succeeded despite an error, the error wraps
// api.ErrDepositUnconfirmed and the requested amount is returned.
func (c *Client) FundAccount(ctx context.Context, account rhpv4.Account, fcid types.FileContractID, amount types.Currency) (types.Currency, error) {
	if err := ctx.Err(); err != nil {
		return types.ZeroCurrency, err
	}

	js, err := json.Marshal(api.AccountsFundRequest{
		AccountID:  api.AccountID(account),
		Amount:     amount,
		ContractID: fcid,
	})
	if err != nil {
		return types.ZeroCurrency, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.c.BaseURL+"/accounts/fund", bytes.NewReader(js))
	if err != nil {
		return types.ZeroCurrency, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth("", c.c.Password)

	var resp api.AccountsFundResponse
	_, status, err := utils.DoRequest(req, &resp)
	if err == nil {
		return resp.Deposit, nil
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return types.ZeroCurrency, err
	} else if status >= http.StatusBadRequest && !utils.IsErr(err, api.ErrDepositUnconfirmed) {
		return types.ZeroCurrency, err
	}
	return amount, fmt.Errorf("%w: %w", api.ErrDepositUnconfirmed, err)
}

// UpdateAccounts saves all accounts.
func (c *Client) UpdateAccounts(ctx context.Context, accounts []api.Account) (err error) {
	err = c.c.POST(ctx, "/accounts", api.AccountsSaveRequest{
		Accounts: accounts,
	}, nil)
	return
}
