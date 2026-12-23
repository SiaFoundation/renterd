package migrator

import (
	"context"
	"errors"
	"fmt"

	rhpv4 "go.sia.tech/core/rhp/v4"
	"go.sia.tech/core/types"
	"go.sia.tech/renterd/v2/api"
	"go.sia.tech/renterd/v2/internal/utils"
)

func (m *Migrator) FundAccount(ctx context.Context, fcid types.FileContractID, hk types.PublicKey, desired types.Currency) error {
	// calculate the deposit amount
	acc := m.accounts.ForHost(hk)
	return acc.WithDeposit(func(balance types.Currency) (types.Currency, error) {
		// return early if we have the desired balance
		if balance.Cmp(desired) >= 0 {
			return types.ZeroCurrency, nil
		} else if err := ctx.Err(); err != nil {
			return types.ZeroCurrency, err
		}

		// fund the account
		amount := desired.Sub(balance)
		deposit, err := m.bus.FundAccount(ctx, acc.ID(), fcid, amount)
		if err != nil {
			err = fmt.Errorf("failed to fund account with %v; %w", amount, err)
			if utils.IsErr(err, api.ErrDepositUnconfirmed) || errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx)) {
				return amount, err
			}
			return types.ZeroCurrency, err
		}

		// log the account balance after funding
		m.logger.Debugw("fund account succeeded",
			"balance", balance.ExactString(),
			"deposit", deposit.ExactString(),
		)
		return deposit, nil
	})
}

func (m *Migrator) SyncAccount(ctx context.Context, fcid types.FileContractID, host api.HostInfo) error {
	account := m.accounts.ForHost(host.PublicKey)
	return account.WithSync(func() (types.Currency, error) {
		return m.rhp4Client.AccountBalance(ctx, host.PublicKey, host.SiamuxAddr(), rhpv4.Account(account.ID()))
	})
}
