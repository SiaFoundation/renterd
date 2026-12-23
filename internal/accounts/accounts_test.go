package accounts

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.sia.tech/core/types"
	"go.sia.tech/renterd/v2/alerts"
	"go.sia.tech/renterd/v2/api"
	"go.sia.tech/renterd/v2/internal/utils"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

type mockAccountMgrBackend struct {
	contracts []api.ContractMetadata
	numFunded int
	syncFn    func() error
}

func (b *mockAccountMgrBackend) Alerts(context.Context, alerts.AlertsOpts) (alerts.AlertsResponse, error) {
	return alerts.AlertsResponse{}, nil
}

func (b *mockAccountMgrBackend) DismissAlerts(context.Context, ...types.Hash256) error {
	return nil
}

func (b *mockAccountMgrBackend) RegisterAlert(context.Context, alerts.Alert) error {
	return nil
}

func (b *mockAccountMgrBackend) FundAccount(ctx context.Context, fcid types.FileContractID, hk types.PublicKey, balance types.Currency) error {
	b.numFunded++
	return nil
}
func (b *mockAccountMgrBackend) SyncAccount(ctx context.Context, fcid types.FileContractID, host api.HostInfo) error {
	if b.syncFn != nil {
		return b.syncFn()
	}
	return nil
}
func (b *mockAccountMgrBackend) Accounts(context.Context, string) ([]api.Account, error) {
	return []api.Account{}, nil
}
func (b *mockAccountMgrBackend) UpdateAccounts(context.Context, []api.Account) error {
	return nil
}
func (b *mockAccountMgrBackend) ConsensusState(ctx context.Context) (api.ConsensusState, error) {
	return api.ConsensusState{}, nil
}
func (b *mockAccountMgrBackend) Contracts(ctx context.Context, opts api.ContractsOpts) ([]api.ContractMetadata, error) {
	return nil, nil
}
func (b *mockAccountMgrBackend) UsableHosts(ctx context.Context) ([]api.HostInfo, error) {
	return nil, nil
}

func TestAccounts(t *testing.T) {
	// create a manager with an account for a single host
	hk := types.PublicKey{1}
	b := &mockAccountMgrBackend{
		contracts: []api.ContractMetadata{
			{
				ID:      types.FileContractID{1},
				HostKey: hk,
			},
		},
	}
	mgr, err := NewManager(utils.AccountsKey(types.GeneratePrivateKey()), "test", b, b, b, b, b, b, b, time.Second, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}

	// create account
	account := mgr.ForHost(hk)

	// assert account exists
	accounts := mgr.Accounts()
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account but got %v", len(accounts))
	}

	comparer := cmp.Comparer(func(i1, i2 *big.Int) bool {
		return i1.Cmp(i2) == 0
	})

	// Newly created accounts are !cleanShutdown and require a sync. Simulate a
	// sync to change that.
	for _, acc := range accounts {
		if expected := (api.Account{
			CleanShutdown: false,
			RequiresSync:  true,
			ID:            api.AccountID(account.ID()),
			HostKey:       hk,
			Balance:       types.ZeroCurrency.Big(),
			Drift:         types.ZeroCurrency.Big(),
			Owner:         "test",
		}); !cmp.Equal(acc, expected, comparer) {
			t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
		}
	}

	// set balance to 0SC to simulate a sync
	account.setBalance(types.ZeroCurrency.Big())

	acc := mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  false,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       types.ZeroCurrency.Big(),
		Drift:         types.ZeroCurrency.Big(),
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}

	// fund with 1 SC
	account.addAmount(types.Siacoins(1).Big())

	acc = mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  false,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       types.Siacoins(1).Big(),
		Drift:         types.ZeroCurrency.Big(),
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}

	// schedule a sync
	account.ScheduleSync()

	acc = mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  true,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       types.Siacoins(1).Big(),
		Drift:         types.ZeroCurrency.Big(),
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}

	// update the balance to create some drift, sync should be reset
	newBalance := types.Siacoins(1).Div64(2).Big()
	newDrift := new(big.Int).Neg(newBalance)
	account.setBalance(newBalance)
	acc = mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  false,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       newBalance,
		Drift:         newDrift,
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}

	// fail a deposit that never reached the host, the account shouldn't change
	errDeposit := errors.New("deposit failed")
	if err := account.WithDeposit(func(types.Currency) (types.Currency, error) {
		return types.ZeroCurrency, errDeposit
	}); !errors.Is(err, errDeposit) {
		t.Fatal("unexpected", err)
	} else if got := mgr.Account(hk); !cmp.Equal(got, acc, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(got, acc, comparer))
	}

	// fail a deposit the host might have credited, the amount should be
	// recorded as drift and the account should require a sync
	if err := account.WithDeposit(func(types.Currency) (types.Currency, error) {
		return types.Siacoins(1), errDeposit
	}); !errors.Is(err, errDeposit) {
		t.Fatal("unexpected", err)
	}
	acc = mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  true,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       newBalance,
		Drift:         new(big.Int).Sub(newDrift, types.Siacoins(1).Big()),
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}

	// sync the balance with the deposit credited, the drift should be undone
	creditedBalance := new(big.Int).Add(newBalance, types.Siacoins(1).Big())
	account.setBalance(creditedBalance)
	acc = mgr.Account(hk)
	if expected := (api.Account{
		CleanShutdown: true,
		RequiresSync:  false,
		ID:            api.AccountID(account.ID()),
		HostKey:       hk,
		Balance:       creditedBalance,
		Drift:         newDrift,
		Owner:         "test",
	}); !cmp.Equal(acc, expected, comparer) {
		t.Fatal("account doesn't match expectation", cmp.Diff(acc, expected, comparer))
	}
}

func TestResetAccountDriftRate(t *testing.T) {
	// create a manager with an account for a single host
	hk := types.PublicKey{1}
	b := &mockAccountMgrBackend{
		contracts: []api.ContractMetadata{
			{
				ID:      types.FileContractID{1},
				HostKey: hk,
			},
		},
	}
	hi := api.HostInfo{
		PublicKey: hk,
	}
	mgr, err := NewManager(utils.AccountsKey(types.GeneratePrivateKey()), "test", b, b, b, b, b, b, b, time.Second, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}

	// create account
	account := mgr.ForHost(hk)

	// make sure drift exceeds the max
	account.acc.Drift = new(big.Int).Neg(types.Siacoins(1000).Big())

	// refilling should work once
	refilled, err := mgr.refillAccount(context.Background(), b.contracts[0], hi)
	if err != nil {
		t.Fatal(err)
	} else if !refilled {
		t.Fatalf("should be refilled")
	} else if account.acc.Drift.Cmp(new(big.Int)) != 0 {
		t.Fatalf("drift should be reset")
	}

	// update drift again
	account.acc.Drift = new(big.Int).Neg(types.Siacoins(1000).Big())

	// this time refilling should fail
	refilled, err = mgr.refillAccount(context.Background(), b.contracts[0], hi)
	if !errors.Is(err, errMaxDriftExceeded) {
		t.Error("should fail", err)
	} else if refilled {
		t.Fatalf("should not be refilled")
	} else if account.acc.Drift.Cmp(new(big.Int).Neg(types.Siacoins(1000).Big())) != 0 {
		t.Fatalf("drift should not be reset")
	}

	// simulate a credited deposit that was never confirmed and pushed the drift
	// over the limit
	account.setBalance(types.ZeroCurrency.Big())
	reset := func() {
		account.acc.Balance = new(big.Int)
		account.acc.Drift = new(big.Int).Neg(types.Siacoins(5).Big())
		account.acc.RequiresSync = true
		b.numFunded = 0
	}
	credited := func() error {
		account.setBalance(types.Siacoins(1).Big())
		return nil
	}
	errSync := errors.New("sync failed")
	failed := func() error { return errSync }
	limit := types.Siacoins(4).Big()
	limit.Neg(limit)

	// without a reset available the sync should still undo the drift
	reset()
	b.syncFn = credited
	if _, err := mgr.refillAccount(context.Background(), b.contracts[0], hi); err != nil {
		t.Fatal(err)
	} else if account.acc.Drift.Cmp(limit) != 0 || account.acc.RequiresSync || b.numFunded != 0 {
		t.Fatal("unexpected", account.acc.Drift, account.acc.RequiresSync, b.numFunded)
	}

	// with a reset available a failed sync should neither use it nor fund
	account.driftRate = rate.NewLimiter(rate.Every(driftResetInterval), 1)
	reset()
	b.syncFn = failed
	if _, err := mgr.refillAccount(context.Background(), b.contracts[0], hi); !errors.Is(err, errMaxDriftExceeded) || !errors.Is(err, errSync) {
		t.Fatal("unexpected", err)
	} else if account.acc.Drift.Cmp(new(big.Int).Neg(types.Siacoins(5).Big())) != 0 || b.numFunded != 0 {
		t.Fatal("unexpected", account.acc.Drift, b.numFunded)
	}

	// the next successful sync should undo the drift and leave the reset
	b.syncFn = credited
	if _, err := mgr.refillAccount(context.Background(), b.contracts[0], hi); err != nil {
		t.Fatal(err)
	} else if account.acc.Drift.Cmp(limit) != 0 || b.numFunded != 0 {
		t.Fatal("unexpected", account.acc.Drift, b.numFunded)
	} else if !account.driftRate.Allow() {
		t.Fatal("reset should be available")
	}

	// a failed sync should prevent funding when the drift is within the limit
	reset()
	account.acc.Drift = new(big.Int)
	b.syncFn = failed
	if _, err := mgr.refillAccount(context.Background(), b.contracts[0], hi); !errors.Is(err, errSync) {
		t.Fatal("unexpected", err)
	} else if b.numFunded != 0 {
		t.Fatal("unexpected", b.numFunded)
	}
}
