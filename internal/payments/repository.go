package payments

import (
	"context"
	"database/sql"
	"errors"

	"vyshmarket/internal/domain"
	"vyshmarket/internal/storage"
)

const schema = `
CREATE TABLE IF NOT EXISTS accounts (user_id TEXT PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance>=0 AND balance<=1000000000000));
CREATE TABLE IF NOT EXISTS topups (user_id TEXT NOT NULL, request_key TEXT NOT NULL, amount INTEGER NOT NULL, PRIMARY KEY(user_id,request_key));
CREATE TABLE IF NOT EXISTS payments (order_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, amount INTEGER NOT NULL, status TEXT NOT NULL, reason TEXT NOT NULL);
`

type Repository struct{ DB *sql.DB }

func Open(filename string) (*Repository, error) {
	db, err := storage.Open(filename, schema)
	if err != nil {
		return nil, err
	}
	return &Repository{DB: db}, nil
}

func (r *Repository) Create(ctx context.Context, user string) (domain.Account, error) {
	account := domain.Account{UserID: user}
	if !domain.ValidID(user) {
		return account, domain.ErrInvalid
	}
	result, err := r.DB.ExecContext(ctx, "INSERT INTO accounts(user_id,balance) VALUES(?,0) ON CONFLICT DO NOTHING", user)
	if err != nil {
		return account, err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return account, domain.ErrConflict
	}
	return account, err
}

func (r *Repository) Balance(ctx context.Context, user string) (domain.Account, error) {
	account := domain.Account{UserID: user}
	err := r.DB.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE user_id=?", user).Scan(&account.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		err = domain.ErrNotFound
	}
	return account, err
}

func (r *Repository) TopUp(ctx context.Context, user, key string, amount int64) (domain.Account, error) {
	account := domain.Account{UserID: user}
	if !domain.ValidID(user) || !domain.ValidID(key) || !domain.ValidAmount(amount) {
		return account, domain.ErrInvalid
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return account, err
	}
	defer tx.Rollback()
	var existing int64
	err = tx.QueryRowContext(ctx, "SELECT amount FROM topups WHERE user_id=? AND request_key=?", user, key).Scan(&existing)
	if err == nil {
		if existing != amount {
			return account, domain.ErrConflict
		}
		if err = tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE user_id=?", user).Scan(&account.Balance); err != nil {
			return account, err
		}
		return account, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return account, err
	}
	err = tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE user_id=?", user).Scan(&account.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		return account, domain.ErrNotFound
	}
	if err != nil {
		return account, err
	}
	result, err := tx.ExecContext(ctx, "UPDATE accounts SET balance=balance+? WHERE user_id=? AND balance<=?", amount, user, domain.MaxMoney-amount)
	if err != nil {
		return account, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return account, err
	}
	if n != 1 {
		return account, domain.ErrConflict
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO topups(user_id,request_key,amount) VALUES(?,?,?)", user, key, amount); err != nil {
		return account, err
	}
	account.Balance += amount
	return account, tx.Commit()
}

// Process фиксирует получение события, платёж и исходящее событие одной транзакцией.
func (r *Repository) Process(ctx context.Context, event domain.Event) error {
	if !event.Valid(domain.OrderCreated) {
		return domain.ErrInvalid
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	fresh, err := storage.Receive(ctx, tx, event.ID)
	if err != nil {
		return err
	}
	if !fresh {
		return tx.Commit()
	}
	var previousUser string
	var previousAmount int64
	err = tx.QueryRowContext(ctx, "SELECT user_id,amount FROM payments WHERE order_id=?", event.OrderID).Scan(&previousUser, &previousAmount)
	if err == nil {
		if previousUser != event.UserID || previousAmount != event.Amount {
			return domain.ErrConflict
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var balance int64
	err = tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE user_id=?", event.UserID).Scan(&balance)
	status, reason := "CANCELLED", ""
	switch {
	case errors.Is(err, sql.ErrNoRows):
		reason = "ACCOUNT_NOT_FOUND"
	case err != nil:
		return err
	case balance < event.Amount:
		reason = "INSUFFICIENT_FUNDS"
	default:
		result, err := tx.ExecContext(ctx, "UPDATE accounts SET balance=balance-? WHERE user_id=? AND balance>=?", event.Amount, event.UserID, event.Amount)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return domain.ErrConflict
		}
		status = "FINISHED"
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO payments(order_id,user_id,amount,status,reason) VALUES(?,?,?,?,?)", event.OrderID, event.UserID, event.Amount, status, reason); err != nil {
		return err
	}
	result := domain.Event{ID: domain.NewID(), Type: domain.PaymentCompleted, OrderID: event.OrderID, UserID: event.UserID, Amount: event.Amount, Status: status, Reason: reason}
	if err = storage.Enqueue(ctx, tx, result); err != nil {
		return err
	}
	return tx.Commit()
}
