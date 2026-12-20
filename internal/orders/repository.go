package orders

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode/utf8"

	"vyshmarket/internal/domain"
	"vyshmarket/internal/storage"
)

const schema = `
CREATE TABLE IF NOT EXISTS orders (
 id TEXT PRIMARY KEY, user_id TEXT NOT NULL, request_key TEXT NOT NULL,
 amount INTEGER NOT NULL CHECK(amount>0 AND amount<=1000000000000), description TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('NEW','FINISHED','CANCELLED')), reason TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
 UNIQUE(user_id,request_key)
);
CREATE INDEX IF NOT EXISTS orders_user ON orders(user_id,created_at);`

type Repository struct{ DB *sql.DB }

func Open(filename string) (*Repository, error) {
	db, err := storage.Open(filename, schema)
	if err != nil {
		return nil, err
	}
	return &Repository{DB: db}, nil
}

const columns = "id,user_id,amount,description,status,reason,created_at"

func scan(row interface{ Scan(...any) error }) (domain.Order, error) {
	var order domain.Order
	err := row.Scan(&order.ID, &order.UserID, &order.Amount, &order.Description, &order.Status, &order.Reason, &order.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = domain.ErrNotFound
	}
	return order, err
}

func (r *Repository) Create(ctx context.Context, user, key string, amount int64, description string) (domain.Order, bool, error) {
	var zero domain.Order
	description = strings.TrimSpace(description)
	if !domain.ValidID(user) || !domain.ValidID(key) || !domain.ValidAmount(amount) || description == "" || utf8.RuneCountInString(description) > 500 {
		return zero, false, domain.ErrInvalid
	}
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return zero, false, err
	}
	defer tx.Rollback()
	previous, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM orders WHERE user_id=? AND request_key=?", user, key))
	if err == nil {
		if previous.Amount != amount || previous.Description != description {
			return zero, false, domain.ErrConflict
		}
		return previous, false, tx.Commit()
	}
	if !errors.Is(err, domain.ErrNotFound) {
		return zero, false, err
	}
	order := domain.Order{ID: domain.NewID(), UserID: user, Amount: amount, Description: description, Status: "NEW", CreatedAt: domain.Now()}
	_, err = tx.ExecContext(ctx, "INSERT INTO orders(id,user_id,request_key,amount,description,status,created_at) VALUES(?,?,?,?,?,'NEW',?)", order.ID, user, key, amount, description, order.CreatedAt)
	if err != nil {
		return zero, false, err
	}
	event := domain.Event{ID: domain.NewID(), Type: domain.OrderCreated, OrderID: order.ID, UserID: user, Amount: amount}
	if err = storage.Enqueue(ctx, tx, event); err != nil {
		return zero, false, err
	}
	return order, true, tx.Commit()
}

func (r *Repository) Get(ctx context.Context, user, id string) (domain.Order, error) {
	return scan(r.DB.QueryRowContext(ctx, "SELECT "+columns+" FROM orders WHERE user_id=? AND id=?", user, id))
}

func (r *Repository) List(ctx context.Context, user string) ([]domain.Order, error) {
	rows, err := r.DB.QueryContext(ctx, "SELECT "+columns+" FROM orders WHERE user_id=? ORDER BY created_at,id", user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]domain.Order, 0)
	for rows.Next() {
		order, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, order)
	}
	return result, rows.Err()
}

func (r *Repository) Process(ctx context.Context, event domain.Event) error {
	if !event.Valid(domain.PaymentCompleted) {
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
	order, err := scan(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM orders WHERE id=?", event.OrderID))
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.ErrInvalid
		}
		return err
	}
	if order.UserID != event.UserID || order.Amount != event.Amount {
		return domain.ErrConflict
	}
	if order.Status != "NEW" {
		if order.Status != event.Status || order.Reason != event.Reason {
			return domain.ErrConflict
		}
		return tx.Commit()
	}
	_, err = tx.ExecContext(ctx, "UPDATE orders SET status=?,reason=? WHERE id=? AND status='NEW'", event.Status, event.Reason, event.OrderID)
	if err != nil {
		return err
	}
	return tx.Commit()
}
