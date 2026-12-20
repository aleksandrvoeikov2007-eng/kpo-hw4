package orders

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"vyshmarket/internal/domain"
)

func TestCreationOutboxAndIdempotency(t *testing.T) {
	r, err := Open(filepath.Join(t.TempDir(), "orders.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.DB.Close()
	ctx := context.Background()
	first, created, err := r.Create(ctx, "student", "key", 300, "Заказ")
	if err != nil || !created || first.Status != "NEW" {
		t.Fatalf("Не создан заказ: %+v, %v", first, err)
	}
	second, created, err := r.Create(ctx, "student", "key", 300, "Заказ")
	if err != nil || created || second.ID != first.ID {
		t.Fatalf("Повтор создал новый заказ: %+v, %v", second, err)
	}
	if _, _, err = r.Create(ctx, "student", "key", 400, "Заказ"); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	var count int
	if err = r.DB.QueryRow("SELECT count(*) FROM outbox").Scan(&count); err != nil || count != 1 {
		t.Fatalf("Задача Outbox не уникальна: %d, %v", count, err)
	}
	if _, err = r.Get(ctx, "other", first.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal("Заказ доступен другому пользователю")
	}
	e := domain.Event{ID: "result", Type: domain.PaymentCompleted, OrderID: first.ID, UserID: "student", Amount: 300, Status: "FINISHED"}
	for i := 0; i < 3; i++ {
		e.ID = domain.NewID()
		if err = r.Process(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	e.ID = domain.NewID()
	e.Status = "CANCELLED"
	e.Reason = "INSUFFICIENT_FUNDS"
	if err = r.Process(ctx, e); !errors.Is(err, domain.ErrConflict) {
		t.Fatal("Конфликтующий результат принят")
	}
	order, err := r.Get(ctx, "student", first.ID)
	if err != nil || order.Status != "FINISHED" {
		t.Fatal("Завершённый заказ изменён")
	}
}

func TestCreateRollback(t *testing.T) {
	r, err := Open(filepath.Join(t.TempDir(), "orders.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.DB.Close()
	if _, err = r.DB.Exec("CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'имитация отказа'); END"); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.Create(context.Background(), "student", "key", 300, "Заказ"); err == nil {
		t.Fatal("Не сработала имитация отказа")
	}
	list, err := r.List(context.Background(), "student")
	if err != nil || len(list) != 0 {
		t.Fatal("Заказ без задачи оплаты сохранился")
	}
}
