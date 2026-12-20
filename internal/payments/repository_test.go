package payments

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"vyshmarket/internal/domain"
)

func openTest(t *testing.T) *Repository {
	t.Helper()
	repo, err := Open(filepath.Join(t.TempDir(), "payments.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.DB.Close() })
	return repo
}

func TestDuplicateDebitAndRestart(t *testing.T) {
	ctx := context.Background()
	filename := filepath.Join(t.TempDir(), "payments.db")
	r, err := Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { r.DB.Close() }()
	if _, err = r.Create(ctx, "student"); err != nil {
		t.Fatal(err)
	}
	if _, err = r.TopUp(ctx, "student", "topup", 1000); err != nil {
		t.Fatal(err)
	}
	e := domain.Event{ID: "message-1", Type: domain.OrderCreated, OrderID: "order-1", UserID: "student", Amount: 300}
	for i := 0; i < 5; i++ {
		if err = r.Process(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	r.DB.Close()
	r, err = Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	e.ID = "another-delivery"
	if err = r.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	account, err := r.Balance(ctx, "student")
	if err != nil || account.Balance != 700 {
		t.Fatalf("Неверный баланс: %+v, %v", account, err)
	}
	var count int
	if err = r.DB.QueryRow("SELECT count(*) FROM payments").Scan(&count); err != nil || count != 1 {
		t.Fatalf("Неверное количество списаний: %d, %v", count, err)
	}
	if err = r.DB.QueryRow("SELECT count(*) FROM outbox").Scan(&count); err != nil || count != 1 {
		t.Fatalf("Неверное количество исходящих событий: %d, %v", count, err)
	}
}

func TestRollbackIncludesBalanceInboxAndOutbox(t *testing.T) {
	r := openTest(t)
	ctx := context.Background()
	r.Create(ctx, "student")
	r.TopUp(ctx, "student", "topup", 1000)
	_, err := r.DB.Exec("CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT,'имитация отказа записи'); END")
	if err != nil {
		t.Fatal(err)
	}
	e := domain.Event{ID: "message", Type: domain.OrderCreated, OrderID: "order", UserID: "student", Amount: 300}
	if err = r.Process(ctx, e); err == nil {
		t.Fatal("Не сработала имитация отказа")
	}
	a, err := r.Balance(ctx, "student")
	if err != nil || a.Balance != 1000 {
		t.Fatal("Списание не откатилось")
	}
	for _, table := range []string{"inbox", "payments", "outbox"} {
		var count int
		if err = r.DB.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("Таблица %s не откатилась: %d, %v", table, count, err)
		}
	}
	if _, err = r.DB.Exec("DROP TRIGGER reject_outbox"); err != nil {
		t.Fatal(err)
	}
	if err = r.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	a, err = r.Balance(ctx, "student")
	if err != nil || a.Balance != 700 {
		t.Fatal("Повтор после отката не завершился")
	}
}

func TestConcurrentTopupsAndPayments(t *testing.T) {
	r := openTest(t)
	ctx := context.Background()
	if _, err := r.Create(ctx, "student"); err != nil {
		t.Fatal(err)
	}
	errorsCh := make(chan error, 200)
	var group sync.WaitGroup
	for i := 0; i < 100; i++ {
		group.Add(2)
		go func() { defer group.Done(); _, err := r.TopUp(ctx, "student", domain.NewID(), 10); errorsCh <- err }()
		go func() {
			defer group.Done()
			errorsCh <- r.Process(ctx, domain.Event{ID: domain.NewID(), Type: domain.OrderCreated, OrderID: domain.NewID(), UserID: "student", Amount: 10})
		}()
	}
	group.Wait()
	close(errorsCh)
	for err := range errorsCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	var spent int64
	if err := r.DB.QueryRow("SELECT COALESCE(sum(amount),0) FROM payments WHERE status='FINISHED'").Scan(&spent); err != nil {
		t.Fatal(err)
	}
	a, err := r.Balance(ctx, "student")
	if err != nil || a.Balance < 0 || a.Balance+spent != 1000 {
		t.Fatalf("Нарушен учёт денег: баланс=%d, списано=%d, ошибка=%v", a.Balance, spent, err)
	}
}

func TestTopupIdempotencyLimitsAndMissingAccount(t *testing.T) {
	r := openTest(t)
	ctx := context.Background()
	if _, err := r.TopUp(ctx, "student", "key", 10); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := r.Create(ctx, "student"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Create(ctx, "student"); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := r.TopUp(ctx, "student", "key", 10); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.TopUp(ctx, "student", "key", 20); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := r.TopUp(ctx, "student", "overflow", domain.MaxMoney); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := r.TopUp(ctx, "student", "negative", -10); !errors.Is(err, domain.ErrInvalid) {
		t.Fatal(err)
	}
	a, err := r.Balance(ctx, "student")
	if err != nil || a.Balance != 10 {
		t.Fatalf("Неверный баланс: %+v, %v", a, err)
	}
}
