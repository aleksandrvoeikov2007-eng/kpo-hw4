package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"vyshmarket/internal/domain"
	"vyshmarket/internal/gateway"
	"vyshmarket/internal/messaging"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/payments"
)

func broker(t *testing.T) *server.Server {
	return startBroker(t, t.TempDir(), -1)
}

func startBroker(t *testing.T, dir string, port int) *server.Server {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: port, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("Не запустился NATS")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	return s
}

func TestBrokerRestartAndCommitBeforeAck(t *testing.T) {
	dir := t.TempDir()
	s := startBroker(t, dir, -1)
	port := s.Addr().(*net.TCPAddr).Port
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	o, err := orders.Open(filepath.Join(t.TempDir(), "orders.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer o.DB.Close()
	p, err := payments.Open(filepath.Join(t.TempDir(), "payments.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	if _, err = p.Create(ctx, "student"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.TopUp(ctx, "student", "topup", 1000); err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	var first = true
	for _, w := range []messaging.Worker{
		{DB: o.DB, URL: s.ClientURL(), Subject: domain.PaymentCompleted, Durable: "orders-v1", Handle: o.Process},
		{DB: p.DB, URL: s.ClientURL(), Subject: domain.OrderCreated, Durable: "payments-v1", Handle: func(ctx context.Context, e domain.Event) error {
			if err := p.Process(ctx, e); err != nil {
				return err
			}
			if first {
				first = false
				return errors.New("имитация отказа после COMMIT перед ACK")
			}
			return nil
		}},
	} {
		group.Add(1)
		go func() { defer group.Done(); w.Run(ctx) }()
	}
	defer func() { cancel(); group.Wait() }()
	order, _, err := o.Create(ctx, "student", "first", 300, "Первый заказ")
	if err != nil {
		t.Fatal(err)
	}
	wait(t, func() bool {
		var n int
		return p.DB.QueryRow("SELECT count(*) FROM outbox WHERE sent_at IS NULL").Scan(&n) == nil && n == 0 && func() bool {
			current, err := o.Get(ctx, "student", order.ID)
			return err == nil && current.Status == "FINISHED"
		}()
	})
	// Получатель успел зафиксировать платёж, но сообщение ещё может доставиться повторно.
	s.Shutdown()
	s.WaitForShutdown()
	pending, _, err := o.Create(ctx, "student", "second", 200, "Заказ при выключенном брокере")
	if err != nil {
		t.Fatal(err)
	}
	current, err := o.Get(ctx, "student", pending.ID)
	if err != nil || current.Status != "NEW" {
		t.Fatal("Заказ не сохранился без брокера")
	}
	startBroker(t, dir, port)
	wait(t, func() bool {
		current, err := o.Get(ctx, "student", pending.ID)
		return err == nil && current.Status == "FINISHED"
	})
	a, err := p.Balance(ctx, "student")
	if err != nil || a.Balance != 500 {
		t.Fatalf("Неверный баланс после восстановления: %+v, %v", a, err)
	}
}

func wait(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("Не дождались асинхронного результата")
}

func workers(o *orders.Repository, p *payments.Repository, url string) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var group sync.WaitGroup
	for _, w := range []messaging.Worker{
		{DB: o.DB, URL: url, Subject: domain.PaymentCompleted, Durable: "orders-v1", Handle: o.Process},
		{DB: p.DB, URL: url, Subject: domain.OrderCreated, Durable: "payments-v1", Handle: p.Process},
	} {
		group.Add(1)
		go func() { defer group.Done(); w.Run(ctx) }()
	}
	return func() { cancel(); group.Wait() }
}

func request(t *testing.T, base, method, path, user, key, body string, want int) []byte {
	t.Helper()
	req, err := http.NewRequest(method, base+path, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-ID", user)
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != want {
		t.Fatalf("%s %s: получен %d вместо %d: %s", method, path, response.StatusCode, want, data)
	}
	return data
}

func TestHTTPAndRealJetStream(t *testing.T) {
	s := broker(t)
	ctx := context.Background()
	o, err := orders.Open(filepath.Join(t.TempDir(), "orders.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer o.DB.Close()
	p, err := payments.Open(filepath.Join(t.TempDir(), "payments.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	stop := workers(o, p, s.ClientURL())
	defer stop()
	os := httptest.NewServer(o.Handler())
	defer os.Close()
	ps := httptest.NewServer(p.Handler())
	defer ps.Close()
	h, err := gateway.Handler(os.URL, ps.URL)
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(h)
	defer gw.Close()
	request(t, gw.URL, "POST", "/accounts", "student", "", "", 201)
	request(t, gw.URL, "POST", "/accounts", "student", "", "", 409)
	request(t, gw.URL, "POST", "/accounts/topups", "student", "topup", `{"amount":1000}`, 200)
	request(t, gw.URL, "POST", "/accounts/topups", "student", "topup", `{"amount":1000}`, 200)
	data := request(t, gw.URL, "POST", "/orders", "student", "order", `{"amount":300,"description":"Книга"}`, 202)
	var order domain.Order
	if err = json.Unmarshal(data, &order); err != nil {
		t.Fatal(err)
	}
	wait(t, func() bool {
		current, err := o.Get(ctx, "student", order.ID)
		return err == nil && current.Status == "FINISHED"
	})
	request(t, gw.URL, "GET", "/orders/"+order.ID, "student", "", "", 200)
	request(t, gw.URL, "GET", "/orders/"+order.ID, "other", "", "", 404)
	request(t, gw.URL, "POST", "/orders", "student", "order", `{"amount":300,"description":"Книга"}`, 200)
	request(t, gw.URL, "POST", "/orders", "student", "order", `{"amount":400,"description":"Книга"}`, 409)
	request(t, gw.URL, "POST", "/orders", "student", "", `{"amount":300,"description":"Книга"}`, 400)
	request(t, gw.URL, "POST", "/orders", "student", "bad", `{"amount":1.5,"description":"Книга"}`, 400)
	request(t, gw.URL, "GET", "/orders", "", "", "", 400)
	request(t, gw.URL, "GET", "/orders", "student", "", "", 200)

	// Повторяется уже опубликованное событие, включая новый идентификатор сообщения.
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	var payload []byte
	if err = o.DB.QueryRow("SELECT payload FROM outbox LIMIT 1").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var event domain.Event
	if err = json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		event.ID = domain.NewID()
		payload, _ = json.Marshal(event)
		if _, err = js.Publish(domain.OrderCreated, payload); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, func() bool { var n int; return p.DB.QueryRow("SELECT count(*) FROM inbox").Scan(&n) == nil && n >= 6 })
	a, err := p.Balance(ctx, "student")
	if err != nil || a.Balance != 700 {
		t.Fatalf("Повторное списание: %+v, %v", a, err)
	}
	if _, err = js.Publish(domain.OrderCreated, []byte("invalid-json")); err != nil {
		t.Fatal(err)
	}
	wait(t, func() bool {
		var n int
		return p.DB.QueryRow("SELECT count(*) FROM dead_letters").Scan(&n) == nil && n == 1
	})

	for _, tc := range []struct {
		user   string
		amount int64
		reason string
	}{{"student", 800, "INSUFFICIENT_FUNDS"}, {"missing", 100, "ACCOUNT_NOT_FOUND"}} {
		failed, _, err := o.Create(ctx, tc.user, domain.NewID(), tc.amount, "Заказ без оплаты")
		if err != nil {
			t.Fatal(err)
		}
		wait(t, func() bool {
			current, err := o.Get(ctx, tc.user, failed.ID)
			return err == nil && current.Status == "CANCELLED" && current.Reason == tc.reason
		})
	}
	ps.Close()
	request(t, gw.URL, "GET", "/accounts/balance", "student", "", "", 503)
}

func TestPendingOutboxAndUnacknowledgedResultRecover(t *testing.T) {
	s := broker(t)
	ctx := context.Background()
	o, err := orders.Open(filepath.Join(t.TempDir(), "orders.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer o.DB.Close()
	p, err := payments.Open(filepath.Join(t.TempDir(), "payments.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	p.Create(ctx, "student")
	p.TopUp(ctx, "student", "topup", 1000)
	order, _, err := o.Create(ctx, "student", "key", 300, "Отложенная оплата")
	if err != nil {
		t.Fatal(err)
	}
	current, _ := o.Get(ctx, "student", order.ID)
	if current.Status != "NEW" {
		t.Fatal("Заказ изменён без брокера и обработчиков")
	}
	stop := workers(o, p, s.ClientURL())
	wait(t, func() bool {
		current, err := o.Get(ctx, "student", order.ID)
		return err == nil && current.Status == "FINISHED"
	})
	stop()
	// Имитируется падение после PubAck, но до отметки отправки в Outbox.
	if _, err = o.DB.Exec("UPDATE outbox SET sent_at=NULL"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.DB.Exec("UPDATE outbox SET sent_at=NULL"); err != nil {
		t.Fatal(err)
	}
	stop = workers(o, p, s.ClientURL())
	defer stop()
	wait(t, func() bool {
		var n int
		return o.DB.QueryRow("SELECT count(*) FROM outbox WHERE sent_at IS NULL").Scan(&n) == nil && n == 0
	})
	a, err := p.Balance(ctx, "student")
	if err != nil || a.Balance != 700 {
		t.Fatalf("Повтор публикации привёл к списанию: %+v, %v", a, err)
	}
}
