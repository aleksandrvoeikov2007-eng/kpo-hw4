package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"vyshmarket/internal/domain"
)

type checker struct {
	base, user string
	client     *http.Client
}

func (c checker) call(method, path, key string, body any, status int, result any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, c.base+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", c.user)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	response, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, err = io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return err
	}
	if response.StatusCode != status {
		return fmt.Errorf("%s %s: HTTP %d вместо %d: %s", method, path, response.StatusCode, status, data)
	}
	if result != nil {
		return json.Unmarshal(data, result)
	}
	return nil
}

func (c checker) await(order domain.Order, status, reason string) error {
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		var current domain.Order
		if err := c.call("GET", "/orders/"+order.ID, "", nil, 200, &current); err != nil {
			return err
		}
		if current.Status == status && current.Reason == reason {
			return nil
		}
		if current.Status != "NEW" {
			return fmt.Errorf("неожиданный результат заказа: %+v", current)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("заказ %s не завершился за 45 секунд", order.ID)
}

func run() error {
	base := os.Getenv("BASE_URL")
	if base == "" {
		base = "http://localhost:8084"
	}
	c := checker{base: strings.TrimRight(base, "/"), user: "check-" + domain.NewID(), client: &http.Client{Timeout: 10 * time.Second}}
	if err := c.call("GET", "/health", "", nil, 200, nil); err != nil {
		return err
	}
	if err := c.call("POST", "/accounts", "", nil, 201, nil); err != nil {
		return err
	}
	if err := c.call("POST", "/accounts", "", nil, 409, nil); err != nil {
		return err
	}
	topupKey := domain.NewID()
	for i := 0; i < 2; i++ {
		if err := c.call("POST", "/accounts/topups", topupKey, map[string]int64{"amount": 10000}, 200, nil); err != nil {
			return err
		}
	}
	var balance domain.Account
	if err := c.call("GET", "/accounts/balance", "", nil, 200, &balance); err != nil {
		return err
	}
	if balance.Balance != 10000 {
		return fmt.Errorf("повторное пополнение изменило баланс: %d", balance.Balance)
	}
	log.Print("Счёт и идемпотентное пополнение проверены")
	key := domain.NewID()
	body := map[string]any{"amount": 3000, "description": "Проверочный заказ"}
	var order, repeated domain.Order
	if err := c.call("POST", "/orders", key, body, 202, &order); err != nil {
		return err
	}
	if err := c.call("POST", "/orders", key, body, 200, &repeated); err != nil {
		return err
	}
	if repeated.ID != order.ID {
		return fmt.Errorf("повторная отправка создала новый заказ")
	}
	if err := c.await(order, "FINISHED", ""); err != nil {
		return err
	}
	var list []domain.Order
	if err := c.call("GET", "/orders", "", nil, 200, &list); err != nil {
		return err
	}
	if len(list) != 1 {
		return fmt.Errorf("повторная отправка увеличила список заказов")
	}
	log.Print("Создание заказа, список и успешная асинхронная оплата проверены")
	if err := c.call("POST", "/orders", domain.NewID(), map[string]any{"amount": 100000, "description": "Недостаточно денег"}, 202, &order); err != nil {
		return err
	}
	if err := c.await(order, "CANCELLED", "INSUFFICIENT_FUNDS"); err != nil {
		return err
	}
	other := c
	other.user = "missing-" + domain.NewID()
	if err := other.call("POST", "/orders", domain.NewID(), map[string]any{"amount": 100, "description": "Нет счёта"}, 202, &order); err != nil {
		return err
	}
	if err := other.await(order, "CANCELLED", "ACCOUNT_NOT_FOUND"); err != nil {
		return err
	}
	if err := c.call("GET", "/orders/"+order.ID, "", nil, 404, nil); err != nil {
		return err
	}
	log.Print("Отказы оплаты и изоляция заказов пользователей проверены")
	var group sync.WaitGroup
	errorsCh := make(chan error, 20)
	for i := 0; i < 20; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			errorsCh <- c.call("POST", "/accounts/topups", domain.NewID(), map[string]int64{"amount": 100}, 200, nil)
		}()
	}
	group.Wait()
	close(errorsCh)
	for err := range errorsCh {
		if err != nil {
			return err
		}
	}
	if err := c.call("GET", "/accounts/balance", "", nil, 200, &balance); err != nil {
		return err
	}
	if balance.Balance != 9000 {
		return fmt.Errorf("параллельные операции нарушили баланс: %d вместо 9000", balance.Balance)
	}
	log.Printf("Все HTTP-проверки пройдены. Пользователь: %s; итоговый баланс: %d копеек", c.user, balance.Balance)
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
