package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"vyshmarket/internal/domain"
)

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("Ошибка ответа: %v", err)
	}
}

func Fail(w http.ResponseWriter, status int, code, message string) {
	JSON(w, status, map[string]string{"code": code, "message": message})
}

func Error(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		Fail(w, 404, "not_found", "Запись не найдена")
	case errors.Is(err, domain.ErrConflict):
		Fail(w, 409, "conflict", "Запись уже существует, ключ повторён с другими данными или превышен лимит баланса")
	case errors.Is(err, domain.ErrInvalid):
		Fail(w, 400, "invalid_request", "Некорректные данные запроса")
	default:
		log.Printf("Ошибка операции: %v", err)
		Fail(w, 500, "storage_error", "Не удалось выполнить операцию с хранилищем")
	}
}

func Decode(w http.ResponseWriter, r *http.Request, target any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		Fail(w, 400, "invalid_json", "Ожидается корректный JSON")
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		Fail(w, 400, "invalid_json", "Ожидается один объект JSON")
		return false
	}
	return true
}

func User(w http.ResponseWriter, r *http.Request) (string, bool) {
	user := r.Header.Get("X-User-ID")
	if !domain.ValidID(user) {
		Fail(w, 400, "invalid_user", "Укажите X-User-ID: от 1 до 80 латинских букв, цифр, дефисов или подчёркиваний")
		return "", false
	}
	return user, true
}

func Key(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := r.Header.Get("Idempotency-Key")
	if !domain.ValidID(key) {
		Fail(w, 400, "invalid_key", "Укажите Idempotency-Key: от 1 до 80 латинских букв, цифр, дефисов или подчёркиваний")
		return "", false
	}
	return key, true
}

func Health(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := db.PingContext(r.Context()); err != nil {
			Fail(w, 503, "database_unavailable", "База данных недоступна")
			return
		}
		JSON(w, 200, map[string]string{"status": "ok"})
	}
}

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func Context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func Serve(ctx context.Context, addr string, handler http.Handler) error {
	server := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server.Shutdown(shutdown)
		case <-done:
		}
	}()
	log.Printf("HTTP-сервис слушает %s", addr)
	err := server.ListenAndServe()
	close(done)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
