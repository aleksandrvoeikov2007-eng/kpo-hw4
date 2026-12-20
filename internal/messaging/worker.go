package messaging

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"vyshmarket/internal/domain"
	"vyshmarket/internal/storage"
)

const Stream = "VYSHMARKET"

type Handler func(context.Context, domain.Event) error
type Worker struct {
	DB                    *sql.DB
	URL, Subject, Durable string
	Handle                Handler
}

func pause(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (w Worker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := w.session(ctx); err != nil && ctx.Err() == nil {
			log.Printf("Переподключение к брокеру: %v", err)
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func (w Worker) session(ctx context.Context) error {
	nc, err := nats.Connect(w.URL, nats.Timeout(2*time.Second), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream(nats.MaxWait(3 * time.Second))
	if err != nil {
		return err
	}
	_, err = js.AddStream(&nats.StreamConfig{Name: Stream, Subjects: []string{domain.OrderCreated, domain.PaymentCompleted}, Storage: nats.FileStorage, Retention: nats.LimitsPolicy, Replicas: 1})
	if err != nil {
		return err
	}
	_, err = js.AddConsumer(Stream, &nats.ConsumerConfig{Durable: w.Durable, FilterSubject: w.Subject, AckPolicy: nats.AckExplicitPolicy, AckWait: 5 * time.Second, MaxAckPending: 32, DeliverPolicy: nats.DeliverAllPolicy})
	if err != nil {
		return err
	}
	sub, err := js.PullSubscribe(w.Subject, w.Durable, nats.Bind(Stream, w.Durable))
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); w.publish(workerCtx, js) }()
	defer func() { cancel(); <-done }()
	for ctx.Err() == nil {
		messages, err := sub.Fetch(1, nats.MaxWait(time.Second))
		if errors.Is(err, nats.ErrTimeout) {
			continue
		}
		if err != nil {
			return err
		}
		for _, message := range messages {
			w.process(ctx, message)
		}
	}
	return nil
}

func (w Worker) process(ctx context.Context, message *nats.Msg) {
	var event domain.Event
	err := json.Unmarshal(message.Data, &event)
	if err == nil {
		err = w.Handle(ctx, event)
	} else {
		err = fmt.Errorf("%w: JSON события", domain.ErrInvalid)
	}
	if errors.Is(err, domain.ErrInvalid) || errors.Is(err, domain.ErrConflict) {
		// Ошибочные события сохраняются отдельно и не блокируют очередь.
		metadata, metaErr := message.Metadata()
		if metaErr != nil {
			log.Printf("Ошибка метаданных события: %v", metaErr)
			return
		}
		id := fmt.Sprintf("%s-%d", metadata.Stream, metadata.Sequence.Stream)
		err = storage.Reject(ctx, w.DB, id, message.Data, err)
	}
	if err != nil {
		log.Printf("Обработка события отложена: %v", err)
		if nakErr := message.NakWithDelay(time.Second); nakErr != nil {
			log.Printf("Ошибка повторной доставки: %v", nakErr)
		}
		return
	}
	// Подтверждение брокеру отправляется только после фиксации транзакции.
	ackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err = message.AckSync(nats.Context(ackCtx)); err != nil {
		log.Printf("Ошибка подтверждения события: %v", err)
	}
}

type Pending struct {
	ID, Subject string
	Data        []byte
}

func PendingMessages(ctx context.Context, db *sql.DB) ([]Pending, error) {
	rows, err := db.QueryContext(ctx, "SELECT id,subject,payload FROM outbox WHERE sent_at IS NULL ORDER BY created_at,id LIMIT 100")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Pending, 0)
	for rows.Next() {
		var item Pending
		if err = rows.Scan(&item.ID, &item.Subject, &item.Data); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (w Worker) publish(ctx context.Context, js nats.JetStreamContext) {
	for ctx.Err() == nil {
		items, err := PendingMessages(ctx, w.DB)
		if err != nil {
			log.Printf("Ошибка чтения Outbox: %v", err)
		}
		for _, item := range items {
			message := nats.NewMsg(item.Subject)
			message.Data = item.Data
			message.Header.Set(nats.MsgIdHdr, item.ID)
			publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, err = js.PublishMsg(message, nats.Context(publishCtx))
			cancel()
			if err != nil {
				log.Printf("Публикация будет повторена: %v", err)
				break
			}
			// Публикация подтверждена сервером JetStream; после сбоя допустима повторная отправка.
			if _, err = w.DB.ExecContext(ctx, "UPDATE outbox SET sent_at=? WHERE id=? AND sent_at IS NULL", domain.Now(), item.ID); err != nil {
				log.Printf("Не удалось отметить публикацию: %v", err)
				break
			}
		}
		if !pause(ctx, 200*time.Millisecond) {
			return
		}
	}
}
