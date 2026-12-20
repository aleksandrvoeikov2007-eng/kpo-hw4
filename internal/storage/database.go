package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
	"vyshmarket/internal/domain"
)

const commonSchema = `
CREATE TABLE IF NOT EXISTS outbox (
 id TEXT PRIMARY KEY, subject TEXT NOT NULL, payload BLOB NOT NULL,
 created_at TEXT NOT NULL, sent_at TEXT
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(created_at) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS inbox (
 message_id TEXT PRIMARY KEY, processed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dead_letters (
 message_id TEXT PRIMARY KEY, payload BLOB NOT NULL, error TEXT NOT NULL, created_at TEXT NOT NULL
);`

func Open(filename, schema string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", filename)
	if err != nil {
		return nil, err
	}
	// Одно соединение сериализует транзакции экземпляра сервиса.
	db.SetMaxOpenConns(1)
	for _, statement := range []string{"PRAGMA busy_timeout=5000", "PRAGMA journal_mode=WAL", "PRAGMA synchronous=FULL", "PRAGMA foreign_keys=ON", commonSchema, schema} {
		if _, err = db.Exec(statement); err != nil {
			db.Close()
			return nil, err
		}
	}
	return db, nil
}

func Enqueue(ctx context.Context, tx *sql.Tx, event domain.Event) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO outbox(id,subject,payload,created_at) VALUES(?,?,?,?)", event.ID, event.Type, data, domain.Now())
	return err
}

func Receive(ctx context.Context, tx *sql.Tx, id string) (bool, error) {
	result, err := tx.ExecContext(ctx, "INSERT INTO inbox(message_id,processed_at) VALUES(?,?) ON CONFLICT DO NOTHING", id, domain.Now())
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

func Reject(ctx context.Context, db *sql.DB, id string, data []byte, cause error) error {
	_, err := db.ExecContext(ctx, "INSERT INTO dead_letters(message_id,payload,error,created_at) VALUES(?,?,?,?) ON CONFLICT DO NOTHING", id, data, cause.Error(), domain.Now())
	return err
}
