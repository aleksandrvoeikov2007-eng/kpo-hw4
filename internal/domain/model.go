package domain

import (
	"crypto/rand"
	"errors"
	"regexp"
	"time"
)

const MaxMoney int64 = 1_000_000_000_000
const OrderCreated = "orders.created"
const PaymentCompleted = "payments.completed"

var ErrNotFound = errors.New("запись не найдена")
var ErrConflict = errors.New("операция конфликтует с существующей записью")
var ErrInvalid = errors.New("некорректные данные")
var identifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

func ValidID(id string) bool        { return identifier.MatchString(id) }
func ValidAmount(amount int64) bool { return amount > 0 && amount <= MaxMoney }
func NewID() string                 { return rand.Text() }
func Now() string                   { return time.Now().UTC().Format(time.RFC3339Nano) }

type Account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

type Order struct {
	ID          string `json:"id"`
	UserID      string `json:"user_id"`
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
	Status      string `json:"status"`
	Reason      string `json:"reason,omitempty"`
	CreatedAt   string `json:"created_at"`
}

type Event struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
	Status  string `json:"status,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

func (e Event) Valid(expected string) bool {
	if !ValidID(e.ID) || !ValidID(e.OrderID) || !ValidID(e.UserID) || !ValidAmount(e.Amount) || e.Type != expected {
		return false
	}
	if expected == OrderCreated {
		return e.Status == "" && e.Reason == ""
	}
	return (e.Status == "FINISHED" && e.Reason == "") || (e.Status == "CANCELLED" && (e.Reason == "ACCOUNT_NOT_FOUND" || e.Reason == "INSUFFICIENT_FUNDS"))
}
