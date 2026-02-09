package domain

import "time"

type Money int64

type Metadata struct {
	EventID       string
	CorrelationID string
}

type Account struct {
	Chpras      string
	PersonID    string
	LimitAmount Money
	Status      string
	CreatedAt   time.Time
	Metadata    Metadata
}

func NewAccount(chpras string, limit int64) Account {
	return Account{
		Chpras:      chpras,
		LimitAmount: Money(limit),
		Status:      "PENDING",
		CreatedAt:   time.Now(),
	}
}
