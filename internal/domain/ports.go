package domain

import "context"

type Repository interface {
	CreateTransaction(ctx context.Context, t *Transaction) error
	Transaction(ctx context.Context, id TransactionID) (*Transaction, error)
	Balance(ctx context.Context, id AccountID, currency Currency) (Money, error)
}

type TxManager interface {
	InTx(ctx context.Context, fn func(ctx context.Context, r Repository) error) error
}
