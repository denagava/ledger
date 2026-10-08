package grpcapi

import (
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	ledgerv1 "github.com/denagava/ledger/api/gen/ledger/v1"
	"github.com/denagava/ledger/internal/domain"
)

func moneyToProto(m domain.Money) *ledgerv1.Money {
	exp, _ := m.Currency.Exponent()
	return &ledgerv1.Money{
		Units:     m.Amount,
		Currency:  string(m.Currency),
		Exponent:  exp,
		Formatted: m.Format(),
	}
}

func moneyFromProto(p *ledgerv1.Money) (domain.Money, error) {
	if p == nil {
		return domain.Money{}, invalidArgf("amount is required")
	}
	// exponent and formatted are output only; a client that sets them probably
	// means major units, and guessing would move the wrong amount of money
	if p.GetExponent() != 0 || p.GetFormatted() != "" {
		return domain.Money{}, invalidArgf("amount.exponent and amount.formatted are output only")
	}

	currency := domain.Currency(p.GetCurrency())
	if !currency.Known() {
		return domain.Money{}, fmt.Errorf("%w: %q is not supported", domain.ErrInvalidCurrency, p.GetCurrency())
	}
	return domain.NewMoney(p.GetUnits(), currency)
}

func directionToProto(d domain.Direction) ledgerv1.Direction {
	switch d {
	case domain.Debit:
		return ledgerv1.Direction_DIRECTION_DEBIT
	case domain.Credit:
		return ledgerv1.Direction_DIRECTION_CREDIT
	default:
		return ledgerv1.Direction_DIRECTION_UNSPECIFIED
	}
}

func transactionToProto(t *domain.Transaction) *ledgerv1.Transaction {
	entries := make([]*ledgerv1.Entry, len(t.Entries))
	for i, e := range t.Entries {
		entries[i] = &ledgerv1.Entry{
			Seq:       int32(e.Seq),
			AccountId: e.AccountID.String(),
			Direction: directionToProto(e.Direction),
			Amount:    moneyToProto(e.Amount),
		}
	}
	return &ledgerv1.Transaction{
		TransactionId: t.ID.String(),
		Kind:          string(t.Kind),
		Reference:     t.Reference,
		CreatedAt:     timestamppb.New(t.CreatedAt),
		Entries:       entries,
	}
}

func accountEntryToProto(e domain.AccountEntry) *ledgerv1.AccountEntry {
	return &ledgerv1.AccountEntry{
		TransactionId: e.TransactionID.String(),
		Seq:           int32(e.Seq),
		AccountId:     e.AccountID.String(),
		Direction:     directionToProto(e.Direction),
		Amount:        moneyToProto(e.Amount),
		CreatedAt:     timestamppb.New(e.CreatedAt),
	}
}
