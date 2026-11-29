package grpcapi

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/denagava/ledger/internal/domain"
)

// errorDomain goes into google.rpc.ErrorInfo next to the reason: clients branch
// on the reason and never have to parse the message.
const errorDomain = "ledger"

type errorMapping struct {
	err    error
	code   codes.Code
	reason string
}

var codeByError = []errorMapping{
	{domain.ErrMissingIdempotencyKey, codes.InvalidArgument, "IDEMPOTENCY_KEY_MISSING"},
	{domain.ErrIdempotencyKeyTooLong, codes.InvalidArgument, "IDEMPOTENCY_KEY_TOO_LONG"},
	{domain.ErrIdempotencyKeyReused, codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED"},
	{domain.ErrIdempotencyInFlight, codes.Aborted, "IDEMPOTENCY_KEY_IN_FLIGHT"},
	{domain.ErrConflictRetriesExhausted, codes.Aborted, "CONFLICT_RETRIES_EXHAUSTED"},

	{domain.ErrInsufficientFunds, codes.FailedPrecondition, "INSUFFICIENT_FUNDS"},
	{domain.ErrCurrencyNotOpen, codes.FailedPrecondition, "CURRENCY_NOT_OPEN"},
	{domain.ErrAccountNotFound, codes.NotFound, "ACCOUNT_NOT_FOUND"},
	{domain.ErrTransactionNotFound, codes.NotFound, "TRANSACTION_NOT_FOUND"},
	{domain.ErrDuplicateTransaction, codes.AlreadyExists, "DUPLICATE_TRANSACTION"},

	{domain.ErrInvalidCurrency, codes.InvalidArgument, "INVALID_CURRENCY"},
	{domain.ErrCurrencyMismatch, codes.InvalidArgument, "CURRENCY_MISMATCH"},
	{domain.ErrOverflow, codes.InvalidArgument, "AMOUNT_OVERFLOW"},
	{domain.ErrNonPositiveAmount, codes.InvalidArgument, "NON_POSITIVE_AMOUNT"},
	{domain.ErrInvalidKind, codes.InvalidArgument, "INVALID_KIND"},
	{domain.ErrInvalidDirection, codes.InvalidArgument, "INVALID_DIRECTION"},
	{domain.ErrZeroID, codes.InvalidArgument, "ZERO_ID"},
	{domain.ErrSameAccount, codes.InvalidArgument, "SAME_ACCOUNT"},
	{domain.ErrTooFewEntries, codes.InvalidArgument, "TOO_FEW_ENTRIES"},
	{domain.ErrSingleTarget, codes.InvalidArgument, "SINGLE_TARGET"},

	// reaching this through the API means the server built a broken transaction
	{domain.ErrNotBalanced, codes.Internal, ""},
}

func lookup(err error) (errorMapping, bool) {
	for _, m := range codeByError {
		if errors.Is(err, m.err) {
			return m, true
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return errorMapping{code: codes.Canceled}, true
	case errors.Is(err, context.DeadlineExceeded):
		return errorMapping{code: codes.DeadlineExceeded}, true
	}
	return errorMapping{}, false
}

func (m errorMapping) status(err error) error {
	st := status.New(m.code, err.Error())
	if m.reason == "" {
		return st.Err()
	}
	detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{Reason: m.reason, Domain: errorDomain})
	if detailErr != nil {
		return st.Err()
	}
	return detailed.Err()
}

func invalidArgf(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}
