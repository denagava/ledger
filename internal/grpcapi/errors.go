package grpcapi

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/denagava/ledger/internal/domain"
)

var codeByError = []struct {
	err  error
	code codes.Code
}{
	{domain.ErrMissingIdempotencyKey, codes.InvalidArgument},
	{domain.ErrIdempotencyKeyTooLong, codes.InvalidArgument},
	{domain.ErrIdempotencyKeyReused, codes.FailedPrecondition},
	{domain.ErrIdempotencyInFlight, codes.Aborted},
	{domain.ErrConflictRetriesExhausted, codes.Aborted},

	{domain.ErrInsufficientFunds, codes.FailedPrecondition},
	{domain.ErrCurrencyNotOpen, codes.FailedPrecondition},
	{domain.ErrAccountNotFound, codes.NotFound},
	{domain.ErrTransactionNotFound, codes.NotFound},
	{domain.ErrDuplicateTransaction, codes.AlreadyExists},

	{domain.ErrInvalidCurrency, codes.InvalidArgument},
	{domain.ErrCurrencyMismatch, codes.InvalidArgument},
	{domain.ErrOverflow, codes.InvalidArgument},
	{domain.ErrNonPositiveAmount, codes.InvalidArgument},
	{domain.ErrInvalidKind, codes.InvalidArgument},
	{domain.ErrInvalidDirection, codes.InvalidArgument},
	{domain.ErrZeroID, codes.InvalidArgument},
	{domain.ErrSameAccount, codes.InvalidArgument},
	{domain.ErrTooFewEntries, codes.InvalidArgument},
	{domain.ErrSingleTarget, codes.InvalidArgument},

	// reaching this through the API means the server built a broken transaction
	{domain.ErrNotBalanced, codes.Internal},
}

func statusCode(err error) (codes.Code, bool) {
	for _, m := range codeByError {
		if errors.Is(err, m.err) {
			return m.code, true
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return codes.Canceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, true
	}
	return codes.Internal, false
}

func invalidArgf(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}
