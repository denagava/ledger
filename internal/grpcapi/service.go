package grpcapi

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ledgerv1 "github.com/denagava/ledger/api/gen/ledger/v1"
	"github.com/denagava/ledger/internal/domain"
)

type Server struct {
	ledgerv1.UnimplementedLedgerServiceServer

	ledger domain.Ledger
	log    *slog.Logger
	now    func() time.Time
}

func NewServer(ledger domain.Ledger, log *slog.Logger) *Server {
	return &Server{ledger: ledger, log: log, now: time.Now}
}

func (s *Server) CreateTransfer(ctx context.Context, req *ledgerv1.CreateTransferRequest) (*ledgerv1.CreateTransferResponse, error) {
	from, err := domain.ParseAccountID(req.GetFromAccountId())
	if err != nil {
		return nil, invalidArgf("from_account_id is not a uuid")
	}
	to, err := domain.ParseAccountID(req.GetToAccountId())
	if err != nil {
		return nil, invalidArgf("to_account_id is not a uuid")
	}
	amount, err := moneyFromProto(req.GetAmount())
	if err != nil {
		return nil, s.fail(ctx, "CreateTransfer", err)
	}

	id, err := domain.NewTransactionID()
	if err != nil {
		return nil, s.fail(ctx, "CreateTransfer", err)
	}

	cmd := domain.TransferCommand{
		TransactionID:  id,
		IdempotencyKey: idempotencyKey(ctx),
		From:           from,
		To:             to,
		Amount:         amount,
		Reference:      req.GetReference(),
		At:             s.now(),
	}
	if err := cmd.Validate(); err != nil {
		return nil, s.fail(ctx, "CreateTransfer", err)
	}

	res, err := s.ledger.Transfer(ctx, cmd)
	if err != nil {
		return nil, s.fail(ctx, "CreateTransfer", err)
	}
	return &ledgerv1.CreateTransferResponse{
		Transaction: transactionToProto(res.Transaction),
		Replayed:    res.Replayed,
	}, nil
}

func (s *Server) GetTransaction(ctx context.Context, req *ledgerv1.GetTransactionRequest) (*ledgerv1.GetTransactionResponse, error) {
	id, err := domain.ParseTransactionID(req.GetTransactionId())
	if err != nil {
		return nil, invalidArgf("transaction_id is not a uuid")
	}

	t, err := s.ledger.Transaction(ctx, id)
	if err != nil {
		return nil, s.fail(ctx, "GetTransaction", err)
	}
	return &ledgerv1.GetTransactionResponse{Transaction: transactionToProto(t)}, nil
}

func (s *Server) GetBalance(ctx context.Context, req *ledgerv1.GetBalanceRequest) (*ledgerv1.GetBalanceResponse, error) {
	id, err := domain.ParseAccountID(req.GetAccountId())
	if err != nil {
		return nil, invalidArgf("account_id is not a uuid")
	}
	currency := domain.Currency(req.GetCurrency())
	if !currency.Known() {
		return nil, invalidArgf("currency %q is not supported", req.GetCurrency())
	}

	balance, err := s.ledger.Balance(ctx, id, currency)
	if err != nil {
		return nil, s.fail(ctx, "GetBalance", err)
	}
	return &ledgerv1.GetBalanceResponse{
		AccountId: id.String(),
		Balance:   moneyToProto(balance),
	}, nil
}

func (s *Server) ListEntries(ctx context.Context, req *ledgerv1.ListEntriesRequest) (*ledgerv1.ListEntriesResponse, error) {
	id, err := domain.ParseAccountID(req.GetAccountId())
	if err != nil {
		return nil, invalidArgf("account_id is not a uuid")
	}

	var currency domain.Currency
	if raw := req.GetCurrency(); raw != "" {
		currency = domain.Currency(raw)
		if !currency.Known() {
			return nil, invalidArgf("currency %q is not supported", raw)
		}
	}

	size := int(req.GetPageSize())
	switch {
	case size < 0:
		return nil, invalidArgf("page_size must not be negative")
	case size == 0:
		size = domain.DefaultEntryPageSize
	case size > domain.MaxEntryPageSize:
		size = domain.MaxEntryPageSize
	}

	var beforeID int64
	if token := req.GetPageToken(); token != "" {
		if beforeID, err = decodePageToken(token); err != nil {
			return nil, err
		}
	}

	page, err := s.ledger.Entries(ctx, domain.EntryQuery{
		AccountID: id,
		Currency:  currency,
		Limit:     size,
		BeforeID:  beforeID,
	})
	if err != nil {
		return nil, s.fail(ctx, "ListEntries", err)
	}

	out := &ledgerv1.ListEntriesResponse{Entries: make([]*ledgerv1.AccountEntry, len(page.Entries))}
	for i, e := range page.Entries {
		out.Entries[i] = accountEntryToProto(e)
	}
	if page.HasMore && len(page.Entries) > 0 {
		out.NextPageToken = encodePageToken(page.Entries[len(page.Entries)-1].ID)
	}
	return out, nil
}

// fail turns a domain error into a status. Unmapped errors are logged and
// reported as Internal so storage details never reach the client.
func (s *Server) fail(ctx context.Context, method string, err error) error {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}

	code, mapped := statusCode(err)
	if !mapped {
		s.log.ErrorContext(ctx, "unmapped error", "method", method, "error", err)
		return status.Error(codes.Internal, "internal error")
	}
	return status.Error(code, err.Error())
}
