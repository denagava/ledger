package grpcapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	ledgerv1 "github.com/denagava/ledger/api/gen/ledger/v1"
	"github.com/denagava/ledger/internal/domain"
)

const (
	accountA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	accountB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

type stubLedger struct {
	transfer    func(context.Context, domain.TransferCommand) (domain.TransferResult, error)
	transaction func(context.Context, domain.TransactionID) (*domain.Transaction, error)
	balance     func(context.Context, domain.AccountID, domain.Currency) (domain.Money, error)
	entries     func(context.Context, domain.EntryQuery) (domain.EntryPage, error)
}

func (s *stubLedger) Transfer(ctx context.Context, cmd domain.TransferCommand) (domain.TransferResult, error) {
	return s.transfer(ctx, cmd)
}

func (s *stubLedger) Transaction(ctx context.Context, id domain.TransactionID) (*domain.Transaction, error) {
	return s.transaction(ctx, id)
}

func (s *stubLedger) Balance(ctx context.Context, id domain.AccountID, c domain.Currency) (domain.Money, error) {
	return s.balance(ctx, id, c)
}

func (s *stubLedger) Entries(ctx context.Context, q domain.EntryQuery) (domain.EntryPage, error) {
	return s.entries(ctx, q)
}

type harness struct {
	rest *httptest.Server
	grpc ledgerv1.LedgerServiceClient
}

func newHarness(t *testing.T, stub *stubLedger) *harness {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	srv := grpc.NewServer()
	ledgerv1.RegisterLedgerServiceServer(srv, NewServer(stub, slog.New(slog.DiscardHandler)))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	mux := NewGatewayMux()
	if err := ledgerv1.RegisterLedgerServiceHandler(context.Background(), mux, conn); err != nil {
		t.Fatal(err)
	}
	rest := httptest.NewServer(mux)
	t.Cleanup(rest.Close)

	return &harness{rest: rest, grpc: ledgerv1.NewLedgerServiceClient(conn)}
}

func (h *harness) do(t *testing.T, method, path, body string, headers map[string]string) (int, string) {
	t.Helper()

	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, h.rest.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	res, err := h.rest.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(raw)
}

type restMoney struct {
	Units     string `json:"units"`
	Currency  string `json:"currency"`
	Exponent  int    `json:"exponent"`
	Formatted string `json:"formatted"`
}

type restEntry struct {
	Seq       int       `json:"seq"`
	AccountID string    `json:"account_id"`
	Direction string    `json:"direction"`
	Amount    restMoney `json:"amount"`
}

type restTransferResponse struct {
	Transaction struct {
		TransactionID string      `json:"transaction_id"`
		Kind          string      `json:"kind"`
		Reference     string      `json:"reference"`
		Entries       []restEntry `json:"entries"`
	} `json:"transaction"`
	Replayed bool `json:"replayed"`
}

func transferBody(from, to, units, currency string) string {
	return `{"from_account_id":"` + from + `","to_account_id":"` + to +
		`","amount":{"units":"` + units + `","currency":"` + currency + `"}}`
}

func echoTransfer(captured *domain.TransferCommand) func(context.Context, domain.TransferCommand) (domain.TransferResult, error) {
	return func(_ context.Context, cmd domain.TransferCommand) (domain.TransferResult, error) {
		*captured = cmd
		t, err := cmd.Transaction()
		if err != nil {
			return domain.TransferResult{}, err
		}
		return domain.TransferResult{Transaction: t}, nil
	}
}

func TestCreateTransferOverREST(t *testing.T) {
	var got domain.TransferCommand
	h := newHarness(t, &stubLedger{transfer: echoTransfer(&got)})

	body := `{"from_account_id":"` + accountA + `","to_account_id":"` + accountB +
		`","amount":{"units":"1000","currency":"RUB"},"reference":"order-7"}`
	code, raw := h.do(t, http.MethodPost, "/v1/transfers", body, map[string]string{
		"Idempotency-Key": "key-1",
	})
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}

	if got.IdempotencyKey != "key-1" {
		t.Errorf("idempotency key: got %q, want key-1", got.IdempotencyKey)
	}
	if got.Amount != (domain.Money{Amount: 1000, Currency: "RUB"}) {
		t.Errorf("amount: got %+v", got.Amount)
	}
	if got.From.String() != accountA || got.To.String() != accountB {
		t.Errorf("accounts: got %s -> %s", got.From, got.To)
	}
	if got.Reference != "order-7" {
		t.Errorf("reference: got %q", got.Reference)
	}
	if got.TransactionID.IsZero() {
		t.Error("transaction id was not generated")
	}

	var res restTransferResponse
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatal(err)
	}
	if res.Transaction.Kind != "transfer" {
		t.Errorf("kind: got %q", res.Transaction.Kind)
	}
	if len(res.Transaction.Entries) != 2 {
		t.Fatalf("entries: got %d, want 2: %s", len(res.Transaction.Entries), raw)
	}

	debit := res.Transaction.Entries[0]
	if debit.AccountID != accountB || debit.Direction != "DIRECTION_DEBIT" {
		t.Errorf("first entry must debit the receiver: %+v", debit)
	}
	if debit.Amount.Units != "1000" || debit.Amount.Exponent != 2 || debit.Amount.Formatted != "10.00" {
		t.Errorf("money: got %+v", debit.Amount)
	}
}

func TestCreateTransferRejects(t *testing.T) {
	withKey := map[string]string{"Idempotency-Key": "k"}

	tests := []struct {
		name    string
		body    string
		headers map[string]string
		code    int
		message string
	}{
		{
			"no idempotency key",
			transferBody(accountA, accountB, "100", "RUB"),
			nil,
			http.StatusBadRequest,
			"idempotency key is required",
		},
		{
			"output only money fields",
			`{"from_account_id":"` + accountA + `","to_account_id":"` + accountB +
				`","amount":{"units":"10","currency":"RUB","formatted":"10.00"}}`,
			withKey,
			http.StatusBadRequest,
			"output only",
		},
		{
			"unknown json field",
			`{"from_account_id":"` + accountA + `","to_account_id":"` + accountB +
				`","amount":{"units":"10","currency":"RUB"},"amuont":"typo"}`,
			withKey,
			http.StatusBadRequest,
			"",
		},
		{
			"unsupported currency",
			transferBody(accountA, accountB, "10", "XYZ"),
			withKey,
			http.StatusBadRequest,
			"not supported",
		},
		{
			"zero amount",
			transferBody(accountA, accountB, "0", "RUB"),
			withKey,
			http.StatusBadRequest,
			"positive",
		},
		{
			"same account",
			transferBody(accountA, accountA, "10", "RUB"),
			withKey,
			http.StatusBadRequest,
			"same",
		},
		{
			"account id is not a uuid",
			transferBody("nope", accountB, "10", "RUB"),
			withKey,
			http.StatusBadRequest,
			"uuid",
		},
	}

	var ignored domain.TransferCommand
	h := newHarness(t, &stubLedger{transfer: echoTransfer(&ignored)})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, raw := h.do(t, http.MethodPost, "/v1/transfers", tc.body, tc.headers)
			if code != tc.code {
				t.Fatalf("status: got %d, want %d: %s", code, tc.code, raw)
			}
			if tc.message != "" && !strings.Contains(raw, tc.message) {
				t.Fatalf("body %q does not mention %q", raw, tc.message)
			}
		})
	}
}

func TestErrorMapping(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		code   int
		reason string
	}{
		{"insufficient funds", domain.ErrInsufficientFunds, http.StatusBadRequest, "INSUFFICIENT_FUNDS"},
		{"currency not open", domain.ErrCurrencyNotOpen, http.StatusBadRequest, "CURRENCY_NOT_OPEN"},
		{"key reused", domain.ErrIdempotencyKeyReused, http.StatusBadRequest, "IDEMPOTENCY_KEY_REUSED"},
		{"account not found", domain.ErrAccountNotFound, http.StatusNotFound, "ACCOUNT_NOT_FOUND"},
		{"in flight", domain.ErrIdempotencyInFlight, http.StatusConflict, "IDEMPOTENCY_KEY_IN_FLIGHT"},
		{"duplicate", domain.ErrDuplicateTransaction, http.StatusConflict, "DUPLICATE_TRANSACTION"},
	}

	body := transferBody(accountA, accountB, "10", "RUB")

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, &stubLedger{
				transfer: func(context.Context, domain.TransferCommand) (domain.TransferResult, error) {
					return domain.TransferResult{}, tc.err
				},
			})
			code, raw := h.do(t, http.MethodPost, "/v1/transfers", body, map[string]string{"Idempotency-Key": "k"})
			if code != tc.code {
				t.Fatalf("status: got %d, want %d: %s", code, tc.code, raw)
			}
			if !strings.Contains(raw, tc.err.Error()) {
				t.Errorf("body %q does not carry the message", raw)
			}
			if !strings.Contains(raw, `"reason":"`+tc.reason+`"`) {
				t.Errorf("body %q does not carry reason %s", raw, tc.reason)
			}
		})
	}
}

func TestUnmappedErrorIsHiddenBehind500(t *testing.T) {
	h := newHarness(t, &stubLedger{
		transfer: func(context.Context, domain.TransferCommand) (domain.TransferResult, error) {
			return domain.TransferResult{}, errors.New("pq: relation entries does not exist")
		},
	})

	code, raw := h.do(t, http.MethodPost, "/v1/transfers",
		transferBody(accountA, accountB, "10", "RUB"), map[string]string{"Idempotency-Key": "k"})

	if code != http.StatusInternalServerError {
		t.Fatalf("status: got %d, want 500: %s", code, raw)
	}
	if strings.Contains(raw, "entries") || strings.Contains(raw, "pq:") {
		t.Fatalf("storage detail leaked to the client: %s", raw)
	}
}

func TestIdempotencyKeyOverGRPCMetadata(t *testing.T) {
	var got domain.TransferCommand
	h := newHarness(t, &stubLedger{transfer: echoTransfer(&got)})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, IdempotencyHeader, "grpc-key")

	if _, err := h.grpc.CreateTransfer(ctx, &ledgerv1.CreateTransferRequest{
		FromAccountId: accountA,
		ToAccountId:   accountB,
		Amount:        &ledgerv1.Money{Units: 250, Currency: "RUB"},
	}); err != nil {
		t.Fatal(err)
	}
	if got.IdempotencyKey != "grpc-key" {
		t.Fatalf("idempotency key: got %q, want grpc-key", got.IdempotencyKey)
	}
}

func TestGetBalanceOverREST(t *testing.T) {
	h := newHarness(t, &stubLedger{
		balance: func(_ context.Context, id domain.AccountID, c domain.Currency) (domain.Money, error) {
			if id.String() != accountA || c != "RUB" {
				t.Errorf("unexpected args: %s %s", id, c)
			}
			return domain.Money{Amount: -12345, Currency: "RUB"}, nil
		},
	})

	code, raw := h.do(t, http.MethodGet, "/v1/accounts/"+accountA+"/balances/RUB", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}

	var res struct {
		AccountID string    `json:"account_id"`
		Balance   restMoney `json:"balance"`
	}
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		t.Fatal(err)
	}
	if res.Balance.Units != "-12345" || res.Balance.Formatted != "-123.45" {
		t.Fatalf("balance: got %+v", res.Balance)
	}
}

func TestListEntriesPagination(t *testing.T) {
	page := domain.EntryPage{
		Entries: []domain.AccountEntry{
			{ID: 90, Seq: 1, Direction: domain.Debit, Amount: domain.Money{Amount: 300, Currency: "RUB"}, CreatedAt: time.Now()},
			{ID: 77, Seq: 2, Direction: domain.Credit, Amount: domain.Money{Amount: 300, Currency: "RUB"}, CreatedAt: time.Now()},
		},
		HasMore: true,
	}

	var queries []domain.EntryQuery
	h := newHarness(t, &stubLedger{
		entries: func(_ context.Context, q domain.EntryQuery) (domain.EntryPage, error) {
			queries = append(queries, q)
			if q.BeforeID != 0 {
				return domain.EntryPage{}, nil
			}
			return page, nil
		},
	})

	code, raw := h.do(t, http.MethodGet, "/v1/accounts/"+accountA+"/entries?currency=RUB&page_size=2", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}

	var first struct {
		Entries       []restEntry `json:"entries"`
		NextPageToken string      `json:"next_page_token"`
	}
	if err := json.Unmarshal([]byte(raw), &first); err != nil {
		t.Fatal(err)
	}
	if len(first.Entries) != 2 || first.NextPageToken == "" {
		t.Fatalf("first page: %s", raw)
	}

	code, raw = h.do(t, http.MethodGet, "/v1/accounts/"+accountA+"/entries?page_token="+first.NextPageToken, "", nil)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}

	if len(queries) != 2 {
		t.Fatalf("got %d queries", len(queries))
	}
	if queries[0].Limit != 2 || queries[0].Currency != "RUB" || queries[0].BeforeID != 0 {
		t.Errorf("first query: %+v", queries[0])
	}
	if queries[1].BeforeID != 77 {
		t.Errorf("second query: got BeforeID %d, want 77", queries[1].BeforeID)
	}
	if queries[1].Limit != domain.DefaultEntryPageSize {
		t.Errorf("page_size must fall back to the default, got %d", queries[1].Limit)
	}
}

func TestListEntriesClampsPageSize(t *testing.T) {
	var got domain.EntryQuery
	h := newHarness(t, &stubLedger{
		entries: func(_ context.Context, q domain.EntryQuery) (domain.EntryPage, error) {
			got = q
			return domain.EntryPage{}, nil
		},
	})

	code, raw := h.do(t, http.MethodGet, "/v1/accounts/"+accountA+"/entries?page_size=100000", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, raw)
	}
	if got.Limit != domain.MaxEntryPageSize {
		t.Fatalf("limit: got %d, want %d", got.Limit, domain.MaxEntryPageSize)
	}
}
