package grpcapi

import "testing"

func TestPageTokenRoundTrip(t *testing.T) {
	for _, id := range []int64{1, 42, 1 << 40} {
		got, err := decodePageToken(encodePageToken(id))
		if err != nil {
			t.Fatalf("id %d: %v", id, err)
		}
		if got != id {
			t.Fatalf("got %d, want %d", got, id)
		}
	}
}

func TestPageTokenRejectsGarbage(t *testing.T) {
	for _, token := range []string{"!!!", "", "YWJj", encodePageToken(0), encodePageToken(-1)} {
		if _, err := decodePageToken(token); err == nil {
			t.Errorf("token %q was accepted", token)
		}
	}
}
