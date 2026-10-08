package grpcapi

import (
	"encoding/base64"
	"strconv"
	"strings"
)

const cursorPrefix = "e1:"

func encodePageToken(beforeID int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(cursorPrefix + strconv.FormatInt(beforeID, 10)))
}

func decodePageToken(token string) (int64, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, invalidArgf("page_token is malformed")
	}
	s, ok := strings.CutPrefix(string(raw), cursorPrefix)
	if !ok {
		return 0, invalidArgf("page_token is malformed")
	}
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		return 0, invalidArgf("page_token is malformed")
	}
	return id, nil
}
