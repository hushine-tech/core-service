package binance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance/marginmode"
)

type futuresModeReader struct {
	baseURL    string
	httpClient *http.Client
}

type positionSideModeResponse struct {
	DualSidePosition *bool  `json:"dualSidePosition"`
	Code             int    `json:"code"`
	Msg              string `json:"msg"`
}

type symbolConfigModeResponse struct {
	Symbol     string `json:"symbol"`
	MarginType string `json:"marginType"`
	Code       int    `json:"code"`
	Msg        string `json:"msg"`
}

func (r futuresModeReader) GetFuturesPositionMode(ctx context.Context, req adapter.FuturesModeRequest) (string, error) {
	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/fapi/v1/positionSide/dual", nil, req.Credential)
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/positionSide/dual", statusCode, body, req.Credential)
	}
	raw, err := decodePositionSideModeResponse(body)
	if err != nil {
		return "", err
	}
	if raw.Code != 0 {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/positionSide/dual", http.StatusOK, body, req.Credential)
	}
	if raw.DualSidePosition == nil {
		return "", fmt.Errorf("binance position-side mode response did not include dualSidePosition")
	}
	if *raw.DualSidePosition {
		return "hedge", nil
	}
	return "one_way", nil
}

func (r futuresModeReader) GetFuturesSymbolMarginMode(ctx context.Context, req adapter.FuturesModeRequest) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(req.Symbol))
	if symbol == "" {
		return "", fmt.Errorf("futures margin-mode query requires symbol")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	body, statusCode, err := r.signedRequest(ctx, http.MethodGet, "/fapi/v1/symbolConfig", params, req.Credential)
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", statusCode, body, req.Credential)
	}
	raw, err := decodeSymbolConfigModeResponse(body)
	if err != nil {
		return "", err
	}
	if len(raw) != 1 {
		return "", fmt.Errorf("binance symbolConfig response must contain exactly one %s configuration", symbol)
	}
	if raw[0].Code != 0 {
		return "", binanceStatusError(http.MethodGet, "/fapi/v1/symbolConfig", http.StatusOK, body, req.Credential)
	}
	if strings.ToUpper(strings.TrimSpace(raw[0].Symbol)) != symbol {
		return "", fmt.Errorf("binance symbolConfig response did not include %s", symbol)
	}
	mode, err := marginmode.NormalizeFutures(raw[0].MarginType)
	if err != nil {
		return "", err
	}
	return mode, nil
}

func decodePositionSideModeResponse(body []byte) (positionSideModeResponse, error) {
	if err := rejectDuplicateJSONMembers(body, "dualSidePosition", "code", "msg"); err != nil {
		return positionSideModeResponse{}, fmt.Errorf("decode binance position-side mode response: %w", err)
	}
	var raw positionSideModeResponse
	if err := json.Unmarshal(body, &raw); err != nil {
		return positionSideModeResponse{}, fmt.Errorf("decode binance position-side mode response: %w", err)
	}
	return raw, nil
}

func decodeSymbolConfigModeResponse(body []byte) ([]symbolConfigModeResponse, error) {
	var rows []json.RawMessage
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, fmt.Errorf("decode binance symbolConfig response: %w", err)
	}
	decoded := make([]symbolConfigModeResponse, len(rows))
	for index, row := range rows {
		if err := rejectDuplicateJSONMembers(row, "symbol", "marginType", "code", "msg"); err != nil {
			return nil, fmt.Errorf("decode binance symbolConfig response row %d: %w", index, err)
		}
		if err := json.Unmarshal(row, &decoded[index]); err != nil {
			return nil, fmt.Errorf("decode binance symbolConfig response row %d: %w", index, err)
		}
	}
	return decoded, nil
}

// rejectDuplicateJSONMembers preserves normal Binance response compatibility
// while refusing repeated members that affect mode or error interpretation.
func rejectDuplicateJSONMembers(body []byte, members ...string) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	opening, ok := token.(json.Delim)
	if !ok || opening != '{' {
		return fmt.Errorf("expected JSON object")
	}
	seen := make(map[string]struct{}, len(members))
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		member, ok := token.(string)
		if !ok {
			return fmt.Errorf("expected JSON object member")
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
		memberKey, watched := matchingJSONMember(member, members)
		if !watched {
			continue
		}
		if _, duplicate := seen[memberKey]; duplicate {
			return fmt.Errorf("duplicate JSON member %q", member)
		}
		seen[memberKey] = struct{}{}
	}
	token, err = decoder.Token()
	if err != nil {
		return err
	}
	closing, ok := token.(json.Delim)
	if !ok || closing != '}' {
		return fmt.Errorf("expected JSON object end")
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}

// matchingJSONMember follows encoding/json's case-folding semantics so the
// strict pass and the subsequent struct decoder identify the same fields.
func matchingJSONMember(member string, watched []string) (string, bool) {
	for _, canonical := range watched {
		if bytes.EqualFold([]byte(member), []byte(canonical)) {
			return canonical, true
		}
	}
	return "", false
}

func (r futuresModeReader) signedRequest(ctx context.Context, method, path string, params url.Values, credential adapter.ParsedCredential) ([]byte, int, error) {
	return futuresLeverageManager{baseURL: r.baseURL, httpClient: r.httpClient}.signedRequest(ctx, method, path, params, credential)
}
