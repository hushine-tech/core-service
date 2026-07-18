package binance

import (
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const (
	codeBinanceNetwork = "BINANCE_NETWORK"
	codeBinanceHTTP    = "BINANCE_HTTP"
	maxSafeErrorBytes  = 512
)

var (
	binanceSensitiveAssignment = regexp.MustCompile(`(?i)(api[_-]?key|x-mbx-apikey|api[_-]?secret|signature|authorization)(?:=|:|%3d)(?:\s|%20)*(?:%22|["']?)[^&\s,;"'}]+`)
	binanceURLQuery            = regexp.MustCompile(`(?i)(https?://[^\s?]+)\?[^\s]+`)
)

func binanceTransportError(method, path string, credential adapter.ParsedCredential, cause error) adapter.Error {
	message := "request failed"
	if cause != nil {
		message = cause.Error()
	}
	return adapter.Error{
		Code:      codeBinanceNetwork,
		Method:    method,
		Endpoint:  safeBinanceEndpoint(path),
		Message:   sanitizeBinanceText(message, credential),
		Retryable: true,
	}
}

func binanceStatusError(method, path string, status int, body []byte, credential adapter.ParsedCredential) adapter.Error {
	var payload binanceErrorResponse
	_ = json.Unmarshal(body, &payload)
	message := strings.TrimSpace(payload.Msg)
	if message == "" {
		message = http.StatusText(status)
	}
	if message == "" {
		message = "request rejected"
	}
	return adapter.Error{
		Code:        codeBinanceHTTP,
		Method:      method,
		Endpoint:    safeBinanceEndpoint(path),
		HTTPStatus:  status,
		BinanceCode: payload.Code,
		Message:     sanitizeBinanceText(message, credential),
		Retryable:   status == http.StatusTooManyRequests || status >= http.StatusInternalServerError,
	}
}

func sanitizeBinanceText(message string, credential adapter.ParsedCredential) string {
	message = strings.TrimSpace(message)
	for _, secret := range []string{
		credential.Metadata["api_key"],
		credential.Metadata["api_secret"],
		string(credential.Raw),
	} {
		secret = strings.TrimSpace(secret)
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "[REDACTED]")
			if escaped := url.QueryEscape(secret); escaped != secret {
				message = strings.ReplaceAll(message, escaped, "[REDACTED]")
			}
		}
	}
	message = binanceURLQuery.ReplaceAllString(message, "$1?[REDACTED]")
	message = binanceSensitiveAssignment.ReplaceAllString(message, "[REDACTED]")
	return truncateUTF8(message, maxSafeErrorBytes)
}

func safeBinanceEndpoint(path string) string {
	path = strings.TrimSpace(path)
	if parsed, err := url.Parse(path); err == nil {
		if parsed.Path != "" {
			path = parsed.Path
		}
	}
	if index := strings.IndexByte(path, '?'); index >= 0 {
		path = path[:index]
	}
	return truncateUTF8(path, 256)
}

func truncateUTF8(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	value = value[:limit]
	for !utf8.ValidString(value) && len(value) > 0 {
		value = value[:len(value)-1]
	}
	return value
}
