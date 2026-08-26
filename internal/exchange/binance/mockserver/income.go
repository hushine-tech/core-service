package mockserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

func (s *Server) handleFuturesIncome(w http.ResponseWriter, r *http.Request) {
	params, err := s.requestParams(r)
	if err != nil {
		writeBinanceError(w, http.StatusBadRequest, -1100, "Illegal characters found in parameter.")
		return
	}
	s.recordRequest(r, params)
	if !s.requireSigned(w, r, params) {
		return
	}
	if r.Method != http.MethodGet {
		unsupportedMethod(w, r.Method)
		return
	}
	page := s.nextIncomePage()
	if page.Delay > 0 {
		timer := time.NewTimer(page.Delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
	}
	status := page.normalizedStatus()
	if strings.TrimSpace(page.RetryAfter) != "" {
		w.Header().Set("Retry-After", strings.TrimSpace(page.RetryAfter))
	}
	if status != http.StatusOK {
		code := -1000
		message := "Internal error; unable to process your request. Please try again."
		if status == http.StatusTooManyRequests {
			code = -1003
			message = "Too many requests; please use the websocket for live updates."
		} else if status == http.StatusUnauthorized || status == http.StatusForbidden {
			code = -2015
			message = "Invalid API-key, IP, or permissions for action."
		}
		writeBinanceError(w, status, code, message)
		return
	}

	rows := make([]json.RawMessage, 0, len(page.Rows)+len(page.RawRows))
	for _, row := range page.Rows {
		rows = append(rows, encodeBinanceIncome(row))
	}
	for _, row := range page.RawRows {
		rows = append(rows, append(json.RawMessage(nil), row...))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	var body bytes.Buffer
	body.WriteByte('[')
	for index, row := range rows {
		if index > 0 {
			body.WriteByte(',')
		}
		body.Write(row)
	}
	body.WriteByte(']')
	_, _ = w.Write(body.Bytes())
}

func encodeBinanceIncome(row BinanceIncome) json.RawMessage {
	type incomeWire struct {
		Symbol     string          `json:"symbol"`
		IncomeType string          `json:"incomeType"`
		Income     string          `json:"income"`
		Asset      string          `json:"asset"`
		Info       string          `json:"info"`
		Time       int64           `json:"time"`
		TranID     json.RawMessage `json:"tranId"`
		TradeID    string          `json:"tradeId"`
	}
	tranID := strings.TrimSpace(row.TranID)
	if !isUnsignedInteger(tranID) {
		tranID = "null"
	}
	payload, _ := json.Marshal(incomeWire{
		Symbol: row.Symbol, IncomeType: row.IncomeType, Income: row.Income, Asset: row.Asset,
		Info: row.Info, Time: nowMillis(row.Time), TranID: json.RawMessage(tranID), TradeID: "",
	})
	return payload
}

func isUnsignedInteger(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
