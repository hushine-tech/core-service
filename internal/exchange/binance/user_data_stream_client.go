package binance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const (
	defaultFuturesListenKeyKeepAlive = 30 * time.Minute
	defaultUserDataReconnectBackoff  = time.Second
)

type futuresUserDataListenKeyClient struct {
	route             adapter.Route
	endpoints         Endpoints
	httpClient        *http.Client
	dialer            *websocket.Dialer
	keepAliveInterval time.Duration
	backoff           time.Duration
}

// binanceUserDataStreamClient is retained as an internal compatibility alias.
// Spot no longer uses it; the implementation is Futures listenKey-only.
type binanceUserDataStreamClient = futuresUserDataListenKeyClient

type listenKeyResponse struct {
	ListenKey string `json:"listenKey"`
}

type userDataStreamMessage struct {
	payload []byte
	err     error
}

type userDataHandlerError struct {
	err error
}

func (e userDataHandlerError) Error() string { return e.err.Error() }
func (e userDataHandlerError) Unwrap() error { return e.err }

func (c futuresUserDataListenKeyClient) Listen(ctx context.Context, req adapter.UserDataStreamRequest, handle func(context.Context, adapter.UserDataOrderEvent) error) error {
	backoff := c.backoff
	if backoff <= 0 {
		backoff = defaultUserDataReconnectBackoff
	}
	for {
		err := c.listenOnce(ctx, req, handle)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var handlerErr userDataHandlerError
		if errors.As(err, &handlerErr) {
			return handlerErr.err
		}
		if err := waitForUserDataReconnect(ctx, backoff); err != nil {
			return err
		}
	}
}

func (c futuresUserDataListenKeyClient) listenOnce(ctx context.Context, req adapter.UserDataStreamRequest, handle func(context.Context, adapter.UserDataOrderEvent) error) error {
	listenKey, err := c.createListenKey(ctx, req.Credential)
	if err != nil {
		return err
	}
	defer c.deleteListenKey(listenKey, req.Credential)

	wsURL := strings.TrimRight(c.endpoints.WSBaseURL, "/") + "/ws/" + url.PathEscape(listenKey)
	dialer := c.dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("connect binance Futures user data stream: %w", err)
	}
	defer conn.Close()

	keepAliveInterval := c.keepAliveInterval
	if keepAliveInterval <= 0 {
		keepAliveInterval = defaultFuturesListenKeyKeepAlive
	}
	keepAliveErrors := make(chan error, 1)
	keepAliveDone := make(chan struct{})
	go c.keepAliveLoop(ctx, keepAliveDone, keepAliveErrors, listenKey, req.Credential, keepAliveInterval)
	defer close(keepAliveDone)

	messages := readUserDataMessages(conn)
	parser := NewUserDataStreamParser(c.route.Market)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-keepAliveErrors:
			return err
		case message := <-messages:
			if message.err != nil {
				return fmt.Errorf("read binance Futures user data stream: %w", message.err)
			}
			raw, err := parser.ParseOrderEvent(message.payload)
			if err != nil {
				return err
			}
			if err := handle(ctx, toAdapterUserDataOrderEvent(raw)); err != nil {
				return userDataHandlerError{err: err}
			}
		}
	}
}

func (c futuresUserDataListenKeyClient) keepAliveLoop(ctx context.Context, done <-chan struct{}, errorsCh chan<- error, listenKey string, credential adapter.ParsedCredential, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			if err := c.updateListenKey(ctx, http.MethodPut, listenKey, credential); err != nil {
				select {
				case errorsCh <- err:
				default:
				}
				return
			}
		}
	}
}

func (c futuresUserDataListenKeyClient) createListenKey(ctx context.Context, credential adapter.ParsedCredential) (string, error) {
	apiKey := strings.TrimSpace(credential.Metadata["api_key"])
	if apiKey == "" {
		return "", fmt.Errorf("%w: missing api_key", ErrInvalidCredential)
	}
	client := c.client()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.endpoints.RESTBaseURL, "/")+"/fapi/v1/listenKey", bytes.NewReader(nil))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("X-MBX-APIKEY", apiKey)
	resp, err := client.Do(httpReq)
	if err != nil {
		return "", fmt.Errorf("create binance Futures listenKey: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("create binance Futures listenKey HTTP %d", resp.StatusCode)
	}
	var decoded listenKeyResponse
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		return "", fmt.Errorf("decode binance Futures listenKey: %w", err)
	}
	if strings.TrimSpace(decoded.ListenKey) == "" {
		return "", fmt.Errorf("binance Futures listenKey response missing listenKey")
	}
	return decoded.ListenKey, nil
}

func (c futuresUserDataListenKeyClient) updateListenKey(ctx context.Context, method, listenKey string, credential adapter.ParsedCredential) error {
	apiKey := strings.TrimSpace(credential.Metadata["api_key"])
	if apiKey == "" {
		return fmt.Errorf("%w: missing api_key", ErrInvalidCredential)
	}
	endpoint := strings.TrimRight(c.endpoints.RESTBaseURL, "/") + "/fapi/v1/listenKey?listenKey=" + url.QueryEscape(listenKey)
	httpReq, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(nil))
	if err != nil {
		return err
	}
	httpReq.Header.Set("X-MBX-APIKEY", apiKey)
	resp, err := c.client().Do(httpReq)
	if err != nil {
		return fmt.Errorf("%s binance Futures listenKey: %w", method, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s binance Futures listenKey HTTP %d", method, resp.StatusCode)
	}
	return nil
}

func (c futuresUserDataListenKeyClient) deleteListenKey(listenKey string, credential adapter.ParsedCredential) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.updateListenKey(cleanupCtx, http.MethodDelete, listenKey, credential)
}

func (c futuresUserDataListenKeyClient) client() *http.Client {
	if c.httpClient != nil {
		return c.httpClient
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func readUserDataMessages(conn *websocket.Conn) <-chan userDataStreamMessage {
	messages := make(chan userDataStreamMessage, 1)
	go func() {
		defer close(messages)
		for {
			_, payload, err := conn.ReadMessage()
			if err != nil {
				messages <- userDataStreamMessage{err: err}
				return
			}
			messages <- userDataStreamMessage{payload: payload}
		}
	}()
	return messages
}

func waitForUserDataReconnect(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func toAdapterUserDataOrderEvent(event UserDataOrderEvent) adapter.UserDataOrderEvent {
	return adapter.UserDataOrderEvent{
		EventSource:                 event.EventSource,
		EventTime:                   event.EventTime,
		Symbol:                      event.Symbol,
		ClientOrderID:               event.ClientOrderID,
		ExchangeOrderID:             event.ExchangeOrderID,
		ExchangeTradeID:             event.ExchangeTradeID,
		Side:                        event.Side,
		PositionSide:                event.PositionSide,
		OrderType:                   event.OrderType,
		TimeInForce:                 event.TimeInForce,
		OrderStatus:                 event.OrderStatus,
		ExecutionType:               event.ExecutionType,
		LastFilledQty:               event.LastFilledQty,
		LastFilledQtyDecimal:        event.LastFilledQtyDecimal,
		LastFilledPrice:             event.LastFilledPrice,
		LastFilledPriceDecimal:      event.LastFilledPriceDecimal,
		LastQuoteQty:                event.LastQuoteQty,
		LastQuoteQtyDecimal:         event.LastQuoteQtyDecimal,
		AccumulatedFilledQty:        event.AccumulatedFilledQty,
		AccumulatedFilledQtyDecimal: event.AccumulatedFilledQtyDecimal,
		CumulativeQuoteQty:          event.CumulativeQuoteQty,
		CumulativeQuoteQtyDecimal:   event.CumulativeQuoteQtyDecimal,
		OrigQty:                     event.OrigQty,
		OrigQtyDecimal:              event.OrigQtyDecimal,
		RemainingQty:                event.RemainingQty,
		RemainingQtyDecimal:         event.RemainingQtyDecimal,
		Fee:                         event.Fee,
		FeeDecimal:                  event.FeeDecimal,
		FeeAsset:                    event.FeeAsset,
		ReduceOnly:                  event.ReduceOnly,
		Liquidation:                 event.Liquidation,
		LiquidationReason:           event.LiquidationReason,
	}
}
