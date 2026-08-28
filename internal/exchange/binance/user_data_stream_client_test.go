package binance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestBinanceUserDataStreamClientReceivesFuturesPartialFill(t *testing.T) {
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v1/listenKey", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-MBX-APIKEY") == "" {
			t.Fatal("missing X-MBX-APIKEY")
		}
		switch r.Method {
		case http.MethodPost:
			_ = json.NewEncoder(w).Encode(map[string]string{"listenKey": "listen-1"})
		case http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected listenKey method = %s", r.Method)
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/ws/listen-1", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade: %v", err)
		}
		defer conn.Close()
		payload := `{"e":"ORDER_TRADE_UPDATE","E":1700000000000,"o":{"s":"ETHUSDT","c":"cid-1","S":"BUY","ps":"LONG","o":"LIMIT","f":"GTC","x":"TRADE","X":"PARTIALLY_FILLED","i":1001,"t":9001,"q":"1","p":"2000","ap":"2000","l":"0.2","z":"0.2","L":"2000","n":"0.08","N":"USDT","R":false}}`
		if err := conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			t.Fatalf("write ws: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	client := futuresUserDataListenKeyClient{
		route: adapter.Route{Market: domain.MarketPerpetualFutures},
		endpoints: Endpoints{
			RESTBaseURL: server.URL,
			WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
		},
		httpClient: server.Client(),
		dialer:     websocket.DefaultDialer,
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got adapter.UserDataOrderEvent
	err := client.Listen(ctx, adapter.UserDataStreamRequest{
		Credential: adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}},
	}, func(_ context.Context, event adapter.UserDataEvent) error {
		if event.Kind != adapter.UserDataEventOrderUpdate || event.Order == nil {
			t.Fatalf("unexpected user data event: %+v", event)
		}
		got = *event.Order
		cancel()
		return nil
	})
	if err != nil && ctx.Err() == nil {
		t.Fatalf("Listen returned error: %v", err)
	}
	if got.OrderStatus != "PARTIALLY_FILLED" || got.ExchangeTradeID != "9001" || got.LastFilledQtyDecimal != "0.2" ||
		got.LastQuoteQtyDecimal != "400" || got.CumulativeQuoteQtyDecimal != "400" {
		t.Fatalf("unexpected event: %+v", got)
	}
}

func TestBinanceUserDataStreamClientIgnoresUnknownWithoutReconnectThenDeliversAccountUpdate(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var listenKeyCreates int32
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v1/listenKey", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			atomic.AddInt32(&listenKeyCreates, 1)
			_ = json.NewEncoder(w).Encode(map[string]string{"listenKey": "listen-account"})
		case http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	mux.HandleFunc("/ws/listen-account", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade: %v", err)
		}
		defer conn.Close()
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"e":"MARGIN_CALL","E":1700000000000}`))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"e":"ACCOUNT_UPDATE","E":1700000000100,"T":1700000000050,"a":{"m":"FUNDING_FEE","B":[{"a":"USDT","wb":"100.00000001","cw":"99.99999999","bc":"-0.00000001"}],"P":[]}}`))
		<-r.Context().Done()
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	var ignored []string
	restore := SetUserDataIgnoredEventMetricHookForTest(func(eventType string) { ignored = append(ignored, eventType) })
	defer restore()
	client := futuresUserDataListenKeyClient{
		route:      adapter.Route{Market: domain.MarketPerpetualFutures},
		endpoints:  Endpoints{RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		httpClient: server.Client(), dialer: websocket.DefaultDialer, backoff: time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var got adapter.UserDataEvent
	err := client.Listen(ctx, adapter.UserDataStreamRequest{Credential: incomeCredentialForTest()}, func(_ context.Context, event adapter.UserDataEvent) error {
		got = event
		cancel()
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Listen: %v", err)
	}
	if got.Kind != adapter.UserDataEventAccountUpdate || got.Account == nil || got.Account.Reason != "funding_fee" || got.Account.Balances[0].BalanceChangeDecimal != "-0.00000001" {
		t.Fatalf("event = %#v", got)
	}
	if atomic.LoadInt32(&listenKeyCreates) != 1 {
		t.Fatalf("listenKey creates = %d, unknown event forced reconnect", listenKeyCreates)
	}
	if len(ignored) != 1 || ignored[0] != "MARGIN_CALL" {
		t.Fatalf("ignored-event metrics = %#v", ignored)
	}
}

func TestBinanceUserDataStreamClientRecoversThenDrainsBufferedEventsBeforeReady(t *testing.T) {
	upgrader := websocket.Upgrader{}
	mux := http.NewServeMux()
	serverSent := make(chan struct{})
	mux.HandleFunc("/fapi/v1/listenKey", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_ = json.NewEncoder(w).Encode(map[string]string{"listenKey": "listen-recover"})
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/ws/listen-recover", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade: %v", err)
		}
		defer conn.Close()
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"e":"ACCOUNT_UPDATE","E":1700000000100,"T":1700000000050,"a":{"m":"FUNDING_FEE","B":[],"P":[]}}`))
		close(serverSent)
		<-r.Context().Done()
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	client := futuresUserDataListenKeyClient{
		route:      adapter.Route{Market: domain.MarketPerpetualFutures},
		endpoints:  Endpoints{RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		httpClient: server.Client(), dialer: websocket.DefaultDialer,
	}
	recoveryStarted := make(chan struct{})
	releaseRecovery := make(chan struct{})
	sequence := make(chan string, 2)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.Listen(ctx, adapter.UserDataStreamRequest{
			Credential: incomeCredentialForTest(),
			Recover: func(context.Context) error {
				close(recoveryStarted)
				<-releaseRecovery
				return nil
			},
			Ready: func() {
				sequence <- "ready"
				cancel()
			},
		}, func(context.Context, adapter.UserDataEvent) error {
			sequence <- "event"
			return nil
		})
	}()

	select {
	case <-recoveryStarted:
	case <-time.After(time.Second):
		t.Fatal("recovery did not start after connection")
	}
	select {
	case got := <-sequence:
		t.Fatalf("%s occurred before recovery completed", got)
	case <-serverSent:
		// The event is now available to the stream reader but must remain buffered.
	}
	select {
	case got := <-sequence:
		t.Fatalf("%s occurred before recovery completed", got)
	case <-time.After(25 * time.Millisecond):
	}
	close(releaseRecovery)
	for _, want := range []string{"event", "ready"} {
		select {
		case got := <-sequence:
			if got != want {
				t.Fatalf("post-recovery order = %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for %s", want)
		}
	}
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Listen: %v", err)
	}
}

func TestBinanceUserDataStreamClientRecoversOnReconnect(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var listenKeyCreates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v1/listenKey", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			key := listenKeyCreates.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]string{"listenKey": fmt.Sprintf("listen-%d", key)})
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/ws/listen-1", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade first: %v", err)
		}
		_ = conn.Close()
	})
	mux.HandleFunc("/ws/listen-2", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade second: %v", err)
		}
		defer conn.Close()
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"e":"ACCOUNT_UPDATE","E":1700000000100,"T":1700000000050,"a":{"m":"FUNDING_FEE","B":[],"P":[]}}`))
		<-r.Context().Done()
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	client := futuresUserDataListenKeyClient{
		route:      adapter.Route{Market: domain.MarketPerpetualFutures},
		endpoints:  Endpoints{RESTBaseURL: server.URL, WSBaseURL: "ws" + strings.TrimPrefix(server.URL, "http")},
		httpClient: server.Client(), dialer: websocket.DefaultDialer, backoff: time.Millisecond,
	}
	var recoveries atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := client.Listen(ctx, adapter.UserDataStreamRequest{
		Credential: incomeCredentialForTest(),
		Recover: func(context.Context) error {
			recoveries.Add(1)
			return nil
		},
	}, func(context.Context, adapter.UserDataEvent) error {
		if recoveries.Load() != 2 {
			t.Fatalf("event delivered after %d recoveries, want 2", recoveries.Load())
		}
		cancel()
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Listen: %v", err)
	}
	if got := recoveries.Load(); got != 2 {
		t.Fatalf("recoveries = %d, want 2", got)
	}
}
