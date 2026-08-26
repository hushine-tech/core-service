package binance

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

func TestFuturesUserDataListenKeyUnchanged(t *testing.T) {
	t.Parallel()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var mu sync.Mutex
	counts := map[string]int{}
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v1/listenKey", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-MBX-APIKEY") != "key" {
			t.Errorf("X-MBX-APIKEY = %q", r.Header.Get("X-MBX-APIKEY"))
		}
		mu.Lock()
		counts[r.Method]++
		mu.Unlock()
		switch r.Method {
		case http.MethodPost:
			_ = json.NewEncoder(w).Encode(map[string]string{"listenKey": "listen-1"})
		case http.MethodPut, http.MethodDelete:
			if r.URL.Query().Get("listenKey") != "listen-1" {
				t.Errorf("%s listenKey = %q", r.Method, r.URL.Query().Get("listenKey"))
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/ws/listen-1", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer conn.Close()
		deadline := time.Now().Add(time.Second)
		for {
			mu.Lock()
			keptAlive := counts[http.MethodPut] > 0
			mu.Unlock()
			if keptAlive || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Millisecond)
		}
		payload := `{"e":"ORDER_TRADE_UPDATE","E":1700000000000,"o":{"s":"ETHUSDT","c":"cid-1","S":"BUY","ps":"LONG","o":"LIMIT","f":"GTC","x":"TRADE","X":"PARTIALLY_FILLED","i":1001,"t":9001,"q":"1","p":"2000","ap":"2000","l":"0.2","z":"0.2","L":"2000","n":"0.08","N":"USDT","R":false}}`
		if err := conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
			t.Errorf("write ws: %v", err)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	client := futuresUserDataListenKeyClient{
		route: adapter.Route{Market: domain.MarketPerpetualFutures},
		endpoints: Endpoints{
			RESTBaseURL: server.URL,
			WSBaseURL:   "ws" + strings.TrimPrefix(server.URL, "http"),
		},
		httpClient:        server.Client(),
		dialer:            websocket.DefaultDialer,
		keepAliveInterval: 5 * time.Millisecond,
		backoff:           time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- client.Listen(ctx, adapter.UserDataStreamRequest{
			Credential: adapter.ParsedCredential{Metadata: map[string]string{"api_key": "key", "api_secret": "secret"}},
		}, func(_ context.Context, event adapter.UserDataEvent) error {
			if event.Kind != adapter.UserDataEventOrderUpdate || event.Order == nil || event.Order.ExchangeTradeID != "9001" {
				t.Errorf("event = %+v", event)
			}
			cancel()
			return nil
		})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Futures stream did not stop")
	}

	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		post, put, del := counts[http.MethodPost], counts[http.MethodPut], counts[http.MethodDelete]
		mu.Unlock()
		if post == 1 && put >= 1 && del == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listenKey calls POST=%d PUT=%d DELETE=%d", post, put, del)
		}
		time.Sleep(time.Millisecond)
	}
}
