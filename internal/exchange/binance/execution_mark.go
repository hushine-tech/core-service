package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
)

const (
	executionMarkSource       = "binance_mark_price_stream_1s"
	executionMarkMaxAge       = 2500 * time.Millisecond
	executionMarkHistory      = 10 * time.Minute
	executionMarkWarmTimeout  = 1500 * time.Millisecond
	executionMarkReadTimeout  = 5 * time.Second
	executionMarkWriteTimeout = time.Second
)

type executionMarkCache struct {
	mu      sync.RWMutex
	samples map[string][]adapter.ExecutionMark
}

func newExecutionMarkCache() *executionMarkCache {
	return &executionMarkCache{samples: make(map[string][]adapter.ExecutionMark)}
}

func (c *executionMarkCache) insert(symbol string, mark adapter.ExecutionMark) error {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return fmt.Errorf("execution mark symbol is required")
	}
	price, ok := new(big.Rat).SetString(strings.TrimSpace(mark.PriceDecimal))
	if !ok || price.Sign() <= 0 {
		return fmt.Errorf("execution mark price must be a positive decimal")
	}
	if mark.ObservedAt.IsZero() || mark.ReceivedAt.IsZero() {
		return fmt.Errorf("execution mark timestamps are required")
	}
	if strings.TrimSpace(mark.Source) != executionMarkSource {
		return fmt.Errorf("unsupported execution mark source")
	}
	mark.PriceDecimal = strings.TrimSpace(mark.PriceDecimal)
	mark.ObservedAt = mark.ObservedAt.UTC()
	mark.ReceivedAt = mark.ReceivedAt.UTC()
	mark.Source = executionMarkSource

	c.mu.Lock()
	defer c.mu.Unlock()
	samples := append(c.samples[symbol], mark)
	sort.SliceStable(samples, func(i, j int) bool { return samples[i].ObservedAt.Before(samples[j].ObservedAt) })
	newest := samples[len(samples)-1].ObservedAt
	cutoff := newest.Add(-executionMarkHistory)
	first := sort.Search(len(samples), func(i int) bool { return !samples[i].ObservedAt.Before(cutoff) })
	c.samples[symbol] = append([]adapter.ExecutionMark(nil), samples[first:]...)
	return nil
}

func (c *executionMarkCache) lookup(symbol string, fillTime time.Time) *adapter.ExecutionMark {
	if c == nil || fillTime.IsZero() {
		return nil
	}
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	c.mu.RLock()
	samples := c.samples[symbol]
	index := sort.Search(len(samples), func(i int) bool { return samples[i].ObservedAt.After(fillTime) }) - 1
	if index < 0 {
		c.mu.RUnlock()
		return nil
	}
	mark := samples[index]
	c.mu.RUnlock()
	age := fillTime.Sub(mark.ObservedAt)
	if age < 0 || age > executionMarkMaxAge {
		return nil
	}
	return &mark
}

type executionMarkCollector struct {
	ctx    context.Context
	cancel context.CancelFunc
	wsURL  string
	dialer *websocket.Dialer
	now    func() time.Time
	cache  *executionMarkCache

	mu           sync.Mutex
	writePermit  chan struct{}
	symbols      map[string]struct{}
	conn         *websocket.Conn
	started      bool
	done         chan struct{}
	reconnectIn  time.Duration
	readTimeout  time.Duration
	writeTimeout time.Duration
	writeJSON    func(*websocket.Conn, any) error
}

func newExecutionMarkCollector(parent context.Context, wsURL string, dialer *websocket.Dialer, now func() time.Time) *executionMarkCollector {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	if now == nil {
		now = time.Now
	}
	return &executionMarkCollector{
		ctx: ctx, cancel: cancel, wsURL: strings.TrimRight(wsURL, "/"), dialer: dialer, now: now,
		cache: newExecutionMarkCache(), symbols: make(map[string]struct{}), done: make(chan struct{}), writePermit: make(chan struct{}, 1),
		reconnectIn: 250 * time.Millisecond, readTimeout: executionMarkReadTimeout, writeTimeout: executionMarkWriteTimeout,
		writeJSON: func(conn *websocket.Conn, value any) error { return conn.WriteJSON(value) },
	}
}

func (c *executionMarkCollector) warm(ctx context.Context, symbol string) error {
	symbol, err := c.startWithContext(ctx, symbol)
	if err != nil {
		return err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if c.cache.lookup(symbol, c.now()) != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *executionMarkCollector) start(symbol string) (string, error) {
	return c.startWithContext(c.ctx, symbol)
}

func (c *executionMarkCollector) startWithContext(ctx context.Context, symbol string) (string, error) {
	if ctx == nil {
		ctx = c.ctx
	}
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return "", fmt.Errorf("execution mark symbol is required")
	}
	c.mu.Lock()
	_, known := c.symbols[symbol]
	c.symbols[symbol] = struct{}{}
	if !c.started {
		c.started = true
		go c.run()
	}
	conn := c.conn
	c.mu.Unlock()
	if conn != nil && !known {
		if err := c.subscribe(ctx, conn, []string{symbol}); err != nil {
			c.failConnection(conn)
			return symbol, fmt.Errorf("subscribe execution mark symbol: %w", err)
		}
	}
	return symbol, nil
}

func (c *executionMarkCollector) failConnection(conn *websocket.Conn) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
	}
	c.mu.Unlock()
	_ = conn.Close()
}

func (c *executionMarkCollector) lookup(symbol string, fillTime time.Time) *adapter.ExecutionMark {
	if c == nil {
		return nil
	}
	return c.cache.lookup(symbol, fillTime)
}

func (c *executionMarkCollector) close() error {
	if c == nil {
		return nil
	}
	c.cancel()
	c.mu.Lock()
	conn := c.conn
	started := c.started
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	if started {
		<-c.done
	}
	return nil
}

func (c *executionMarkCollector) run() {
	defer close(c.done)
	backoff := c.reconnectIn
	if backoff <= 0 {
		backoff = 250 * time.Millisecond
	}
	for c.ctx.Err() == nil {
		if err := c.connectAndRead(); err == nil || c.ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(backoff)
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if backoff < 5*time.Second {
			backoff *= 2
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
		}
	}
}

func (c *executionMarkCollector) connectAndRead() error {
	conn, _, err := c.dialer.DialContext(c.ctx, c.streamURL(), nil)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn = conn
	symbols := make([]string, 0, len(c.symbols))
	for symbol := range c.symbols {
		symbols = append(symbols, symbol)
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.mu.Unlock()
		_ = conn.Close()
	}()
	if err := c.subscribe(c.ctx, conn, symbols); err != nil {
		return err
	}
	readTimeout := c.readTimeout
	if readTimeout <= 0 {
		readTimeout = executionMarkReadTimeout
	}
	if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
		return err
	}
	closed := make(chan struct{})
	go func() {
		select {
		case <-c.ctx.Done():
			_ = conn.Close()
		case <-closed:
		}
	}()
	defer close(closed)
	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		consumed, err := c.consume(payload)
		if err != nil {
			continue
		}
		if consumed {
			if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
				return err
			}
		}
	}
}

func (c *executionMarkCollector) subscribe(ctx context.Context, conn *websocket.Conn, symbols []string) error {
	if len(symbols) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = c.ctx
	}
	sort.Strings(symbols)
	params := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		params = append(params, strings.ToLower(symbol)+"@markPrice@1s")
	}
	select {
	case c.writePermit <- struct{}{}:
		defer func() { <-c.writePermit }()
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
	writeTimeout := c.writeTimeout
	if writeTimeout <= 0 {
		writeTimeout = executionMarkWriteTimeout
	}
	deadline := time.Now().Add(writeTimeout)
	if contextDeadline, ok := ctx.Deadline(); ok && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	writeJSON := c.writeJSON
	if writeJSON == nil {
		writeJSON = func(conn *websocket.Conn, value any) error { return conn.WriteJSON(value) }
	}
	writeDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-c.ctx.Done():
			_ = conn.Close()
		case <-writeDone:
		}
	}()
	err := writeJSON(conn, map[string]any{"method": "SUBSCRIBE", "params": params, "id": c.now().UnixNano()})
	close(writeDone)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if c.ctx.Err() != nil {
		return c.ctx.Err()
	}
	return err
}

func (c *executionMarkCollector) consume(payload []byte) (bool, error) {
	// Binance keys are case-sensitive: p is mark price, P is estimated
	// settlement price. Struct decoding would also match P to a lone p tag.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return false, err
	}
	if _, ok := fields["e"]; !ok {
		return false, nil // Subscription acknowledgement, not a price fact.
	}
	var eventType string
	if err := json.Unmarshal(fields["e"], &eventType); err != nil {
		return false, err
	}
	if eventType != "markPriceUpdate" {
		return false, nil
	}
	var eventTime int64
	var symbol, price string
	for key, target := range map[string]any{"E": &eventTime, "s": &symbol, "p": &price} {
		if err := json.Unmarshal(fields[key], target); err != nil {
			return false, fmt.Errorf("invalid mark price field %s: %w", key, err)
		}
	}
	if eventTime <= 0 {
		return false, fmt.Errorf("mark price event time must be positive")
	}
	if err := c.cache.insert(symbol, adapter.ExecutionMark{
		PriceDecimal: price,
		ObservedAt:   time.UnixMilli(eventTime).UTC(),
		ReceivedAt:   c.now().UTC(),
		Source:       executionMarkSource,
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (c *executionMarkCollector) streamURL() string {
	parsed, err := url.Parse(c.wsURL)
	if err == nil && (parsed.Path == "" || parsed.Path == "/") {
		parsed.Path = "/ws"
		return parsed.String()
	}
	return c.wsURL
}

func enrichExecutionMarks(collector *executionMarkCollector, fills []adapter.FillDelta) {
	if collector == nil {
		return
	}
	for index := range fills {
		if fills[index].ExecutionMark == nil {
			fills[index].ExecutionMark = collector.lookup(fills[index].Symbol, fills[index].TradeTime)
		}
	}
}
