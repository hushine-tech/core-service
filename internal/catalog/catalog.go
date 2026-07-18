package catalog

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/hushine-tech/golang-lib/middleware/httpclient"
	elog "github.com/hushine-tech/golang-lib/pkg/log"
)

// Market identifies which symbol universe to query.
type Market string

const (
	MarketSpot        Market = "spot"
	MarketUSDMFutures Market = "usdm_futures"
)

// Entry is provider-authored display metadata. Risk and preflight use the
// strict exchange adapter snapshot, never this stale-tolerant catalog.
type Entry struct {
	Symbol             string
	BaseAsset          string
	QuoteAsset         string
	Status             string
	SpotTradingAllowed bool
}

// Catalog holds cached Binance symbol lists with TTL-based refresh.
type Catalog struct {
	mu sync.RWMutex

	spotEntries []Entry
	futEntries  []Entry

	spotFetchedAt time.Time
	futFetchedAt  time.Time

	ttl time.Duration

	// refreshMu serializes cache refresh per market to prevent thundering herd.
	spotRefreshMu sync.Mutex
	futRefreshMu  sync.Mutex

	fetchSpot func(ctx context.Context) ([]Entry, error)
	fetchFut  func(ctx context.Context) ([]Entry, error)
}

// New creates a catalog with default public Binance REST fetchers.
func New(ttl time.Duration, logger elog.Logger) *Catalog {
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}
	client := httpclient.New(&http.Client{Timeout: 25 * time.Second}, logger, "symbol_catalog")
	return &Catalog{
		ttl: ttl,
		fetchSpot: func(ctx context.Context) ([]Entry, error) {
			return fetchSpotEntriesHTTP(ctx, client)
		},
		fetchFut: func(ctx context.Context) ([]Entry, error) {
			return fetchFuturesEntriesHTTP(ctx, client)
		},
	}
}

// NewWithFetchers is for tests.
func NewWithFetchers(ttl time.Duration, spot, fut func(ctx context.Context) ([]string, error)) *Catalog {
	wrap := func(fetch func(context.Context) ([]string, error)) func(context.Context) ([]Entry, error) {
		if fetch == nil {
			return nil
		}
		return func(ctx context.Context) ([]Entry, error) {
			symbols, err := fetch(ctx)
			if err != nil {
				return nil, err
			}
			entries := make([]Entry, 0, len(symbols))
			for _, symbol := range symbols {
				entries = append(entries, Entry{Symbol: symbol})
			}
			return entries, nil
		}
	}
	return NewWithEntryFetchers(ttl, wrap(spot), wrap(fut))
}

// NewWithEntryFetchers is for metadata-aware catalog tests.
func NewWithEntryFetchers(ttl time.Duration, spot, fut func(ctx context.Context) ([]Entry, error)) *Catalog {
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}
	return &Catalog{
		ttl:       ttl,
		fetchSpot: spot,
		fetchFut:  fut,
	}
}

// ParseMarket normalizes request market string.
func ParseMarket(s string) (Market, error) {
	m := strings.ToLower(strings.TrimSpace(s))
	switch m {
	case "spot":
		return MarketSpot, nil
	case "usdm_futures", "futures", "usdm":
		return MarketUSDMFutures, nil
	default:
		return "", errInvalidMarket
	}
}

// List returns symbols for market filtered by query (case-insensitive substring) and capped by limit.
func (c *Catalog) List(ctx context.Context, market Market, query string, limit int) (symbols []string, stale bool, err error) {
	entries, stale, err := c.ListEntries(ctx, market, query, limit)
	if err != nil {
		return nil, stale, err
	}
	symbols = make([]string, 0, len(entries))
	for _, entry := range entries {
		symbols = append(symbols, entry.Symbol)
	}
	return symbols, stale, nil
}

// ListEntries returns provider-authored symbol identity for portal display.
func (c *Catalog) ListEntries(ctx context.Context, market Market, query string, limit int) (entries []Entry, stale bool, err error) {
	if limit <= 0 || limit > 500 {
		limit = 80
	}
	q := strings.TrimSpace(strings.ToUpper(query))

	var list []Entry
	var fetchedAt time.Time
	var fetchFn func(context.Context) ([]Entry, error)
	var refreshMu *sync.Mutex

	switch market {
	case MarketSpot:
		fetchFn = c.fetchSpot
		refreshMu = &c.spotRefreshMu
		c.mu.RLock()
		list = append([]Entry(nil), c.spotEntries...)
		fetchedAt = c.spotFetchedAt
		c.mu.RUnlock()
	case MarketUSDMFutures:
		fetchFn = c.fetchFut
		refreshMu = &c.futRefreshMu
		c.mu.RLock()
		list = append([]Entry(nil), c.futEntries...)
		fetchedAt = c.futFetchedAt
		c.mu.RUnlock()
	default:
		return nil, false, errInvalidMarket
	}

	needRefresh := len(list) == 0 || time.Since(fetchedAt) > c.ttl
	stale = false
	if needRefresh && fetchFn != nil {
		// Serialize refresh so only one goroutine fetches; others wait and reuse result.
		refreshMu.Lock()
		defer refreshMu.Unlock()

		// Re-check under the refresh lock: another goroutine may have already refreshed.
		c.mu.RLock()
		switch market {
		case MarketSpot:
			list = append([]Entry(nil), c.spotEntries...)
			fetchedAt = c.spotFetchedAt
		case MarketUSDMFutures:
			list = append([]Entry(nil), c.futEntries...)
			fetchedAt = c.futFetchedAt
		}
		c.mu.RUnlock()

		if len(list) == 0 || time.Since(fetchedAt) > c.ttl {
			fresh, ferr := fetchFn(ctx)
			if ferr == nil && len(fresh) > 0 {
				c.mu.Lock()
				switch market {
				case MarketSpot:
					c.spotEntries = cloneEntries(fresh)
					c.spotFetchedAt = time.Now()
					list = cloneEntries(c.spotEntries)
				case MarketUSDMFutures:
					c.futEntries = cloneEntries(fresh)
					c.futFetchedAt = time.Now()
					list = cloneEntries(c.futEntries)
				}
				c.mu.Unlock()
			} else {
				if len(list) > 0 {
					stale = true
				} else {
					return nil, false, ferr
				}
			}
		}
	}

	out := filterEntries(list, q, limit)
	return out, stale, nil
}

func filterEntries(all []Entry, queryUpper string, limit int) []Entry {
	out := make([]Entry, 0, min(limit, len(all)))
	for _, entry := range all {
		if queryUpper != "" && !strings.Contains(strings.ToUpper(entry.Symbol), queryUpper) {
			continue
		}
		out = append(out, entry)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func cloneEntries(in []Entry) []Entry {
	return append([]Entry(nil), in...)
}
