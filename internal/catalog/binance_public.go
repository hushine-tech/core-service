package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"

	"github.com/hushine-tech/golang-lib/middleware/httpclient"
)

const (
	spotExchangeInfoURL = "https://api.binance.com/api/v3/exchangeInfo"
	futExchangeInfoURL  = "https://fapi.binance.com/fapi/v1/exchangeInfo"
)

type spotExInfo struct {
	Symbols []struct {
		Symbol             string `json:"symbol"`
		Status             string `json:"status"`
		BaseAsset          string `json:"baseAsset"`
		QuoteAsset         string `json:"quoteAsset"`
		SpotTradingAllowed bool   `json:"isSpotTradingAllowed"`
	} `json:"symbols"`
}

type futExInfo struct {
	Symbols []struct {
		Symbol       string `json:"symbol"`
		Status       string `json:"status"`
		ContractType string `json:"contractType"`
		BaseAsset    string `json:"baseAsset"`
		QuoteAsset   string `json:"quoteAsset"`
	} `json:"symbols"`
}

func fetchSpotEntriesHTTP(ctx context.Context, client *httpclient.Client) ([]Entry, error) {
	body, err := httpGet(ctx, client, spotExchangeInfoURL)
	if err != nil {
		return nil, err
	}
	return parseSpotCatalogEntries(body)
}

func parseSpotCatalogEntries(body []byte) ([]Entry, error) {
	var info spotExInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode spot exchangeInfo: %w", err)
	}
	var out []Entry
	for _, s := range info.Symbols {
		if s.Status != "TRADING" || s.QuoteAsset != "USDT" || !s.SpotTradingAllowed {
			continue
		}
		out = append(out, Entry{
			Symbol:             s.Symbol,
			BaseAsset:          s.BaseAsset,
			QuoteAsset:         s.QuoteAsset,
			Status:             s.Status,
			SpotTradingAllowed: s.SpotTradingAllowed,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return dedupSortedEntries(out), nil
}

func fetchFuturesEntriesHTTP(ctx context.Context, client *httpclient.Client) ([]Entry, error) {
	body, err := httpGet(ctx, client, futExchangeInfoURL)
	if err != nil {
		return nil, err
	}
	var info futExInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode futures exchangeInfo: %w", err)
	}
	var out []Entry
	for _, s := range info.Symbols {
		if s.Status != "TRADING" || s.QuoteAsset != "USDT" || s.ContractType != "PERPETUAL" {
			continue
		}
		out = append(out, Entry{
			Symbol:     s.Symbol,
			BaseAsset:  s.BaseAsset,
			QuoteAsset: s.QuoteAsset,
			Status:     s.Status,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return dedupSortedEntries(out), nil
}

func httpGet(ctx context.Context, client *httpclient.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(ctx, req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: status %s", url, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

func dedupSortedEntries(in []Entry) []Entry {
	if len(in) == 0 {
		return in
	}
	out := in[:1]
	for i := 1; i < len(in); i++ {
		if in[i].Symbol != out[len(out)-1].Symbol {
			out = append(out, in[i])
		}
	}
	return out
}
