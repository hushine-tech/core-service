package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
)

func TestReadCredentialLinesRequiresOneStrictTwoLineFrame(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := writer.WriteString("demo-key\ndemo-secret\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	key, secret, err := readCredentialLines(reader)
	if err != nil {
		t.Fatal(err)
	}
	if key != "demo-key" || secret != "demo-secret" {
		t.Fatalf("credential frame decoded incorrectly")
	}

	for _, malformed := range []string{
		"demo-key\ndemo-secret",
		"demo-key\ndemo-secret\nextra\n",
		"\ndemo-secret\n",
		"demo-key\n\n",
		"demo-key\r\ndemo-secret\r\n",
		strings.Repeat("k", credentialFrameLimit) + "\ns\n",
	} {
		t.Run(strings.ReplaceAll(malformed, "\n", "_"), func(t *testing.T) {
			if _, _, err := readCredentialLines(strings.NewReader(malformed)); err == nil {
				t.Fatalf("accepted malformed credential frame")
			}
		})
	}
}

func TestValidateCredentialDescriptorRejectsRegularFile(t *testing.T) {
	regular, err := os.CreateTemp(t.TempDir(), "credential")
	if err != nil {
		t.Fatal(err)
	}
	defer regular.Close()
	if err := validateCredentialDescriptor(regular); err == nil {
		t.Fatal("regular credential file was accepted")
	}
}

func TestRunSmokeUsesDemoAdapterBoundedQueryAndRedactedSummary(t *testing.T) {
	const apiKey = "sentinel-demo-key"
	const apiSecret = "sentinel-demo-secret"
	var seen bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = true
		if r.URL.Path != "/fapi/v1/income" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("X-MBX-APIKEY") != apiKey {
			t.Errorf("missing API key header")
		}
		start, _ := time.Parse(time.RFC3339Nano, time.UnixMilli(mustInt64(t, r.URL.Query().Get("startTime"))).UTC().Format(time.RFC3339Nano))
		end := time.UnixMilli(mustInt64(t, r.URL.Query().Get("endTime"))).UTC()
		if end.Sub(start) != 15*time.Minute {
			t.Errorf("Income query width = %s, want 15m", end.Sub(start))
		}
		if r.URL.Query().Get("limit") != "100" || r.URL.Query().Get("page") != "1" {
			t.Errorf("unbounded query params = %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","incomeType":"FUNDING_FEE","income":"-0.01","asset":"USDT","time":1710000000000,"tranId":77}]`))
	}))
	defer server.Close()

	now := time.UnixMilli(1710000900000).UTC()
	var output bytes.Buffer
	err := runSmoke(context.Background(), smokeOptions{
		Environment: domain.EnvironmentDemo,
		VenueID:     91, SessionID: "session-redacted", APIKey: apiKey, APISecret: apiSecret,
		RESTBaseURL: server.URL, Now: func() time.Time { return now },
	}, &output)
	if err != nil {
		t.Fatal(err)
	}
	if !seen {
		t.Fatal("Demo Income endpoint was not called")
	}
	text := output.String()
	for _, forbidden := range []string{apiKey, apiSecret, "signature=", "signed_url", "-0.01", "tranId", "BTCUSDT"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("summary leaked %q: %s", forbidden, text)
		}
	}
	var summary smokeSummary
	if err := json.Unmarshal(output.Bytes(), &summary); err != nil {
		t.Fatalf("summary is not JSON: %v", err)
	}
	if summary.Environment != "demo" || summary.VenueID != 91 || summary.SessionID != "session-redacted" || summary.RecordCount != 1 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestRunSmokeRejectsLiveBeforeNetwork(t *testing.T) {
	err := runSmoke(context.Background(), smokeOptions{
		Environment: domain.EnvironmentLive,
		VenueID:     1, SessionID: "live", APIKey: "key", APISecret: "secret",
		RESTBaseURL: "http://127.0.0.1:1", Now: time.Now,
	}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "Demo") {
		t.Fatalf("Live rejection error = %v", err)
	}
}

func TestRunSmokeRejectsNonLoopbackEndpointBeforeCredentialUse(t *testing.T) {
	err := runSmoke(context.Background(), smokeOptions{
		Environment: domain.EnvironmentDemo,
		VenueID:     1, SessionID: "demo", APIKey: "key", APISecret: "secret",
		RESTBaseURL: "https://example.com", Now: time.Now,
	}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("non-loopback endpoint rejection = %v", err)
	}
}

func mustInt64(t *testing.T, value string) int64 {
	t.Helper()
	parsed, err := time.ParseDuration(value + "ms")
	if err != nil {
		t.Fatalf("parse millis %q: %v", value, err)
	}
	return parsed.Milliseconds()
}
