// funding-income-demo-smoke performs one bounded, read-only Binance Demo
// Funding Income query through the production Binance adapter.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/hushine-tech/core-service/internal/domain"
	"github.com/hushine-tech/core-service/internal/exchange/adapter"
	"github.com/hushine-tech/core-service/internal/exchange/binance"
)

const (
	credentialFrameLimit = 8192
	queryWindow          = 15 * time.Minute
	queryLimit           = 100
)

type smokeOptions struct {
	Environment domain.Environment
	VenueID     int64
	SessionID   string
	APIKey      string
	APISecret   string
	RESTBaseURL string
	Now         func() time.Time
}

type smokeSummary struct {
	Schema        int    `json:"schema"`
	Environment   string `json:"environment"`
	VenueID       int64  `json:"venue_id"`
	SessionID     string `json:"session_id"`
	WindowStart   string `json:"window_start"`
	WindowEnd     string `json:"window_end"`
	RecordCount   int    `json:"record_count"`
	MoreAvailable bool   `json:"more_available"`
}

func main() {
	if err := rejectNamedCredentialEnvironment(); err != nil {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke:", err)
		os.Exit(2)
	}
	credentialFD := flag.Int("credential-fd", -1, "anonymous inherited credential file descriptor")
	venueID := flag.Int64("venue-id", 0, "Demo Venue ID")
	sessionID := flag.String("session-id", "", "Demo Session ID")
	environment := flag.String("environment", "demo", "must be demo")
	restBaseURL := flag.String("rest-base-url", "", "optional Binance-compatible Demo REST endpoint")
	flag.Parse()
	if strings.TrimSpace(*environment) != "demo" {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke: only Demo environment is allowed")
		os.Exit(2)
	}
	if *credentialFD < 3 {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke: --credential-fd must name an inherited descriptor >= 3")
		os.Exit(2)
	}
	file := os.NewFile(uintptr(*credentialFD), "anonymous-credential-fd")
	if file == nil {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke: credential descriptor is unavailable")
		os.Exit(2)
	}
	defer file.Close()
	if err := validateCredentialDescriptor(file); err != nil {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke: credential descriptor must be an anonymous pipe or socket")
		os.Exit(2)
	}
	apiKey, apiSecret, err := readCredentialLines(file)
	if err != nil {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke: invalid credential frame")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err = runSmoke(ctx, smokeOptions{
		Environment: domain.EnvironmentDemo,
		VenueID:     *venueID, SessionID: *sessionID,
		APIKey: apiKey, APISecret: apiSecret, RESTBaseURL: *restBaseURL, Now: time.Now,
	}, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "funding-income-demo-smoke:", err)
		os.Exit(1)
	}
}

func validateCredentialDescriptor(file *os.File) error {
	if file == nil {
		return errors.New("credential descriptor is unavailable")
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	mode := info.Mode()
	switch {
	case mode&os.ModeNamedPipe != 0:
		return validateAnonymousPipeDescriptor(int(file.Fd()))
	case mode&os.ModeSocket != 0:
		return validateAnonymousSocketDescriptor(int(file.Fd()))
	default:
		return errors.New("credential descriptor is not an anonymous pipe or socket")
	}
}

func rejectNamedCredentialEnvironment() error {
	for _, name := range []string{
		"BINANCE_DEMO_API_KEY",
		"BINANCE_DEMO_API_SECRET",
		"BINANCE_API_KEY",
		"BINANCE_API_SECRET",
	} {
		if _, exists := os.LookupEnv(name); exists {
			return fmt.Errorf("named credential environment variable %s is forbidden", name)
		}
	}
	return nil
}

func readCredentialLines(reader io.Reader) (string, string, error) {
	data, err := io.ReadAll(io.LimitReader(reader, credentialFrameLimit+1))
	if err != nil {
		return "", "", err
	}
	if len(data) == 0 || len(data) > credentialFrameLimit || strings.ContainsRune(string(data), '\r') {
		return "", "", errors.New("invalid credential frame")
	}
	parts := strings.Split(string(data), "\n")
	if len(parts) != 3 || parts[2] != "" || strings.TrimSpace(parts[0]) != parts[0] || strings.TrimSpace(parts[1]) != parts[1] || parts[0] == "" || parts[1] == "" {
		return "", "", errors.New("credential frame must contain exactly two non-empty newline-terminated lines")
	}
	return parts[0], parts[1], nil
}

func runSmoke(ctx context.Context, options smokeOptions, output io.Writer) error {
	if options.Environment != domain.EnvironmentDemo {
		return errors.New("only Binance Demo environment is allowed")
	}
	if options.VenueID <= 0 || strings.TrimSpace(options.SessionID) == "" {
		return errors.New("positive Venue ID and non-empty Session ID are required")
	}
	if options.APIKey == "" || options.APISecret == "" {
		return errors.New("credential frame is empty")
	}
	if strings.TrimSpace(options.RESTBaseURL) != "" {
		endpoint, err := url.Parse(options.RESTBaseURL)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" {
			return errors.New("custom Demo REST endpoint is invalid")
		}
		host := endpoint.Hostname()
		address := net.ParseIP(host)
		if host != "localhost" && (address == nil || !address.IsLoopback()) {
			return errors.New("custom Demo REST endpoint must be loopback")
		}
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	now := options.Now().UTC().Truncate(time.Millisecond)
	start := now.Add(-queryWindow)
	route := adapter.Route{
		VenueID: options.VenueID, Exchange: domain.ExchangeBinance,
		Environment: domain.EnvironmentDemo, Market: domain.MarketPerpetualFutures,
	}
	endpoints := binance.Endpoints{}
	if strings.TrimSpace(options.RESTBaseURL) != "" {
		endpoints.RESTBaseURL = strings.TrimRight(options.RESTBaseURL, "/")
	}
	reader, err := binance.NewFactoryWithEndpoints(route, nil, endpoints).IncomeHistoryReader()
	if err != nil {
		return fmt.Errorf("open Demo Income capability: %w", err)
	}
	page, err := reader.ListIncome(ctx, adapter.IncomeHistoryRequest{
		Route: route,
		Credential: adapter.ParsedCredential{
			Exchange: domain.ExchangeBinance, Environment: domain.EnvironmentDemo,
			Metadata: map[string]string{"api_key": options.APIKey, "api_secret": options.APISecret},
		},
		IncomeType: "FUNDING_FEE", StartTime: start, EndTime: now,
		Page: 1, Limit: queryLimit,
	})
	if err != nil {
		return fmt.Errorf("bounded Demo Income query: %w", err)
	}
	return json.NewEncoder(output).Encode(smokeSummary{
		Schema: 1, Environment: "demo", VenueID: options.VenueID,
		SessionID:   strings.TrimSpace(options.SessionID),
		WindowStart: start.Format(time.RFC3339Nano), WindowEnd: now.Format(time.RFC3339Nano),
		RecordCount: len(page.Records), MoreAvailable: page.HasMore,
	})
}
