package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSpotUSDTCapabilitiesDefaultFalseAndStrictEnvOverrides(t *testing.T) {
	cfg := Default()
	if cfg.ProductCapabilities.SpotUSDT.Backtest || cfg.ProductCapabilities.SpotUSDT.Demo || cfg.ProductCapabilities.SpotUSDT.Offline || cfg.ProductCapabilities.SpotUSDT.Live {
		t.Fatalf("default Spot flags = %+v, want all false", cfg.ProductCapabilities.SpotUSDT)
	}

	t.Setenv("BACKTEST_SPOT_USDT_ENABLED", "true")
	t.Setenv("DEMO_SPOT_USDT_ENABLED", "1")
	t.Setenv("OFFLINE_SPOT_USDT_ENABLED", "false")
	t.Setenv("LIVE_SPOT_USDT_ENABLED", "0")
	if err := cfg.ApplyEnvOverrides(); err != nil {
		t.Fatal(err)
	}
	if !cfg.ProductCapabilities.SpotUSDT.Backtest || !cfg.ProductCapabilities.SpotUSDT.Demo || cfg.ProductCapabilities.SpotUSDT.Offline || cfg.ProductCapabilities.SpotUSDT.Live {
		t.Fatalf("overridden Spot flags = %+v", cfg.ProductCapabilities.SpotUSDT)
	}
}

func TestSpotUSDTCapabilitiesRejectInvalidEnvBoolean(t *testing.T) {
	cfg := Default()
	t.Setenv("DEMO_SPOT_USDT_ENABLED", "sometimes")
	if err := cfg.ApplyEnvOverrides(); err == nil {
		t.Fatal("invalid product capability boolean must fail config override")
	}
}

func TestSpotUSDTCapabilitiesLoadExactYAMLSection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`
product_capabilities:
  spot_usdt:
    backtest_spot_usdt: true
    demo_spot_usdt: false
    offline_spot_usdt: true
    live_spot_usdt: true
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.ProductCapabilities.SpotUSDT
	if !got.Backtest || got.Demo || !got.Offline || !got.Live {
		t.Fatalf("YAML Spot flags = %+v", got)
	}
}

func TestNotificationDefaultsAndEnvOverrides(t *testing.T) {
	cfg := Default()
	if cfg.Notification.Kafka.Topic != "notification.events" {
		t.Fatalf("default notification topic = %q, want notification.events", cfg.Notification.Kafka.Topic)
	}
	t.Setenv("NOTIFICATION_ENABLED", "true")
	t.Setenv("NOTIFICATION_KAFKA_BROKERS", "kafka-a:9092,kafka-b:9092")
	t.Setenv("TELEGRAM_BOT_TOKEN", "token-123")
	t.Setenv("TELEGRAM_BOT_USERNAME", "hushine_bot")
	t.Setenv("NOTIFICATION_BIND_CODE_TTL_SECONDS", "120")
	t.Setenv("NOTIFICATION_DELIVERY_ENABLED", "false")
	cfg.ApplyEnvOverrides()

	if !cfg.Notification.Enabled {
		t.Fatalf("notification enabled = false, want true")
	}
	if got := cfg.Notification.Kafka.Brokers; len(got) != 2 || got[0] != "kafka-a:9092" || got[1] != "kafka-b:9092" {
		t.Fatalf("brokers = %#v, want two env brokers", got)
	}
	if cfg.Notification.Telegram.BotToken != "token-123" || cfg.Notification.Telegram.BotUsername != "hushine_bot" {
		t.Fatalf("telegram config = %+v, want env token and username", cfg.Notification.Telegram)
	}
	if cfg.Notification.Telegram.BindCodeTTLSeconds != 120 {
		t.Fatalf("bind ttl = %d, want 120", cfg.Notification.Telegram.BindCodeTTLSeconds)
	}
	if cfg.Notification.Delivery.Enabled {
		t.Fatalf("delivery enabled = true, want false from env override")
	}
}

func TestOrderDatabaseDefault(t *testing.T) {
	cfg := Default()
	if cfg.Database.Host != "127.0.0.1" {
		t.Fatalf("default portfolio host = %q, want loopback", cfg.Database.Host)
	}
	if cfg.OrderDatabase.Host != "127.0.0.1" {
		t.Fatalf("default order host = %q, want loopback", cfg.OrderDatabase.Host)
	}
	if cfg.OrderDatabase.Port != 5432 {
		t.Fatalf("default order port = %d, want 5432", cfg.OrderDatabase.Port)
	}
	if cfg.OrderDatabase.User != "postgres" {
		t.Fatalf("default order user = %q, want postgres", cfg.OrderDatabase.User)
	}
	if cfg.OrderDatabase.Password != "postgres" {
		t.Fatalf("default order password = %q, want postgres", cfg.OrderDatabase.Password)
	}
	if cfg.OrderDatabase.DBName != "order" {
		t.Fatalf("default order dbname = %q, want order", cfg.OrderDatabase.DBName)
	}
	if cfg.OrderDatabase.SSLMode != "disable" {
		t.Fatalf("default order sslmode = %q, want disable", cfg.OrderDatabase.SSLMode)
	}
	if got := cfg.Notification.Kafka.Brokers; len(got) != 1 || got[0] != "127.0.0.1:9092" {
		t.Fatalf("default notification brokers = %#v, want loopback Kafka", got)
	}
}

func TestFundingIncomeDefaultsAreExchangeNeutral(t *testing.T) {
	cfg := Default().FundingIncome
	if cfg.OverlapDuration() != 24*time.Hour || cfg.HealthyIntervalDuration() != 15*time.Minute ||
		cfg.MaxJitterDuration() != time.Minute || cfg.HardGraceDuration() != 24*time.Hour ||
		cfg.FundingDelayDuration() != 10*time.Second || cfg.SweepIntervalDuration() != time.Second {
		t.Fatalf("Funding Income durations = %+v", cfg)
	}
	if cfg.RequestWeight != 30 || cfg.PageLimit != 1000 {
		t.Fatalf("Funding Income limits = %+v", cfg)
	}
}

func TestRemovedDatabaseDSNAliasesDoNotOverrideCanonicalConfiguration(t *testing.T) {
	cfg := Default()
	t.Setenv("ORDER_TIMESCALEDB_DSN", "host=order-db port=15432 user=order-user password=secret dbname=orders_test sslmode=require")
	t.Setenv("TIMESCALEDB_DSN", "host=portfolio-db port=25432 user=portfolio-user password=secret dbname=portfolio_test sslmode=require")
	cfg.ApplyEnvOverrides()

	if cfg.Database.DBName != "portfolio" {
		t.Fatalf("portfolio dbname = %q, want canonical default", cfg.Database.DBName)
	}
	if cfg.OrderDatabase.DBName != "order" {
		t.Fatalf("order dbname = %q, want canonical default", cfg.OrderDatabase.DBName)
	}
}

func TestRemovedProcessAliasesDoNotOverrideCanonicalConfiguration(t *testing.T) {
	cfg := Default()
	t.Setenv("HTTP_ADDR", "legacy-http:1")
	t.Setenv("GRPC_ADDR", "legacy-grpc:2")
	t.Setenv("MOCK_BINANCE", "true")
	t.Setenv("SYMBOL_CACHE_TTL", "1m")
	if err := cfg.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides: %v", err)
	}
	if cfg.Server.HTTPAddr != ":8080" || cfg.Server.GRPCAddr != ":50051" {
		t.Fatalf("server = %+v, want canonical defaults", cfg.Server)
	}
	if cfg.Exchange.MockBinance || cfg.Exchange.SymbolCacheTTL != "6h" {
		t.Fatalf("exchange = %+v, want canonical defaults", cfg.Exchange)
	}
}

func TestCanonicalServerAndDatabaseEnvironmentOverrides(t *testing.T) {
	t.Setenv("SERVER_HTTP_ADDR", ":18080")
	t.Setenv("SERVER_GRPC_ADDR", ":18051")
	t.Setenv("DATABASE_HOST", "portfolio.internal")
	t.Setenv("DATABASE_DBNAME", "portfolio_current")
	t.Setenv("ORDER_DATABASE_HOST", "order.internal")
	t.Setenv("ORDER_DATABASE_DBNAME", "order_current")
	t.Setenv("EXCHANGE_MOCK_BINANCE", "true")
	t.Setenv("EXCHANGE_SYMBOL_CACHE_TTL", "12h")
	cfg := Default()
	if err := cfg.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides: %v", err)
	}
	if cfg.Server.HTTPAddr != ":18080" || cfg.Server.GRPCAddr != ":18051" {
		t.Fatalf("server = %+v", cfg.Server)
	}
	if cfg.Database.Host != "portfolio.internal" || cfg.Database.DBName != "portfolio_current" {
		t.Fatalf("portfolio database = %+v", cfg.Database)
	}
	if cfg.OrderDatabase.Host != "order.internal" || cfg.OrderDatabase.DBName != "order_current" {
		t.Fatalf("order database = %+v", cfg.OrderDatabase)
	}
	if !cfg.Exchange.MockBinance || cfg.Exchange.SymbolCacheTTL != "12h" {
		t.Fatalf("exchange = %+v", cfg.Exchange)
	}
}

func TestLoadParsesIndependentPortfolioAndOrderDatabases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(`
database:
  host: "portfolio-host"
  port: 15432
  user: "portfolio-user"
  password: "portfolio-pass"
  dbname: "portfolio_db"
  sslmode: "disable"
order_database:
  host: "order-host"
  port: 25432
  user: "order-user"
  password: "order-pass"
  dbname: "order_db"
  sslmode: "require"
`), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Database.Host != "portfolio-host" || cfg.Database.Port != 15432 || cfg.Database.User != "portfolio-user" ||
		cfg.Database.Password != "portfolio-pass" || cfg.Database.DBName != "portfolio_db" || cfg.Database.SSLMode != "disable" {
		t.Fatalf("portfolio database = %+v, want YAML portfolio database", cfg.Database)
	}
	if cfg.OrderDatabase.Host != "order-host" || cfg.OrderDatabase.Port != 25432 || cfg.OrderDatabase.User != "order-user" ||
		cfg.OrderDatabase.Password != "order-pass" || cfg.OrderDatabase.DBName != "order_db" || cfg.OrderDatabase.SSLMode != "require" {
		t.Fatalf("order database = %+v, want YAML order database", cfg.OrderDatabase)
	}
}

func TestOrderDatabaseDBNameEnvOverride(t *testing.T) {
	cfg := Default()
	t.Setenv("ORDER_DATABASE_HOST", "order-host")
	t.Setenv("ORDER_DATABASE_PORT", "6543")
	t.Setenv("ORDER_DATABASE_USER", "order-user")
	t.Setenv("ORDER_DATABASE_PASSWORD", "order-pass")
	t.Setenv("ORDER_DATABASE_DBNAME", "order_shadow")
	t.Setenv("ORDER_DATABASE_SSLMODE", "verify-full")
	cfg.ApplyEnvOverrides()

	if cfg.OrderDatabase.Host != "order-host" {
		t.Fatalf("order host = %q, want order-host", cfg.OrderDatabase.Host)
	}
	if cfg.OrderDatabase.Port != 6543 {
		t.Fatalf("order port = %d, want 6543", cfg.OrderDatabase.Port)
	}
	if cfg.OrderDatabase.User != "order-user" {
		t.Fatalf("order user = %q, want order-user", cfg.OrderDatabase.User)
	}
	if cfg.OrderDatabase.Password != "order-pass" {
		t.Fatalf("order password = %q, want order-pass", cfg.OrderDatabase.Password)
	}
	if cfg.OrderDatabase.DBName != "order_shadow" {
		t.Fatalf("order dbname = %q, want order_shadow", cfg.OrderDatabase.DBName)
	}
	if cfg.OrderDatabase.SSLMode != "verify-full" {
		t.Fatalf("order sslmode = %q, want verify-full", cfg.OrderDatabase.SSLMode)
	}
	if cfg.Database.DBName != "portfolio" {
		t.Fatalf("portfolio dbname = %q, want portfolio", cfg.Database.DBName)
	}
}
