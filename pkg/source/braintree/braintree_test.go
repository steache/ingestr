package braintree

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bruin-data/ingestr/pkg/source"
)

func TestParseURI(t *testing.T) {
	t.Parallel()

	t.Run("happy path defaults", func(t *testing.T) {
		cfg, err := parseURI("braintree://?public_key=pub&private_key=priv&merchant_id=m1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.publicKey != "pub" || cfg.privateKey != "priv" || cfg.merchantID != "m1" {
			t.Fatalf("bad parse: %+v", cfg)
		}
		if cfg.environment != "production" || cfg.endpoint() != productionURL {
			t.Errorf("environment = %q endpoint = %q, want production", cfg.environment, cfg.endpoint())
		}
		if cfg.version != defaultVersion || cfg.rateLimit != defaultRateLimit {
			t.Errorf("defaults not applied: %+v", cfg)
		}
		if cfg.authorization() != "Basic cHViOnByaXY=" {
			t.Errorf("authorization = %q", cfg.authorization())
		}
	})

	t.Run("overrides", func(t *testing.T) {
		cfg, err := parseURI("braintree://?public_key=p&private_key=s&environment=sandbox&version=2026-01-01&rate_limit=2.5")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.endpoint() != sandboxURL || cfg.version != "2026-01-01" || cfg.rateLimit != 2.5 {
			t.Fatalf("overrides not honoured: %+v", cfg)
		}
	})

	for _, tc := range []struct{ name, uri string }{
		{"missing private_key", "braintree://?public_key=p"},
		{"missing public_key", "braintree://?private_key=s"},
		{"wrong scheme", "stripe://?public_key=p&private_key=s"},
		{"bad environment", "braintree://?public_key=p&private_key=s&environment=live"},
		{"bad version", "braintree://?public_key=p&private_key=s&version=2026-1-1"},
		{"zero rate_limit", "braintree://?public_key=p&private_key=s&rate_limit=0"},
		{"non-numeric rate_limit", "braintree://?public_key=p&private_key=s&rate_limit=fast"},
		{"zero concurrency", "braintree://?public_key=p&private_key=s&concurrency=0"},
		{"too much concurrency", "braintree://?public_key=p&private_key=s&concurrency=99"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseURI(tc.uri); err == nil {
				t.Fatalf("expected an error for %s", tc.uri)
			}
		})
	}
}

func TestIsValidTable(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"transactions", "refunds", "disputes", "merchant_accounts"} {
		if !isValidTable(ok) {
			t.Errorf("%s should be valid", ok)
		}
	}
	for _, bad := range []string{"customers", "payments", ""} {
		if isValidTable(bad) {
			t.Errorf("%s should not be valid", bad)
		}
	}
}

func TestWindows(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(75 * 24 * time.Hour)
	ws := windows(start, end)
	if len(ws) != 3 {
		t.Fatalf("got %d windows, want 3", len(ws))
	}
	if !ws[0][0].Equal(start) || !ws[2][1].Equal(end) {
		t.Errorf("windows do not cover the interval: %v", ws)
	}
	for i := 1; i < len(ws); i++ {
		if !ws[i][0].Equal(ws[i-1][1]) {
			t.Errorf("gap between window %d and %d", i-1, i)
		}
	}
}

// 🔴 The PII invariant: no selection set may request a customer or cardholder
// identity field. Raw tables are readable by every warehouse consumer.
func TestSelectionSetsRequestNoPII(t *testing.T) {
	t.Parallel()
	for name, tc := range supportedTables {
		for _, field := range []string{"firstName", "lastName", "email", "phoneNumber", "phone", "fax", "website", "company",
			"billingAddress", "shippingAddress", "cardholderName", "payerEmail", "payerName", "streetAddress", "postalCode"} {
			if regexp.MustCompile(`\b` + field + `\b`).MatchString(tc.query) {
				t.Errorf("table %s selects PII field %q", name, field)
			}
		}
		if regexp.MustCompile(`(?i)\bmutation\b`).MatchString(tc.query) {
			t.Errorf("table %s query contains a mutation", name)
		}
	}
}

// fakeBraintree answers the fixed queries with two pages for a windowed table,
// records every request, and rejects a bad Authorization header the way the real
// API does (200 + errors, errorClass AUTHENTICATION).
var fakeMu sync.Mutex

func fakeBraintree(t *testing.T, requests *[]gqlRequest, headers *[]http.Header) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var req gqlRequest
		_ = json.Unmarshal(b, &req)
		fakeMu.Lock()
		*requests = append(*requests, req)
		*headers = append(*headers, r.Header.Clone())
		fakeMu.Unlock()
		if r.Header.Get("Authorization") != "Basic cHViOnByaXY=" {
			_, _ = io.WriteString(w, `{"errors":[{"message":"Authentication credentials are invalid.","extensions":{"errorClass":"AUTHENTICATION"}}]}`)
			return
		}
		switch {
		case strings.Contains(req.Query, "transactions("):
			after, _ := req.Variables["after"].(string)
			if after == "" {
				_, _ = io.WriteString(w, `{"data":{"search":{"transactions":{"pageInfo":{"hasNextPage":true,"endCursor":"c1"},`+
					`"edges":[{"node":{"id":"t1","legacyId":"aaaa1111","status":"PROCESSOR_DECLINED","amount":{"value":"25.50","currencyCode":"EUR"},`+
					`"processorResponse":{"legacyCode":"2004","message":"Expired Card"}}}]}}}}`)
				return
			}
			_, _ = io.WriteString(w, `{"data":{"search":{"transactions":{"pageInfo":{"hasNextPage":false,"endCursor":""},`+
				`"edges":[{"node":{"id":"t2","legacyId":"bbbb2222","status":"SETTLED","amount":{"value":"203.00","currencyCode":"EUR"}}}]}}}}`)
		case strings.Contains(req.Query, "disputes("):
			_, _ = io.WriteString(w, `{"data":{"search":{"disputes":{"pageInfo":{"hasNextPage":false,"endCursor":""},"edges":[{"node":{"id":"d1","status":"LOST"}}]}}}}`)
		case strings.Contains(req.Query, "merchantAccounts"):
			_, _ = io.WriteString(w, `{"data":{"viewer":{"merchant":{"id":"m1","companyName":"Acme","status":"active",`+
				`"merchantAccounts":{"edges":[{"node":{"id":"acmeEUR","currencyCode":"EUR","status":"ACTIVE","isDefault":true}}]}}}}}`)
		default:
			_, _ = io.WriteString(w, `{"errors":[{"message":"unexpected query"}]}`)
		}
	}))
}

func drain(t *testing.T, ch <-chan source.RecordBatchResult) int64 {
	t.Helper()
	var rows int64
	for r := range ch {
		if r.Err != nil {
			t.Fatalf("read error: %v", r.Err)
		}
		rows += r.Batch.NumRows()
		r.Batch.Release()
	}
	return rows
}

func TestReadWindowedTablePagesAndSendsHeaders(t *testing.T) {
	var requests []gqlRequest
	var headers []http.Header
	srv := fakeBraintree(t, &requests, &headers)
	defer srv.Close()

	s := NewBraintreeSource()
	if err := s.Connect(context.Background(), "braintree://?public_key=pub&private_key=priv&version=2026-10-07"); err != nil {
		t.Fatal(err)
	}
	s.cfg.environment = "sandbox" // not used: endpoint is overridden below
	srvURL := srv.URL
	s.cfg = cfgWithEndpoint(s.cfg, srvURL)

	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC)
	ch, err := s.read(context.Background(), "transactions", source.ReadOptions{IntervalStart: &start, IntervalEnd: &end})
	if err != nil {
		t.Fatal(err)
	}
	if rows := drain(t, ch); rows != 2 {
		t.Errorf("rows = %d, want 2 (two pages)", rows)
	}
	fakeMu.Lock()
	defer fakeMu.Unlock()
	if len(requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(requests))
	}
	in := requests[0].Variables["input"].(map[string]interface{})["createdAt"].(map[string]interface{})
	if in["greaterThanOrEqualTo"] != "2026-09-01T00:00:00Z" || in["lessThanOrEqualTo"] != "2026-09-08T00:00:00Z" {
		t.Errorf("window not sent as variables: %v", in)
	}
	if requests[0].Variables["first"] != float64(pageSize) || requests[1].Variables["after"] != "c1" {
		t.Errorf("paging variables wrong: %v / %v", requests[0].Variables, requests[1].Variables)
	}
	if headers[0].Get("Braintree-Version") != "2026-10-07" || headers[0].Get("Content-Type") != "application/json" {
		t.Errorf("headers: %v", headers[0])
	}
}

func TestSnapshotTablesAndAuthFailure(t *testing.T) {
	var requests []gqlRequest
	var headers []http.Header
	srv := fakeBraintree(t, &requests, &headers)
	defer srv.Close()

	s := NewBraintreeSource()
	_ = s.Connect(context.Background(), "braintree://?public_key=pub&private_key=priv")
	s.cfg = cfgWithEndpoint(s.cfg, srv.URL)

	ch, _ := s.read(context.Background(), "merchant_accounts", source.ReadOptions{})
	if rows := drain(t, ch); rows != 1 {
		t.Errorf("merchant_accounts rows = %d, want 1", rows)
	}
	// The snapshot query has no variables at all.
	fakeMu.Lock()
	if len(requests[len(requests)-1].Variables) != 0 {
		t.Errorf("merchant_accounts must send no variables, got %v", requests[len(requests)-1].Variables)
	}
	fakeMu.Unlock()
	ch, _ = s.read(context.Background(), "disputes", source.ReadOptions{})
	if rows := drain(t, ch); rows != 1 {
		t.Errorf("disputes rows = %d, want 1", rows)
	}
	// Disputes are a full snapshot: an interval must NOT narrow them.
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	ch, _ = s.read(context.Background(), "disputes", source.ReadOptions{IntervalStart: &start})
	drain(t, ch)
	fakeMu.Lock()
	if in, ok := requests[len(requests)-1].Variables["input"].(map[string]interface{}); !ok || len(in) != 0 {
		t.Errorf("disputes must be searched without a window, got input %v", requests[len(requests)-1].Variables["input"])
	}
	fakeMu.Unlock()

	// Wrong key: Braintree answers 200 + AUTHENTICATION error, which must surface.
	bad := NewBraintreeSource()
	_ = bad.Connect(context.Background(), "braintree://?public_key=pub&private_key=wrong")
	bad.cfg = cfgWithEndpoint(bad.cfg, srv.URL)
	ch, _ = bad.read(context.Background(), "transactions", source.ReadOptions{})
	var got error
	for r := range ch {
		if r.Err != nil {
			got = r.Err
		}
	}
	if got == nil || !strings.Contains(got.Error(), "AUTHENTICATION") {
		t.Errorf("expected an AUTHENTICATION error, got %v", got)
	}
}

// cfgWithEndpoint points a parsed config at a test server. The endpoint is
// derived from environment in production code; tests swap it via this hook.
func cfgWithEndpoint(c braintreeConfig, endpoint string) braintreeConfig {
	c.testEndpoint = endpoint
	return c
}

// Windows are read concurrently: a 90-day interval is three 30-day windows,
// each its own search, all fetched, every row delivered once.
func TestWindowsAreReadConcurrently(t *testing.T) {
	var mu sync.Mutex
	var starts []string
	inflight, peak := 0, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var req gqlRequest
		_ = json.Unmarshal(b, &req)
		mu.Lock()
		inflight++
		if inflight > peak {
			peak = inflight
		}
		s := req.Variables["input"].(map[string]interface{})["createdAt"].(map[string]interface{})["greaterThanOrEqualTo"].(string)
		starts = append(starts, s)
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		inflight--
		mu.Unlock()
		_, _ = io.WriteString(w, `{"data":{"search":{"transactions":{"pageInfo":{"hasNextPage":false,"endCursor":""},"edges":[{"node":{"id":"`+s+`"}}]}}}}`)
	}))
	defer srv.Close()

	s := NewBraintreeSource()
	_ = s.Connect(context.Background(), "braintree://?public_key=pub&private_key=priv&concurrency=3")
	s.cfg = cfgWithEndpoint(s.cfg, srv.URL)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(90 * 24 * time.Hour)
	ch, _ := s.read(context.Background(), "transactions", source.ReadOptions{IntervalStart: &start, IntervalEnd: &end})
	if rows := drain(t, ch); rows != 3 {
		t.Errorf("rows = %d, want 3 (one per window)", rows)
	}
	if len(starts) != 3 || peak < 2 {
		t.Errorf("windows fetched = %d, peak in flight = %d; want 3 windows with overlap", len(starts), peak)
	}
}

// A RESOURCE_LIMIT answer is retried, not fatal; a VALIDATION answer is not retried.
func TestTransientErrorsAreRetried(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			_, _ = io.WriteString(w, `{"errors":[{"message":"slow down","extensions":{"errorClass":"RESOURCE_LIMIT"}}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"viewer":{"merchant":{"id":"m1","merchantAccounts":{"edges":[]}}}}}`)
	}))
	defer srv.Close()
	s := NewBraintreeSource()
	_ = s.Connect(context.Background(), "braintree://?public_key=pub&private_key=priv")
	s.cfg = cfgWithEndpoint(s.cfg, srv.URL)
	data, err := s.post(context.Background(), queryMerchantAccounts, nil)
	if err != nil || data == nil || atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("expected one retry then success, got err=%v calls=%d", err, calls)
	}

	atomic.StoreInt32(&calls, 0)
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = io.WriteString(w, `{"errors":[{"message":"bad","extensions":{"errorClass":"VALIDATION"}}]}`)
	}))
	defer srv2.Close()
	s.cfg = cfgWithEndpoint(s.cfg, srv2.URL)
	if _, err := s.post(context.Background(), queryMerchantAccounts, nil); err == nil || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("VALIDATION must fail once without retry, got err=%v calls=%d", err, calls)
	}
}
