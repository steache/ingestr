// Package braintree implements an ingestr source for the Braintree GraphQL API.
//
// Braintree is ONE endpoint: every table below is a POST to /graphql with a fixed
// query document and variables. Production and sandbox are different HOSTNAMES,
// not a path. Auth is HTTP Basic with the Control Panel key pair
// (public_key:private_key); the pair inherits the role of the API user that
// created it, so a read-only API user is the right thing to mint.
//
// The `Braintree-Version` header is mandatory and pins schema behaviour to a
// date. It is a URI parameter with a default, so a Braintree-side change cannot
// alter what a deployed image reads back.
//
// Tables:
//
//	transactions      search.transactions, windowed on createdAt (cursor paged)
//	refunds           search.refunds, windowed on createdAt
//	disputes          search.disputes, FULL snapshot every run — a dispute's
//	                  status changes for months after it is received, and the
//	                  volume is a handful of rows a year, so a window would miss
//	                  the one thing worth tracking
//	merchant_accounts viewer.merchant.merchantAccounts, snapshot
//
// Why only these: the warehouse already has the app database's record of
// successful payments. What only Braintree knows is the failed and declined
// attempts (and why), the live dispute state, and settlement timing — which is
// what the selection sets carry: status history with processor response codes,
// gateway rejection reasons and decline types.
//
// PII posture: no customer name, email, phone, address or cardholder name is
// requested. Rows carry the customer id (joinable to the app DB), card brand,
// last4 and expiry only. Nested objects are passed through as-is so the
// ClickHouse destination lands them as JSON columns.
package braintree

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/ingestr/internal/config"
	"github.com/bruin-data/ingestr/pkg/arrowconv"
	httpclient "github.com/bruin-data/ingestr/pkg/http"
	"github.com/bruin-data/ingestr/pkg/schema"
	"github.com/bruin-data/ingestr/pkg/source"
)

const (
	productionURL = "https://payments.braintree-api.com/graphql"
	sandboxURL    = "https://payments.sandbox.braintree-api.com/graphql"

	// defaultVersion is the Braintree-Version header: the date this source was
	// written against the schema reference. Override with ?version=YYYY-MM-DD
	// deliberately, after re-reading the reference.
	defaultVersion = "2026-10-07"

	// pageSize is the Relay `first` argument and 50 is the API MAXIMUM: 100
	// answers "VALIDATION: You may not request more than 50 per request"
	// (verified live 2026-10-07). A page takes ~2 s, so throughput comes from
	// reading windows concurrently (see defaultConcurrency), not from pages.
	pageSize = 50

	// maxPages bounds each cursor walk: Relay paging has no total count, so this
	// is a runaway guard against a cursor that never terminates.
	maxPages = 100000

	// maxWindow chunks a wide interval. Braintree imposes no span limit on a
	// createdAt search (unlike Adyen), so this is about progress visibility and
	// retry cost on a backfill, not an API rule.
	maxWindow = 30 * 24 * time.Hour

	// rateLimit is SELF-IMPOSED. Braintree publishes no per-merchant request
	// ceiling for the GraphQL API; this is conservative on purpose.
	defaultRateLimit = 5.0
	rateLimitBurst   = 3

	httpTimeout = 60 * time.Second

	// defaultConcurrency is how many 30-day windows are read at once. A page
	// takes ~2 s regardless of size, so throughput comes from overlapping
	// windows, not from bigger pages (50 is the API maximum). Bounded so the
	// shared rate limiter, not Braintree, is what paces a backfill.
	defaultConcurrency = 6
	maxConcurrency     = 16

	// Transient answers (HTTP 429/5xx, or 200 + errorClass RESOURCE_LIMIT /
	// SERVICE_AVAILABILITY) are retried with backoff rather than failing the
	// whole table.
	maxAttempts = 6
	backoffBase = 2 * time.Second
	backoffCeil = 30 * time.Second

	// historyFloor is used when no --interval-start is given. A search needs
	// SOME lower bound to be chunked, and a floor before the merchant existed
	// makes "no interval" mean "everything" rather than a recent window.
	historyFloor = "2015-01-01T00:00:00Z"
)

var versionRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

// tableConfig describes one exposed table.
type tableConfig struct {
	// query is the fixed GraphQL document; tool arguments only ever become
	// variables, never text.
	query string
	// path walks the response `data` object down to the Relay connection
	// (or, for snapshots, to the array to emit).
	path []string
	// windowed marks tables searched on createdAt between IntervalStart/End.
	windowed bool
	// connection is true when path ends at a Relay connection {pageInfo, edges};
	// false when it ends at a plain array of nodes.
	connection  bool
	primaryKeys []string
	// incrementalKey is set only where the API filters server-side.
	incrementalKey string
}

// Selection sets. Field names were checked against the schema reference and
// every one of them verified live on 2026-10-07 (mcp-braintree e2e); the
// fragments on statusHistory are the decline story.
const transactionFields = `
  id legacyId createdAt status orderId merchantAccountId merchantId source channel purchaseOrderNumber
  amount { value currencyCode }
  initialRequestedAuthorizationAmount { value currencyCode }
  customer { id legacyId }
  paymentMethodSnapshot {
    __typename
    ... on CreditCardDetails { brandCode last4 bin expirationMonth expirationYear }
  }
  processorResponse { legacyCode message cvvResponse avsPostalCodeResponse avsStreetAddressResponse authorizationId }
  statusHistory {
    __typename status timestamp terminal
    amount { value currencyCode }
    ... on GatewayRejectedEvent { gatewayRejectionReason processorResponse { legacyCode message cvvResponse avsPostalCodeResponse avsStreetAddressResponse } }
    ... on ProcessorDeclinedEvent { declineType processorResponse { legacyCode message } }
    ... on FailedEvent { processorResponse { legacyCode message } }
  }
  disbursementDetails { date fundsHeld }`

const refundFields = `
  id legacyId createdAt status orderId merchantAccountId
  amount { value currencyCode }
  refundedTransaction { id legacyId orderId amount { value currencyCode } }
  processorResponse { legacyCode message }
  statusHistory { status timestamp terminal }
  disbursementDetails { date fundsHeld }`

const disputeFields = `
  id legacyId status type caseNumber referenceNumber
  createdAt receivedDate replyByDate responseDeadline evidenceSubmittable
  chargebackProtectionLevel protectionLevel preDisputeProgram
  amountDisputed { value currencyCode }
  amountWon { value currencyCode }
  processorResponse { reason reasonCode reasonDescription }
  originalDispute { id legacyId status type }
  statusHistory { status timestamp effectiveDate disbursementDate }
  evidence { __typename id createdAt sentToProcessorAt category }
  transaction { id legacyId orderId createdAt status merchantAccountId amount { value currencyCode } customer { id legacyId } }`

const querySearchTransactions = `query ($input: TransactionSearchInput!, $first: Int, $after: String) {
  search { transactions(input: $input, first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node {` + transactionFields + ` } }
  } }
}`

const querySearchRefunds = `query ($input: RefundSearchInput!, $first: Int, $after: String) {
  search { refunds(input: $input, first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node {` + refundFields + ` } }
  } }
}`

const querySearchDisputes = `query ($input: DisputeSearchInput!, $first: Int, $after: String) {
  search { disputes(input: $input, first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node {` + disputeFields + ` } }
  } }
}`

const queryMerchantAccounts = `query {
  viewer { merchant { id companyName status timezone countryName
    merchantAccounts { edges { node { id currencyCode status isDefault } } } } }
}`

var supportedTables = map[string]tableConfig{
	"transactions": {
		query: querySearchTransactions, path: []string{"search", "transactions"}, windowed: true, connection: true,
		primaryKeys: []string{"id"}, incrementalKey: "createdAt",
	},
	"refunds": {
		query: querySearchRefunds, path: []string{"search", "refunds"}, windowed: true, connection: true,
		primaryKeys: []string{"id"}, incrementalKey: "createdAt",
	},
	// Snapshot on purpose: see the package comment.
	"disputes": {
		query: querySearchDisputes, path: []string{"search", "disputes"}, connection: true,
		primaryKeys: []string{"id"},
	},
	"merchant_accounts": {
		query: queryMerchantAccounts, path: []string{"viewer", "merchant", "merchantAccounts"}, connection: true,
		primaryKeys: []string{"id"},
	},
}

func supportedTableNames() string {
	names := make([]string, 0, len(supportedTables))
	for n := range supportedTables {
		names = append(names, n)
	}
	return strings.Join(names, ", ")
}

type Source struct {
	cfg    braintreeConfig
	client *httpclient.Client
}

func NewBraintreeSource() *Source { return &Source{} }

func (s *Source) Schemes() []string { return []string{"braintree"} }

// HandlesIncrementality is true: the windowed tables filter server-side on
// createdAt, and the snapshot tables are fetched in full every run.
func (s *Source) HandlesIncrementality() bool { return true }

type braintreeConfig struct {
	publicKey   string
	privateKey  string
	merchantID  string
	environment string
	version     string
	rateLimit   float64
	concurrency int
	// testEndpoint overrides the environment-derived URL; tests only.
	testEndpoint string
}

func (c braintreeConfig) endpoint() string {
	if c.testEndpoint != "" {
		return c.testEndpoint
	}
	if c.environment == "sandbox" {
		return sandboxURL
	}
	return productionURL
}

func (c braintreeConfig) authorization() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(c.publicKey+":"+c.privateKey))
}

func parseURI(uri string) (braintreeConfig, error) {
	var cfg braintreeConfig

	u, err := url.Parse(uri)
	if err != nil {
		return cfg, fmt.Errorf("invalid braintree URI: %w", err)
	}
	if u.Scheme != "braintree" {
		return cfg, fmt.Errorf("invalid scheme %q, expected braintree://", u.Scheme)
	}

	q := u.Query()
	cfg.publicKey = q.Get("public_key")
	cfg.privateKey = q.Get("private_key")
	if cfg.publicKey == "" || cfg.privateKey == "" {
		return cfg, fmt.Errorf("public_key and private_key are required: braintree://?public_key=<key>&private_key=<key>")
	}
	// Informational — the key pair identifies the merchant to the API. Kept so
	// a misrouted key is visible in the config rather than only in the data.
	cfg.merchantID = q.Get("merchant_id")

	cfg.environment = q.Get("environment")
	if cfg.environment == "" {
		cfg.environment = "production"
	}
	if cfg.environment != "production" && cfg.environment != "sandbox" {
		return cfg, fmt.Errorf("environment must be production or sandbox, got %q", cfg.environment)
	}

	cfg.version = q.Get("version")
	if cfg.version == "" {
		cfg.version = defaultVersion
	}
	if !versionRe.MatchString(cfg.version) {
		return cfg, fmt.Errorf("version must be a YYYY-MM-DD date (Braintree-Version header), got %q", cfg.version)
	}

	cfg.rateLimit = defaultRateLimit
	if v := q.Get("rate_limit"); v != "" {
		var rl float64
		if _, err := fmt.Sscanf(v, "%f", &rl); err != nil || rl <= 0 {
			return cfg, fmt.Errorf("rate_limit must be a positive number, got %q", v)
		}
		cfg.rateLimit = rl
	}

	cfg.concurrency = defaultConcurrency
	if v := q.Get("concurrency"); v != "" {
		var c int
		if _, err := fmt.Sscanf(v, "%d", &c); err != nil || c < 1 || c > maxConcurrency {
			return cfg, fmt.Errorf("concurrency must be between 1 and %d, got %q", maxConcurrency, v)
		}
		cfg.concurrency = c
	}
	return cfg, nil
}

func (s *Source) Connect(ctx context.Context, uri string) error {
	cfg, err := parseURI(uri)
	if err != nil {
		return err
	}
	s.cfg = cfg
	s.client = httpclient.New(
		httpclient.WithTimeout(httpTimeout),
		httpclient.WithRateLimiter(cfg.rateLimit, rateLimitBurst),
		httpclient.WithRetry(maxAttempts-1, backoffBase, backoffCeil),
		httpclient.WithAuth(httpclient.NewBasicAuth(cfg.publicKey, cfg.privateKey)),
		httpclient.WithDebug(config.DebugMode),
		httpclient.WithHeader("Braintree-Version", cfg.version),
		httpclient.WithHeader("Content-Type", "application/json"),
		httpclient.WithHeader("Accept", "application/json"),
	)
	return nil
}

func (s *Source) Close(ctx context.Context) error { return nil }

func isValidTable(name string) bool {
	_, ok := supportedTables[name]
	return ok
}

func (s *Source) GetTable(ctx context.Context, req source.TableRequest) (source.SourceTable, error) {
	tc, ok := supportedTables[req.Name]
	if !ok {
		return nil, fmt.Errorf("unsupported braintree table %q; supported tables: %s", req.Name, supportedTableNames())
	}

	strategy := config.StrategyMerge
	if req.StrategySet {
		strategy = req.Strategy
	}
	pks := tc.primaryKeys
	if len(req.PrimaryKeys) > 0 {
		pks = req.PrimaryKeys
	}

	return &source.DynamicSourceTable{
		TableName:           req.Name,
		TablePrimaryKeys:    pks,
		TableIncrementalKey: tc.incrementalKey,
		TableStrategy:       strategy,
		KnownSchema:         false,
		SchemaFn: func(ctx context.Context) (*schema.TableSchema, error) {
			return nil, fmt.Errorf("braintree source does not have a predefined schema; schema inference is required")
		},
		ReadFn: func(ctx context.Context, opts source.ReadOptions) (<-chan source.RecordBatchResult, error) {
			return s.read(ctx, req.Name, opts)
		},
	}, nil
}

func (s *Source) read(ctx context.Context, table string, opts source.ReadOptions) (<-chan source.RecordBatchResult, error) {
	if !isValidTable(table) {
		return nil, fmt.Errorf("unsupported braintree table %q; supported tables: %s", table, supportedTableNames())
	}
	results := make(chan source.RecordBatchResult, 8)
	go func() {
		defer close(results)
		if err := s.readTable(ctx, table, opts, results); err != nil {
			results <- source.RecordBatchResult{Err: err}
		}
	}()
	return results, nil
}

func (s *Source) readTable(ctx context.Context, table string, opts source.ReadOptions, results chan<- source.RecordBatchResult) error {
	tc := supportedTables[table]
	config.Debug("[BRAINTREE] reading %s", table)

	if !tc.windowed {
		return s.readConnection(ctx, table, tc, map[string]interface{}{}, opts, results)
	}

	start, err := time.Parse(time.RFC3339, historyFloor)
	if err != nil {
		return err
	}
	if opts.IntervalStart != nil {
		start = *opts.IntervalStart
	}
	end := time.Now().UTC()
	if opts.IntervalEnd != nil {
		end = *opts.IntervalEnd
	}
	if !end.After(start) {
		return fmt.Errorf("braintree %s: interval end %s is not after start %s", table, end.Format(time.RFC3339), start.Format(time.RFC3339))
	}
	return s.readWindowsConcurrently(ctx, table, tc, windows(start, end), opts, results)
}

// readWindowsConcurrently walks each window's cursor in its own goroutine,
// at most cfg.concurrency at a time. Windows are independent searches, the
// shared limiter paces the requests, and merge dedups on id — so the order
// in which batches reach the destination does not matter. The first error
// cancels the rest.
func (s *Source) readWindowsConcurrently(ctx context.Context, table string, tc tableConfig, ws [][2]time.Time, opts source.ReadOptions, results chan<- source.RecordBatchResult) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := s.cfg.concurrency
	if workers < 1 {
		workers = 1
	}
	sem := make(chan struct{}, workers)
	errs := make(chan error, len(ws))
	var wg sync.WaitGroup
	for _, w := range ws {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			// SearchTimestampInput: lower bound inclusive, upper bound exclusive
			// plus one minute on Braintree's side — adjacent windows overlap by at
			// most a minute, and merge dedups on id.
			input := map[string]interface{}{
				"createdAt": map[string]interface{}{
					"greaterThanOrEqualTo": w[0].UTC().Format(time.RFC3339),
					"lessThanOrEqualTo":    w[1].UTC().Format(time.RFC3339),
				},
			}
			config.Debug("[BRAINTREE] %s window %s .. %s", table, w[0].UTC().Format(time.RFC3339), w[1].UTC().Format(time.RFC3339))
			if err := s.readConnection(ctx, table, tc, input, opts, results); err != nil {
				errs <- err
				cancel()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil && ctx.Err() == nil {
			return err
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// windows splits [start, end) into spans no wider than maxWindow.
func windows(start, end time.Time) [][2]time.Time {
	var out [][2]time.Time
	for s := start; s.Before(end); {
		e := s.Add(maxWindow)
		if e.After(end) {
			e = end
		}
		out = append(out, [2]time.Time{s, e})
		s = e
	}
	return out
}

type gqlRequest struct {
	Query     string                 `json:"query"`
	Variables map[string]interface{} `json:"variables,omitempty"`
}

type gqlError struct {
	Message    string `json:"message"`
	Extensions struct {
		ErrorClass string `json:"errorClass"`
		LegacyCode string `json:"legacyCode"`
	} `json:"extensions"`
}

type gqlResponse struct {
	Data   map[string]interface{} `json:"data"`
	Errors []gqlError             `json:"errors"`
}

// post sends one GraphQL document and returns `data`, failing on a non-2xx
// status or a non-empty `errors` array (Braintree answers most failures as
// 200 + errors, including bad credentials: errorClass AUTHENTICATION).
//
// decoder.UseNumber keeps amounts exact: Amount is a decimal string in the
// schema, but any numeric field would otherwise be rounded through float64.
func (s *Source) post(ctx context.Context, query string, variables map[string]interface{}) (map[string]interface{}, error) {
	var last error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		data, err, transient := s.postOnce(ctx, query, variables)
		if err == nil {
			return data, nil
		}
		last = err
		if !transient || attempt == maxAttempts {
			return nil, err
		}
		wait := backoffBase << (attempt - 1)
		if wait > backoffCeil {
			wait = backoffCeil
		}
		config.Debug("[BRAINTREE] transient error (attempt %d/%d), retrying in %s: %v", attempt, maxAttempts, wait, err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return nil, last
}

// transientClasses are Braintree's own "try again later" answers. They come
// back as HTTP 200, so the HTTP client's 429/5xx retry never sees them.
var transientClasses = map[string]bool{"RESOURCE_LIMIT": true, "SERVICE_AVAILABILITY": true}

func (s *Source) postOnce(ctx context.Context, query string, variables map[string]interface{}) (map[string]interface{}, error, bool) {
	resp, err := s.client.R(ctx).SetBody(gqlRequest{Query: query, Variables: variables}).Post(s.cfg.endpoint())
	if err != nil {
		return nil, fmt.Errorf("braintree request failed: %w", err), true
	}
	if !resp.IsSuccess() {
		code := resp.StatusCode()
		return nil, fmt.Errorf("braintree returned status %d", code), code == 429 || code >= 500
	}
	dec := json.NewDecoder(strings.NewReader(string(resp.Body())))
	dec.UseNumber()
	var out gqlResponse
	if err := dec.Decode(&out); err != nil {
		return nil, fmt.Errorf("failed to parse braintree response: %w", err), false
	}
	if len(out.Errors) > 0 {
		parts := make([]string, 0, len(out.Errors))
		transient := false
		for _, e := range out.Errors {
			p := e.Message
			if e.Extensions.ErrorClass != "" {
				p = e.Extensions.ErrorClass + ": " + p
			}
			if transientClasses[e.Extensions.ErrorClass] {
				transient = true
			}
			parts = append(parts, p)
		}
		return nil, fmt.Errorf("braintree returned an error — %s", strings.Join(parts, "; ")), transient
	}
	if out.Data == nil {
		return nil, fmt.Errorf("braintree returned no data"), false
	}
	return out.Data, nil, false
}

// readConnection walks a Relay connection with `first`/`after` until
// hasNextPage is false. Snapshot tables run the same loop over a single page.
func (s *Source) readConnection(ctx context.Context, table string, tc tableConfig, input map[string]interface{}, opts source.ReadOptions, results chan<- source.RecordBatchResult) error {
	after := ""
	for page := 0; page < maxPages; page++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		vars := map[string]interface{}{}
		if strings.Contains(tc.query, "$input") {
			vars["input"] = input
			vars["first"] = pageSize
			if after != "" {
				vars["after"] = after
			}
		}
		data, err := s.post(ctx, tc.query, vars)
		if err != nil {
			return fmt.Errorf("braintree %s: %w", table, err)
		}
		conn, ok := walk(data, tc.path).(map[string]interface{})
		if !ok {
			return fmt.Errorf("braintree %s: response has no %s connection", table, strings.Join(tc.path, "."))
		}
		nodes := nodesOf(conn)
		if table == "merchant_accounts" {
			// Carry the parent merchant onto each row: the connection sits under
			// viewer.merchant and the merchant id is what joins the account to
			// the config that produced it.
			if m, ok := walk(data, []string{"viewer", "merchant"}).(map[string]interface{}); ok {
				for _, n := range nodes {
					n["merchantId"] = m["id"]
					n["merchantCompanyName"] = m["companyName"]
					n["merchantStatus"] = m["status"]
				}
			}
		}
		if err := emit(nodes, tc, opts, results); err != nil {
			return err
		}
		hasNext, endCursor := pageInfo(conn)
		if !hasNext || endCursor == "" || !strings.Contains(tc.query, "$after") {
			return nil
		}
		after = endCursor
	}
	config.Debug("[BRAINTREE] %s hit maxPages guard", table)
	return nil
}

func walk(data map[string]interface{}, path []string) interface{} {
	var cur interface{} = data
	for _, p := range path {
		m, ok := cur.(map[string]interface{})
		if !ok {
			return nil
		}
		cur = m[p]
	}
	return cur
}

func nodesOf(conn map[string]interface{}) []map[string]interface{} {
	edges, _ := conn["edges"].([]interface{})
	out := make([]map[string]interface{}, 0, len(edges))
	for _, e := range edges {
		em, ok := e.(map[string]interface{})
		if !ok {
			continue
		}
		if n, ok := em["node"].(map[string]interface{}); ok && n != nil {
			out = append(out, n)
		}
	}
	return out
}

func pageInfo(conn map[string]interface{}) (bool, string) {
	pi, _ := conn["pageInfo"].(map[string]interface{})
	hasNext, _ := pi["hasNextPage"].(bool)
	end, _ := pi["endCursor"].(string)
	return hasNext, end
}

// emit converts one page to Arrow. Nested objects pass through untouched so
// inference lands them as JSON; the primary key is already a top-level field.
func emit(items []map[string]interface{}, tc tableConfig, opts source.ReadOptions, results chan<- source.RecordBatchResult) error {
	if len(items) == 0 {
		return nil
	}
	var batch []map[string]interface{}
	var accBytes int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		record, err := arrowconv.ItemsToArrowRecordWithSchema(batch, nil, opts.ExcludeColumns)
		if err != nil {
			return fmt.Errorf("failed to convert %s to Arrow: %w", strings.Join(tc.path, "."), err)
		}
		results <- source.RecordBatchResult{Batch: record}
		batch = nil
		accBytes = 0
		return nil
	}
	for _, row := range items {
		if opts.MaxBatchBytes > 0 {
			rowBytes := arrowconv.RowBytes(row)
			if len(batch) > 0 && accBytes+rowBytes > opts.MaxBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			accBytes += rowBytes
		}
		batch = append(batch, row)
	}
	return flush()
}
