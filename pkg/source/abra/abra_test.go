package abra

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/bruin-data/ingestr/pkg/schema"
	"github.com/bruin-data/ingestr/pkg/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseURI(t *testing.T) {
	t.Parallel()

	t.Run("full URI", func(t *testing.T) {
		cfg, err := parseURI("abra://example.flexibee.eu?username=API&password=p%40ss&company=acme_s_r_o_&page_size=250&rate_limit=2")
		require.NoError(t, err)
		assert.Equal(t, "https://example.flexibee.eu", cfg.baseURL)
		assert.Equal(t, "API", cfg.username)
		assert.Equal(t, "p@ss", cfg.password, "the password must survive URL decoding intact")
		assert.Equal(t, "acme_s_r_o_", cfg.company)
		assert.Equal(t, 250, cfg.pageSize)
		assert.Equal(t, 2.0, cfg.rateLimit)
		assert.True(t, cfg.includeExpensive, "expensive properties are included by default in the raw layer")
	})

	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseURI("abra://host?username=API&password=x&company=c")
		require.NoError(t, err)
		assert.Equal(t, defaultPageSize, cfg.pageSize)
		assert.Equal(t, defaultRateLimit, cfg.rateLimit)
	})

	t.Run("company is required", func(t *testing.T) {
		_, err := parseURI("abra://host?username=API&password=x")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "company is required")
	})

	for _, tc := range []struct{ name, uri, want string }{
		{"missing username", "abra://host?password=x&company=c", "username is required"},
		{"missing password", "abra://host?username=API&company=c", "password is required"},
		{"missing host", "abra://?username=API&password=x&company=c", "host is required"},
		{"wrong scheme", "https://host?username=API&password=x&company=c", "must start with abra://"},
		{"http non-loopback", "abra://example.com?scheme=http&username=API&password=x&company=c", "only allowed for loopback hosts"},
		{"bad page_size", "abra://host?username=API&password=x&company=c&page_size=0", "page_size must be a positive integer"},
		{"bad rate_limit", "abra://host?username=API&password=x&company=c&rate_limit=-1", "rate_limit must be a positive number"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseURI(tc.uri)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestSanitizeColumn(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "mena", sanitizeColumn("mena"))
	assert.Equal(t, "mena_ref", sanitizeColumn("mena@ref"))
	assert.Equal(t, "mena_showAs", sanitizeColumn("mena@showAs"))
	assert.Equal(t, "external_ids", sanitizeColumn("external-ids"))
	assert.Equal(t, "lastUpdate", sanitizeColumn("lastUpdate"))
}

func TestDataTypeFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		prop             property
		dataType         schema.DataType
		precision, scale int
	}{
		{prop: property{Type: "integer"}, dataType: schema.TypeInt64},
		{prop: property{Type: "logic"}, dataType: schema.TypeBoolean},
		{prop: property{Type: "date"}, dataType: schema.TypeDate},
		{prop: property{Type: "datetime"}, dataType: schema.TypeTimestamp},
		{prop: property{Type: "string"}, dataType: schema.TypeString},
		{prop: property{Type: "relation"}, dataType: schema.TypeString},
		{prop: property{Type: "numeric", Digits: "15", Decimal: "2"}, dataType: schema.TypeDecimal, precision: 15, scale: 2},
		{prop: property{Type: "numeric"}, dataType: schema.TypeFloat64},
	} {
		gotType, gotPrecision, gotScale := dataTypeFor(tc.prop)
		assert.Equal(t, tc.dataType, gotType)
		assert.Equal(t, tc.precision, gotPrecision)
		assert.Equal(t, tc.scale, gotScale)
	}
}

func TestBuildPlanRefusesEvidenceWithoutPrimaryKey(t *testing.T) {
	t.Parallel()
	doc := &propertiesDoc{Property: []property{
		{PropertyName: "ucet", Type: "string"},
		{PropertyName: "castka", Type: "numeric"},
	}}
	_, err := buildPlan("pohyb-na-uctech", doc, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "deduplicate")
	assert.Contains(t, err.Error(), "merge")
}

// The accounting journal: no `id` property at all, but a per-evidence surrogate key labelled
// "ID". Shape copied from a live properties.json for ucetni-denik,
// including inId="false" on the surrogate — the flag is NOT the discriminator.
func ucetniDenikDoc() *propertiesDoc {
	return &propertiesDoc{EvidenceName: "Účetní deník", Property: []property{
		{PropertyName: "idUcetniDenik", Type: "integer", Name: "ID", Title: "ID", InID: "false"},
		{PropertyName: "lastUpdate", Type: "datetime", Name: "Poslední změna", Title: "Poslední změna"},
		{PropertyName: "idDokl", Type: "integer", Name: "ID dokladu", Title: "ID dokladu"},
		{PropertyName: "datUcto", Type: "date", Name: "Datum zaúčtování", Title: "Datum zaúčtování"},
		{PropertyName: "sumTuz", Type: "numeric", Digits: "15", Decimal: "2", Name: "Částka [Kč]"},
		{PropertyName: "mdUcet", Type: "relation", Name: "Účet MD", Title: "Účet MD"},
	}}
}

func TestBuildPlanUsesSurrogateKeyForDerivedView(t *testing.T) {
	t.Parallel()
	plan, err := buildPlan("ucetni-denik", ucetniDenikDoc(), true)
	require.NoError(t, err)
	assert.Equal(t, "idUcetniDenik", plan.primaryKey)
	assert.True(t, plan.derivedView)
	// lastUpdate IS declared — the plan must still record that, because it is the combination
	// (declared but unpopulated) that makes windowing unsafe here.
	assert.True(t, plan.hasLastUpdate)

	var pks []string
	for _, c := range plan.columns {
		if c.IsPrimaryKey {
			pks = append(pks, c.Name)
			assert.False(t, c.Nullable, "primary key column must not be nullable")
			assert.Equal(t, schema.TypeInt64, c.DataType)
		}
	}
	assert.Equal(t, []string{"idUcetniDenik"}, pks, "exactly one PK, and not idDokl")
}

// 🔴 The regression that matters: a derived view must never be windowed, even when the caller
// passes --interval-start. Clearing TableIncrementalKey alone does not achieve that.
func TestBuildFilterNeverWindowsADerivedView(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	derived, err := buildPlan("ucetni-denik", ucetniDenikDoc(), true)
	require.NoError(t, err)
	assert.Empty(t, buildFilter(derived, source.ReadOptions{IntervalStart: &start}),
		"a derived view must be read in full: 213 of 31,733 rows have no lastUpdate")

	ordinary, err := buildPlan("faktura-vydana", &propertiesDoc{Property: []property{
		{PropertyName: "id", Type: "integer", InID: "true"},
		{PropertyName: "lastUpdate", Type: "datetime"},
	}}, true)
	require.NoError(t, err)
	assert.False(t, ordinary.derivedView)
	assert.Contains(t, buildFilter(ordinary, source.ReadOptions{IntervalStart: &start}),
		lastUpdateField, "an ordinary register must still window")
}

func TestResolvePrimaryKeyPrefersIDAndRejectsAmbiguity(t *testing.T) {
	t.Parallel()

	// A plain `id` always wins, even if another property is labelled "ID".
	name, derived, err := resolvePrimaryKey(&propertiesDoc{Property: []property{
		{PropertyName: "idFaktura", Type: "integer", Name: "ID"},
		{PropertyName: "id", Type: "integer", InID: "true"},
	}})
	require.NoError(t, err)
	assert.Equal(t, "id", name)
	assert.False(t, derived)

	// Two "ID"-labelled integers is ambiguous — refuse rather than guess.
	_, _, err = resolvePrimaryKey(&propertiesDoc{Property: []property{
		{PropertyName: "idA", Type: "integer", Name: "ID"},
		{PropertyName: "idB", Type: "integer", Title: "ID"},
	}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unambiguously")

	// A string labelled "ID" is not a key.
	name, _, err = resolvePrimaryKey(&propertiesDoc{Property: []property{
		{PropertyName: "kod", Type: "string", Name: "ID"},
	}})
	require.NoError(t, err)
	assert.Empty(t, name)
}

func TestBuildPlanExpandsRelations(t *testing.T) {
	t.Parallel()
	doc := &propertiesDoc{Property: []property{
		{PropertyName: "id", Type: "integer", InID: "true"},
		{PropertyName: "lastUpdate", Type: "datetime"},
		{PropertyName: "sumCelkem", Type: "numeric", Digits: "15", Decimal: "2"},
		{PropertyName: "mena", Type: "relation"},
		{PropertyName: "stavUhrK", Type: "select"},
	}}
	plan, err := buildPlan("faktura-vydana", doc, true)
	require.NoError(t, err)
	assert.True(t, plan.hasLastUpdate)
	assert.Equal(t, "id", plan.primaryKey)

	names := map[string]schema.DataType{}
	for _, c := range plan.columns {
		names[c.Name] = c.DataType
	}
	for _, want := range []string{"mena", "mena_ref", "mena_showAs", "stavUhrK", "stavUhrK_ref", "stavUhrK_showAs"} {
		assert.Contains(t, names, want)
	}
	assert.Equal(t, schema.TypeDecimal, names["sumCelkem"])
	assert.Equal(t, schema.TypeInt64, names["id"])
	assert.Contains(t, names, "external_ids")
	for _, c := range plan.columns {
		if c.Name == "sumCelkem" {
			assert.Equal(t, 15, c.Precision)
			assert.Equal(t, 2, c.Scale)
		}
	}

	assert.NotContains(t, names, "_ingestr_loaded_at")

	for _, c := range plan.columns {
		if c.Name == "id" {
			assert.True(t, c.IsPrimaryKey)
			assert.False(t, c.Nullable)
		}
	}
}

func TestBuildPlanRejectsSanitizedColumnCollision(t *testing.T) {
	t.Parallel()
	doc := &propertiesDoc{Property: []property{
		{PropertyName: "id", Type: "integer"},
		{PropertyName: "foo-bar", Type: "string"},
		{PropertyName: "foo_bar", Type: "string"},
	}}

	_, err := buildPlan("e", doc, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `fields "foo-bar" and "foo_bar"`)
}

func TestBuildPlanExpensiveExclusion(t *testing.T) {
	t.Parallel()
	doc := &propertiesDoc{Property: []property{
		{PropertyName: "id", Type: "integer", InID: "true"},
		{PropertyName: "slow", Type: "string", InExpensive: "true"},
	}}

	included, err := buildPlan("e", doc, true)
	require.NoError(t, err)
	assert.Equal(t, 1, included.expensiveCount)
	assert.Contains(t, included.sourceToColumn, "slow")

	excluded, err := buildPlan("e", doc, false)
	require.NoError(t, err)
	assert.NotContains(t, excluded.sourceToColumn, "slow")
}

func TestFindArrayHandlesBothEnvelopes(t *testing.T) {
	t.Parallel()

	wrapped := []byte(`{"properties":{"@version":"1.0","property":[{"propertyName":"id"}]}}`)
	got, err := findArray(wrapped, "property")
	require.NoError(t, err)
	assert.JSONEq(t, `[{"propertyName":"id"}]`, string(got))

	flat := []byte(`{"@version":"1.0","property":[{"propertyName":"kod"}]}`)
	got, err = findArray(flat, "property")
	require.NoError(t, err)
	assert.JSONEq(t, `[{"propertyName":"kod"}]`, string(got))

	got, err = findArray([]byte(`{"evidences":{"evidence":[{"evidencePath":"adresar"}]}}`), "evidence")
	require.NoError(t, err)
	assert.JSONEq(t, `[{"evidencePath":"adresar"}]`, string(got))

	_, err = findArray([]byte(`{"winstrom":{"something":[]}}`), "property")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "winstrom")
}

func TestExtractRecords(t *testing.T) {
	t.Parallel()

	body := []byte(`{"winstrom":{"@version":"1.0","@rowCount":"14035","faktura-vydana":[{"id":730},{"id":731}]}}`)
	items, count, err := extractRecords(body, "faktura-vydana")
	require.NoError(t, err)
	assert.Len(t, items, 2)
	assert.Equal(t, 14035, count, "@rowCount arrives as a STRING and must still parse")

	items, count, err = extractRecords(
		[]byte(`{"winstrom":{"@version":"1.0","@rowCount":"5","cenikStav":[{"id":1},{"id":2}]}}`),
		"stav-ceniku")
	require.NoError(t, err)
	assert.Len(t, items, 2, "records under a differently-named key must still be found")
	assert.Equal(t, 5, count)

	items, count, err = extractRecords([]byte(`{"winstrom":{"@version":"1.0"}}`), "faktura-vydana")
	require.NoError(t, err)
	assert.Empty(t, items)
	assert.Equal(t, -1, count)

	_, _, err = extractRecords([]byte(`{"nope":{}}`), "faktura-vydana")
	require.Error(t, err)
}

func TestParseFlexiDateDiscardsOffset(t *testing.T) {
	t.Parallel()
	got, ok := parseFlexiDate("2026-01-01+01:00").(time.Time)
	require.True(t, ok)
	assert.Equal(t, 2026, got.Year())
	assert.Equal(t, time.January, got.Month())
	assert.Equal(t, 1, got.Day(), "the calendar date must not shift")

	got2, ok := parseFlexiDate("2025-12-12").(time.Time)
	require.True(t, ok)
	assert.Equal(t, 12, got2.Day())

	assert.Nil(t, parseFlexiDate(""))
	assert.Nil(t, parseFlexiDate("not-a-date"))
}

func TestParseFlexiDateTimeNormalisesToUTC(t *testing.T) {
	t.Parallel()
	got, ok := parseFlexiDateTime("2026-02-11T15:09:06.376+01:00").(time.Time)
	require.True(t, ok)
	assert.Equal(t, time.UTC, got.Location())
	assert.Equal(t, 14, got.Hour(), "15:09 +01:00 is 14:09 UTC")
	assert.Equal(t, 376, got.Nanosecond()/1e6)

	assert.Nil(t, parseFlexiDateTime(""))
	assert.Nil(t, parseFlexiDateTime("garbage"))
}

func TestCoerceNumeric(t *testing.T) {
	t.Parallel()
	var payload map[string]interface{}
	dec := json.NewDecoder(strings.NewReader(`{"sumCelkem": 12345678901234.57, "small": 0.1}`))
	dec.UseNumber()
	require.NoError(t, dec.Decode(&payload))

	assert.Equal(t, json.Number("12345678901234.57"), coerce(payload["sumCelkem"], schema.TypeDecimal))
	assert.Equal(t, 0.1, coerce(payload["small"], schema.TypeFloat64))

	assert.Equal(t, int64(730), coerce(json.Number("730"), schema.TypeInt64))
	assert.Equal(t, true, coerce("true", schema.TypeBoolean))
	assert.Nil(t, coerce(nil, schema.TypeString))
	assert.Equal(t, `{"a":1}`, coerce(map[string]interface{}{"a": json.Number("1")}, schema.TypeString))
}

func TestBuildFilter(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

	plan := &tablePlan{hasLastUpdate: true}
	assert.Equal(t, "lastUpdate gte '2026-01-15T10:30:00.000Z'",
		buildFilter(plan, source.ReadOptions{IntervalStart: &start}))

	assert.Equal(t, "", buildFilter(&tablePlan{hasLastUpdate: false}, source.ReadOptions{IntervalStart: &start}))
	assert.Equal(t, "", buildFilter(plan, source.ReadOptions{}))
}

func TestReadPagesEndToEnd(t *testing.T) {
	t.Parallel()

	const total = 25
	var gotLimits, gotStarts, gotOrders []string
	var sawFilter string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "API" || pass != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")

		if strings.HasSuffix(r.URL.Path, "/properties.json") {
			_, _ = w.Write([]byte(`{"properties":{"@version":"1.0","evidenceName":"Vydané faktury","property":[
				{"propertyName":"id","type":"integer","inId":"true"},
				{"propertyName":"lastUpdate","type":"datetime"},
				{"propertyName":"datVyst","type":"date"},
				{"propertyName":"sumCelkem","type":"numeric","digits":"15","decimal":"2"},
				{"propertyName":"mena","type":"relation"}]}}`))
			return
		}

		q := r.URL.Query()
		gotLimits = append(gotLimits, q.Get("limit"))
		gotStarts = append(gotStarts, q.Get("start"))
		gotOrders = append(gotOrders, q.Get("order"))
		if f := q.Get("filter"); f != "" {
			sawFilter = f
		}

		limit, _ := strconv.Atoi(q.Get("limit"))
		start, _ := strconv.Atoi(q.Get("start"))

		rows := []string{}
		for i := start; i < start+limit && i < total; i++ {
			rows = append(rows, fmt.Sprintf(`{"id":%d,"lastUpdate":"2026-02-11T15:09:06.376+01:00",
				"datVyst":"2026-01-01+01:00","sumCelkem":%d.55,"mena":"code:CZK",
				"mena@ref":"/c/x/mena/1.json","mena@showAs":"CZK","surprise":"undeclared"}`, i, i))
		}
		env := fmt.Sprintf(`{"winstrom":{"@version":"1.0","@rowCount":"%d","faktura-vydana":[%s]}}`,
			total, strings.Join(rows, ","))
		_, _ = w.Write([]byte(env))
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")
	s := NewAbraSource()
	uri := fmt.Sprintf("abra://%s?scheme=http&username=API&password=secret&company=test_co&page_size=10", host)
	require.NoError(t, s.Connect(context.Background(), uri))
	defer func() { _ = s.Close(context.Background()) }()

	tbl, err := s.GetTable(context.Background(), source.TableRequest{Name: "faktura-vydana"})
	require.NoError(t, err)
	assert.Equal(t, []string{"id"}, tbl.PrimaryKeys())
	assert.Equal(t, "lastUpdate", tbl.IncrementalKey())

	sch, err := tbl.GetSchema(context.Background())
	require.NoError(t, err)
	names := map[string]bool{}
	for _, c := range sch.Columns {
		names[c.Name] = true
	}
	assert.True(t, names["mena_ref"] && names["mena_showAs"], "relation columns must be sanitized and present")
	assert.False(t, names["surprise"], "undeclared fields are dropped, not silently typed")

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ch, err := tbl.Read(context.Background(), source.ReadOptions{IntervalStart: &start})
	require.NoError(t, err)

	rows := 0
	for res := range ch {
		require.NoError(t, res.Err)
		sumColumns := res.Batch.Schema().FieldIndices("sumCelkem")
		require.Len(t, sumColumns, 1)
		assert.Zero(t, res.Batch.Column(sumColumns[0]).NullN())
		rows += int(res.Batch.NumRows())
	}
	assert.Equal(t, total, rows, "all rows across all pages must arrive exactly once")

	for _, l := range gotLimits {
		assert.Equal(t, "10", l)
	}
	assert.Equal(t, []string{"0", "10", "20"}, gotStarts)
	for _, o := range gotOrders {
		assert.Equal(t, "id@A", o)
	}
	assert.Equal(t, "lastUpdate gte '2026-01-01T00:00:00.000Z'", sawFilter)
}

func TestGetTableRejectsUnknownEvidence(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	s := NewAbraSource()
	host := strings.TrimPrefix(srv.URL, "http://")
	require.NoError(t, s.Connect(context.Background(),
		fmt.Sprintf("abra://%s?scheme=http&username=API&password=x&company=c", host)))

	_, err := s.GetTable(context.Background(), source.TableRequest{Name: "no-such-evidence"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not exist")
}

// FULL-SCALE end-to-end for the accounting journal, at the real cardinality measured on
// On a live company: 31,733 rows, of which 213 carry NO lastUpdate. The server here mimics
// Flexi's derived-view shape — `id: -1` on every row, the surrogate key in `idUcetniDenik`.
//
// This is the regression that the whole change exists for: with a lastUpdate window the read
// returns 31,520 and reports success, losing 213 rows on every run for ever. The assertion is
// that ALL 31,733 arrive, and that no `filter` was ever sent despite an --interval-start.
func TestReadsEveryJournalRowDespiteMissingLastUpdate(t *testing.T) {
	t.Parallel()

	const total = 31733
	const withoutLastUpdate = 213
	var sawFilter string
	var gotOrders []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/properties.json") {
			_, _ = w.Write([]byte(`{"properties":{"@version":"1.0","evidenceName":"Účetní deník","property":[
				{"propertyName":"idUcetniDenik","type":"integer","name":"ID","title":"ID","inId":"false"},
				{"propertyName":"lastUpdate","type":"datetime","name":"Poslední změna"},
				{"propertyName":"idDokl","type":"integer","name":"ID dokladu","title":"ID dokladu"},
				{"propertyName":"datUcto","type":"date","name":"Datum zaúčtování"},
				{"propertyName":"sumTuz","type":"numeric","digits":"15","decimal":"2","name":"Částka [Kč]"}]}}`))
			return
		}

		q := r.URL.Query()
		mu.Lock()
		gotOrders = append(gotOrders, q.Get("order"))
		if f := q.Get("filter"); f != "" {
			sawFilter = f
		}
		mu.Unlock()

		limit, _ := strconv.Atoi(q.Get("limit"))
		start, _ := strconv.Atoi(q.Get("start"))

		// 🔴 The server honours `filter` the way Flexi does: rows without lastUpdate simply do
		// not match, so a windowed read silently sees 213 fewer. If the connector ever sends a
		// filter again, the row assertion below fails rather than passing quietly.
		ids := make([]int, 0, limit)
		for i := 0; i < total; i++ {
			if q.Get("filter") != "" && i < withoutLastUpdate {
				continue
			}
			ids = append(ids, i)
		}
		matched := len(ids)
		if start > len(ids) {
			ids = nil
		} else {
			ids = ids[start:]
		}
		if len(ids) > limit {
			ids = ids[:limit]
		}

		rows := make([]string, 0, len(ids))
		for _, i := range ids {
			lu := `"2026-06-03T11:19:23.064+02:00"`
			if i < withoutLastUpdate {
				lu = `""`
			}
			rows = append(rows, fmt.Sprintf(
				`{"id":-1,"idUcetniDenik":%d,"lastUpdate":%s,"idDokl":7709,`+
					`"datUcto":"2024-12-31+01:00","sumTuz":%d.50}`,
				2147483979+i, lu, i))
		}
		_, _ = w.Write([]byte(fmt.Sprintf(
			`{"winstrom":{"@version":"1.0","@rowCount":"%d","ucetni-denik":[%s]}}`,
			matched, strings.Join(rows, ","))))
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")
	s := NewAbraSource()
	require.NoError(t, s.Connect(context.Background(), fmt.Sprintf(
		"abra://%s?scheme=http&username=API&password=secret&company=demo_s_r_o_&page_size=1000", host)))
	defer func() { _ = s.Close(context.Background()) }()

	tbl, err := s.GetTable(context.Background(), source.TableRequest{Name: "ucetni-denik"})
	require.NoError(t, err)
	assert.Equal(t, []string{"idUcetniDenik"}, tbl.PrimaryKeys(), "merge key must be the surrogate")
	assert.Empty(t, tbl.IncrementalKey(), "a derived view must not be windowed")

	// An --interval-start IS supplied, exactly as the nightly CronJob supplies it.
	since := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	ch, err := tbl.Read(context.Background(), source.ReadOptions{IntervalStart: &since})
	require.NoError(t, err)

	seen := map[int64]int{}
	rows := 0
	for res := range ch {
		require.NoError(t, res.Err)
		idx := res.Batch.Schema().FieldIndices("idUcetniDenik")
		require.Len(t, idx, 1)
		col := res.Batch.Column(idx[0])
		assert.Zero(t, col.NullN(), "the merge key must never be null")
		for i := 0; i < col.Len(); i++ {
			seen[col.(*array.Int64).Value(i)]++
		}
		rows += int(res.Batch.NumRows())
	}

	assert.Equal(t, total, rows, "every journal row must arrive — 31,520 means the window came back")
	assert.Len(t, seen, total, "keys must be unique, or merge would collapse rows")
	dupes := 0
	for _, n := range seen {
		if n > 1 {
			dupes++
		}
	}
	assert.Zero(t, dupes, "no row may be emitted twice across page boundaries")

	assert.Empty(t, sawFilter, "no lastUpdate filter may reach Flexi for a derived view")
	require.NotEmpty(t, gotOrders)
	for _, o := range gotOrders {
		assert.Equal(t, "idUcetniDenik@A", o, "paging must order by the surrogate key, not `id`")
	}
}
