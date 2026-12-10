// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bigquery

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// fakeTableGetter stands in for tables.get: each call takes a second (of
// synctest's fake time), and the getter records how many calls it got and the
// most it had in flight at once. A table named "skip…" yields no info, and
// "fail…" an error.
type fakeTableGetter struct {
	mu          sync.Mutex
	calls       int
	inFlight    int
	maxInFlight int
}

var errFakeGet = errors.New("fake tables.get failure")

func (f *fakeTableGetter) get(_ context.Context, table *bigquery.Table) (*driverbase.TableInfo, error) {
	f.mu.Lock()
	f.calls++
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	f.mu.Unlock()
	time.Sleep(time.Second)
	f.mu.Lock()
	f.inFlight--
	f.mu.Unlock()

	switch {
	case strings.HasPrefix(table.TableID, "skip"):
		return nil, nil
	case strings.HasPrefix(table.TableID, "fail"):
		return nil, errFakeGet
	}
	return &driverbase.TableInfo{TableName: table.TableID}, nil
}

func tablesNamed(names ...string) []*bigquery.Table {
	tables := make([]*bigquery.Table, len(names))
	for i, name := range names {
		tables[i] = &bigquery.Table{ProjectID: "p", DatasetID: "d", TableID: name}
	}
	return tables
}

func tableNames(infos []driverbase.TableInfo) []string {
	names := make([]string, len(infos))
	for i, info := range infos {
		names[i] = info.TableName
	}
	return names
}

func TestGetTableInfosKeepsOrderAndRunsConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		tables := tablesNamed(
			"t0", "skip0", "t1", "t2", "t3", "t4", "skip1", "t5",
			"t6", "t7", "t8", "skip2", "t9", "t10", "t11", "t12",
			"t13", "t14", "skip3", "t15", "t16", "t17", "t18", "t19",
		)

		start := time.Now()
		infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tables, f.get)
		require.NoError(t, err)
		require.Equal(t, []string{
			"t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9",
			"t10", "t11", "t12", "t13", "t14", "t15", "t16", "t17", "t18", "t19",
		}, tableNames(infos))
		require.Equal(t, 24, f.calls)
		require.Equal(t, tableMetadataConcurrency, f.maxInFlight)
		// 24 one-second calls, 8 at a time.
		require.Equal(t, 3*time.Second, time.Since(start))
	})
}

// Listings on one connection, such as the datasets GetObjects lists in
// parallel, share the connection's bound on calls in flight.
func TestGetTableInfosSharesTheConnectionLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		limit := semaphore.NewWeighted(tableMetadataConcurrency)
		g, ctx := errgroup.WithContext(t.Context())
		for range 3 {
			g.Go(func() error {
				_, err := getTableInfos(ctx, limit, "p", "d", tablesNamed("t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11"), f.get)
				return err
			})
		}
		require.NoError(t, g.Wait())
		require.Equal(t, 36, f.calls)
		require.Equal(t, tableMetadataConcurrency, f.maxInFlight)
	})
}

func TestGetTableInfosReturnsTheFirstError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tablesNamed("t0", "fail0", "t1"), f.get)
		require.Nil(t, infos)
		require.ErrorIs(t, err, errFakeGet)
	})
}

func TestGetTableInfosStopsWhenCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		infos, err := getTableInfos(ctx, semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", tablesNamed("t0", "t1", "t2"), f.get)
		require.Nil(t, infos)
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusCancelled, adbcErr.Code)
		require.Zero(t, f.calls)
	})
}

// A listing waiting for the connection's permits starts no call, and returns
// once the caller cancels.
func TestGetTableInfosStopsWhenCancelledWhileWaitingForAPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f fakeTableGetter
		limit := semaphore.NewWeighted(tableMetadataConcurrency)
		require.NoError(t, limit.Acquire(t.Context(), tableMetadataConcurrency))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := getTableInfos(ctx, limit, "p", "d", tablesNamed("t0", "t1", "t2"), f.get)
			done <- err
		}()

		synctest.Wait()
		require.Zero(t, f.calls)
		cancel()

		err := <-done
		var adbcErr adbc.Error
		require.ErrorAs(t, err, &adbcErr)
		require.Equal(t, adbc.StatusCancelled, adbcErr.Code)
		require.Zero(t, f.calls)
	})
}

func TestGetTableInfosOfNoTables(t *testing.T) {
	var f fakeTableGetter
	infos, err := getTableInfos(t.Context(), semaphore.NewWeighted(tableMetadataConcurrency), "p", "d", nil, f.get)
	require.NoError(t, err)
	require.Empty(t, infos)
}

func TestIsInaccessibleTable(t *testing.T) {
	apiError := func(code int, reasons ...string) error {
		err := &googleapi.Error{Code: code}
		for _, reason := range reasons {
			err.Errors = append(err.Errors, googleapi.ErrorItem{Reason: reason})
		}
		return err
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"another user's query results", apiError(http.StatusForbidden, "accessDenied"), true},
		{"wrapped access denied", fmt.Errorf("tables.get: %w", apiError(http.StatusForbidden, "accessDenied")), true},
		{"deleted after tables.list", apiError(http.StatusNotFound, "notFound"), true},
		{"quota exceeded", apiError(http.StatusForbidden, "quotaExceeded"), false},
		{"rate limit exceeded", apiError(http.StatusForbidden, "rateLimitExceeded"), false},
		{"403 without a reason", apiError(http.StatusForbidden), false},
		{"bad request", apiError(http.StatusBadRequest, "invalid"), false},
		{"not an API error", errors.New("connection reset"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isInaccessibleTable(tc.err))
		})
	}
}

func TestIsQueryResultTable(t *testing.T) {
	const resultDataset = "_0123456789abcdef0123456789abcdef01234567"
	for _, tc := range []struct {
		dataset, table string
		want           bool
	}{
		// The table names BigQuery gives cached query results.
		{resultDataset, "anon0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", true},
		{resultDataset, "anon3d4e5f6a_0698_44af_9c1b_2d3e4f5a6b7c", true},
		{resultDataset, "anonev_aB3xYz", true},
		{resultDataset, "orders", false},
		// A user's hidden datasets, and datasets of other lengths or letters.
		{"_staging", "anon_audit", false},
		{"_0123456789abcdef0123456789abcdef0123456", "anon0a1b", false},
		{"_0123456789abcdef0123456789abcdef012345678", "anon0a1b", false},
		{"_0123456789ABCDEF0123456789ABCDEF01234567", "anon0a1b", false},
		{"sales", "anon_audit", false},
	} {
		t.Run(tc.dataset+"."+tc.table, func(t *testing.T) {
			require.Equal(t, tc.want, isQueryResultTable(tc.dataset, tc.table))
		})
	}
}

func TestSkipOptionsRoundTripAndValidate(t *testing.T) {
	ctx := context.Background()
	db := &databaseImpl{}
	c := &connectionImpl{}
	for _, key := range []string{OptionSkipHiddenDatasets, OptionSkipQueryResultTables} {
		for _, opts := range []interface {
			SetOption(context.Context, string, string) error
			GetOption(context.Context, string) (string, error)
		}{db, c} {
			for _, value := range []string{adbc.OptionValueEnabled, adbc.OptionValueDisabled} {
				require.NoError(t, opts.SetOption(ctx, key, value))
				got, err := opts.GetOption(ctx, key)
				require.NoError(t, err)
				require.Equal(t, value, got)
			}

			err := opts.SetOption(ctx, key, "yes")
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			require.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
			require.Equal(t, fmt.Sprintf(`[bq] invalid value for %s: "yes" (expected true or false)`, key), adbcErr.Msg)
		}
	}
}

func TestTableTypeMetadata(t *testing.T) {
	require.Equal(t, "TABLE", canonicalTableType("BASE TABLE"))
	for _, tc := range []struct {
		metadata bigquery.TableMetadata
		want     string
	}{
		{bigquery.TableMetadata{Type: bigquery.RegularTable}, "TABLE"},
		{bigquery.TableMetadata{Type: bigquery.RegularTable, CloneDefinition: &bigquery.CloneDefinition{}}, "TABLE"},
		{bigquery.TableMetadata{Type: bigquery.MaterializedView}, "MATERIALIZED VIEW"},
	} {
		info, err := tableInfoFromMetadata("catalog", "schema", "table", &tc.metadata, nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, info.TableType)
		require.Equal(t, tc.want, canonicalTableType(tc.want))
	}
}

// getAccessToken previously built its transport without a Proxy function,
// silently bypassing HTTPS_PROXY/NO_PROXY (dbt-labs/dbt-core#14470). The
// wiring is pinned structurally because http.ProxyFromEnvironment caches the
// proxy environment on first use, which makes an in-process env-based
// end-to-end check order-dependent on other tests.
func TestTokenExchangeTransportUsesEnvProxy(t *testing.T) {
	tr := newTokenExchangeTransport("example.com")
	if tr.Proxy == nil {
		t.Fatal("token-exchange transport must set Proxy so HTTPS_PROXY/NO_PROXY are honored")
	}
	got := reflect.ValueOf(tr.Proxy).Pointer()
	want := reflect.ValueOf(http.ProxyFromEnvironment).Pointer()
	if got != want {
		t.Errorf("token-exchange transport Proxy must be http.ProxyFromEnvironment")
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.ServerName != "example.com" {
		t.Errorf("token-exchange transport must preserve TLS ServerName, got %+v", tr.TLSClientConfig)
	}
}

// A failing token-exchange request (e.g. an unreachable or misconfigured
// proxy) must surface as an error to the caller, not kill the process.
func TestGetAccessTokenReturnsErrorOnRequestFailure(t *testing.T) {
	conn := &connectionImpl{
		clientID:            "test-client-id",
		clientSecret:        "test-client-secret",
		refreshToken:        "test-refresh-token",
		accessTokenEndpoint: "http://127.0.0.1:1",
	}
	if _, err := conn.getAccessToken(); err == nil {
		t.Fatal("expected an error for an unreachable token endpoint")
	}
}

// TestAPIEndpointRoutesToBigQueryV2Path confirms, through the real
// google-cloud-go BigQuery client, that a conforming apiEndpoint
// ("scheme://host[:port]/") is routed under "/bigquery/v2/".
func TestAPIEndpointRoutesToBigQueryV2Path(t *testing.T) {
	paths := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jobComplete":true,"jobReference":{"jobId":"x"},"schema":{"fields":[]},"rows":[]}`))
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(context.Background(), "test-proj",
		withBigQueryRESTEndpoint(srv.URL+"/"),
		option.WithHTTPClient(srv.Client()),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatalf("bigquery.NewClient returned error: %v", err)
	}
	defer client.Close()

	q := client.Query("SELECT 1")
	it, err := q.Read(context.Background())
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	_ = it

	select {
	case p := <-paths:
		if !strings.HasPrefix(p, "/bigquery/v2/") {
			t.Fatalf("expected request path under /bigquery/v2/, got %q", p)
		}
	default:
		t.Fatal("server did not receive a request")
	}
}

func TestStatementSetGetOptionReservation(t *testing.T) {
	ctx := context.Background()
	cnxn := &connectionImpl{}
	st := &statement{cnxn: cnxn}

	const reservation = "projects/my-project/locations/US/reservations/my-reservation"

	// Initially empty
	got, err := st.GetOption(ctx, OptionQueryReservation)
	if err != nil {
		t.Fatalf("GetOption returned error: %v", err)
	}
	if got != "" {
		t.Fatalf("expected empty reservation by default, got %q", got)
	}

	// Set the reservation
	if err := st.SetOption(ctx, OptionQueryReservation, reservation); err != nil {
		t.Fatalf("SetOption returned error: %v", err)
	}

	// Round-trip via GetOption
	got, err = st.GetOption(ctx, OptionQueryReservation)
	if err != nil {
		t.Fatalf("GetOption returned error: %v", err)
	}
	if got != reservation {
		t.Fatalf("expected %q, got %q", reservation, got)
	}

	// Clear the reservation
	if err := st.SetOption(ctx, OptionQueryReservation, ""); err != nil {
		t.Fatalf("SetOption(empty) returned error: %v", err)
	}
	got, err = st.GetOption(ctx, OptionQueryReservation)
	if err != nil {
		t.Fatalf("GetOption returned error: %v", err)
	}
	if got != "" {
		t.Fatalf("expected empty after clear, got %q", got)
	}
}

// TestImpersonationUsesConfiguredAuthAsSource checks that the IAM
// generateAccessToken call is made with the credentials selected by the auth
// type, not Application Default Credentials.
func TestImpersonationUsesConfiguredAuthAsSource(t *testing.T) {
	var gotAuth atomic.Value
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accessToken":"impersonated","expireTime":"2099-01-01T00:00:00Z"}`))
	}))
	defer srv.Close()

	// The IAM endpoint is hard-coded in the SDK, so route every dial to srv.
	orig := http.DefaultTransport
	http.DefaultTransport = &http.Transport{
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&tls.Dialer{Config: &tls.Config{InsecureSkipVerify: true}}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
		},
	}
	defer func() { http.DefaultTransport = orig }()

	conn := &connectionImpl{
		ConnectionImplBase:         driverbase.ConnectionImplBase{Logger: slog.New(slog.DiscardHandler)},
		authType:                   OptionValueAuthTypeTemporaryAccessToken,
		accessToken:                "user-token",
		impersonateTargetPrincipal: "sa@p.iam.gserviceaccount.com",
		impersonateScopes:          []string{"https://www.googleapis.com/auth/bigquery"},
		impersonateLifetime:        time.Hour, // non-zero lifetime fetches the token eagerly
	}
	if _, err := conn.authOptions(context.Background()); err != nil {
		t.Fatalf("authOptions returned error: %v", err)
	}
	if got, _ := gotAuth.Load().(string); got != "Bearer user-token" {
		t.Fatalf("expected generateAccessToken to be called with the user's token, got Authorization %q", got)
	}
}

// A connection with a project but no dataset sends no default dataset, because
// BigQuery rejects a dataset reference with an empty dataset ID.
func TestQueriesSendDefaultDatasetOnlyWhenSet(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dataset string
		want    map[string]string
	}{
		{name: "no dataset"},
		{name: "dataset", dataset: "d", want: map[string]string{"projectId": "p", "datasetId": "d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inserted []map[string]string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				jobID := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/jobs":
					var job struct {
						Configuration struct {
							Query struct {
								DefaultDataset map[string]string `json:"defaultDataset"`
							} `json:"query"`
						} `json:"configuration"`
						JobReference struct {
							JobID string `json:"jobId"`
						} `json:"jobReference"`
					}
					if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
						t.Errorf("decode submitted job: %v", err)
					}
					inserted = append(inserted, job.Configuration.Query.DefaultDataset)
					jobID = job.JobReference.JobID
					fallthrough
				case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/jobs/"):
					_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":%q},"statistics":{"query":{"statementType":"SELECT"}},"status":{"state":"DONE"}}`, jobID)
				default:
					t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			ctx := context.Background()
			client, err := bigquery.NewClient(ctx, "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
			require.NoError(t, err)
			defer client.Close()

			cnxn := &connectionImpl{
				ConnectionImplBase: driverbase.ConnectionImplBase{Alloc: memory.DefaultAllocator, Logger: slog.New(slog.DiscardHandler)},
				client:             client,
				catalog:            "p",
				dbSchema:           tc.dataset,
			}
			_, err = cnxn.exec(ctx, "SELECT 1", nil)
			require.NoError(t, err)

			stmt, err := cnxn.NewStatement(ctx)
			require.NoError(t, err)
			require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 1"))
			_, err = stmt.ExecuteUpdate(ctx)
			require.NoError(t, err)

			assert.Equal(t, []map[string]string{tc.want, tc.want}, inserted)
		})
	}
}
