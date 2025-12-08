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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

// A query that jobs.query promotes to a job is read through the REST API when
// the client has no Storage Read client.
func TestRunQueryPromotedJobWithoutStorageReadClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const schema = `{"fields":[{"name":"d","type":"DATE"}]}`
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/queries":
			_, _ = fmt.Fprint(w, `{"jobComplete":false,"jobReference":{"projectId":"p","jobId":"promoted","location":"US"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/bigquery/v2/projects/p/jobs/promoted":
			_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT d"}},"jobReference":{"projectId":"p","jobId":"promoted","location":"US"},"statistics":{"query":{"statementType":"SELECT","schema":%s}},"status":{"state":"DONE"}}`, schema)
		case r.Method == http.MethodGet && r.URL.Path == "/bigquery/v2/projects/p/queries/promoted":
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"jobReference":{"projectId":"p","jobId":"promoted","location":"US"},"schema":%s,"rows":[{"f":[{"v":"2026-01-02"}]}],"totalRows":"1"}`, schema)
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()
	require.Nil(t, client.StorageReadClient())

	query := client.Query("SELECT d")
	mode := bigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	base := connectionBaseForCancellationTest()
	base.Alloc = memory.DefaultAllocator
	st := &statement{cnxn: &connectionImpl{client: client, ConnectionImplBase: base}}
	ctx := context.WithValue(context.Background(), ContextKeyUseStorageApiDisabledClient, true)

	it, enhancer, jobID, _, err := runQuery(ctx, quietLogger(), client, query, false, st)
	require.NoError(t, err)
	require.Equal(t, "promoted", jobID)
	rdr, _, err := ipcReaderFromArrowIterator(it, enhancer, jobID, memory.DefaultAllocator)
	require.NoError(t, err)
	defer rdr.Release()

	var dates []string
	for rdr.Next() {
		col := rdr.RecordBatch().Column(0).(*array.Date32)
		for i := range col.Len() {
			dates = append(dates, col.Value(i).FormattedString())
		}
	}
	require.NoError(t, rdr.Err())
	require.Equal(t, []string{"2026-01-02"}, dates)
}
