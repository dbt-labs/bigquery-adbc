// Copyright (c) 2025 ADBC Drivers Contributors
//
// This file has been modified from its original version, which is
// under the Apache License:
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package bigquery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func TestEmptyArrowIteratorNext(t *testing.T) {
	iter := emptyArrowIterator{}
	res, err := iter.Next()

	require.Nil(t, res)
	require.Error(t, err)
}

func TestEmptyArrowIteratorSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	schema := iter.Schema()

	require.Empty(t, schema)
}

func TestEmptyArrowIteratorSerializedArrowSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	serializedSchema := iter.SerializedArrowSchema()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, schema, err := ipcReaderFromArrowIterator(iter, nil, "", alloc)
	require.NoError(t, err)
	defer rdr.Release()
	require.Empty(t, schema.Fields(), "serialized schema had %d bytes", len(serializedSchema))
	require.Empty(t, rdr.Schema().Fields(), "serialized schema had %d bytes", len(serializedSchema))
}

func TestMetadataFromJobStatistics(t *testing.T) {
	stats := sampleJobStatistics()

	md, err := metadataFromJobStatistics(stats, "")
	require.NoError(t, err)
	metadata := md.ToMap()

	assert.Equal(t, "2026-01-02T03:04:05.000000006Z", metadata["BIGQUERY:statistics:creation_time"])
	assert.Equal(t, "1024", metadata["BIGQUERY:statistics:total_bytes_processed"])
	assert.Equal(t, "2000000", metadata["BIGQUERY:statistics:total_slot_duration"])
	assert.Equal(t, "5000000", metadata["BIGQUERY:statistics:final_execution_duration"])
	assert.Equal(t, "ENTERPRISE", metadata["BIGQUERY:statistics:edition"])
	assert.Equal(t, "0.75", metadata["BIGQUERY:statistics:completion_ratio"])
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "true", metadata["BIGQUERY:statistics:query:cache_hit"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "2048", metadata["BIGQUERY:statistics:query:total_bytes_billed"])
	assert.Equal(t, "4096", metadata["BIGQUERY:statistics:query:total_bytes_processed"])
	assert.Equal(t, "PRECISE", metadata["BIGQUERY:statistics:query:total_bytes_processed_accuracy"])
	assert.Equal(t, "6", metadata["BIGQUERY:statistics:query:num_dml_affected_rows"])
	assert.Equal(t, "33", metadata["BIGQUERY:statistics:query:slot_millis"])
	assert.Equal(t, "CREATE_TABLE", metadata["BIGQUERY:statistics:query:ddl_operation_performed"])

	var reservationUsage []bigquery.ReservationUsage
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:reservation_usage"]), &reservationUsage))
	require.Len(t, reservationUsage, 1)
	assert.Equal(t, "primary", reservationUsage[0].Name)
	assert.Equal(t, int64(12), reservationUsage[0].SlotMillis)

	var dmlStats bigquery.DMLStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:query:dml_stats"]), &dmlStats))
	assert.Equal(t, int64(1), dmlStats.InsertedRowCount)
	assert.Equal(t, int64(2), dmlStats.DeletedRowCount)
	assert.Equal(t, int64(3), dmlStats.UpdatedRowCount)

	var exportStats bigquery.ExportDataStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:statistics:query:export_data_statistics"]), &exportStats))
	assert.Equal(t, int64(4), exportStats.FileCount)
	assert.Equal(t, int64(5), exportStats.RowCount)

	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:query_plan")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:timeline")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:referenced_tables")
	assert.NotContains(t, metadata, "BIGQUERY:statistics:query:schema")

	assert.Equal(t, "2026-01-02T03:04:05.000000006Z", metadata["BIGQUERY:Statistics:CreationTime"])
	assert.Equal(t, "1024", metadata["BIGQUERY:Statistics:TotalBytesProcessed"])
	assert.Equal(t, "2000000", metadata["BIGQUERY:Statistics:TotalSlotDuration"])
	assert.Equal(t, "5000000", metadata["BIGQUERY:Statistics:FinalExecutionDuration"])
	assert.Equal(t, "ENTERPRISE", metadata["BIGQUERY:Statistics:Edition"])
	assert.Equal(t, "0.75", metadata["BIGQUERY:Statistics:CompletionRatio"])
	assert.Equal(t, "3", metadata["BIGQUERY:Statistics:Query:BillingTier"])
	assert.Equal(t, "true", metadata["BIGQUERY:Statistics:Query:CacheHit"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:Statistics:Query:StatementType"])
	assert.Equal(t, "2048", metadata["BIGQUERY:Statistics:Query:TotalBytesBilled"])
	assert.Equal(t, "4096", metadata["BIGQUERY:Statistics:Query:TotalBytesProcessed"])
	assert.Equal(t, "PRECISE", metadata["BIGQUERY:Statistics:Query:TotalBytesProcessedAccuracy"])
	assert.Equal(t, "6", metadata["BIGQUERY:Statistics:Query:NumDMLAffectedRows"])
	assert.Equal(t, "33", metadata["BIGQUERY:Statistics:Query:SlotMillis"])
	assert.Equal(t, "CREATE_TABLE", metadata["BIGQUERY:Statistics:Query:DDLOperationPerformed"])

	var legacyReservationUsage []bigquery.ReservationUsage
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:ReservationUsage"]), &legacyReservationUsage))
	require.Len(t, legacyReservationUsage, 1)
	assert.Equal(t, "primary", legacyReservationUsage[0].Name)
	assert.Equal(t, int64(12), legacyReservationUsage[0].SlotMillis)

	var legacyDmlStats bigquery.DMLStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:Query:DMLStats"]), &legacyDmlStats))
	assert.Equal(t, int64(1), legacyDmlStats.InsertedRowCount)
	assert.Equal(t, int64(2), legacyDmlStats.DeletedRowCount)
	assert.Equal(t, int64(3), legacyDmlStats.UpdatedRowCount)

	var legacyExportStats bigquery.ExportDataStatistics
	require.NoError(t, json.Unmarshal([]byte(metadata["BIGQUERY:Statistics:Query:ExportDataStatistics"]), &legacyExportStats))
	assert.Equal(t, int64(4), legacyExportStats.FileCount)
	assert.Equal(t, int64(5), legacyExportStats.RowCount)

	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:QueryPlan")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:Timeline")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:ReferencedTables")
	assert.NotContains(t, metadata, "BIGQUERY:Statistics:Query:Schema")
}

func TestIpcReaderFromArrowIteratorAttachesJobStatisticsMetadata(t *testing.T) {
	iter := emptyArrowIterator{}

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, schema, err := ipcReaderFromArrowIterator(iter, sampleJobStatistics(), "job-abc", alloc)
	require.NoError(t, err)
	defer rdr.Release()

	metadata := schema.Metadata().ToMap()
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "job-abc", metadata[MetadataKeyBigqueryQueryID])
}

func TestMakeDryRunReaderAttachesJobStatisticsMetadata(t *testing.T) {
	rdr, err := makeDryRunReader(&bigquery.JobStatus{
		Statistics: sampleJobStatistics(),
	}, "dryrun-job")
	require.NoError(t, err)
	defer rdr.Release()

	metadata := rdr.Schema().Metadata().ToMap()
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "dryrun-job", metadata[MetadataKeyBigqueryQueryID])
}

func sampleJobStatistics() *bigquery.JobStatistics {
	return &bigquery.JobStatistics{
		CreationTime:           time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC),
		StartTime:              time.Date(2026, 1, 2, 3, 4, 6, 7, time.UTC),
		EndTime:                time.Date(2026, 1, 2, 3, 4, 7, 8, time.UTC),
		TotalBytesProcessed:    1024,
		TotalSlotDuration:      2 * time.Millisecond,
		ReservationUsage:       []*bigquery.ReservationUsage{{Name: "primary", SlotMillis: 12}},
		ReservationID:          "reservation-id",
		NumChildJobs:           2,
		ParentJobID:            "parent-job-id",
		TransactionInfo:        &bigquery.TransactionInfo{TransactionID: "transaction-id"},
		SessionInfo:            &bigquery.SessionInfo{SessionID: "session-id"},
		FinalExecutionDuration: 5 * time.Millisecond,
		Edition:                bigquery.ReservationEditionEnterprise,
		CompletionRatio:        0.75,
		Details: &bigquery.QueryStatistics{
			BillingTier:                   3,
			CacheHit:                      true,
			StatementType:                 "SELECT",
			TotalBytesBilled:              2048,
			TotalBytesProcessed:           4096,
			TotalBytesProcessedAccuracy:   "PRECISE",
			QueryPlan:                     []*bigquery.ExplainQueryStage{{ID: 1, Name: "omitted"}},
			NumDMLAffectedRows:            6,
			DMLStats:                      &bigquery.DMLStatistics{InsertedRowCount: 1, DeletedRowCount: 2, UpdatedRowCount: 3},
			Timeline:                      []*bigquery.QueryTimelineSample{{Elapsed: time.Millisecond}},
			ReferencedTables:              []*bigquery.Table{{ProjectID: "project", DatasetID: "dataset", TableID: "table"}},
			Schema:                        bigquery.Schema{&bigquery.FieldSchema{Name: "omitted", Type: bigquery.StringFieldType}},
			SlotMillis:                    33,
			UndeclaredQueryParameterNames: []string{"parameter"},
			DDLOperationPerformed:         "CREATE_TABLE",
			ExportDataStatistics:          &bigquery.ExportDataStatistics{FileCount: 4, RowCount: 5},
		},
	}
}

// Ported from dbt-labs/arrow-adbc#153.
func TestRunQueryRecoversExistingJobAfterDuplicateInsert(t *testing.T) {
	const (
		projectID = "test-project"
		location  = "us-west1"
	)

	submittedJobIDs := make(map[string]struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/test-project/jobs":
			var submitted struct {
				JobReference struct {
					JobID string `json:"jobId"`
				} `json:"jobReference"`
			}
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
				t.Fatalf("decode submitted job: %v", err)
			}
			submittedJobID := submitted.JobReference.JobID
			if submittedJobID == "" {
				t.Fatal("expected the driver to submit a job ID")
			}
			if _, exists := submittedJobIDs[submittedJobID]; exists {
				t.Errorf("expected a distinct job ID for each execution, got %q twice", submittedJobID)
			}
			submittedJobIDs[submittedJobID] = struct{}{}

			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists: Job duplicate"}}`)

		case r.Method == http.MethodGet && r.URL.Path[:len("/bigquery/v2/projects/test-project/jobs/")] == "/bigquery/v2/projects/test-project/jobs/":
			submittedJobID := r.URL.Path[len("/bigquery/v2/projects/test-project/jobs/"):]
			_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1","useLegacySql":false}},"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"status":{"state":"DONE"},"statistics":{"creationTime":"1700000000000","startTime":"1700000000100","endTime":"1700000000200"}}`, projectID, location, submittedJobID)

		case r.Method == http.MethodGet && r.URL.Path[:len("/bigquery/v2/projects/test-project/queries/")] == "/bigquery/v2/projects/test-project/queries/":
			submittedJobID := r.URL.Path[len("/bigquery/v2/projects/test-project/queries/"):]
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"schema":{"fields":[]},"totalRows":"0"}`, projectID, location, submittedJobID)

		default:
			t.Fatalf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(
		context.Background(),
		projectID,
		option.WithEndpoint(srv.URL+"/bigquery/v2/"),
		option.WithHTTPClient(srv.Client()),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatalf("create BigQuery client: %v", err)
	}
	defer client.Close()

	query := client.Query("SELECT 1")
	query.Location = location

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.WithValue(context.Background(), ContextKeyUseStorageApiDisabledClient, false)
	for range 2 {
		iterator, _, rows, err := runQuery(ctx, logger, client, query, queryRunOptions{}, memory.DefaultAllocator)
		if err != nil {
			t.Fatalf("run query after duplicate insert: %v", err)
		}
		if iterator == nil {
			t.Fatal("expected an iterator for the recovered job")
		}
		if rows != 0 {
			t.Fatalf("expected zero rows, got %d", rows)
		}
	}
	if len(submittedJobIDs) != 2 {
		t.Fatalf("expected two distinct submitted job IDs, got %d", len(submittedJobIDs))
	}
}

type insertAnswer int

const (
	stall         insertAnswer = iota // no answer, so the client times out
	created                           // the job, already done
	alreadyExists                     // 409
)

// fakeJobsAPI answers each jobs.insert with the next of its answers, and each
// jobs.get with a finished job.
type fakeJobsAPI struct {
	client *bigquery.Client

	mu              sync.Mutex
	answers         []insertAnswer
	insertedJobIDs  []string
	lookupLocations []string
}

func newFakeJobsAPI(t *testing.T, answers ...insertAnswer) *fakeJobsAPI {
	api := &fakeJobsAPI{answers: answers}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		jobID := path.Base(r.URL.Path)
		if r.Method == http.MethodPost {
			var job struct {
				JobReference struct {
					JobID string `json:"jobId"`
				} `json:"jobReference"`
			}
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&job))
			jobID = job.JobReference.JobID
			switch api.nextAnswer(t, jobID) {
			case stall:
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
					t.Error("the client never gave up on the stalled jobs.insert")
				}
				return
			case alreadyExists:
				w.WriteHeader(http.StatusConflict)
				_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists"}}`)
				return
			}
		} else {
			api.mu.Lock()
			api.lookupLocations = append(api.lookupLocations, r.URL.Query().Get("location"))
			api.mu.Unlock()
		}
		_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":%q},"status":{"state":"DONE"},"statistics":{"query":{"numDmlAffectedRows":"1"}}}`, jobID)
	}))
	t.Cleanup(srv.Close)

	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	api.client = client
	return api
}

func (api *fakeJobsAPI) nextAnswer(t *testing.T, jobID string) insertAnswer {
	api.mu.Lock()
	defer api.mu.Unlock()
	n := len(api.insertedJobIDs)
	api.insertedJobIDs = append(api.insertedJobIDs, jobID)
	if n >= len(api.answers) {
		t.Errorf("unexpected jobs.insert number %d", n+1)
		return created
	}
	return api.answers[n]
}

func (api *fakeJobsAPI) requests() (insertedJobIDs, lookupLocations []string) {
	api.mu.Lock()
	defer api.mu.Unlock()
	return slices.Clone(api.insertedJobIDs), slices.Clone(api.lookupLocations)
}

func TestRunQueryRecoversJobAfterTimedOutInsert(t *testing.T) {
	api := newFakeJobsAPI(t, stall, alreadyExists)
	api.client.Location = "us-west1"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	run := func(jobID string) error {
		_, _, _, err := runQuery(context.Background(), logger, api.client, api.client.Query("SELECT 1"), queryRunOptions{executeUpdate: true, jobID: jobID, jobCreationTimeout: 100 * time.Millisecond}, memory.DefaultAllocator)
		return err
	}

	var timeout adbc.Error
	require.ErrorAs(t, run(""), &timeout)
	require.Equal(t, adbc.StatusTimeout, timeout.Code)
	require.Len(t, timeout.Details, 1)
	require.Equal(t, ErrorDetailJobCreationTimeoutJobID, timeout.Details[0].Key())
	jobID := timeout.Details[0].(*adbc.TextErrorDetail).Detail

	require.NoError(t, run(jobID))

	insertedJobIDs, lookupLocations := api.requests()
	assert.Equal(t, []string{jobID, jobID}, insertedJobIDs)
	assert.Equal(t, []string{"us-west1"}, lookupLocations)
}

func TestStatementJobIDAndJobCreationTimeoutOptions(t *testing.T) {
	ctx := context.Background()
	st := &statement{cnxn: &connectionImpl{}}

	require.NoError(t, st.SetOption(ctx, OptionQueryJobID, "adbc-1"))
	jobID, err := st.GetOption(ctx, OptionQueryJobID)
	require.NoError(t, err)
	assert.Equal(t, "adbc-1", jobID)

	require.NoError(t, st.SetOptionInt(ctx, OptionQueryJobCreationTimeout, 1500))
	timeout, err := st.GetOptionInt(ctx, OptionQueryJobCreationTimeout)
	require.NoError(t, err)
	assert.EqualValues(t, 1500, timeout)

	// A job ID names one job, but a bound statement runs one job per row.
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	rows := testutil.RecordFromJSON(t, memory.DefaultAllocator, schema, `[{"id": 1}, {"id": 2}]`)
	defer rows.Release()
	require.NoError(t, st.SetSqlQuery(ctx, "INSERT INTO t (id) VALUES (?)"))
	require.NoError(t, st.Bind(ctx, rows))
	defer st.clearParameters()

	var invalid adbc.Error
	_, _, err = st.ExecuteQuery(ctx)
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, adbc.StatusInvalidState, invalid.Code)
	_, err = st.ExecuteUpdate(ctx)
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, adbc.StatusInvalidState, invalid.Code)
}

func TestRunQueryFailedJobCarriesErrorReason(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		insertBody string
		wantReason string
	}{
		{
			name:       "failed job",
			status:     http.StatusOK,
			insertBody: `{"jobReference":{"projectId":"p","location":"US","jobId":"j"},"status":{"state":"DONE","errorResult":{"reason":"backendError","message":"injected"}}}`,
			wantReason: "backendError",
		},
		{
			name:       "request error",
			status:     http.StatusForbidden,
			insertBody: `{"error":{"code":403,"message":"injected","errors":[{"reason":"accessDenied"}]}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/bigquery/v2/projects/p/jobs" {
					t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.insertBody)
			}))
			defer srv.Close()

			client, err := bigquery.NewClient(
				context.Background(),
				"p",
				option.WithEndpoint(srv.URL+"/bigquery/v2/"),
				option.WithHTTPClient(srv.Client()),
				option.WithoutAuthentication(),
			)
			require.NoError(t, err)
			defer client.Close()

			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			_, _, _, err = runQuery(context.Background(), logger, client, client.Query("SELECT 1"), queryRunOptions{linkFailedJob: true}, memory.DefaultAllocator)

			var adbcErr adbc.Error
			require.True(t, errors.As(err, &adbcErr), "got %v", err)
			var reasons []string
			for _, detail := range adbcErr.Details {
				if detail.Key() == ErrorDetailJobErrorReason {
					value, _ := detail.Serialize()
					reasons = append(reasons, string(value))
				}
			}
			if tc.wantReason == "" {
				assert.Empty(t, reasons)
			} else {
				assert.Equal(t, []string{tc.wantReason}, reasons)
				assert.Contains(t, adbcErr.Msg, "(Query: https://console.cloud.google.com/")
			}
		})
	}
}

type failingArrowIterator struct{}

func (failingArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	return nil, fmt.Errorf("stream failed")
}

func (failingArrowIterator) Schema() bigquery.Schema {
	return bigquery.Schema{{Name: "col", Type: bigquery.StringFieldType}}
}

func (failingArrowIterator) SerializedArrowSchema() []byte {
	return nil
}

func TestIpcReaderFromArrowIteratorPropagatesReaderError(t *testing.T) {
	rdr, schema, err := ipcReaderFromArrowIterator(failingArrowIterator{}, &bigquery.JobStatistics{}, "job", memory.DefaultAllocator)

	require.Error(t, err)
	require.Nil(t, rdr)
	require.Nil(t, schema)
}
