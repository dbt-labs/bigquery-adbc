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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bq "google.golang.org/api/bigquery/v2"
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
	rdr, schema, err := ipcReaderFromArrowIterator(iter, nil, alloc)
	require.NoError(t, err)
	defer rdr.Release()
	require.Empty(t, schema.Fields(), "serialized schema had %d bytes", len(serializedSchema))
	require.Empty(t, rdr.Schema().Fields(), "serialized schema had %d bytes", len(serializedSchema))
}

func TestMetadataFromJobStatistics(t *testing.T) {
	stats := sampleJobStatistics()

	metadata := make(map[string]string)
	err := metadataFromJobStatistics(metadata, stats, "")
	require.NoError(t, err)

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
	rdr, schema, err := ipcReaderFromArrowIterator(iter, &jobStatisticsSchemaEnhancer{stats: sampleJobStatistics(), jobID: "job-abc"}, alloc)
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

func TestQueryResponseQueryID(t *testing.T) {
	jobless := make(map[string]string)
	require.NoError(t, (&queryResponseSchemaEnhancer{resp: &bq.QueryResponse{QueryId: "query-abc"}}).GetMetadata(jobless))
	assert.Equal(t, "query-abc", jobless[MetadataKeyBigqueryQueryID])

	// A promoted result reports its job ID.
	resp := &bq.QueryResponse{QueryId: "query-abc", JobReference: &bq.JobReference{JobId: "job-abc"}}
	promoted := make(map[string]string)
	require.NoError(t, (&queryResponseSchemaEnhancer{resp: resp}).GetMetadata(promoted))
	assert.NotContains(t, promoted, MetadataKeyBigqueryQueryID)
	enhancer := &compositeSchemaEnhancer{enhancers: []schemaEnhancer{&queryResponseSchemaEnhancer{resp: resp}, &jobStatisticsSchemaEnhancer{stats: sampleJobStatistics(), jobID: "job-abc"}}}
	require.NoError(t, enhancer.GetMetadata(promoted))
	assert.Equal(t, "job-abc", promoted[MetadataKeyBigqueryQueryID])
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
		iterator, _, _, rows, err := runQuery(ctx, logger, client, query, false, false, 0, memory.DefaultAllocator, &statement{})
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

// A jobs.insert request that outlives the job creation timeout is sent again
// with the same job ID, and the job the first request created is recovered.
func TestRunQueryResendsTimedOutJobInsert(t *testing.T) {
	var insertedJobIDs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		jobID := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		switch {
		case r.Method == http.MethodPost:
			var job struct {
				JobReference struct {
					JobID string `json:"jobId"`
				} `json:"jobReference"`
			}
			if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
				t.Errorf("decode submitted job: %v", err)
			}
			insertedJobIDs = append(insertedJobIDs, job.JobReference.JobID)
			if len(insertedJobIDs) == 1 {
				<-r.Context().Done()
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists: Job duplicate"}}`)
		case strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":%q},"statistics":{"query":{"statementType":"INSERT"}},"status":{"state":"DONE"}}`, jobID)
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := bigquery.NewClient(ctx, "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, _, _, _, err = runQuery(ctx, logger, client, client.Query("SELECT 1"), true, false, 100*time.Millisecond, memory.DefaultAllocator, &statement{})
	require.NoError(t, err)
	require.Len(t, insertedJobIDs, 2)
	assert.Equal(t, insertedJobIDs[0], insertedJobIDs[1])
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
			_, _, _, _, err = runQuery(context.Background(), logger, client, client.Query("SELECT 1"), false, true, 0, memory.DefaultAllocator, &statement{})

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

func TestParseDuplicateJobRef(t *testing.T) {
	for _, tc := range []struct {
		msg  string
		want *bq.JobReference
	}{
		{"Already Exists: Job test-project:US.job_abc", &bq.JobReference{ProjectId: "test-project", Location: "US", JobId: "job_abc"}},
		{"Already Exists: Job example.com:my-project:europe-west2.adbc-0190", &bq.JobReference{ProjectId: "example.com:my-project", Location: "europe-west2", JobId: "adbc-0190"}},
		{"Already Exists: Job google.com:a.b:us-west1.job-1, reason: duplicate", &bq.JobReference{ProjectId: "google.com:a.b", Location: "us-west1", JobId: "job-1"}},
		{"Already Exists: Job test-project:job_abc", &bq.JobReference{ProjectId: "test-project", JobId: "job_abc"}},
		{"Already Exists: Job duplicate", nil},
		{"Already Exists: Job test-project:US.", nil},
		{"Already Exists: Job :US.job_abc", nil},
		{"Already Exists: Table test-project:dataset.table", nil},
		{"", nil},
	} {
		t.Run(tc.msg, func(t *testing.T) {
			got, ok := parseDuplicateJobRef(tc.msg)
			assert.Equal(t, tc.want != nil, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

// A jobs.query retry that finds the job its earlier attempt created must read
// that job, not fail.
func TestRunQueryOptionalRecoversJobAfterDuplicateQuery(t *testing.T) {
	var queries atomic.Int64
	polled := make(chan string, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/queries":
			if queries.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = fmt.Fprint(w, `{"error":{"code":503,"message":"injected"}}`)
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists: Job example.com:p:europe-west2.promoted","errors":[{"reason":"duplicate"}]}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/bigquery/v2/projects/example.com:p/jobs/promoted":
			polled <- r.URL.Query().Get("location")
			_, _ = fmt.Fprint(w, `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"example.com:p","location":"europe-west2","jobId":"promoted"},"statistics":{"query":{"statementType":"UPDATE"}},"status":{"state":"DONE"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/bigquery/v2/projects/example.com:p/queries/promoted":
			_, _ = fmt.Fprint(w, `{"jobComplete":true,"schema":{"fields":[]},"totalRows":"0"}`)
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()

	query := client.Query("SELECT 1")
	mode := bigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	it, _, _, _, err := runQuery(context.Background(), quietLogger(), client, query, false, false, 0, memory.DefaultAllocator, &statement{})
	require.NoError(t, err)
	require.NotNil(t, it)
	assert.EqualValues(t, 2, queries.Load())
	assert.Equal(t, "europe-west2", <-polled)
	assert.Equal(t, "promoted", query.JobID)
}

func TestRunQueryOptionalUnparsedDuplicateIsAlreadyExists(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost || r.URL.Path != "/bigquery/v2/projects/p/queries" {
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists: Job duplicate","errors":[{"reason":"duplicate"}]}}`)
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()

	query := client.Query("SELECT 1")
	mode := bigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	_, _, _, _, err = runQuery(context.Background(), quietLogger(), client, query, false, false, 0, memory.DefaultAllocator, &statement{})
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	assert.Equal(t, adbc.StatusAlreadyExists, adbcErr.Code)
	assert.Empty(t, adbcErr.Details)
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
	rdr, schema, err := ipcReaderFromArrowIterator(failingArrowIterator{}, &jobStatisticsSchemaEnhancer{stats: &bigquery.JobStatistics{}, jobID: "job"}, memory.DefaultAllocator)

	require.Error(t, err)
	require.Nil(t, rdr)
	require.Nil(t, schema)
}
