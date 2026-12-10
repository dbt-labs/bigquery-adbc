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
	"bytes"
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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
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
	rdr, schema, err := ipcReaderFromArrowIterator(iter, nil, "", alloc)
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
	rdr, schema, err := ipcReaderFromArrowIterator(iter, &jobStatisticsSchemaEnhancer{
		stats: sampleJobStatistics(),
		jobID: "job-abc",
	}, "job-abc", alloc)
	require.NoError(t, err)
	defer rdr.Release()

	metadata := schema.Metadata().ToMap()
	assert.Equal(t, "3", metadata["BIGQUERY:statistics:query:billing_tier"])
	assert.Equal(t, "SELECT", metadata["BIGQUERY:statistics:query:statement_type"])
	assert.Equal(t, "job-abc", metadata[MetadataKeyBigqueryQueryID])
}

func TestDryRunArrowIteratorAttachesJobStatisticsMetadata(t *testing.T) {
	it, err := newDryRunArrowIterator(sampleJobStatistics(), "dryrun-job")
	require.NoError(t, err)

	schema, err := flight.DeserializeSchema(it.SerializedArrowSchema(), nil)
	require.NoError(t, err)

	metadata := schema.Metadata().ToMap()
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

func TestQueryResponseMetadataMatchesJobKeys(t *testing.T) {
	resp := &bq.QueryResponse{
		StatementType:       "SELECT",
		TotalBytesBilled:    2048,
		TotalBytesProcessed: 4096,
		CacheHit:            true,
		NumDmlAffectedRows:  6,
		TotalSlotMs:         12,
		CreationTime:        1767323045000,
		StartTime:           1767323046000,
		EndTime:             1767323047000,
		SessionInfo:         &bq.SessionInfo{SessionId: "session-id"},
		DmlStats:            &bq.DmlStatistics{InsertedRowCount: 1},
	}
	m := make(map[string]string)
	require.NoError(t, (&queryResponseSchemaEnhancer{resp: resp}).GetMetadata(m))
	for key, want := range map[string]string{
		"BIGQUERY:statistics:query:statement_type":        "SELECT",
		"BIGQUERY:Statistics:Query:StatementType":         "SELECT",
		"BIGQUERY:statistics:query:total_bytes_billed":    "2048",
		"BIGQUERY:Statistics:Query:TotalBytesBilled":      "2048",
		"BIGQUERY:statistics:total_bytes_processed":       "4096",
		"BIGQUERY:Statistics:TotalBytesProcessed":         "4096",
		"BIGQUERY:statistics:query:total_bytes_processed": "4096",
		"BIGQUERY:Statistics:Query:TotalBytesProcessed":   "4096",
		"BIGQUERY:statistics:query:cache_hit":             "true",
		"BIGQUERY:Statistics:Query:CacheHit":              "true",
		"BIGQUERY:statistics:query:num_dml_affected_rows": "6",
		"BIGQUERY:Statistics:Query:NumDMLAffectedRows":    "6",
		"BIGQUERY:statistics:query:slot_millis":           "12",
		"BIGQUERY:Statistics:Query:SlotMillis":            "12",
	} {
		assert.Equal(t, want, m[key], key)
	}
	for _, key := range []string{
		"BIGQUERY:Statistics:CreationTime",
		"BIGQUERY:Statistics:StartTime",
		"BIGQUERY:Statistics:EndTime",
		"BIGQUERY:Statistics:SessionInfo",
		"BIGQUERY:statistics:query:dml_stats",
		"BIGQUERY:Statistics:Query:DMLStats",
	} {
		assert.NotEmpty(t, m[key], key)
	}
	assert.Equal(t, m["BIGQUERY:statistics:creation_time"], m["BIGQUERY:Statistics:CreationTime"])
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
	rdr, schema, err := ipcReaderFromArrowIterator(failingArrowIterator{}, nil, "job", memory.NewCheckedAllocator(memory.DefaultAllocator))
	require.ErrorContains(t, err, "stream failed")
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Nil(t, rdr)
	require.Nil(t, schema)
}

func TestArrowValueToQueryParameterValueListVariants(t *testing.T) {
	tests := []struct {
		name  string
		build func(mem memory.Allocator) (arrow.Field, arrow.Array)
	}{
		{
			name: "List",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "FixedSizeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewFixedSizeListBuilder(mem, 2, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "ListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendWithSize(true, 2)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendWithSize(true, 2)
				b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			field, arr := tc.build(mem)
			defer arr.Release()

			param, err := arrowValueToQueryParameterValue(field, arr, 0)
			require.NoError(t, err)

			qpv, ok := param.Value.(*bigquery.QueryParameterValue)
			require.True(t, ok)
			assert.Equal(t, "ARRAY", qpv.Type.TypeKind)
			require.NotNil(t, qpv.Type.ArrayElementType)
			assert.Equal(t, "INT64", qpv.Type.ArrayElementType.TypeKind)
			require.Len(t, qpv.ArrayValue, 2)
			assert.Equal(t, "10", qpv.ArrayValue[0].Value.(*bigquery.QueryParameterValue).Value)
			assert.Equal(t, "20", qpv.ArrayValue[1].Value.(*bigquery.QueryParameterValue).Value)
		})
	}
}

func TestArrowValueToQueryParameterValueEmptyListSerialization(t *testing.T) {
	tests := []struct {
		name  string
		build func(mem memory.Allocator) (arrow.Field, arrow.Array)
	}{
		{
			name: "List",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeList",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "FixedSizeListZero",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewFixedSizeListBuilder(mem, 0, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.Append(true)
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "ListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
		{
			name: "LargeListView",
			build: func(mem memory.Allocator) (arrow.Field, arrow.Array) {
				b := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int64)
				defer b.Release()
				b.AppendEmptyValue()
				arr := b.NewArray()
				return arrow.Field{Name: "p", Type: arr.DataType(), Nullable: true}, arr
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			field, arr := tc.build(mem)
			defer arr.Release()

			param, err := arrowValueToQueryParameterValue(field, arr, 0)
			require.NoError(t, err)

			var gotJob bq.Job
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.NoError(t, json.NewDecoder(r.Body).Decode(&gotJob))
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"jobReference":{"projectId":"test-project","location":"US","jobId":"job-1"},"status":{"state":"DONE"}}`))
			}))
			defer srv.Close()

			client, err := bigquery.NewClient(
				context.Background(),
				"test-project",
				option.WithEndpoint(srv.URL+"/bigquery/v2/"),
				option.WithHTTPClient(srv.Client()),
				option.WithoutAuthentication(),
			)
			require.NoError(t, err)
			defer func() { require.NoError(t, client.Close()) }()

			q := client.Query("SELECT ?")
			q.Parameters = []bigquery.QueryParameter{param}
			_, err = q.Run(context.Background())
			require.NoError(t, err)

			require.NotNil(t, gotJob.Configuration)
			require.NotNil(t, gotJob.Configuration.Query)
			require.Len(t, gotJob.Configuration.Query.QueryParameters, 1)
			gotParam := gotJob.Configuration.Query.QueryParameters[0]
			require.NotNil(t, gotParam.ParameterType)
			assert.Equal(t, "ARRAY", gotParam.ParameterType.Type)
			require.NotNil(t, gotParam.ParameterType.ArrayType)
			assert.Equal(t, "INT64", gotParam.ParameterType.ArrayType.Type)
			require.NotNil(t, gotParam.ParameterValue)
			assert.Empty(t, gotParam.ParameterValue.ArrayValues)
			assert.Empty(t, gotParam.ParameterValue.Value)
		})
	}
}

func TestArrowValueToQueryParameterValueInvalidListOffsets(t *testing.T) {
	newInt64Child := func(mem memory.Allocator) arrow.Array {
		vb := array.NewInt64Builder(mem)
		defer vb.Release()
		vb.AppendValues([]int64{10, 20}, nil)
		return vb.NewArray()
	}

	for _, tc := range []struct {
		name    string
		offsets []int32
		sizes   []int32
	}{
		{name: "NonMonotonicListOffsets", offsets: []int32{2, 0}},
		{name: "OutOfBoundsListOffsets", offsets: []int32{0, 10}},
		{name: "NegativeListViewSize", offsets: []int32{0}, sizes: []int32{-1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			child := newInt64Child(mem)
			defer child.Release()

			offsetsBuf := memory.NewResizableBuffer(mem)
			defer offsetsBuf.Release()
			offsetsBuf.Resize(len(tc.offsets) * arrow.Int32SizeBytes)
			copy(arrow.Int32Traits.CastFromBytes(offsetsBuf.Bytes()), tc.offsets)

			var (
				dt  arrow.DataType
				arr arrow.Array
			)
			if tc.sizes != nil {
				sizesBuf := memory.NewResizableBuffer(mem)
				defer sizesBuf.Release()
				sizesBuf.Resize(len(tc.sizes) * arrow.Int32SizeBytes)
				copy(arrow.Int32Traits.CastFromBytes(sizesBuf.Bytes()), tc.sizes)

				dt = arrow.ListViewOf(arrow.PrimitiveTypes.Int64)
				data := array.NewData(dt, 1, []*memory.Buffer{nil, offsetsBuf, sizesBuf}, []arrow.ArrayData{child.Data()}, 0, 0)
				defer data.Release()
				arr = array.NewListViewData(data)
			} else {
				dt = arrow.ListOf(arrow.PrimitiveTypes.Int64)
				data := array.NewData(dt, 1, []*memory.Buffer{nil, offsetsBuf}, []arrow.ArrayData{child.Data()}, 0, 0)
				defer data.Release()
				arr = array.NewListData(data)
			}
			defer arr.Release()

			_, err := arrowValueToQueryParameterValue(arrow.Field{Name: "p", Type: dt}, arr, 0)
			requireStatus(t, err, adbc.StatusInvalidArgument)
		})
	}
}

func TestArrowValueToQueryParameterValueInvalidTimestampTimezone(t *testing.T) {
	for _, isNull := range []bool{false, true} {
		name := "NonNull"
		if isNull {
			name = "Null"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			tsType := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Invalid/Zone"}
			b := array.NewTimestampBuilder(mem, tsType)
			defer b.Release()
			if isNull {
				b.AppendNull()
			} else {
				b.Append(1_000_000)
			}

			arr := b.NewArray()
			defer arr.Release()

			_, err := arrowValueToQueryParameterValue(arrow.Field{Name: "ts", Type: tsType, Nullable: true}, arr, 0)
			requireStatus(t, err, adbc.StatusInvalidArgument)
		})
	}
}

func TestPositiveIntOptionValidation(t *testing.T) {
	ctx := context.Background()
	cnxn := &connectionImpl{resultRecordBufferSize: 200, prefetchConcurrency: 10}
	stmt := &statement{resultRecordBufferSize: 200, prefetchConcurrency: 10}

	for _, bad := range []int64{-1, 0, maxQueryResultBufferSize + 1} {
		requireStatus(t, cnxn.SetOptionInt(ctx, OptionQueryResultBufferSize, bad), adbc.StatusInvalidArgument)
		requireStatus(t, stmt.SetOptionInt(ctx, OptionQueryResultBufferSize, bad), adbc.StatusInvalidArgument)
	}
	for _, bad := range []int64{-1, 0} {
		requireStatus(t, cnxn.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, bad), adbc.StatusInvalidArgument)
		requireStatus(t, stmt.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, bad), adbc.StatusInvalidArgument)
	}
	require.Equal(t, 200, cnxn.resultRecordBufferSize)
	require.Equal(t, 10, stmt.prefetchConcurrency)

	require.NoError(t, cnxn.SetOptionInt(ctx, OptionQueryResultBufferSize, maxQueryResultBufferSize))
	require.NoError(t, stmt.SetOptionInt(ctx, OptionQueryPrefetchConcurrency, 1))

	_, err := newStreamingReader(ctx, nil, arrow.NewSchema(nil, nil), 0, func(context.Context, chan<- arrow.RecordBatch) error { return nil })
	requireStatus(t, err, adbc.StatusInvalidArgument)
}

var int64TestSchema = arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)

type hookRecordReader struct {
	array.RecordReader

	onNext func(step int) bool
	step   int
}

func (r *hookRecordReader) Next() bool {
	r.step++
	if r.onNext != nil && !r.onNext(r.step) {
		return false
	}
	return r.RecordReader.Next()
}

func jsonRecordReader(alloc memory.Allocator, schema *arrow.Schema, jsons ...string) (array.RecordReader, error) {
	recs := make([]arrow.RecordBatch, 0, len(jsons))
	defer func() {
		for _, r := range recs {
			r.Release()
		}
	}()
	for _, j := range jsons {
		rec, _, err := array.RecordFromJSON(alloc, schema, strings.NewReader(j))
		if err != nil {
			return nil, err
		}
		recs = append(recs, rec)
	}
	return array.NewRecordReader(schema, recs)
}

func TestStreamingReaderBackpressureErrorAndRelease(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	newSource := func(n int) array.RecordReader {
		src, err := jsonRecordReader(alloc, int64TestSchema, slices.Repeat([]string{`[{"v": 1}]`}, n)...)
		require.NoError(t, err)
		return src
	}

	// Exceeding buffer size (5 batches > buffer 1) must stream without deadlock.
	src := newSource(5)
	rdr, err := newStreamingReader(context.Background(), nil, int64TestSchema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		return pumpRecordBatches(ctx, src, ch)
	})
	require.NoError(t, err)
	count := 0
	for rdr.Next() {
		count++
	}
	require.Equal(t, 5, count)
	require.NoError(t, rdr.Err())
	rdr.Release()

	// Mid-stream error propagates without send-on-closed-channel panic or leak.
	errBoom := errors.New("boom")
	src = newSource(3)
	rdr, err = newStreamingReader(context.Background(), nil, int64TestSchema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		if err := pumpRecordBatches(ctx, src, ch); err != nil {
			return err
		}
		return errBoom
	})
	require.NoError(t, err)
	for rdr.Next() {
	}
	require.ErrorIs(t, rdr.Err(), errBoom)
	rdr.Release()

	// Early Release() while producer is blocked drains buffered batches with 0 leaks.
	src = newSource(10)
	rdr, err = newStreamingReader(context.Background(), nil, int64TestSchema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
		return pumpRecordBatches(ctx, src, ch)
	})
	require.NoError(t, err)
	require.True(t, rdr.Next())
	rdr.Release()
}

func TestParameterizedRecordReaderDoesNotLookAhead(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	baseParams, err := jsonRecordReader(alloc, int64TestSchema, `[{"v": 1}]`, `[{"v": 2}]`)
	require.NoError(t, err)

	allowSecond := make(chan struct{})
	params := &hookRecordReader{
		RecordReader: baseParams,
		onNext: func(step int) bool {
			if step == 2 {
				<-allowSecond
			}
			return true
		},
	}

	execRow := func(_ context.Context, batch arrow.RecordBatch, row int) (array.RecordReader, *arrow.Schema, int64, bool, error) {
		val := batch.Column(0).(*array.Int64).Value(row) * 10
		src, err := jsonRecordReader(alloc, int64TestSchema, fmt.Sprintf(`[{"v": %d}]`, val))
		return src, int64TestSchema, 1, false, err
	}

	rdr, totalRows, err := newParameterizedRecordReader(context.Background(), params, 1, 1, execRow)
	require.NoError(t, err)
	require.Equal(t, int64(-1), totalRows)

	require.True(t, rdr.Next())
	require.Equal(t, int64(10), rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	close(allowSecond)

	require.True(t, rdr.Next())
	require.Equal(t, int64(20), rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	require.False(t, rdr.Next())
	require.NoError(t, rdr.Err())
	rdr.Release()
}

func TestReaderReleaseCancelsInitialReadContext(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	params, err := jsonRecordReader(alloc, int64TestSchema, `[{"v": 1}]`)
	require.NoError(t, err)

	blocked := make(chan struct{})
	execRow := func(ctx context.Context, _ arrow.RecordBatch, _ int) (array.RecordReader, *arrow.Schema, int64, bool, error) {
		base, err := jsonRecordReader(alloc, int64TestSchema, `[{"v": 42}]`)
		if err != nil {
			return nil, nil, -1, false, err
		}
		return &hookRecordReader{
			RecordReader: base,
			onNext: func(step int) bool {
				if step == 2 {
					close(blocked)
					<-ctx.Done()
					return false
				}
				return true
			},
		}, int64TestSchema, 1, false, nil
	}

	parentCtx, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()
	inner, _, err := newParameterizedRecordReader(parentCtx, params, 1, 1, execRow)
	require.NoError(t, err)
	wrapped := bindExecutionReader(inner, parentCancel)

	require.True(t, wrapped.Next())
	<-blocked

	released := make(chan struct{})
	go func() {
		defer close(released)
		wrapped.Release()
	}()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		parentCancel()
		<-released
		t.Fatal("Release deadlocked waiting for initial source context cancellation")
	}
}

func TestParameterizedRecordReaderSchemaValidation(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	// Differing per-job top-level metadata succeeds.
	params, err := jsonRecordReader(alloc, int64TestSchema, `[{"v": 1}, {"v": 2}]`)
	require.NoError(t, err)
	rdr, _, err := newParameterizedRecordReader(context.Background(), params, 1, 1, func(_ context.Context, batch arrow.RecordBatch, row int) (array.RecordReader, *arrow.Schema, int64, bool, error) {
		val := batch.Column(0).(*array.Int64).Value(row)
		md := arrow.MetadataFrom(map[string]string{MetadataKeyBigqueryQueryID: fmt.Sprintf("job-%d", val)})
		s := arrow.NewSchema(int64TestSchema.Fields(), &md)
		src, err := jsonRecordReader(alloc, s, fmt.Sprintf(`[{"v": %d}]`, val))
		return src, s, 1, false, err
	})
	require.NoError(t, err)
	count := 0
	for rdr.Next() {
		count++
	}
	require.Equal(t, 2, count)
	require.NoError(t, rdr.Err())
	rdr.Release()

	// Incompatible column type surfaces StatusInternal without leaking.
	strSchema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.BinaryTypes.String}}, nil)
	params, err = jsonRecordReader(alloc, int64TestSchema, `[{"v": 1}, {"v": 2}]`)
	require.NoError(t, err)
	rdr, _, err = newParameterizedRecordReader(context.Background(), params, 1, 1, func(_ context.Context, _ arrow.RecordBatch, row int) (array.RecordReader, *arrow.Schema, int64, bool, error) {
		if row == 0 {
			src, err := jsonRecordReader(alloc, int64TestSchema, `[{"v": 10}]`)
			return src, int64TestSchema, 1, false, err
		}
		src, err := jsonRecordReader(alloc, strSchema, `[{"v": "oops"}]`)
		return src, strSchema, 1, false, err
	})
	require.NoError(t, err)
	require.True(t, rdr.Next())
	require.False(t, rdr.Next())
	requireStatus(t, rdr.Err(), adbc.StatusInternal)
	rdr.Release()
}

type fakeReadRowsStream struct {
	onRecv func(step int) (*storagepb.ReadRowsResponse, error)
	step   int
}

func (s *fakeReadRowsStream) Recv() (*storagepb.ReadRowsResponse, error) {
	s.step++
	return s.onRecv(s.step)
}

func TestReadRowsArrowIteratorEarlyReleaseWithFullBuffer(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	// Serialize one valid Arrow IPC schema and batch for ReadRows responses.
	schemaBytes := flight.SerializeSchema(int64TestSchema, alloc)
	schemaBytes = schemaBytes[:len(schemaBytes)-8]
	rec, _, err := array.RecordFromJSON(alloc, int64TestSchema, strings.NewReader(`[{"v": 1}]`))
	require.NoError(t, err)
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(int64TestSchema), ipc.WithAllocator(alloc))
	require.NoError(t, w.Write(rec))
	rec.Release()
	require.NoError(t, w.Close())
	batchBytes := buf.Bytes()[len(schemaBytes) : buf.Len()-8]

	for _, tc := range []struct {
		name      string
		fourthErr error
	}{
		{name: "blocked_on_batch_send"},
		{name: "blocked_on_error_send", fourthErr: errors.New("stream error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streamCtx, cancelFn := context.WithCancel(context.Background())
			defer cancelFn()

			ready := make(chan struct{})
			stream := &fakeReadRowsStream{
				onRecv: func(step int) (*storagepb.ReadRowsResponse, error) {
					switch step {
					case 1:
						return &storagepb.ReadRowsResponse{
							Schema: &storagepb.ReadRowsResponse_ArrowSchema{
								ArrowSchema: &storagepb.ArrowSchema{SerializedSchema: slices.Clone(schemaBytes)},
							},
							Rows: &storagepb.ReadRowsResponse_ArrowRecordBatch{
								ArrowRecordBatch: &storagepb.ArrowRecordBatch{SerializedRecordBatch: batchBytes},
							},
						}, nil
					case 2, 3:
						return &storagepb.ReadRowsResponse{
							Rows: &storagepb.ReadRowsResponse_ArrowRecordBatch{
								ArrowRecordBatch: &storagepb.ArrowRecordBatch{SerializedRecordBatch: batchBytes},
							},
						}, nil
					case 4:
						close(ready)
						if tc.fourthErr != nil {
							return nil, tc.fourthErr
						}
						return &storagepb.ReadRowsResponse{
							Rows: &storagepb.ReadRowsResponse_ArrowRecordBatch{
								ArrowRecordBatch: &storagepb.ArrowRecordBatch{SerializedRecordBatch: batchBytes},
							},
						}, nil
					default:
						return nil, io.EOF
					}
				},
			}

			it, err := newReadRowsArrowIteratorFromStream(streamCtx, stream, "stream", nil)
			require.NoError(t, err)
			ipcRdr, schema, err := ipcReaderFromArrowIterator(it, nil, "job", alloc)
			require.NoError(t, err)
			rdr, err := newStreamingReader(streamCtx, cancelFn, schema, 1, func(ctx context.Context, ch chan<- arrow.RecordBatch) error {
				return pumpRecordBatches(ctx, ipcRdr, ch)
			})
			require.NoError(t, err)

			// Wait until ch (cap 1) and batchCh (cap 1) are full and ReadRows enters send #4.
			<-ready
			rdr.Release()

			select {
			case <-it.done:
			case <-time.After(5 * time.Second):
				t.Fatal("readRowsArrowIterator goroutine leaked after early Release with full buffer")
			}
		})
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
	st := &statement{cnxn: &connectionImpl{client: client}}
	for range 2 {
		iterator, _, _, rows, err := runQuery(ctx, logger, client, query, false, st)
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
	cancels         int
}

func newFakeJobsAPI(t *testing.T, answers ...insertAnswer) *fakeJobsAPI {
	api := &fakeJobsAPI{answers: answers}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		jobID := path.Base(r.URL.Path)
		if jobID == "cancel" {
			api.mu.Lock()
			api.cancels++
			api.mu.Unlock()
			_, _ = fmt.Fprint(w, `{}`)
			return
		}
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

func (api *fakeJobsAPI) cancelled() bool {
	api.mu.Lock()
	defer api.mu.Unlock()
	return api.cancels > 0
}

func TestRunQueryRecoversJobAfterTimedOutInsert(t *testing.T) {
	api := newFakeJobsAPI(t, stall, alreadyExists)
	api.client.Location = "us-west1"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	run := func(jobID string) error {
		st := &statement{cnxn: &connectionImpl{client: api.client}, jobID: jobID, jobCreationTimeout: 100 * time.Millisecond}
		_, _, _, _, err := runQuery(context.Background(), logger, api.client, api.client.Query("SELECT 1"), true, st)
		return err
	}

	var timeout adbc.Error
	require.ErrorAs(t, run(""), &timeout)
	require.Equal(t, adbc.StatusTimeout, timeout.Code)
	require.Len(t, timeout.Details, 1)
	require.Equal(t, ErrorDetailJobCreationTimeoutJobID, timeout.Details[0].Key())
	jobID := timeout.Details[0].(*adbc.TextErrorDetail).Detail

	// finishJob cancels in the background, which would kill the retried job.
	require.Never(t, api.cancelled, 300*time.Millisecond, 10*time.Millisecond)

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
			_, _, _, _, err = runQuery(context.Background(), logger, client, client.Query("SELECT 1"), false, &statement{cnxn: &connectionImpl{client: client}})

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

// The client skips jobs.query when a job timeout is set, so the query runs as
// a job instead.
func TestRunQueryOptionalWithJobTimeoutRunsJob(t *testing.T) {
	var queries, inserts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		job := func(id string) string {
			return fmt.Sprintf(`{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":%q},"statistics":{"query":{"statementType":"UPDATE"}},"status":{"state":"DONE"}}`, id)
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/queries":
			queries.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/jobs":
			inserts.Add(1)
			var body bq.Job
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.JobReference == nil {
				t.Errorf("decode jobs.insert body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprint(w, job(body.JobReference.JobId))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/bigquery/v2/projects/p/jobs/"):
			_, _ = fmt.Fprint(w, job(path.Base(r.URL.Path)))
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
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

	query := client.Query("SELECT 1")
	mode := bigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	query.JobTimeout = time.Minute
	_, _, _, _, err = runQuery(context.Background(), quietLogger(), client, query, false, &statement{cnxn: &connectionImpl{client: client}})
	require.NoError(t, err)
	assert.EqualValues(t, 0, queries.Load())
	assert.EqualValues(t, 1, inserts.Load())
}

func TestRunQueryOptionalWithoutArrowRunsJob(t *testing.T) {
	var queries, inserts atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		job := func(id string) string {
			return fmt.Sprintf(`{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":%q},"statistics":{"query":{"statementType":"UPDATE"}},"status":{"state":"DONE"}}`, id)
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/queries":
			queries.Add(1)
			_, _ = fmt.Fprint(w, `{"jobComplete":true,"queryId":"q","schema":{"fields":[{"name":"x","type":"INTEGER"}]},"rows":[{"f":[{"v":"1"}]}],"totalRows":"1"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/p/jobs":
			inserts.Add(1)
			var body bq.Job
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.JobReference == nil {
				t.Errorf("decode jobs.insert body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = fmt.Fprint(w, job(body.JobReference.JobId))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/bigquery/v2/projects/p/jobs/"):
			_, _ = fmt.Fprint(w, job(path.Base(r.URL.Path)))
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		}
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

	query := client.Query("SELECT 1")
	mode := bigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	_, _, _, _, err = runQuery(context.Background(), quietLogger(), client, query, false, &statement{cnxn: &connectionImpl{client: client}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, queries.Load())
	assert.EqualValues(t, 1, inserts.Load())
}

// cancelOnCloseTransport cancels a context once an armed response body is
// closed, so the cancel lands after a request succeeds.
type cancelOnCloseTransport struct {
	armed  atomic.Bool
	cancel context.CancelFunc
}

func (c *cancelOnCloseTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && c.armed.Load() {
		resp.Body = cancelOnCloseBody{ReadCloser: resp.Body, cancel: c.cancel}
	}
	return resp, err
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b cancelOnCloseBody) Close() error {
	b.cancel()
	return b.ReadCloser.Close()
}

func TestSafeWaitForJobCancelledDuringBackoff(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "job running", status: http.StatusOK, body: `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":"j"},"status":{"state":"RUNNING"}}`},
		{name: "retryable poll error", status: http.StatusInternalServerError, body: `{"error":{"code":500,"message":"injected","errors":[{"reason":"backendError"}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var armed atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if !armed.Load() {
					_, _ = fmt.Fprint(w, `{"configuration":{"query":{"query":"SELECT 1"}},"jobReference":{"projectId":"p","jobId":"j"},"status":{"state":"RUNNING"}}`)
					return
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := &cancelOnCloseTransport{cancel: cancel}
			client, err := bigquery.NewClient(
				context.Background(),
				"p",
				option.WithEndpoint(srv.URL+"/bigquery/v2/"),
				option.WithHTTPClient(&http.Client{Transport: transport}),
				option.WithoutAuthentication(),
			)
			require.NoError(t, err)
			defer client.Close()
			job, err := client.JobFromID(context.Background(), "j")
			require.NoError(t, err)

			// The status poll returns, then the context is cancelled before
			// the backoff sleep.
			armed.Store(true)
			transport.armed.Store(true)
			_, err = safeWaitForJob(ctx, quietLogger(), job)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			assert.Equal(t, adbc.StatusCancelled, adbcErr.Code)
		})
	}
}

func TestRunQueryOptionalQueryErrorCarriesReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		reason  string
		timeout time.Duration
		want    adbc.Status
	}{
		{name: "invalid query", status: http.StatusBadRequest, reason: "invalidQuery", want: adbc.StatusInvalidArgument},
		{name: "access denied", status: http.StatusForbidden, reason: "accessDenied", want: adbc.StatusUnauthorized},
		// The client retries a backend error until the context ends.
		{name: "backend error", status: http.StatusInternalServerError, reason: "backendError", timeout: 100 * time.Millisecond, want: adbc.StatusTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodPost || r.URL.Path != "/bigquery/v2/projects/p/queries" {
					t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":"injected","errors":[{"reason":%q,"message":"injected"}]}}`, tc.status, tc.reason)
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

			ctx := context.Background()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			query := client.Query("SELECT 1")
			mode := bigquery.JobCreationModeOptional
			query.JobCreationMode = &mode
			_, _, _, _, err = runQuery(ctx, quietLogger(), client, query, false, &statement{cnxn: &connectionImpl{client: client}})

			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			assert.Equal(t, tc.want, adbcErr.Code)
			var reasons []string
			for _, detail := range adbcErr.Details {
				if detail.Key() == ErrorDetailJobErrorReason {
					value, _ := detail.Serialize()
					reasons = append(reasons, string(value))
				}
			}
			assert.Equal(t, []string{tc.reason}, reasons)
		})
	}
}
