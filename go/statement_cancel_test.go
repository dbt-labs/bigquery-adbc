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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cloudbigquery "cloud.google.com/go/bigquery"
	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

type recordingJobCanceler struct {
	mu        sync.Mutex
	calls     int
	err       error
	block     chan struct{}
	called    chan struct{}
	usableCtx bool
}

func newRecordingJobCanceler(err error) *recordingJobCanceler {
	return &recordingJobCanceler{err: err, called: make(chan struct{}, 1)}
}

func (c *recordingJobCanceler) Cancel(ctx context.Context) error {
	c.mu.Lock()
	c.calls++
	c.usableCtx = ctx.Err() == nil
	block := c.block
	c.mu.Unlock()
	select {
	case c.called <- struct{}{}:
	default:
	}
	if block != nil {
		<-block
	}
	return c.err
}

func (c *recordingJobCanceler) observed() (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.usableCtx
}

func testJobCancellation(canceler jobCanceler) *jobCancellation {
	job := newJobCancellation("test-job", nil)
	job.setJob(canceler)
	return job
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func requireStatus(t *testing.T, err error, status adbc.Status) {
	t.Helper()
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	require.Equal(t, status, adbcErr.Code)
}

func awaitCancel(t *testing.T, canceler *recordingJobCanceler) {
	t.Helper()
	select {
	case <-canceler.called:
	case <-time.After(10 * time.Second):
		t.Fatal("the job was never cancelled")
	}
}

func TestFinishJobCancelsUnfinishedJobWithoutBlocking(t *testing.T) {
	canceler := newRecordingJobCanceler(nil)
	canceler.block = make(chan struct{})
	job := testJobCancellation(canceler)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	returned := make(chan struct{})
	go func() {
		(&statement{activeJob: job}).finishJob(ctx, quietLogger(), job)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("finishing execution waited for jobs.cancel")
	}
	awaitCancel(t, canceler)
	close(canceler.block)
	require.NoError(t, job.cancel(context.Background()))

	calls, usableCtx := canceler.observed()
	require.Equal(t, 1, calls)
	require.True(t, usableCtx, "jobs.cancel inherited the cancelled query context")
}

func TestFinishJobDoesNotCancelTerminalJob(t *testing.T) {
	canceler := newRecordingJobCanceler(nil)
	job := testJobCancellation(canceler)
	job.markFinished()
	st := &statement{activeJob: job}

	st.finishJob(context.Background(), quietLogger(), job)

	calls, _ := canceler.observed()
	require.Zero(t, calls)
	require.Nil(t, st.activeJob)
}

func TestStatementCancelReturnsInvalidStateWithoutActiveQuery(t *testing.T) {
	err := (&statement{}).Cancel(context.Background())
	requireStatus(t, err, adbc.StatusInvalidState)
}

func TestStatementCancelReturnsUnknownWhenJobCancelFails(t *testing.T) {
	canceler := newRecordingJobCanceler(errors.New("cancel refused"))
	st := &statement{}
	ctx, execution := st.beginExecution(context.Background())
	job := testJobCancellation(canceler)
	st.activeJob = job

	err := st.Cancel(context.Background())
	requireStatus(t, err, adbc.StatusUnknown)
	require.ErrorIs(t, ctx.Err(), context.Canceled)

	st.endExecution(execution)
}

func TestStatementCancelDoesNotCancelTerminalJob(t *testing.T) {
	canceler := newRecordingJobCanceler(nil)
	job := testJobCancellation(canceler)
	job.markFinished()
	st := &statement{}
	_, execution := st.beginExecution(context.Background())
	st.activeJob = job

	require.NoError(t, st.Cancel(context.Background()))
	calls, _ := canceler.observed()
	require.Zero(t, calls)

	st.finishJob(context.Background(), quietLogger(), job)
	st.endExecution(execution)
}

func TestStreamRecordBatchesReportsCancellation(t *testing.T) {
	schema := arrow.NewSchema(nil, nil)
	source, err := array.NewRecordReader(schema, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := &reader{refCount: 1, cancelFn: func() {}, schema: schema}
	ch := make(chan arrow.RecordBatch)

	streamRecordBatches(ctx, source, result, ch)

	_, open := <-ch
	require.False(t, open)
	requireStatus(t, result.Err(), adbc.StatusCancelled)
}

func TestExecutionBoundReaderFinishesAtEOF(t *testing.T) {
	inner, err := array.NewRecordReader(arrow.NewSchema(nil, nil), nil)
	require.NoError(t, err)
	finished := make(chan struct{})
	rdr := bindExecutionReader(inner, func() { close(finished) })

	require.False(t, rdr.Next())
	select {
	case <-finished:
	default:
		t.Fatal("execution remained active after EOF")
	}
	rdr.Release()
}

func TestExecutionBoundReaderFinishesAtRelease(t *testing.T) {
	inner, err := array.NewRecordReader(arrow.NewSchema(nil, nil), nil)
	require.NoError(t, err)
	finished := make(chan struct{})
	rdr := bindExecutionReader(inner, func() { close(finished) })

	rdr.Release()
	select {
	case <-finished:
	default:
		t.Fatal("execution remained active after reader release")
	}
}

type acceptedJobServer struct {
	t                  *testing.T
	server             *httptest.Server
	projectID          string
	location           string
	dropInsertResponse bool
	accepted           chan string
	cancelled          chan string
	queried            atomic.Int64
}

func newAcceptedJobServer(t *testing.T) *acceptedJobServer {
	s := &acceptedJobServer{
		t:         t,
		projectID: "test-project",
		location:  "us-west1",
		accepted:  make(chan string, 16),
		cancelled: make(chan string, 1),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

func (s *acceptedJobServer) close() { s.server.Close() }

func (s *acceptedJobServer) client() (*cloudbigquery.Client, error) {
	client, err := cloudbigquery.NewClient(
		context.Background(),
		s.projectID,
		option.WithEndpoint(s.server.URL+"/bigquery/v2/"),
		option.WithHTTPClient(s.server.Client()),
		option.WithoutAuthentication(),
	)
	if err == nil {
		client.Location = s.location
	}
	return client, err
}

func (s *acceptedJobServer) jobResource(jobID, state string) string {
	return fmt.Sprintf(`{"configuration":{"query":{"query":"SELECT 1","useLegacySql":false}},"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"statistics":{"query":{"statementType":"UPDATE","numDmlAffectedRows":"0"}},"status":{"state":%q}}`, s.projectID, s.location, jobID, state)
}

func (s *acceptedJobServer) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if strings.HasSuffix(r.URL.Path, "/queries") {
		s.queried.Add(1)
	}
	path := strings.TrimPrefix(r.URL.Path, "/bigquery/v2/projects/"+s.projectID+"/jobs")
	if r.Method == http.MethodPost && path == "" {
		var body struct {
			JobReference struct {
				JobID string `json:"jobId"`
			} `json:"jobReference"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			s.t.Errorf("decode jobs.insert body: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.accepted <- body.JobReference.JobID
		if s.dropInsertResponse {
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, s.jobResource(body.JobReference.JobID, "DONE"))
		return
	}

	jobID := strings.TrimPrefix(strings.TrimSuffix(path, "/cancel"), "/")
	if r.Method == http.MethodGet {
		state := "DONE"
		if s.dropInsertResponse {
			state = "RUNNING"
		}
		_, _ = io.WriteString(w, s.jobResource(jobID, state))
		return
	}
	if r.Method == http.MethodPost && strings.HasSuffix(path, "/cancel") {
		s.cancelled <- jobID
		_, _ = fmt.Fprintf(w, `{"job":%s}`, s.jobResource(jobID, "DONE"))
		return
	}
	http.NotFound(w, r)
}

func TestStatementCancelFindsJobWhenInsertResponseIsLost(t *testing.T) {
	srv := newAcceptedJobServer(t)
	defer srv.close()
	srv.dropInsertResponse = true
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	st := &statement{
		cnxn:        &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()},
		queryConfig: cloudbigquery.QueryConfig{Q: "SELECT 1"},
	}
	execErr := make(chan error, 1)
	go func() {
		_, err := st.ExecuteUpdate(context.Background())
		execErr <- err
	}()

	var jobID string
	select {
	case jobID = <-srv.accepted:
	case <-time.After(10 * time.Second):
		t.Fatal("jobs.insert was not accepted")
	}
	require.NotEmpty(t, jobID)
	require.NoError(t, st.Cancel(context.Background()))

	select {
	case cancelledID := <-srv.cancelled:
		require.Equal(t, jobID, cancelledID)
	case <-time.After(10 * time.Second):
		t.Fatal("jobs.cancel was not sent")
	}
	select {
	case err := <-execErr:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled execution did not return")
	}
}

func TestRunQueryUsesFreshGeneratedJobID(t *testing.T) {
	srv := newAcceptedJobServer(t)
	defer srv.close()
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	st := &statement{cnxn: &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()}}
	query := client.Query("UPDATE test SET value = 1")
	ids := make([]string, 2)
	for i := range ids {
		_, _, _, _, err = runQuery(context.Background(), quietLogger(), client, query, true, false, 0, memory.DefaultAllocator, st)
		require.NoError(t, err)
		ids[i] = query.JobID
		require.Equal(t, ids[i], <-srv.accepted)
		require.True(t, strings.HasPrefix(ids[i], "adbc-"), "job ID %q", ids[i])
	}
	require.NotEqual(t, ids[0], ids[1])
}

// Cancel during a jobs.insert resend must stop the resend loop and cancel the
// job that every attempt shares.
func TestStatementCancelStopsJobInsertResends(t *testing.T) {
	srv := newAcceptedJobServer(t)
	defer srv.close()
	srv.dropInsertResponse = true
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	st := &statement{
		cnxn:               &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()},
		queryConfig:        cloudbigquery.QueryConfig{Q: "SELECT 1"},
		jobCreationTimeout: 100 * time.Millisecond,
	}
	execErr := make(chan error, 1)
	go func() {
		_, err := st.ExecuteUpdate(context.Background())
		execErr <- err
	}()

	var jobIDs []string
	for len(jobIDs) < 2 {
		select {
		case id := <-srv.accepted:
			jobIDs = append(jobIDs, id)
		case <-time.After(10 * time.Second):
			t.Fatal("jobs.insert was not resent")
		}
	}
	require.Equal(t, jobIDs[0], jobIDs[1])
	require.NoError(t, st.Cancel(context.Background()))

	select {
	case cancelledID := <-srv.cancelled:
		require.Equal(t, jobIDs[0], cancelledID)
	case <-time.After(10 * time.Second):
		t.Fatal("jobs.cancel was not sent")
	}
	select {
	case err := <-execErr:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled execution did not return")
	}

	// Drain attempts that raced with Cancel, then make sure none follow.
	time.Sleep(300 * time.Millisecond)
	for len(srv.accepted) > 0 {
		require.Equal(t, jobIDs[0], <-srv.accepted)
	}
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, len(srv.accepted), "jobs.insert was resent after cancellation")
}

func connectionBaseForCancellationTest() driverbase.ConnectionImplBase {
	return driverbase.ConnectionImplBase{Logger: quietLogger()}
}

// optionalQueryServer answers jobs.query with a fixed response and serves the
// job it names, if any, as RUNNING until it is cancelled.
type optionalQueryServer struct {
	t         *testing.T
	server    *httptest.Server
	response  string
	queried   chan map[string]any
	release   chan struct{}
	polled    chan string
	cancelled chan string
	jobsCalls atomic.Int64
	done      atomic.Bool
}

func newOptionalQueryServer(t *testing.T, response string) *optionalQueryServer {
	s := &optionalQueryServer{
		t:         t,
		response:  response,
		queried:   make(chan map[string]any, 1),
		polled:    make(chan string, 64),
		cancelled: make(chan string, 1),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

func (s *optionalQueryServer) close() { s.server.Close() }

func (s *optionalQueryServer) client() (*cloudbigquery.Client, error) {
	client, err := cloudbigquery.NewClient(
		context.Background(),
		"test-project",
		option.WithEndpoint(s.server.URL+"/bigquery/v2/"),
		option.WithHTTPClient(s.server.Client()),
		option.WithoutAuthentication(),
	)
	if err == nil {
		client.Location = "us-west1"
	}
	return client, err
}

func (s *optionalQueryServer) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	path := strings.TrimPrefix(r.URL.Path, "/bigquery/v2/projects/test-project")
	if r.Method == http.MethodPost && path == "/queries" {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			s.t.Errorf("decode jobs.query body: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.queried <- body
		if s.release != nil {
			<-s.release
		}
		_, _ = io.WriteString(w, s.response)
		return
	}

	s.jobsCalls.Add(1)
	jobID := strings.TrimSuffix(strings.TrimPrefix(path, "/jobs/"), "/cancel")
	jobResource := func(state string) string {
		return fmt.Sprintf(`{"configuration":{"query":{"query":"SELECT 1","useLegacySql":false}},"jobReference":{"projectId":"test-project","location":%q,"jobId":%q},"statistics":{"query":{"statementType":"UPDATE","numDmlAffectedRows":"0"}},"status":{"state":%q}}`, r.URL.Query().Get("location"), jobID, state)
	}
	if r.Method == http.MethodGet && strings.HasPrefix(path, "/jobs/") {
		s.polled <- jobID + "@" + r.URL.Query().Get("location")
		state := "RUNNING"
		if s.done.Load() {
			state = "DONE"
		}
		_, _ = io.WriteString(w, jobResource(state))
		return
	}
	if r.Method == http.MethodPost && strings.HasSuffix(path, "/cancel") {
		s.cancelled <- jobID + "@" + r.URL.Query().Get("location")
		s.done.Store(true)
		_, _ = fmt.Fprintf(w, `{"job":%s}`, jobResource("DONE"))
		return
	}
	if r.Method == http.MethodGet && strings.HasPrefix(path, "/queries/") {
		_, _ = io.WriteString(w, `{"jobComplete":true,"schema":{"fields":[]},"totalRows":"0"}`)
		return
	}
	http.NotFound(w, r)
}

// inlineArrowResponse builds a jobs.query response that carries one Arrow
// batch inline and no job reference.
func inlineArrowResponse(t *testing.T) string {
	schema := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).Append(42)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	stream := func(recs ...arrow.RecordBatch) []byte {
		var buf bytes.Buffer
		w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
		for _, r := range recs {
			require.NoError(t, w.Write(r))
		}
		require.NoError(t, w.Close())
		return buf.Bytes()
	}
	// Each stream ends with an 8-byte end-of-stream marker.
	schemaOnly := stream()
	schemaBytes := schemaOnly[:len(schemaOnly)-8]
	full := stream(rec)
	batchBytes := full[len(schemaBytes) : len(full)-8]

	return fmt.Sprintf(`{"jobComplete":true,"totalRows":"1","jobCreationReason":null,"arrowSchema":{"serializedSchema":%q},"arrowRecordBatch":{"serializedRecordBatch":%q}}`,
		base64.StdEncoding.EncodeToString(schemaBytes), base64.StdEncoding.EncodeToString(batchBytes))
}

func optionalQuery(client *cloudbigquery.Client) *cloudbigquery.Query {
	query := client.Query("SELECT 42 AS x")
	mode := cloudbigquery.JobCreationModeOptional
	query.JobCreationMode = &mode
	return query
}

// A jobless query has no job to cancel, so it must not register one.
func TestRunQueryOptionalServesInlineArrowWithoutJob(t *testing.T) {
	srv := newOptionalQueryServer(t, inlineArrowResponse(t))
	defer srv.close()
	srv.release = make(chan struct{})
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	st := &statement{cnxn: &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()}}
	type result struct {
		it       cloudbigquery.ArrowIterator
		js       *cloudbigquery.JobStatus
		enhancer schemaEnhancer
		rows     int64
		err      error
	}
	done := make(chan result, 1)
	go func() {
		it, js, enhancer, rows, err := runQuery(context.Background(), quietLogger(), client, optionalQuery(client), false, false, 0, memory.DefaultAllocator, st)
		done <- result{it, js, enhancer, rows, err}
	}()

	body := <-srv.queried
	require.Equal(t, "JOB_CREATION_OPTIONAL", body["jobCreationMode"])
	requireStatus(t, st.Cancel(context.Background()), adbc.StatusInvalidState)
	close(srv.release)

	res := <-done
	require.NoError(t, res.err)
	require.Nil(t, res.js)
	require.EqualValues(t, 1, res.rows)
	require.NotNil(t, res.enhancer)
	require.Nil(t, st.activeJob)
	require.Zero(t, srv.jobsCalls.Load(), "jobless query touched the jobs API")

	rdr, schema, err := ipcReaderFromArrowIterator(res.it, res.enhancer, memory.DefaultAllocator)
	require.NoError(t, err)
	defer rdr.Release()
	require.Equal(t, "x", schema.Field(0).Name)
	require.True(t, rdr.Next())
	require.Equal(t, int64(42), rdr.RecordBatch().Column(0).(*array.Int64).Value(0))
	require.False(t, rdr.Next())
	require.NoError(t, rdr.Err())
}

// When jobs.query creates a job anyway, Cancel must target that job.
func TestStatementCancelTargetsJobCreatedByJobsQuery(t *testing.T) {
	srv := newOptionalQueryServer(t, `{"jobComplete":false,"jobReference":{"projectId":"test-project","jobId":"created-by-query","location":"europe-west2"},"jobCreationReason":{"code":"LONG_RUNNING"}}`)
	defer srv.close()
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	st := &statement{cnxn: &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()}}
	execErr := make(chan error, 1)
	go func() {
		_, _, _, _, err := runQuery(context.Background(), quietLogger(), client, optionalQuery(client), false, false, 0, memory.DefaultAllocator, st)
		execErr <- err
	}()

	<-srv.queried
	select {
	case polled := <-srv.polled:
		require.Equal(t, "created-by-query@europe-west2", polled)
	case <-time.After(10 * time.Second):
		t.Fatal("job created by jobs.query was not polled")
	}
	require.NoError(t, st.Cancel(context.Background()))
	select {
	case cancelled := <-srv.cancelled:
		require.Equal(t, "created-by-query@europe-west2", cancelled)
	case <-time.After(10 * time.Second):
		t.Fatal("jobs.cancel was not sent")
	}
	select {
	case err := <-execErr:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("execution did not return after cancellation")
	}
	require.Nil(t, st.activeJob)
}

// ExecuteUpdate must insert a job even in OPTIONAL mode, so DML can always be
// cancelled.
func TestExecuteUpdateOptionalInsertsJob(t *testing.T) {
	srv := newAcceptedJobServer(t)
	defer srv.close()
	client, err := srv.client()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()

	mode := cloudbigquery.JobCreationModeOptional
	st := &statement{
		cnxn:        &connectionImpl{client: client, ConnectionImplBase: connectionBaseForCancellationTest()},
		queryConfig: cloudbigquery.QueryConfig{Q: "UPDATE test SET value = 1", JobCreationMode: &mode},
	}
	_, err = st.ExecuteUpdate(context.Background())
	require.NoError(t, err)
	require.Zero(t, srv.queried.Load(), "ExecuteUpdate sent jobs.query")
	require.Len(t, srv.accepted, 1, "ExecuteUpdate did not send jobs.insert")
}
