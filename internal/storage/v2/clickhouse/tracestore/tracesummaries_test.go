// Copyright (c) 2026 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package tracestore

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/jaegertracing/jaeger/internal/storage/v2/api/tracestore"
	"github.com/jaegertracing/jaeger/internal/storage/v2/clickhouse/clickhousetest"
	"github.com/jaegertracing/jaeger/internal/storage/v2/clickhouse/sql"
	"github.com/jaegertracing/jaeger/internal/storage/v2/clickhouse/tracestore/dbmodel"
	"github.com/jaegertracing/jaeger/internal/telemetry"
	"github.com/jaegertracing/jaeger/internal/testutils"
)

// summaryRows are the rows that the summary statement returns for the first two test traces.
// The second trace comes first, and every test finds the trace IDs in the opposite order.
var summaryRows = []dbmodel.TraceSummary{
	{
		TraceID:                traceIDHex2,
		MinStartTime:           now.Add(-2 * time.Minute),
		MaxEndTime:             now.Add(-time.Minute),
		SpanCount:              1,
		OrphanSpanCount:        1,
		ServiceNames:           []string{"service-b"},
		ServiceSpanCounts:      []uint64{1},
		ServiceErrorSpanCounts: []uint64{0},
	},
	{
		TraceID:                traceIDHex1,
		RootServiceName:        "service-a",
		RootOperationName:      "checkout",
		MinStartTime:           now.Add(-time.Minute),
		MaxEndTime:             now,
		SpanCount:              3,
		ErrorSpanCount:         2,
		ServiceNames:           []string{"service-a", "service-b"},
		ServiceSpanCounts:      []uint64{1, 2},
		ServiceErrorSpanCounts: []uint64{0, 2},
	},
}

var (
	summary1 = tracestore.TraceSummary{
		TraceID:           pcommon.TraceID{15: 1},
		RootServiceName:   "service-a",
		RootOperationName: "checkout",
		MinStartTime:      now.Add(-time.Minute).UTC(),
		MaxEndTime:        now.UTC(),
		SpanCount:         3,
		ErrorSpanCount:    2,
		Services: []tracestore.ServiceSummary{
			{Name: "service-a", SpanCount: 1},
			{Name: "service-b", SpanCount: 2, ErrorSpanCount: 2},
		},
	}
	summary2 = tracestore.TraceSummary{
		TraceID:         pcommon.TraceID{15: 2},
		MinStartTime:    now.Add(-2 * time.Minute).UTC(),
		MaxEndTime:      now.Add(-time.Minute).UTC(),
		SpanCount:       1,
		OrphanSpanCount: 1,
		Services:        []tracestore.ServiceSummary{{Name: "service-b", SpanCount: 1}},
	}
)

func scanTraceSummaryFn() func(dest any, src dbmodel.TraceSummary) error {
	return func(dest any, src dbmodel.TraceSummary) error {
		ptr, ok := dest.(*dbmodel.TraceSummary)
		if !ok {
			return fmt.Errorf("expected *dbmodel.TraceSummary for dest, got %T", dest)
		}
		*ptr = src
		return nil
	}
}

// traceSummaryConn returns a connection that answers the two statements that follow the
// search for the trace IDs: the bounds of the first test trace, and summaryRows. A test adds
// the answer of the candidate search.
func traceSummaryConn() *clickhousetest.Driver {
	return &clickhousetest.Driver{QueryResponses: map[string]*clickhousetest.QueryResponse{
		sql.SelectTraceIDTimestamps: {
			Rows: &clickhousetest.Rows[[]any]{Data: testTraceIDsData[:1], ScanFn: scanTraceIDFn()},
		},
		sql.SelectTraceSummaries: {
			Rows: &clickhousetest.Rows[dbmodel.TraceSummary]{Data: summaryRows, ScanFn: scanTraceSummaryFn()},
		},
	}}
}

// traceSummaryQuery is the trace query of the tests, with the given pagination, which is nil
// for a query without one.
func traceSummaryQuery(pagination *tracestore.Pagination) tracestore.TraceQueryParams {
	return tracestore.TraceQueryParams{
		ServiceName:  "service-b",
		Attributes:   pcommon.NewMap(),
		StartTimeMin: now.Add(-time.Hour),
		StartTimeMax: now,
		Pagination:   pagination,
	}
}

// findTraceSummaries runs one search and returns its summaries with the next token.
func findTraceSummaries(t *testing.T, reader *Reader, query tracestore.TraceQueryParams) ([]tracestore.TraceSummary, tracestore.PageToken) {
	t.Helper()
	var summaries []tracestore.TraceSummary
	var token tracestore.PageToken
	chunks := 0
	for chunk, err := range reader.FindTraceSummaries(context.Background(), query) {
		require.NoError(t, err)
		chunks++
		summaries = chunk.Results
		token = chunk.NextPageToken
	}
	require.Equal(t, 1, chunks, "a page is one chunk")
	return summaries, token
}

func findTraceSummariesError(reader *Reader, query tracestore.TraceQueryParams) error {
	for _, err := range reader.FindTraceSummaries(context.Background(), query) {
		return err
	}
	return nil
}

// TestFindTraceSummaries_SinglePage covers a query with Pagination. The summary search does
// not page yet, so the page size bounds the candidate search as a search depth does, and the
// summary search returns no token. The test snapshots the statement that summarizes the traces.
func TestFindTraceSummaries_SinglePage(t *testing.T) {
	conn := traceSummaryConn()
	conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
		Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}, {traceIDHex2}}, ScanFn: scanTraceIDFn()},
	}
	telset, _, spans := recordingTelemetry(t)
	reader := NewReader(conn, NestedLayout{}, testReaderConfig, telset)

	summaries, token := findTraceSummaries(t, reader, traceSummaryQuery(&tracestore.Pagination{PageSize: 2}))
	assert.Equal(t, []tracestore.TraceSummary{summary1, summary2}, summaries,
		"the summaries are in the order of the trace IDs found, whatever order the rows arrive in")
	assert.Empty(t, token)
	assert.Equal(t, []string{"trace_ids", "trace_bounds", "trace_summaries"}, endedSpanNames(spans))
	require.Len(t, conn.RecordedQueries, 3)
	assert.Equal(t, [][]any{
		{"service-b", now.Add(-time.Hour).UnixNano(), now.UnixNano(), uint32(2)},
		{[]string{traceIDHex1, traceIDHex2}},
		{traceIDHex1, now.Add(-time.Hour).UnixNano(), now.UnixNano(), traceIDHex2},
	}, conn.RecordedArgs, "the page size is the limit of the candidate search, and only the traces found are summarized")

	clickhousetest.VerifyQuerySnapshot(t, conn.RecordedQueries[2])
}

// TestFindTraceSummaries_SearchDepth covers a query without Pagination, which summarizes the
// traces of the depth-bounded candidate search and returns no token.
func TestFindTraceSummaries_SearchDepth(t *testing.T) {
	conn := traceSummaryConn()
	conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
		Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}, {traceIDHex2}}, ScanFn: scanTraceIDFn()},
	}
	telset, _, spans := recordingTelemetry(t)
	reader := NewReader(conn, NestedLayout{}, testReaderConfig, telset)
	query := traceSummaryQuery(nil)
	query.SearchDepth = 7

	summaries, token := findTraceSummaries(t, reader, query)
	assert.Equal(t, []tracestore.TraceSummary{summary1, summary2}, summaries)
	assert.Empty(t, token)
	assert.Equal(t, []string{"trace_ids", "trace_bounds", "trace_summaries"}, endedSpanNames(spans))
	require.Len(t, conn.RecordedQueries, 3)
	assert.Contains(t, conn.RecordedQueries[0], sql.SearchTraceIDsBase)
	assert.Equal(t, []any{"service-b", now.Add(-time.Hour).UnixNano(), now.UnixNano(), uint32(7)}, conn.RecordedArgs[0])
}

// TestFindTraceSummaries_AttributeComparisons runs a search with an attribute filter. The
// statement that searches reports the comparison, and no span carries the value searched for.
func TestFindTraceSummaries_AttributeComparisons(t *testing.T) {
	const searchedWord = "tell"
	conn := traceSummaryConn()
	conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
		Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}}, ScanFn: scanTraceIDFn()},
	}
	telset, metricsFactory, spans := recordingTelemetry(t)
	config := testReaderConfig
	config.HoistedColumns = testHoistedColumns
	reader := NewReader(conn, NestedLayout{}, config, telset)

	summaries, _ := findTraceSummaries(t, reader, tracestore.TraceQueryParams{
		Filter: p.Span().Attr("prompt").Fulltext(searchedWord),
	})
	require.Equal(t, []tracestore.TraceSummary{summary1}, summaries)

	counters, _ := metricsFactory.Snapshot()
	assert.Equal(t, map[string]int64{
		"attribute_comparisons|level=span|operator=fulltext|storage=hoisted_column|text_index=true": 1,
	}, counters)
	assert.Equal(t,
		[]string{"level=span operator=fulltext storage=hoisted_column text_index=true key=prompt"},
		spanAttributes(endedSpan(t, spans, "trace_ids"))["clickhouse.attribute_comparisons"])
	assert.NotContains(t, spanAttributes(endedSpan(t, spans, "trace_summaries")), "clickhouse.attribute_comparisons",
		"the statement that summarizes the traces compares no attribute")
	for _, span := range spans.Ended() {
		for key, value := range spanAttributes(span) {
			assert.NotContains(t, fmt.Sprint(value), searchedWord, "%s of %s", key, span.Name())
		}
	}
}

func TestFindTraceSummaries_NoMatches(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pagination *tracestore.Pagination
	}{
		{name: "paginated", pagination: &tracestore.Pagination{PageSize: 2}},
		{name: "depth-bounded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := traceSummaryConn()
			conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{Rows: &clickhousetest.Rows[[]any]{}}
			query := traceSummaryQuery(tc.pagination)
			summaries, token := findTraceSummaries(t, NewReader(conn, NestedLayout{}, testReaderConfig, telemetry.NoopSettings()), query)
			assert.Empty(t, summaries)
			assert.Empty(t, token)
			assert.Len(t, conn.RecordedQueries, 1, "no trace matched, so nothing is summarized")
		})
	}
}

// TestFindTraceSummaries_TraceWithoutSpans covers a trace that the candidate search finds and
// whose spans are gone when the summaries are computed. The search returns the summaries of
// the other traces and no error.
func TestFindTraceSummaries_TraceWithoutSpans(t *testing.T) {
	conn := traceSummaryConn()
	conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
		Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}, {traceIDHex2}}, ScanFn: scanTraceIDFn()},
	}
	conn.QueryResponses[sql.SelectTraceSummaries] = &clickhousetest.QueryResponse{
		Rows: &clickhousetest.Rows[dbmodel.TraceSummary]{Data: summaryRows[:1], ScanFn: scanTraceSummaryFn()},
	}
	reader := NewReader(conn, NestedLayout{}, testReaderConfig, telemetry.NoopSettings())

	summaries, _ := findTraceSummaries(t, reader, traceSummaryQuery(nil))
	assert.Equal(t, []tracestore.TraceSummary{summary2}, summaries)
	require.Len(t, conn.RecordedArgs, 3)
	assert.Equal(t, []any{[]string{traceIDHex1, traceIDHex2}}, conn.RecordedArgs[1], "the candidate search found both traces")
}

// TestFindTraceSummaries_GateDisabled checks the error that makes the query service compute
// the summaries itself: it is errors.ErrUnsupported without a reason. The connection answers
// every statement of a summary search, so a reader that ignores the gate returns summaries
// and fails the assertions.
func TestFindTraceSummaries_GateDisabled(t *testing.T) {
	testutils.SetFeatureGate(t, nativeTraceSummariesGate, false)
	for _, tc := range []struct {
		name       string
		pagination *tracestore.Pagination
	}{
		{name: "paginated", pagination: &tracestore.Pagination{PageSize: 2}},
		{name: "depth-bounded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := traceSummaryConn()
			conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
				Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}, {traceIDHex2}}, ScanFn: scanTraceIDFn()},
			}
			query := traceSummaryQuery(tc.pagination)
			reader := NewReader(conn, NestedLayout{}, testReaderConfig, telemetry.NoopSettings())
			chunks := 0
			for chunk, err := range reader.FindTraceSummaries(context.Background(), query) {
				chunks++
				require.ErrorIs(t, err, errors.ErrUnsupported)
				assert.Empty(t, tracestore.ErrorReason(err))
				assert.Empty(t, chunk)
			}
			assert.Equal(t, 1, chunks)
			assert.Empty(t, conn.RecordedQueries)
		})
	}
}

func TestFindTraceSummaries_Refusals(t *testing.T) {
	tests := []struct {
		name    string
		query   tracestore.TraceQueryParams
		wantErr error
		message string
	}{
		{
			name:    "page token",
			query:   traceSummaryQuery(&tracestore.Pagination{PageSize: 1, PageToken: "token"}),
			wantErr: tracestore.ErrPaginationUnsupported,
			message: "do not page yet",
		},
		{
			name: "filter beside a legacy field",
			query: func() tracestore.TraceQueryParams {
				q := traceSummaryQuery(&tracestore.Pagination{PageSize: 1})
				q.Filter = unsupportedPredicate()
				return q
			}(),
			wantErr: tracestore.ErrFilterInvalid,
			message: "failed to build query",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := traceSummaryConn()
			err := findTraceSummariesError(NewReader(conn, NestedLayout{}, testReaderConfig, telemetry.NoopSettings()), tt.query)
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorContains(t, err, tt.message)
			assert.Empty(t, conn.RecordedQueries, "a refused query never reaches the database")
		})
	}
}

func TestFindTraceSummaries_Errors(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name string
		// statement is the statement whose response fails.
		statement string
		response  *clickhousetest.QueryResponse
		message   string
	}{
		{
			name:      "candidate query fails",
			statement: sql.SearchTraceIDsBase,
			response:  &clickhousetest.QueryResponse{Err: boom},
			message:   "failed to query trace IDs: boom",
		},
		{
			name:      "bounds query fails",
			statement: sql.SelectTraceIDTimestamps,
			response:  &clickhousetest.QueryResponse{Err: boom},
			message:   "failed to query trace timestamps: boom",
		},
		{
			name:      "summary query fails",
			statement: sql.SelectTraceSummaries,
			response:  &clickhousetest.QueryResponse{Err: boom},
			message:   "failed to query trace summaries: boom",
		},
		{
			name:      "summary scan fails",
			statement: sql.SelectTraceSummaries,
			response: &clickhousetest.QueryResponse{
				Rows: &clickhousetest.Rows[dbmodel.TraceSummary]{Data: summaryRows, ScanErr: boom},
			},
			message: "failed to scan row: boom",
		},
		{
			name:      "summary holds a malformed trace ID",
			statement: sql.SelectTraceSummaries,
			response: &clickhousetest.QueryResponse{
				Rows: &clickhousetest.Rows[dbmodel.TraceSummary]{
					Data:   []dbmodel.TraceSummary{{TraceID: "invalid"}},
					ScanFn: scanTraceSummaryFn(),
				},
			},
			message: "failed to decode trace ID",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := traceSummaryConn()
			conn.QueryResponses[sql.SearchTraceIDsBase] = &clickhousetest.QueryResponse{
				Rows: &clickhousetest.Rows[[]any]{Data: [][]any{{traceIDHex1}}, ScanFn: scanTraceIDFn()},
			}
			conn.QueryResponses[tt.statement] = tt.response
			err := findTraceSummariesError(NewReader(conn, NestedLayout{}, testReaderConfig, telemetry.NoopSettings()), traceSummaryQuery(nil))
			require.ErrorContains(t, err, tt.message)
		})
	}
}
