// Copyright (c) 2026 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package processor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"extend-event-handler-with-mongodb-go/pkg/events"
	"extend-event-handler-with-mongodb-go/pkg/storage"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// run submits each event from its own request span, then shuts the processor down so the batch is
// flushed, and returns the recorded spans, the request spans and the JSON log lines.
func run(t *testing.T, plugin *MockPlugin[*events.StatItemUpdatedEvent], userIDs ...string) ([]sdktrace.ReadOnlySpan, []trace.SpanContext, []map[string]any) {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	proc := NewProcessor(Config{Workers: 1, ChannelBuffer: 10, BatchSize: len(userIDs), FlushInterval: time.Minute},
		[]storage.StoragePlugin[*events.StatItemUpdatedEvent]{plugin}, nil, logger)
	proc.Start()

	var requests []trace.SpanContext
	for _, userID := range userIDs {
		ctx, span := otel.Tracer("test").Start(context.Background(), "OnMessage", trace.WithSpanKind(trace.SpanKindServer))
		if err := proc.Submit(ctx, &events.StatItemUpdatedEvent{UserID: userID, Timestamp: userID}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		span.End()
		requests = append(requests, span.SpanContext())
	}
	if err := proc.Shutdown(5 * time.Second); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err == nil {
			lines = append(lines, line)
		}
	}

	return recorder.Ended(), requests, lines
}

func spanNamed(t *testing.T, spans []sdktrace.ReadOnlySpan, name string) sdktrace.ReadOnlySpan {
	t.Helper()

	for _, s := range spans {
		if s.Name() == name {
			return s
		}
	}
	t.Fatalf("no %q span among %d spans", name, len(spans))

	return nil
}

func TestBatchIsItsOwnTraceLinkedToEachRequest(t *testing.T) {
	spans, requests, _ := run(t, NewMockPlugin[*events.StatItemUpdatedEvent]("mock"), "user-1", "user-2")

	batch := spanNamed(t, spans, "Processor.processBatch")
	if batch.Parent().IsValid() {
		t.Errorf("batch span has parent %s, want a new root", batch.Parent().SpanID())
	}
	linked := map[trace.SpanID]bool{}
	for _, l := range batch.Links() {
		linked[l.SpanContext.SpanID()] = true
	}
	for _, request := range requests {
		if !linked[request.SpanID()] {
			t.Errorf("batch span has no link to request span %s", request.SpanID())
		}
	}

	write := spanNamed(t, spans, "Processor.writeToPlugin")
	if write.Parent().SpanID() != batch.SpanContext().SpanID() {
		t.Errorf("plugin write span is not a child of the batch span")
	}
	if write.Status().Code == codes.Error {
		t.Errorf("successful write marked as an error")
	}
}

func TestFailedWriteIsRecordedOnce(t *testing.T) {
	plugin := NewMockPlugin[*events.StatItemUpdatedEvent]("mock")
	plugin.shouldFail = true
	plugin.failureError = errors.New("storage unavailable")

	spans, _, lines := run(t, plugin, "user-1")

	if write := spanNamed(t, spans, "Processor.writeToPlugin"); write.Status().Code != codes.Error {
		t.Errorf("write span status = %v, want Error", write.Status().Code)
	}
	batch := spanNamed(t, spans, "Processor.processBatch")

	errorLines := 0
	for _, line := range lines {
		if line["level"] == "ERROR" {
			errorLines++
			if line["plugin"] != "mock" {
				t.Errorf("error line lacks the plugin: %v", line)
			}
		}
	}
	if errorLines != 1 {
		t.Errorf("want exactly one ERROR line, got %d", errorLines)
	}
	_ = batch
}
