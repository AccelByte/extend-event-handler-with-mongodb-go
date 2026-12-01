// Copyright (c) 2026 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"extend-event-handler-with-mongodb-go/pkg/observability"
	oauthpb "extend-event-handler-with-mongodb-go/pkg/pb/accelbyte-asyncapi/iam/oauth/v1"
	statistic "extend-event-handler-with-mongodb-go/pkg/pb/accelbyte-asyncapi/social/statistic/v1"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// tagged runs tagEvent inside a recorded span, logs one line through the returned context, and
// returns the span attributes and that log line.
func tagged(t *testing.T, event eventEnvelope) (map[string]string, map[string]any) {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	var logs bytes.Buffer
	ctx, span := otel.Tracer("test").Start(context.Background(), "OnMessage")
	ctx = tagEvent(ctx, slog.New(slog.NewJSONHandler(&logs, nil)), event)
	observability.LoggerFromContext(ctx).InfoContext(ctx, "handled")
	span.End()

	attrs := map[string]string{}
	for _, kv := range recorder.Ended()[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsString()
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(logs.String())), &line); err != nil {
		t.Fatalf("log line is not JSON: %q", logs.String())
	}

	return attrs, line
}

func TestTagEventRecordsIdentityNotPayload(t *testing.T) {
	attrs, line := tagged(t, &statistic.StatItemUpdated{
		Id: "evt-1", Name: "statItemUpdated", Namespace: "mygame", UserId: "user-1",
		Payload: &statistic.StatItem{StatCode: "private-stat"},
	})

	want := map[string]string{
		observability.AttrMessagingMessageID: "evt-1",
		observability.AttrEventName:          "statItemUpdated",
		observability.AttrAGSNamespace:       "mygame",
		observability.AttrAGSUserID:          "user-1",
	}
	for k, v := range want {
		if attrs[k] != v {
			t.Errorf("span attribute %s = %q, want %q", k, attrs[k], v)
		}
		if line[k] != v {
			t.Errorf("log field %s = %v, want %q", k, line[k], v)
		}
	}
	if _, ok := attrs[observability.AttrAGSTraceID]; ok {
		t.Error("ags.trace_id set for an event that carries no trace ID")
	}
	raw, _ := json.Marshal(line)
	if strings.Contains(string(raw), "private-stat") {
		t.Errorf("event payload leaked into the log: %s", raw)
	}
}

func TestTagEventRecordsTheAGSTraceIDWhenTheEventHasOne(t *testing.T) {
	attrs, line := tagged(t, &oauthpb.OauthTokenGenerated{Id: "evt-2", Name: "oauthTokenGenerated", TraceId: "ab-trace-1"})

	if attrs[observability.AttrAGSTraceID] != "ab-trace-1" || line[observability.AttrAGSTraceID] != "ab-trace-1" {
		t.Errorf("ags.trace_id = span %q / log %v, want ab-trace-1", attrs[observability.AttrAGSTraceID], line[observability.AttrAGSTraceID])
	}
}
