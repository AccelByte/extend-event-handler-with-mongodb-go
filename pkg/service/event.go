// Copyright (c) 2026 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package service

import (
	"context"
	"log/slog"

	"extend-event-handler-with-mongodb-go/pkg/observability"

	"go.opentelemetry.io/otel/attribute"
)

// eventEnvelope is the identity every AGS event message carries; the generated getters satisfy it.
type eventEnvelope interface {
	GetId() string
	GetName() string
	GetNamespace() string
	GetUserId() string
}

// tagEvent records the event's identity on the gRPC SERVER span and on the logger in the returned
// context, so every line logged for the event carries it. Only identifiers are recorded, never the
// payload.
//
// Events that carry an AGS trace ID (traceId) have it recorded as ags.trace_id; it never replaces
// the OTel trace ID.
func tagEvent(ctx context.Context, logger *slog.Logger, event eventEnvelope) context.Context {
	attrs := []attribute.KeyValue{
		attribute.String(observability.AttrMessagingMessageID, event.GetId()),
		attribute.String(observability.AttrEventName, event.GetName()),
		attribute.String(observability.AttrAGSNamespace, event.GetNamespace()),
		attribute.String(observability.AttrAGSUserID, event.GetUserId()),
	}
	if withTraceID, ok := event.(interface{ GetTraceId() string }); ok && withTraceID.GetTraceId() != "" {
		attrs = append(attrs, attribute.String(observability.AttrAGSTraceID, withTraceID.GetTraceId()))
	}
	observability.SpanFromContext(ctx).SetAttributes(attrs...)

	logAttrs := make([]slog.Attr, 0, len(attrs))
	for _, kv := range attrs {
		logAttrs = append(logAttrs, slog.String(string(kv.Key), kv.Value.AsString()))
	}

	return observability.LoggerWith(observability.ContextWithLogger(ctx, logger), logAttrs...)
}
