// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package server

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	"extend-event-handler-with-mongodb-go/pkg/observability"
)

// SetupTelemetry sets up tracing and returns its shutdown function. Observability never blocks
// boot: tracing stays disabled when no OTLP endpoint is configured, and a failure to set it up is
// logged as a warning.
//
// Call it before any AGS SDK client is created, so their HTTP calls go through the tracing round
// tripper installed here.
func SetupTelemetry(ctx context.Context, serviceName string, logger *slog.Logger) func(context.Context) error {
	// service.name is OTEL_SERVICE_NAME verbatim, so every language reports the same name for the
	// same app. The Extend platform sets it to the app name.
	if val := os.Getenv("OTEL_SERVICE_NAME"); val != "" {
		serviceName = val
	}

	version := os.Getenv("APP_VERSION")
	if version == "" {
		version = "dev"
	}
	namespace := os.Getenv("AB_NAMESPACE")
	if namespace == "" {
		namespace = "accelbyte"
	}

	shutdown, err := observability.InitTracing(ctx, serviceName, version, observability.AppTypeEventHandler, namespace)
	if err != nil {
		logger.WarnContext(ctx, "tracing disabled", slog.String("error", err.Error()))
	}

	// Trace every outgoing HTTP call, including AGS SDK calls.
	http.DefaultTransport = observability.NewTracingRoundTripper()

	logger.Info("telemetry initialized", "service", serviceName)

	return shutdown
}
