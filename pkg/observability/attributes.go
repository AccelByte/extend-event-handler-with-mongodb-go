// Copyright (c) 2023-2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

// Package observability holds the Extend Observability Standard implementation for this app.
//
// This file is the single definition site for every attribute and log-field key the app uses.
// Adding a key means adding it here — never a string literal at a call site.
package observability

// Tier 1 — OpenTelemetry semantic conventions.
//
// Most Tier 1 keys are set automatically by instrumentation (otelgrpc, otelhttp) and must not be
// set by hand. Only the ones the app genuinely owns are declared here.
const (
	AttrErrorType = "error.type"

	AttrDBSystemName     = "db.system.name"
	AttrDBOperationName  = "db.operation.name"
	AttrDBCollectionName = "db.collection.name"

	// AttrMessagingMessageID is the id of the AGS event being handled.
	AttrMessagingMessageID = "messaging.message.id"

	// Declared explicitly rather than via a semconv package constant so the key does not move
	// when the semconv module is upgraded.
	AttrDeploymentEnvironmentName = "deployment.environment.name"
)

// Tier 2 — ags.*, AGS platform identity.
const (
	AttrAGSNamespace          = "ags.namespace"
	AttrAGSStudioNamespace    = "ags.studio_namespace"
	AttrAGSPublisherNamespace = "ags.publisher_namespace"
	AttrAGSUserID             = "ags.user.id"
	AttrAGSSessionID          = "ags.session.id"
	// AttrAGSTraceID carries the AGS X-Ab-TraceID header. It is NOT the OTel trace ID and must
	// never be emitted as the log field trace_id.
	AttrAGSTraceID = "ags.trace_id"
)

// Tier 3 — extend.*, app domain.
const (
	AttrExtendAppType   = "extend.app.type"
	AttrExtendOperation = "extend.operation"

	// AttrEventName is the AGS event type, e.g. statItemUpdated.
	AttrEventName = "extend.event.name"
	// AttrBatchEventCount is the number of events in a batch being processed or written.
	AttrBatchEventCount = "extend.batch.event_count"
	// AttrStoragePlugin is the storage plugin a batch is written to.
	AttrStoragePlugin = "extend.storage.plugin"
	// AttrStorageWrittenCount is the number of events a storage plugin wrote.
	AttrStorageWrittenCount = "extend.storage.written_count"
)

// App type values for AttrExtendAppType.
const (
	AppTypeServiceExtension = "service-extension"
	AppTypeFunctionOverride = "function-override"
	AppTypeEventHandler     = "event-handler"
)

// Registry lists every key declared above. The hygiene test walks it to assert the key regex,
// uniqueness, and non-collision with reserved platform labels.
var Registry = []string{
	AttrErrorType,
	AttrDBSystemName,
	AttrDBOperationName,
	AttrDBCollectionName,
	AttrMessagingMessageID,
	AttrDeploymentEnvironmentName,

	AttrAGSNamespace,
	AttrAGSStudioNamespace,
	AttrAGSPublisherNamespace,
	AttrAGSUserID,
	AttrAGSSessionID,
	AttrAGSTraceID,

	AttrExtendAppType,
	AttrExtendOperation,
	AttrEventName,
	AttrBatchEventCount,
	AttrStoragePlugin,
	AttrStorageWrittenCount,
}

// ReservedPlatformLabels are injected by the Extend platform. An app that sets one has it
// silently overwritten, so the hygiene test fails the build instead.
var ReservedPlatformLabels = []string{
	"environment_name",
	"product",
	"scenario",
	"union_namespace",
	"game_namespace",
	"app_name",
	"job",
	"instance",
}
