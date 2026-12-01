// Copyright (c) 2025 AccelByte Inc. All Rights Reserved.
// This is licensed software from AccelByte Inc, for limitations
// and restrictions contact your company contract manager.

package service

import (
	"context"
	"log/slog"
	"time"

	"extend-event-handler-with-mongodb-go/pkg/events"
	"extend-event-handler-with-mongodb-go/pkg/observability"
	statistic "extend-event-handler-with-mongodb-go/pkg/pb/accelbyte-asyncapi/social/statistic/v1"
	"extend-event-handler-with-mongodb-go/pkg/processor"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// StatItemUpdatedService handles incoming StatItemUpdated events from AccelByte's
// statistic service and routes them to the async processor pipeline.
type StatItemUpdatedService struct {
	statistic.UnimplementedStatisticStatItemUpdatedServiceServer
	namespace string
	proc      *processor.Processor[*events.StatItemUpdatedEvent]
	logger    *slog.Logger
}

func NewStatItemUpdatedService(
	namespace string,
	proc *processor.Processor[*events.StatItemUpdatedEvent],
	logger *slog.Logger,
) *StatItemUpdatedService {
	return &StatItemUpdatedService{
		namespace: namespace,
		proc:      proc,
		logger:    logger.With("component", "stat_item_updated_service"),
	}
}

// OnMessage implements StatisticStatItemUpdatedServiceServer.
func (s *StatItemUpdatedService) OnMessage(ctx context.Context, req *statistic.StatItemUpdated) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	ctx = tagEvent(ctx, s.logger, req)

	// Use namespace from the event envelope; fall back to the service namespace.
	namespace := req.Namespace
	if namespace == "" {
		namespace = s.namespace
	}

	event := &events.StatItemUpdatedEvent{
		ID:              req.Id,
		Name:            req.Name,
		SessionID:       req.SessionId,
		Timestamp:       req.Timestamp,
		Namespace:       namespace,
		UserID:          req.UserId,
		ServerTimestamp: time.Now().UnixMilli(),
		Payload: &events.StatItem{
			StatCode:                            req.Payload.GetStatCode(),
			UserId:                              req.Payload.GetUserId(),
			LatestValue:                         req.Payload.GetLatestValue(),
			Inc:                                 req.Payload.GetInc(),
			AdditionalData:                      req.Payload.GetAdditionalData().AsMap(),
			IgnoreAdditionalDataOnValueRejected: req.Payload.GetIgnoreAdditionalDataOnValueRejected(),
			DefaultValue:                        req.Payload.GetDefaultValue(),
			RequestValue:                        req.Payload.GetRequestValue(),
			UpdateStrategy:                      req.Payload.GetUpdateStrategy(),
		},
	}

	if err := s.proc.Submit(ctx, event); err != nil {
		observability.RecordError(ctx, err, "failed to submit stat_item_updated event")
		return nil, status.Error(codes.Internal, "failed to process event")
	}

	return &emptypb.Empty{}, nil
}
