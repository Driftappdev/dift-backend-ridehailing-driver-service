package inbound

import (
	"context"
	"encoding/json"

	"dift_backend_go/driver-service/internal/integration/event"
	eventconsumerport "dift_backend_go/driver-service/internal/interface/event_consumer"
	pbmapper "dift_backend_go/driver-service/internal/mapper/pb"
	"dift_backend_go/driver-service/internal/service_logic/handler"
	matchingeventpb "dift_backend_go/driver-service/proto/matchingeventpb"

	"google.golang.org/protobuf/proto"
)

type DriverActionConsumerAdapter struct {
	handler *handler.EventHandler
}

var _ eventconsumerport.EventConsumerPort = (*DriverActionConsumerAdapter)(nil)

func NewDriverActionConsumerAdapter(handler *handler.EventHandler) *DriverActionConsumerAdapter {
	return &DriverActionConsumerAdapter{handler: handler}
}

func (a *DriverActionConsumerAdapter) Consume(ctx context.Context, topic string, message []byte) error {
	_ = topic
	if a.handler == nil {
		return nil
	}

	var event matchingeventpb.DriverDecisionEvent
	if err := proto.Unmarshal(message, &event); err == nil && event.GetRouteId() != "" && event.GetDriverId() != "" {
		return a.handler.HandleDriverDecision(ctx, pbmapper.DriverDecisionDTOFromPB(&event))
	}

	var legacy pbmapper.LegacyDriverActionPayload
	if err := json.Unmarshal(message, &legacy); err != nil {
		return err
	}
	return a.handler.HandleDriverDecision(ctx, pbmapper.DriverDecisionDTOFromLegacyJSON(legacy))
}

func (a *DriverActionConsumerAdapter) ConsumeEventBusMessage(ctx context.Context, msg event.Message) error {
	return a.Consume(ctx, "", msg.Value)
}
