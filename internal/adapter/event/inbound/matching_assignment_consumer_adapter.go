package inbound

import (
	"context"

	"dift_backend_go/driver-service/internal/integration/event"
	eventconsumerport "dift_backend_go/driver-service/internal/interface/event_consumer"
	pbmapper "dift_backend_go/driver-service/internal/mapper/pb"
	"dift_backend_go/driver-service/internal/service_logic/handler"
	matchingeventpb "dift_backend_go/driver-service/proto/matchingeventpb"

	"google.golang.org/protobuf/proto"
)

type MatchingAssignmentConsumerAdapter struct {
	handler *handler.EventHandler
}

var _ eventconsumerport.EventConsumerPort = (*MatchingAssignmentConsumerAdapter)(nil)

func NewMatchingAssignmentConsumerAdapter(handler *handler.EventHandler) *MatchingAssignmentConsumerAdapter {
	return &MatchingAssignmentConsumerAdapter{handler: handler}
}

func (a *MatchingAssignmentConsumerAdapter) Consume(ctx context.Context, topic string, message []byte) error {
	_ = topic
	if a.handler == nil {
		return nil
	}
	var input matchingeventpb.DriverAssignmentEvent
	if err := proto.Unmarshal(message, &input); err != nil {
		return err
	}
	return a.handler.HandleMatchingAssignment(ctx, pbmapper.DriverAssignmentDTOFromPB(&input))
}

func (a *MatchingAssignmentConsumerAdapter) ConsumeEventBusMessage(ctx context.Context, msg event.Message) error {
	return a.Consume(ctx, "", msg.Value)
}
