package inbound

import (
	"context"

	"dift_backend_go/driver-service/internal/integration/event"
	eventconsumerport "dift_backend_go/driver-service/internal/interface/event_consumer"
	pbmapper "dift_backend_go/driver-service/internal/mapper/pb"
	"dift_backend_go/driver-service/internal/service_logic/handler"
	drivercancelpb "dift_backend_go/driver-service/proto/drivercancelpb"

	"google.golang.org/protobuf/proto"
)

type PassengerCancelConsumerAdapter struct {
	handler *handler.EventHandler
}

var _ eventconsumerport.EventConsumerPort = (*PassengerCancelConsumerAdapter)(nil)

func NewPassengerCancelConsumerAdapter(handler *handler.EventHandler) *PassengerCancelConsumerAdapter {
	return &PassengerCancelConsumerAdapter{handler: handler}
}

func (a *PassengerCancelConsumerAdapter) Consume(ctx context.Context, topic string, message []byte) error {
	_ = topic
	if a.handler == nil {
		return nil
	}
	var req drivercancelpb.PassengerCancelRequest
	if err := proto.Unmarshal(message, &req); err != nil {
		return err
	}
	return a.handler.HandlePassengerCancel(ctx, pbmapper.PassengerCancelDTOFromPB(&req))
}

func (a *PassengerCancelConsumerAdapter) ConsumeEventBusMessage(ctx context.Context, msg event.Message) error {
	return a.Consume(ctx, "", msg.Value)
}
