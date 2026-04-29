package notificationadapter

import (
	"context"
	"encoding/json"
	"strings"

	notificationdto "dift_backend_go/driver-service/internal/dto/notification"
	mqttclient "dift_backend_go/driver-service/internal/integration/mqtt"
	notificationport "dift_backend_go/driver-service/internal/interface/notification"
	notificationmapper "dift_backend_go/driver-service/internal/mapper/notification"
	"dift_backend_go/driver-service/internal/model"
)

type MQTTDriverAssignmentNotifier struct {
	client mqttclient.MQTTClient
	topic  string
	qos    byte
}

var _ notificationport.DriverAssignmentNotifier = (*MQTTDriverAssignmentNotifier)(nil)

func NewMQTTDriverAssignmentNotifier(client mqttclient.MQTTClient, topic string, qos byte) *MQTTDriverAssignmentNotifier {
	return &MQTTDriverAssignmentNotifier{
		client: client,
		topic:  topic,
		qos:    qos,
	}
}

func (n *MQTTDriverAssignmentNotifier) NotifyDriverAssignment(ctx context.Context, input model.DriverAssignmentNotice) error {
	if n == nil || n.client == nil || strings.TrimSpace(n.topic) == "" {
		return nil
	}

	dto := notificationmapper.DriverAssignmentNotificationDTOFromModel(input)
	payload, err := json.Marshal(toJSON(dto))
	if err != nil {
		return err
	}
	return n.client.Publish(n.topic, n.qos, false, payload)
}

func toJSON(input notificationdto.DriverAssignmentNotificationDTO) map[string]any {
	return map[string]any{
		"id":                input.RouteID,
		"title":             "New order request",
		"body":              input.PickupAddress + " -> " + input.DropoffAddress,
		"category":          "ride_offer",
		"route_id":          input.RouteID,
		"user_id":           input.UserID,
		"driver_id":         input.DriverID,
		"driver_name":       input.DriverName,
		"status":            input.Status,
		"pickup_address":    input.PickupAddress,
		"dropoff_address":   input.DropoffAddress,
		"price":             input.Price,
		"timestamp":         input.TimestampUnix,
		"requires_decision": true,
		"data": map[string]any{
			"pickup": map[string]any{
				"lat":     input.PickupLat,
				"lng":     input.PickupLng,
				"address": input.PickupAddress,
			},
			"dropoff": map[string]any{
				"lat":     input.DropoffLat,
				"lng":     input.DropoffLng,
				"address": input.DropoffAddress,
			},
			"price": input.Price,
		},
	}
}
