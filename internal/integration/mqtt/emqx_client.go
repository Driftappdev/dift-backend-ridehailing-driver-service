package mqtt

import (
	"log/slog"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// MQTTClient คือ Interface สำหรับ MQTT Client เพื่อให้ง่ายต่อการ Mock
type MQTTClient interface {
	Connect() error
	Disconnect()
	Subscribe(topic string, qos byte, callback paho.MessageHandler) error
	Publish(topic string, qos byte, retained bool, payload []byte) error
}

type mqttClient struct {
	client paho.Client
	logger *slog.Logger
}

func NewMQTTClient(broker, clientID, username, password string, logger *slog.Logger) MQTTClient {
	opts := paho.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(clientID)
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectTimeout(5 * time.Second)
	opts.OnConnect = func(c paho.Client) {
		logger.Info("MQTT connected", slog.String("broker", broker))
	}
	opts.OnConnectionLost = func(c paho.Client, err error) {
		logger.Error("MQTT connection lost", slog.Any("error", err))
	}

	client := paho.NewClient(opts)
	return &mqttClient{
		client: client,
		logger: logger,
	}
}

func (m *mqttClient) Connect() error {
	if token := m.client.Connect(); token.Wait() && token.Error() != nil {
		m.logger.Error("Failed to connect to MQTT", slog.Any("error", token.Error()))
		return token.Error()
	}
	return nil
}

func (m *mqttClient) Disconnect() {
	m.logger.Info("Disconnecting from MQTT...")
	m.client.Disconnect(250) // 250ms grace period
}

func (m *mqttClient) Subscribe(topic string, qos byte, callback paho.MessageHandler) error {
	if token := m.client.Subscribe(topic, qos, callback); token.Wait() && token.Error() != nil {
		m.logger.Error("Failed to subscribe to MQTT topic",
			slog.String("topic", topic),
			slog.Any("error", token.Error()),
		)
		return token.Error()
	}
	m.logger.Info("Subscribed to MQTT topic", slog.String("topic", topic))
	return nil
}

func (m *mqttClient) Publish(topic string, qos byte, retained bool, payload []byte) error {
	if token := m.client.Publish(topic, qos, retained, payload); token.Wait() && token.Error() != nil {
		m.logger.Error("Failed to publish MQTT topic",
			slog.String("topic", topic),
			slog.Any("error", token.Error()),
		)
		return token.Error()
	}
	m.logger.Info("Published MQTT topic", slog.String("topic", topic))
	return nil
}
