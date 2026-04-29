package config

import (
	"fmt"
	"log"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Server struct {
		LogLevel string `mapstructure:"log_level"`
	} `mapstructure:"server"`
	App struct {
		Env string `mapstructure:"env"`
	} `mapstructure:"app"`
	Log struct {
		Level string `mapstructure:"level"`
	} `mapstructure:"log"`
	Redis struct {
		Geo struct {
			Address  string `mapstructure:"address"`
			Password string `mapstructure:"password"`
			DB       int    `mapstructure:"db"`
			GeoKey   string `mapstructure:"geoKey"`
		} `mapstructure:"geo"`
	} `mapstructure:"redis"`
	EventBus struct {
		Brokers              []string `mapstructure:"brokers"`
		ConsumerTopic        string   `mapstructure:"consumerTopic"`
		ConsumerGroup        string   `mapstructure:"consumerGroup"`
		MatchingEventTopic   string   `mapstructure:"matchingEventTopic"`
		ActionConsumerTopic  string   `mapstructure:"actionConsumerTopic"`
		OrderUpdateTopic     string   `mapstructure:"orderUpdateTopic"`
		PassengerCancelTopic string   `mapstructure:"passengerCancelTopic"`
		OrderCancelTopic     string   `mapstructure:"orderCancelTopic"`
	} `mapstructure:"event_bus"`
	MQTT struct {
		Broker          string `mapstructure:"broker"`
		ClientID        string `mapstructure:"clientID"`
		Username        string `mapstructure:"username"`
		Password        string `mapstructure:"password"`
		AssignmentTopic string `mapstructure:"assignmentTopic"`
		QOS             int    `mapstructure:"qos"`
	} `mapstructure:"mqtt"`
	Directions struct {
		URL string `mapstructure:"url"`
	} `mapstructure:"directions"`
	Postgres struct {
		Enabled bool   `mapstructure:"enabled"`
		DSN     string `mapstructure:"dsn"`
	} `mapstructure:"postgres"`
}

func LoadConfig(path string) (*Config, error) {
	viper.AddConfigPath(path)
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))

	if err := viper.ReadInConfig(); err != nil {
		log.Printf("Warning: Could not read config.yaml: %v. Using defaults/env vars.", err)
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if cfg.App.Env == "" {
		cfg.App.Env = "development"
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = cfg.Server.LogLevel
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	if cfg.Redis.Geo.Address == "" {
		return nil, fmt.Errorf("redis.geo.address must be specified")
	}
	if cfg.Redis.Geo.GeoKey == "" {
		cfg.Redis.Geo.GeoKey = "geo:drivers:realtime:matching"
	}
	if len(cfg.EventBus.Brokers) == 0 {
		return nil, fmt.Errorf("event_bus brokers must be specified")
	}
	if cfg.EventBus.ConsumerTopic == "" {
		cfg.EventBus.ConsumerTopic = "notification.driver.assignment"
	}
	if cfg.EventBus.MatchingEventTopic == "" {
		cfg.EventBus.MatchingEventTopic = "matching-events"
	}
	if cfg.EventBus.ActionConsumerTopic == "" {
		cfg.EventBus.ActionConsumerTopic = "driver.action.events"
	}
	if cfg.EventBus.OrderUpdateTopic == "" {
		cfg.EventBus.OrderUpdateTopic = "driver.order.update.events"
	}
	if cfg.EventBus.PassengerCancelTopic == "" {
		cfg.EventBus.PassengerCancelTopic = "order-cancel-driver"
	}
	if cfg.EventBus.OrderCancelTopic == "" {
		cfg.EventBus.OrderCancelTopic = "notification.cancel.events"
	}
	if cfg.EventBus.ConsumerGroup == "" {
		cfg.EventBus.ConsumerGroup = "driver_service_group"
	}
	if cfg.MQTT.Broker == "" {
		return nil, fmt.Errorf("mqtt.broker must be specified")
	}
	if cfg.MQTT.AssignmentTopic == "" {
		cfg.MQTT.AssignmentTopic = "ui/driver/notification"
	}
	if cfg.MQTT.QOS <= 0 {
		cfg.MQTT.QOS = 1
	}
	if cfg.MQTT.QOS > 2 {
		cfg.MQTT.QOS = 2
	}
	if cfg.Postgres.DSN == "" {
		cfg.Postgres.DSN = "postgres://postgres:postgres@localhost:5432/driver_service?sslmode=disable"
	}
	if cfg.Directions.URL == "" {
		cfg.Directions.URL = "directions-service:50058"
	}

	return &cfg, nil
}
