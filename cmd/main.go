package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dift_backend_go/driver-service/config"
	directionsadapter "dift_backend_go/driver-service/internal/adapter/directions"
	eventinbound "dift_backend_go/driver-service/internal/adapter/event/inbound"
	eventoutbound "dift_backend_go/driver-service/internal/adapter/event/outbound"
	notificationadapter "dift_backend_go/driver-service/internal/adapter/notification"
	engine "dift_backend_go/driver-service/internal/engine"
	postgresadapter "dift_backend_go/driver-service/internal/engine/adapter/postgres"
	redisadapter "dift_backend_go/driver-service/internal/engine/adapter/redis"
	engineworker "dift_backend_go/driver-service/internal/engine/worker"
	directionsclient "dift_backend_go/driver-service/internal/integration/directions"
	"dift_backend_go/driver-service/internal/integration/event"
	"dift_backend_go/driver-service/internal/integration/mqtt"
	geo "dift_backend_go/driver-service/internal/integration/redis"
	"dift_backend_go/driver-service/internal/logger"
	"dift_backend_go/driver-service/internal/service"
	"dift_backend_go/driver-service/internal/service_logic/handler"
	"dift_backend_go/driver-service/internal/servicecore"

	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := config.LoadConfig(".")
	if err != nil {
		fmt.Fprintf(os.Stderr, "fatal error loading config: %v\n", err)
		os.Exit(1)
	}

	appLogger := logger.NewLogger(cfg.Log.Level)
	health := servicecore.HealthController("driver-service", "v1")
	appLogger.Info("service health", "service", health.Service, "version", health.Version, "status", health.Status)

	redisClient := redis.NewClient(&redis.Options{Addr: cfg.Redis.Geo.Address, Password: cfg.Redis.Geo.Password, DB: cfg.Redis.Geo.DB})
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pingCancel()
	if err := redisClient.Ping(pingCtx).Err(); err != nil {
		appLogger.Error("Failed to connect to Redis", "error", err)
		os.Exit(1)
	}
	geoRepo := geo.NewRedisGeoRepository(redisClient, appLogger, cfg.Redis.Geo.GeoKey)

	event_busConsumer := event.NewEventBusConsumer(cfg.EventBus.Brokers, cfg.EventBus.ConsumerTopic, cfg.EventBus.ConsumerGroup, appLogger)
	matchingEventPublisher := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.MatchingEventTopic, appLogger)
	actionConsumer := event.NewEventBusConsumer(cfg.EventBus.Brokers, cfg.EventBus.ActionConsumerTopic, cfg.EventBus.ConsumerGroup+"-action", appLogger)
	passengerCancelConsumer := event.NewEventBusConsumer(cfg.EventBus.Brokers, cfg.EventBus.PassengerCancelTopic, cfg.EventBus.ConsumerGroup+"-passenger-cancel", appLogger)
	orderUpdatePublisher := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.OrderUpdateTopic, appLogger)
	orderCancelPublisher := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.OrderCancelTopic, appLogger)
	mqttQOS := byte(cfg.MQTT.QOS)
	mqttClient := mqtt.NewMQTTClient(cfg.MQTT.Broker, cfg.MQTT.ClientID, cfg.MQTT.Username, cfg.MQTT.Password, appLogger)
	directionsClient, err := directionsclient.NewClient(cfg.Directions.URL)
	if err != nil {
		appLogger.Error("Failed to connect directions-service", "error", err)
		os.Exit(1)
	}
	defer directionsClient.Close()
	routeClientAdapter := directionsadapter.NewRouteClientAdapter(directionsClient)
	driverNotifier := notificationadapter.NewMQTTDriverAssignmentNotifier(mqttClient, cfg.MQTT.AssignmentTopic, mqttQOS)

	driverStatus := service.NewDriverStatusService(appLogger)
	producerAdapter := eventoutbound.NewEventBusEventProducerAdapter(matchingEventPublisher, orderUpdatePublisher, orderCancelPublisher)
	driverOptions := make([]service.DriverServiceOption, 0, 1)
	var pgDB *sql.DB
	var bgWorker *engineworker.Worker
	if cfg.Postgres.Enabled {
		pgDB, err = sql.Open("postgres", cfg.Postgres.DSN)
		if err != nil {
			appLogger.Error("Failed to initialize Postgres", "error", err)
			os.Exit(1)
		}
		pgPingCtx, pgPingCancel := context.WithTimeout(ctx, 5*time.Second)
		if err := pgDB.PingContext(pgPingCtx); err != nil {
			pgPingCancel()
			appLogger.Error("Failed to connect Postgres", "error", err)
			os.Exit(1)
		}
		pgPingCancel()
		pgStore := postgresadapter.NewStore(pgDB)
		redisStore := redisadapter.NewStore(redisClient)
		driverEngine := engine.NewDriverEngine(pgStore, redisStore, redisStore)
		driverOptions = append(driverOptions, service.WithEngine(driverEngine, pgStore))
		bgWorker = engineworker.New(pgDB, matchingEventPublisher, nil, appLogger, engineworker.Config{})
		appLogger.Info("driver engine initialized", "postgres_enabled", true)
	}
	driverOptions = append(driverOptions, service.WithRouteClient(routeClientAdapter))
	driverOptions = append(driverOptions, service.WithDriverAssignmentNotifier(driverNotifier))
	driverSvc := service.NewDriverService(appLogger, geoRepo, producerAdapter, driverStatus, driverOptions...)
	if bgWorker != nil {
		go bgWorker.Start(ctx)
	}

	eventHandler := handler.NewEventHandler(driverSvc)
	matchingConsumerAdapter := eventinbound.NewMatchingAssignmentConsumerAdapter(eventHandler)
	driverActionConsumerAdapter := eventinbound.NewDriverActionConsumerAdapter(eventHandler)
	passengerCancelConsumerAdapter := eventinbound.NewPassengerCancelConsumerAdapter(eventHandler)

	event_busConsumer.Start(ctx, matchingConsumerAdapter.ConsumeEventBusMessage)
	actionConsumer.Start(ctx, driverActionConsumerAdapter.ConsumeEventBusMessage)
	passengerCancelConsumer.Start(ctx, passengerCancelConsumerAdapter.ConsumeEventBusMessage)

	if err := mqttClient.Connect(); err != nil {
		appLogger.Error("Failed to connect MQTT", "error", err)
		os.Exit(1)
	}

	appLogger.Info("Driver-service is running")
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	appLogger.Info("Shutdown signal received, exiting...", "signal", sig.String())
	cancel()

	mqttClient.Disconnect()
	_ = event_busConsumer.Close()
	_ = actionConsumer.Close()
	_ = passengerCancelConsumer.Close()
	_ = matchingEventPublisher.Close()
	_ = orderUpdatePublisher.Close()
	_ = orderCancelPublisher.Close()
	if pgDB != nil {
		_ = pgDB.Close()
	}
	_ = redisClient.Close()
}
