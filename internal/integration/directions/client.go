package directions

import (
	"context"
	"fmt"
	"time"

	directionspb "dift_backend_go/directions-service/proto/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client interface {
	CalculateRoute(ctx context.Context, origin, destination string, carType string) (distanceKm float64, durationSec int32, routeID string, err error)
	Close() error
}

type grpcClient struct {
	conn    *grpc.ClientConn
	client  directionspb.RoutingServiceClient
	timeout time.Duration
}

func NewClient(addr string) (Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		return nil, fmt.Errorf("dial directions-service: %w", err)
	}

	return &grpcClient{
		conn:    conn,
		client:  directionspb.NewRoutingServiceClient(conn),
		timeout: 3 * time.Second,
	}, nil
}

func (c *grpcClient) CalculateRoute(ctx context.Context, origin, destination string, carType string) (float64, int32, string, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.CalculateRoute(callCtx, &directionspb.RouteRequest{
		Origin:      origin,
		Destination: destination,
		CarType:     carType,
	})
	if err != nil {
		return 0, 0, "", err
	}

	return resp.GetDistance(), int32(resp.GetDuration()), resp.GetRouteId(), nil
}

func (c *grpcClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
