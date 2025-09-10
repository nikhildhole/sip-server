package grpcpkg

import (
	"context"
	"log"

	pb "sip_server/pb"

	"google.golang.org/grpc"
)

type Client struct {
	conn        *grpc.ClientConn
	AudioClient pb.AudioServiceClient
	EventClient pb.EventServiceClient
}

func NewClient(addr string) (*Client, error) {
	conn, err := grpc.Dial(addr, grpc.WithInsecure())
	if err != nil {
		return nil, err
	}

	return &Client{
		conn:        conn,
		AudioClient: pb.NewAudioServiceClient(conn),
		EventClient: pb.NewEventServiceClient(conn),
	}, nil
}

func (c *Client) Close() {
	if err := c.conn.Close(); err != nil {
		log.Printf("Error closing connection: %v", err)
	}
}

func (c *Client) StartAudioStream(ctx context.Context, sendCh <-chan AudioFrame, recvCh chan<- AudioFrame) error {
	return startAudioStream(ctx, c.AudioClient, sendCh, recvCh)
}

func (c *Client) StartEventStream(ctx context.Context, sendCh <-chan EventMessage, recvCh chan<- EventMessage) error {
	return startEventStream(ctx, c.EventClient, sendCh, recvCh)
}
