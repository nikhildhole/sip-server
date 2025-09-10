package grpcpkg

import (
	"context"
	"io"
	"log"

	pb "sip_server/pb"
)

func startEventStream(ctx context.Context, client pb.EventServiceClient, sendCh <-chan EventMessage, recvCh chan<- EventMessage) error {
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		return err
	}
	log.Println("Event stream started")

	// Sender
	go func() {
		for ev := range sendCh {
			err := stream.Send(&pb.Event{
				Type: ev.Type,
				Data: ev.Data,
			})
			if err != nil {
				log.Printf("Event send error: %v", err)
				return
			}
		}
	}()

	// Receiver
	go func() {
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				log.Println("Event stream EOF")
				return
			}
			if err != nil {
				log.Printf("Event recv error: %v", err)
				return
			}
			recvCh <- EventMessage{
				Type: resp.Type,
				Data: resp.Data,
			}
		}
	}()

	return nil
}
