package grpcpkg

import (
	"context"
	"io"
	"log"

	pb "sip_server/pb"
)

func startAudioStream(ctx context.Context, client pb.AudioServiceClient, sendCh <-chan AudioFrame, recvCh chan<- AudioFrame) error {
	stream, err := client.StreamAudio(ctx)
	if err != nil {
		return err
	}
	log.Println("Audio stream started")

	// Sender
	go func() {
		for frame := range sendCh {
			err := stream.Send(&pb.AudioChunk{
				Data:       frame.Data,
				SampleRate: frame.SampleRate,
				Channels:   frame.Channels,
			})
			if err != nil {
				log.Printf("Audio send error: %v", err)
				return
			}
		}
	}()

	// Receiver
	go func() {
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				log.Println("Audio stream EOF")
				return
			}
			if err != nil {
				log.Printf("Audio recv error: %v", err)
				return
			}
			recvCh <- AudioFrame{
				Data:       resp.Data,
				SampleRate: resp.SampleRate,
				Channels:   resp.Channels,
			}
		}
	}()

	return nil
}
