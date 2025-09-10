// SPDX-License-Identifier: MPL-2.0
// SPDX-FileCopyrightText: Copyright (c) 2024, Emir Aganovic
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	config "sip_server/configs"
	grpcpkg "sip_server/pkg/grpc"
	"time"

	"github.com/emiago/diago"
	"github.com/emiago/sipgo"
	"github.com/pre-history/diago/examples"
)

// Dial this app with
// gophone dial -media=audio "sip:123@127.0.0.1"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	examples.SetupLogger()

	err := start(ctx)
	if err != nil {
		slog.Error("PBX finished with error", "error", err)
	}
}

func start(ctx context.Context) error {
	// Setup our main transaction user
	ua, _ := sipgo.NewUA()
	tu := diago.NewDiago(ua)

	return tu.Serve(ctx, func(inDialog *diago.DialogServerSession) {
		slog.Info("New dialog request", "id", inDialog.ID)
		defer slog.Info("Dialog finished", "id", inDialog.ID)
		if err := Record(inDialog); err != nil {
			slog.Error("Record finished with error", "error", err)
		}
	})
}

func Record(inDialog *diago.DialogServerSession) error {
	inDialog.Trying()
	inDialog.Ringing()
	if err := inDialog.Answer(); err != nil {
		return err
	}
	fmt.Println("From User:", inDialog.FromUser())
	fmt.Println("To User:", inDialog.ToUser())

	// -------------------------------
	// Connect to gRPC server
	// -------------------------------
	client, err := grpcpkg.NewClient(config.DefaultGRPCAddr)
	if err != nil {
		return fmt.Errorf("failed to connect grpc: %w", err)
	}
	defer client.Close()

	ctx := context.Background()

	// Event channels
	eventSendCh := make(chan grpcpkg.EventMessage)
	eventRecvCh := make(chan grpcpkg.EventMessage)
	if err := client.StartEventStream(ctx, eventSendCh, eventRecvCh); err != nil {
		return fmt.Errorf("failed to start event stream: %w", err)
	}

	// Send initial START event
	eventSendCh <- grpcpkg.EventMessage{Type: "START", Data: "Dialog started"}

	// Print incoming events
	go func() {
		for ev := range eventRecvCh {
			fmt.Printf("[gRPC EVENT] %s: %s\n", ev.Type, ev.Data)
		}
	}()

	// Send random events every 5s
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		i := 0
		for range ticker.C {
			i++
			eventSendCh <- grpcpkg.EventMessage{
				Type: "RANDOM",
				Data: fmt.Sprintf("Random event #%d", i),
			}
		}
	}()

	// -------------------------------
	// Audio pipeline: SIP <-> gRPC
	// -------------------------------
	rec, err := inDialog.AudioStereoRecordingCreate(nil)
	if err != nil {
		return err
	}
	defer rec.Close()

	audioSendCh := make(chan grpcpkg.AudioFrame)
	audioRecvCh := make(chan grpcpkg.AudioFrame)
	if err := client.StartAudioStream(ctx, audioSendCh, audioRecvCh); err != nil {
		return fmt.Errorf("failed to start audio stream: %w", err)
	}

	// Goroutine: SIP → gRPC
	go func() {
		buf := make([]byte, 320)
		for {
			n, err := rec.AudioReader().Read(buf)
			if err == io.EOF {
				close(audioSendCh)
				return
			}
			if err != nil {
				slog.Error("SIP read error", "error", err)
				return
			}
			frame := grpcpkg.AudioFrame{
				Data:       buf[:n],
				SampleRate: int32(config.SampleRate),
				Channels:   int32(config.Channels),
			}
			audioSendCh <- frame
		}
	}()

	// Goroutine: gRPC → SIP
	go func() {
		for frame := range audioRecvCh {
			_, err := rec.AudioWriter().Write(frame.Data)
			if err != nil {
				slog.Error("SIP write error", "error", err)
				return
			}
		}
	}()

	// -------------------------------
	// Block until SIP call ends
	// -------------------------------
	// Just read from the audio reader until EOF
	buf := make([]byte, 320)
	for {
		_, err := rec.AudioReader().Read(buf)
		if err == io.EOF {
			// Call ended
			return nil
		}
		if err != nil {
			return err
		}
	}
}
