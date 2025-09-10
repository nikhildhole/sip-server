// SPDX-License-Identifier: MPL-2.0
// SPDX-FileCopyrightText: Copyright (c) 2024, Emir Aganovic
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"

	"github.com/emiago/diago"
	"github.com/emiago/diago/media"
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

	// Ensure recordings directory exists
	if err := os.MkdirAll("./recordings", 0755); err != nil {
		return err
	}

	// Create wav file to store recording
	filename := "./recordings/diago_record_" + inDialog.InviteRequest.CallID().Value() + ".wav"
	slog.Info("Creating new recording", "filename", filename)
	wavFile, err := os.OpenFile(filename, os.O_RDWR|os.O_CREATE, 0755)
	if err != nil {
		return err
	}
	defer wavFile.Close()

	// Create recording audio pipeline
	rec, err := inDialog.AudioStereoRecordingCreate(wavFile)
	if err != nil {
		return err
	}
	defer func() {
		if err := rec.Close(); err != nil {
			slog.Error("Failed to close recording", "error", err)
		}
	}()

	_, err = media.Copy(rec.AudioReader(), rec.AudioWriter())
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
