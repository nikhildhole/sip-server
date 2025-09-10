package grpcpkg

// AudioFrame represents raw PCM audio data.
type AudioFrame struct {
	Data       []byte
	SampleRate int32
	Channels   int32
}

// EventMessage represents a client event.
type EventMessage struct {
	Type string
	Data string
}
