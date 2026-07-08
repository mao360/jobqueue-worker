package handler_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mao360/jobqueue-worker/internal/handler"
)

// progressRecorder собирает вызовы progress-колбэка. Хэндлеры зовут его
// синхронно, поэтому mutex не нужен.
type progressRecorder struct {
	percents []int32
	messages []string
}

func (r *progressRecorder) fn() handler.Progress {
	return func(percent int32, message string) {
		r.percents = append(r.percents, percent)
		r.messages = append(r.messages, message)
	}
}

func TestEcho(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "plain text", payload: []byte("hello")},
		{name: "empty payload", payload: nil},
		{name: "binary payload", payload: []byte{0x00, 0xff, 0x01, 0xfe, 0x80}},
		{name: "large payload", payload: bytes.Repeat([]byte{0xab}, 1<<16)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &progressRecorder{}

			out, err := handler.Echo(context.Background(), tt.payload, rec.fn())

			require.NoError(t, err)
			require.Equal(t, tt.payload, out)
			require.Equal(t, []int32{100}, rec.percents)
		})
	}
}

func TestHash(t *testing.T) {
	t.Parallel()
	
	tests := []struct {
		name    string
		payload []byte
		want    string
	}{
		{name: "empty", payload: nil, want: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{name: "hello", payload: []byte("hello"), want: "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"},
		{name: "abc", payload: []byte("abc"), want: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &progressRecorder{}

			out, err := handler.Hash(context.Background(), tt.payload, rec.fn())

			require.NoError(t, err)
			require.Equal(t, tt.want, string(out))
			require.Equal(t, []int32{100}, rec.percents)
		})
	}
}

func TestSleep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		payload      []byte
		wantErr      bool
		wantOutput   []byte
		wantPercents []int32
	}{
		{name: "bad payload", payload: []byte("not-a-number"), wantErr: true},
		{name: "negative", payload: []byte("-5"), wantErr: true},
		{
			name:         "happy 50ms",
			payload:      []byte("50"),
			wantOutput:   []byte("slept 50ms"),
			wantPercents: []int32{10, 20, 30, 40, 50, 60, 70, 80, 90, 100},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &progressRecorder{}

			out, err := handler.Sleep(context.Background(), tt.payload, rec.fn())

			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantOutput, out)
			require.Equal(t, tt.wantPercents, rec.percents)
		})
	}
}

func TestSleep_ContextCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	_, err := handler.Sleep(ctx, []byte("10000"), func(int32, string) {})

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestDefault_RegistryComplete(t *testing.T) {
	t.Parallel()
	
	reg := handler.Default()

	names := make([]string, 0, len(reg))
	for name := range reg {
		names = append(names, name)
	}

	require.ElementsMatch(t, []string{"echo", "sleep", "hash"}, names)
}