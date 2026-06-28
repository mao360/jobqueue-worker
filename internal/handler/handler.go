package handler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Progress func(percent int32, message string)

type Handler func(ctx context.Context, payload []byte, progress Progress) (output []byte, err error)

type Registry map[string]Handler

func Default() Registry {
	return Registry{
		"echo":  Echo,
		"sleep": Sleep,
		"hash":  Hash,
	}
}

func Echo(_ context.Context, payload []byte, progress Progress) ([]byte, error) {
	progress(100, "echoed")
	return payload, nil
}

func Hash(_ context.Context, payload []byte, progress Progress) ([]byte, error) {
	sum := sha256.Sum256(payload)
	progress(100, "hashed")
	return []byte(hex.EncodeToString(sum[:])), nil
}

func Sleep(ctx context.Context, payload []byte, progress Progress) ([]byte, error) {
	ms, err := strconv.Atoi(strings.TrimSpace(string(payload)))
	if err != nil {
		return nil, fmt.Errorf("sleep: bad payload %q, want milliseconds: %w", payload, err)
	}
	if ms < 0 {
		return nil, fmt.Errorf("sleep: negative duration %d", ms)
	}

	const steps = 10
	total := time.Duration(ms) * time.Millisecond
	tick := total / steps

	for i := 1; i <= steps; i++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(tick):
		}
		progress(int32(i*100/steps), "sleeping")
	}
	return []byte(fmt.Sprintf("slept %s", total)), nil
}