package socketstream

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/remotecommand"
)

type testExecutor struct {
	remotecommand.Executor
	stream func(context.Context, remotecommand.StreamOptions) error
}

func (e testExecutor) StreamWithContext(ctx context.Context, opts remotecommand.StreamOptions) error {
	return e.stream(ctx, opts)
}

func TestStreamStopsOnMalformedTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	executor := testExecutor{stream: func(ctx context.Context, opts remotecommand.StreamOptions) error {
		io.WriteString(opts.Stdout, "broken row\n")
		<-ctx.Done()
		return ctx.Err()
	}}
	sockets, err := Read(ctx, executor, nil)
	if len(sockets) != 0 || err == nil || !strings.Contains(err.Error(), "line 1") || ctx.Err() != nil {
		t.Fatalf("malformed stream: sockets=%v err=%v parent=%v", sockets, err, ctx.Err())
	}
}

func TestStreamDiscardsSnapshotOnCommandError(t *testing.T) {
	const table = "sl local_address rem_address st\n0: 0101000A:2384 0201000A:04D2 01 0 0 0 0 0 0\n"
	failure := errors.New("exit code 1")
	executor := testExecutor{stream: func(_ context.Context, opts remotecommand.StreamOptions) error {
		io.WriteString(opts.Stdout, table)
		io.WriteString(opts.Stderr, "cat failed"+strings.Repeat("x", 4096)+"discarded tail")
		return failure
	}}
	sockets, err := Read(t.Context(), executor, map[uint16]bool{9092: true})
	if len(sockets) != 0 || !errors.Is(err, failure) || !strings.Contains(err.Error(), "cat failed") || strings.Contains(err.Error(), "discarded tail") {
		t.Fatalf("failed command: sockets=%v err=%v", sockets, err)
	}
}
