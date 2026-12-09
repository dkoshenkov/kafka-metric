package socketstream

import (
	"context"
	"fmt"
	"io"
	"strings"

	"k8s.io/client-go/tools/remotecommand"
)

// Read runs the executor and reads matching sockets from its TCP table output.
func Read(ctx context.Context, executor remotecommand.Executor, ports map[uint16]bool) ([]Socket, error) {
	ctx, cancel := context.WithCancel(ctx)
	reader, writer := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := runTCPCommand(ctx, executor, writer)
		writer.CloseWithError(err)
	}()

	sockets, err := parseSockets(reader, ports)
	reader.Close()
	cancel()
	<-done
	return sockets, err
}

func runTCPCommand(ctx context.Context, executor remotecommand.Executor, stdout io.Writer) error {
	var stderr execStderr
	err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: stdout, Stderr: &stderr})
	if err == nil {
		return nil
	}
	// On cancellation client-go may still be copying stderr.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("read TCP tables: %w", ctxErr)
	}
	if details := strings.TrimSpace(string(stderr)); details != "" {
		return fmt.Errorf("read TCP tables: %w (%s)", err, details)
	}
	return fmt.Errorf("read TCP tables: %w", err)
}

// Keep the first 4 KiB of a command diagnostic while allowing client-go to drain stderr.
type execStderr []byte

func (b *execStderr) Write(p []byte) (int, error) {
	const limit = 4096
	*b = append(*b, p[:min(len(p), limit-len(*b))]...)
	return len(p), nil
}
