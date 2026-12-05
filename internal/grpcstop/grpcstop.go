// Package grpcstop shuts a gRPC server down without letting a long-lived
// stream hold the process hostage.
package grpcstop

import (
	"time"

	"google.golang.org/grpc"
)

// Within stops gs gracefully: no new RPCs are accepted and in-flight ones get
// up to grace to finish. Whatever is still running after that, typically a
// server-streaming RPC such as telemetry that never ends by itself, is cut off
// by a hard Stop. Plain GracefulStop waits for streams forever, which is what
// made a SIGTERM hang while a dashboard was connected.
//
// It reports whether the graceful phase finished within grace.
func Within(gs *grpc.Server, grace time.Duration) (graceful bool) {
	done := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(done)
	}()
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		gs.Stop()
		<-done
		return false
	}
}
