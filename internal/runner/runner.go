// Package runner abstracts "run a command on the Docker host / inside a container"
// so the fleet logic can be driven by real Docker or by an in-memory mock cluster.
package runner

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Result is the outcome of one command.
type Result struct {
	Stdout   string
	Stderr   string
	ExitCode int
	Duration time.Duration
}

// ExitError is returned when a command exits non-zero.
type ExitError struct {
	Cmd    string
	Result Result
}

func (e *ExitError) Error() string {
	msg := strings.TrimSpace(e.Result.Stderr)
	if msg == "" {
		msg = strings.TrimSpace(e.Result.Stdout)
	}
	return fmt.Sprintf("%s: exit %d: %s", e.Cmd, e.Result.ExitCode, msg)
}

// Runner executes commands. Both methods return a *ExitError for non-zero exits.
type Runner interface {
	// Docker runs `docker <args...>` on the host.
	Docker(ctx context.Context, args ...string) (Result, error)
	// Exec runs argv inside a running container (`docker exec`).
	Exec(ctx context.Context, container string, argv ...string) (Result, error)
}
