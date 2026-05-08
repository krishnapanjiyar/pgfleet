package fleet

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/krishnapanjiyar/pgfleet/internal/pg"
	"github.com/krishnapanjiyar/pgfleet/internal/pool"
	"github.com/krishnapanjiyar/pgfleet/internal/runner"
)

// Check is the result of one verification step on one node.
type Check struct {
	Node      string  `json:"node"`
	Name      string  `json:"check"`
	OK        bool    `json:"ok"`
	Detail    string  `json:"detail,omitempty"`
	LatencyMS float64 `json:"latency_ms"`
}

// Report is what every command returns (and what --json prints).
type Report struct {
	Command   string  `json:"command"`
	OK        bool    `json:"ok"`
	Checks    []Check `json:"checks"`
	ElapsedMS float64 `json:"elapsed_ms"`
	Snapshot  string  `json:"snapshot,omitempty"`  // backup
	Candidate string  `json:"candidate,omitempty"` // failover-check: best promotion target
}

// Fleet binds a config to a runner.
type Fleet struct {
	Cfg          *Config
	R            runner.Runner
	Workers      int
	Log          *slog.Logger
	Now          func() time.Time
	PollInterval time.Duration
	ReadyTimeout time.Duration
}

func New(cfg *Config, r runner.Runner, workers int, log *slog.Logger) *Fleet {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}
	return &Fleet{Cfg: cfg, R: r, Workers: workers, Log: log, Now: time.Now,
		PollInterval: 500 * time.Millisecond, ReadyTimeout: 60 * time.Second}
}

// check times fn, records the outcome and emits one structured log line.
func (f *Fleet) check(node, name string, fn func() (string, error)) Check {
	start := time.Now()
	detail, err := fn()
	c := Check{Node: node, Name: name, OK: err == nil, Detail: detail,
		LatencyMS: float64(time.Since(start).Microseconds()) / 1000}
	if err != nil {
		c.Detail = err.Error()
	}
	lvl := slog.LevelInfo
	if !c.OK {
		lvl = slog.LevelWarn
	}
	f.Log.Log(context.Background(), lvl, "check", "node", node, "check", name, "ok", c.OK,
		"latency_ms", c.LatencyMS, "detail", c.Detail)
	return c
}

func (f *Fleet) finish(cmd string, start time.Time, checks []Check) *Report {
	r := &Report{Command: cmd, OK: true, Checks: checks, ElapsedMS: float64(time.Since(start).Microseconds()) / 1000}
	for _, c := range checks {
		if !c.OK {
			r.OK = false
		}
	}
	f.Log.Info("command_done", "command", cmd, "ok", r.OK, "elapsed_ms", r.ElapsedMS, "checks", len(checks))
	return r
}

func (f *Fleet) sql(ctx context.Context, node, q string) (string, error) {
	res, err := f.R.Exec(ctx, node, "psql", "-U", "postgres", "-tAq", "-c", q)
	return strings.TrimSpace(res.Stdout), err
}

func (f *Fleet) waitReady(ctx context.Context, node string) error {
	deadline := time.Now().Add(f.ReadyTimeout)
	for {
		if _, err := f.R.Exec(ctx, node, "pg_isready", "-U", "postgres"); err == nil {
			return nil
		} else if time.Now().After(deadline) {
			return fmt.Errorf("not ready after %s: %w", f.ReadyTimeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(f.PollInterval):
		}
	}
}
