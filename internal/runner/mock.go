package runner

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type mockNode struct {
	running    bool
	primary    bool
	lag        uint64 // replicas: bytes behind the primary
	detached   bool   // replica not streaming from the primary
	walCorrupt bool
}

// MockRunner is an in-memory PostgreSQL cluster that understands exactly the
// commands pgfleet issues. It lets the whole CLI be tested without Docker.
type MockRunner struct {
	Latency time.Duration // simulated cost of each command

	mu         sync.Mutex
	nodes      map[string]*mockNode
	backups    map[string]bool // path -> valid
	primaryLSN uint64
	calls      atomic.Int64
}

func NewMock(latency time.Duration) *MockRunner {
	return &MockRunner{
		Latency:    latency,
		nodes:      map[string]*mockNode{},
		backups:    map[string]bool{},
		primaryLSN: 0x3000060,
	}
}

func (m *MockRunner) AddNode(name string, primary bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodes[name] = &mockNode{running: true, primary: primary}
}
func (m *MockRunner) Calls() int64 { return m.calls.Load() }
func (m *MockRunner) with(name string, f func(*mockNode)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.nodes[name]; ok {
		f(n)
	}
}
func (m *MockRunner) Crash(name string)            { m.with(name, func(n *mockNode) { n.running = false }) }
func (m *MockRunner) Promote(name string)          { m.with(name, func(n *mockNode) { n.primary = true }) }
func (m *MockRunner) SetLag(name string, b uint64) { m.with(name, func(n *mockNode) { n.lag = b }) }
func (m *MockRunner) Detach(name string)           { m.with(name, func(n *mockNode) { n.detached = true }) }
func (m *MockRunner) CorruptWAL(name string)       { m.with(name, func(n *mockNode) { n.walCorrupt = true }) }
func (m *MockRunner) CorruptBackup(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.backups[path] = false
}
func (m *MockRunner) AdvanceWAL(b uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.primaryLSN += b
}

func (m *MockRunner) sleep(ctx context.Context) error {
	m.calls.Add(1)
	if m.Latency <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(m.Latency)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func fail(cmd string, code int, msg string) (Result, error) {
	r := Result{ExitCode: code, Stderr: msg}
	return r, &ExitError{Cmd: cmd, Result: r}
}

func flagVal(args []string, flag string) string {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}
