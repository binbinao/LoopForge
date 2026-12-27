package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"agentflow/internal/domain"
)

// ErrNodeTimeout marks a node execution whose deadline elapsed. Retryable like
// any other execution failure, but recorded as a timeout in attempt history.
var ErrNodeTimeout = errors.New("节点执行超时")

type nodeTimeoutKey struct{}

type nodeTimeoutState struct {
	nodeID   string
	timeout  time.Duration
	deadline time.Time
	timedOut atomic.Bool

	mu      sync.Mutex
	onFired func()
}

func nodeExecutionTimeout(node domain.WorkflowNode) time.Duration {
	if node.Type == "approval" {
		return 0
	}
	if node.TimeoutSeconds > 0 {
		return time.Duration(node.TimeoutSeconds) * time.Second
	}
	if node.TimeoutMinutes > 0 {
		return time.Duration(node.TimeoutMinutes) * time.Minute
	}
	return 0
}

func nodeTimeoutFromContext(ctx context.Context) *nodeTimeoutState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(nodeTimeoutKey{}).(*nodeTimeoutState)
	return state
}

func nodeTimeoutError(ctx context.Context) error {
	state := nodeTimeoutFromContext(ctx)
	if state == nil || !state.timedOut.Load() {
		return nil
	}
	return fmt.Errorf("%w: 节点 %s 执行超过 %s", ErrNodeTimeout, state.nodeID, state.timeout)
}

func (s *nodeTimeoutState) setOnFired(fn func()) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onFired = fn
	fired := s.timedOut.Load()
	s.mu.Unlock()
	if fired {
		fn()
	}
}

func (s *nodeTimeoutState) trigger(cancel context.CancelFunc) {
	if s == nil || !s.timedOut.CompareAndSwap(false, true) {
		return
	}
	cancel()
	s.mu.Lock()
	fn := s.onFired
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// withNodeTimeout derives the node execution context, enforces the node's
// configured timeout against the engine clock, and carries timeout state so
// callers can distinguish a node deadline from a run pause or cancellation.
func (e *Engine) withNodeTimeout(parent context.Context, node domain.WorkflowNode) (context.Context, context.CancelFunc, *nodeTimeoutState) {
	baseCtx, cancel := context.WithCancel(parent)
	timeout := nodeExecutionTimeout(node)
	if timeout <= 0 {
		return baseCtx, cancel, nil
	}
	state := &nodeTimeoutState{
		nodeID:   node.ID,
		timeout:  timeout,
		deadline: e.clockNow().Add(timeout),
	}
	ctx := context.WithValue(baseCtx, nodeTimeoutKey{}, state)
	go func() {
		if e.hasCustomClock() {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-baseCtx.Done():
					return
				case <-ticker.C:
					if !e.clockNow().Before(state.deadline) {
						state.trigger(cancel)
						return
					}
				}
			}
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-baseCtx.Done():
			return
		case <-timer.C:
			state.trigger(cancel)
		}
	}()
	return ctx, cancel, state
}

func recordNodeAttempt(nr *domain.NodeRun, attempt int, status string, err error, timeout bool, startedAt, finishedAt time.Time) {
	if nr == nil || attempt <= 0 {
		return
	}
	entry := domain.NodeAttemptResult{
		Attempt:    attempt,
		Status:     status,
		Timeout:    timeout,
		StartedAt:  startedAt,
		FinishedAt: finishedAt,
	}
	if err != nil {
		entry.Error = err.Error()
	}
	for i := range nr.Attempts {
		if nr.Attempts[i].Attempt == attempt {
			nr.Attempts[i] = entry
			return
		}
	}
	nr.Attempts = append(nr.Attempts, entry)
}

func recordNodeAttemptAt(nr *domain.NodeRun, attempt int, status string, err error, timeout bool, finishedAt time.Time) {
	if nr == nil {
		return
	}
	startedAt := nr.StartedAt
	if startedAt.IsZero() {
		startedAt = finishedAt
	}
	recordNodeAttempt(nr, attempt, status, err, timeout, startedAt, finishedAt)
}

func nodeMaxAttempts(node domain.WorkflowNode) int {
	return max(1, node.MaxAttempts)
}

func nodeRetryBackoff(node domain.WorkflowNode, failedAttempt int) time.Duration {
	if node.RetryBackoffSeconds <= 0 || failedAttempt <= 0 {
		return 0
	}
	shift := failedAttempt - 1
	if shift > 10 {
		shift = 10
	}
	return time.Duration(node.RetryBackoffSeconds) * time.Second * time.Duration(1<<shift)
}

func nextRetryAt(wf domain.WorkflowDefinition, r domain.Run) (time.Time, bool) {
	var next time.Time
	for _, node := range wf.Nodes {
		nr := r.Nodes[node.ID]
		if nr == nil || nr.Status != "retrying" {
			continue
		}
		if next.IsZero() || (!nr.RetryBackoffUntil.IsZero() && nr.RetryBackoffUntil.Before(next)) {
			next = nr.RetryBackoffUntil
		}
	}
	return next, !next.IsZero()
}

func (e *Engine) promoteDueRetries(runID string, generation int, wf domain.WorkflowDefinition) (bool, time.Time) {
	current, ok := e.repo.RunState(runID)
	if !ok {
		return false, time.Time{}
	}
	hasRetrying := false
	for _, node := range wf.Nodes {
		if nr := current.Nodes[node.ID]; nr != nil && nr.Status == "retrying" {
			hasRetrying = true
			break
		}
	}
	if !hasRetrying {
		// Avoid bumping the run revision on every scheduler tick when no node is
		// in retry backoff; ParkRunForApproval compares the revision it read.
		return false, time.Time{}
	}
	var due time.Time
	var next time.Time
	now := e.clockNow()
	for _, node := range wf.Nodes {
		nr := current.Nodes[node.ID]
		if nr == nil || nr.Status != "retrying" {
			continue
		}
		if nr.RetryBackoffUntil.IsZero() || !now.Before(nr.RetryBackoffUntil) {
			due = now
			break
		}
		if next.IsZero() || nr.RetryBackoffUntil.Before(next) {
			next = nr.RetryBackoffUntil
		}
	}
	if due.IsZero() {
		// Reading and rewriting the run here bumps its revision even when no
		// retry is due, which would make the following ParkRunForApproval lose
		// its optimistic revision guard forever.
		return false, next
	}
	changed := false
	_ = e.updateRunAt(runID, false, func(r *domain.Run) {
		if r.Generation != generation || !e.ownsRun(*r) || domain.TerminalRunStatus(r.Status) {
			return
		}
		now := e.clockNow()
		for _, node := range wf.Nodes {
			nr := r.Nodes[node.ID]
			if nr == nil || nr.Status != "retrying" {
				continue
			}
			if nr.RetryBackoffUntil.IsZero() || !now.Before(nr.RetryBackoffUntil) {
				nr.Status = "pending"
				nr.RetryBackoffUntil = time.Time{}
				nr.Activity = ""
				e.event(r, node.ID, "node.retry.start", "退避结束，开始重试")
				changed = true
				continue
			}
			if next.IsZero() || nr.RetryBackoffUntil.Before(next) {
				next = nr.RetryBackoffUntil
			}
		}
	})
	return changed, next
}

func (e *Engine) failPlanTimeout(runID string, generation int, msg string) {
	current, ok := e.repo.RunProgress(runID)
	if ok {
		for _, nr := range current.Nodes {
			if nr != nil && nr.ChildRunID != "" {
				_ = e.Cancel(nr.ChildRunID)
			}
		}
	}
	e.cancelRunnerTasksForRun(runID)
	now := e.clockNow()
	_ = e.updateRunAt(runID, false, func(r *domain.Run) {
		if r.Generation != generation || !e.ownsRun(*r) || domain.TerminalRunStatus(r.Status) {
			return
		}
		for _, node := range workflowForRun(e.repo, *r).Nodes {
			nr := r.Nodes[node.ID]
			if nr == nil {
				continue
			}
			switch nr.Status {
			case "running", "pending_input", "retrying", "waiting_approval", "pending":
				if nr.Status == "running" {
					recordNodeAttemptAt(nr, nr.Attempt, "timeout", ErrNodeTimeout, true, now)
				}
				nr.Status = "failed"
				nr.Error = msg
				nr.RetryBackoffUntil = time.Time{}
				nr.FinishedAt = now
				nr.Activity = ""
				e.event(r, node.ID, "node.failed", msg)
			}
		}
	})
	e.finishAtReason(runID, generation, "failed", msg, finishFailedNode)
}
