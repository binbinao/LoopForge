package schedule

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"strconv"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

// PlanRunNotification is the event payload sent through the plan notifier
// seam after a ledger transition is durably persisted.
type PlanRunNotification struct {
	Ledger  domain.SchedulePlanRun
	Trigger string
	NodeID  string
	Result  string
	Error   string
}

// PlanRunNotifier dispatches schedule plan notifications. The default
// implementation enqueues rows consumed by the existing notification service;
// tests inject a fake notifier to observe triggers and simulate failures.
type PlanRunNotifier interface {
	NotifySchedulePlanRun(notification PlanRunNotification) error
}

type repoPlanNotifier struct {
	repo *repo.Store
}

func (n repoPlanNotifier) NotifySchedulePlanRun(event PlanRunNotification) error {
	if n.repo == nil {
		return nil
	}
	return n.repo.EnqueueSchedulePlanRunNotification(
		event.Ledger, event.Trigger, event.NodeID, 0, 0, event.Result, event.Error,
	)
}

func (p *PlanService) notifyPlanRun(ledger domain.SchedulePlanRun, trigger, nodeID, result, errText string) {
	if p.notifier == nil || trigger == "" {
		return
	}
	err := p.notifier.NotifySchedulePlanRun(PlanRunNotification{
		Ledger: ledger, Trigger: trigger, NodeID: nodeID,
		Result: domain.NotificationText(result, 500),
		Error:  domain.NotificationText(errText, 600),
	})
	if err != nil {
		// Notification delivery is best-effort and must never block or revert
		// scheduler state transitions.
		log.Printf("schedule plan %s notification %s: %v", ledger.ID, trigger, err)
	}
}

func schedulePlanEventID(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func (p *PlanService) recordPlanEvent(event domain.SchedulePlanEvent) {
	if p.repo == nil {
		return
	}
	if event.ID == "" {
		event.ID = domain.NewTraceID()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = p.now().UTC()
	}
	event.Timestamp = event.Timestamp.UTC()
	event.Message = domain.NotificationText(event.Message, 500)
	if len(event.Attributes) > 0 {
		sanitized := make(map[string]string, len(event.Attributes))
		for k, v := range event.Attributes {
			sanitized[k] = domain.NotificationText(v, 200)
		}
		event.Attributes = sanitized
	}
	if _, err := p.repo.RecordSchedulePlanEvent(event); err != nil {
		log.Printf("schedule plan event %s (%s): %v", event.Type, event.PlanRunID, err)
	}
}

func schedulePlanTraceID(ledger domain.SchedulePlanRun, run domain.Run) string {
	if trace := trimSpace(ledger.TraceID); trace != "" {
		return trace
	}
	if trace := trimSpace(run.ExecutionContext.TraceID); trace != "" {
		return trace
	}
	return ""
}

func trimSpace(value string) string {
	for len(value) > 0 && (value[0] == ' ' || value[0] == '\t' || value[0] == '\n' || value[0] == '\r') {
		value = value[1:]
	}
	for len(value) > 0 {
		c := value[len(value)-1]
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			break
		}
		value = value[:len(value)-1]
	}
	return value
}

func ledgerEventBase(ledger domain.SchedulePlanRun, run domain.Run) domain.SchedulePlanEvent {
	trace := schedulePlanTraceID(ledger, run)
	return domain.SchedulePlanEvent{
		PlanID: ledger.PlanID, PlanRunID: ledger.ID, ProjectID: ledger.ProjectID,
		RunID: ledger.RunID, TraceID: trace,
		Attributes: map[string]string{
			"planId":    ledger.PlanID,
			"planRunId": ledger.ID,
			"runId":     ledger.RunID,
			"traceId":   trace,
		},
	}
}

func (p *PlanService) recordTickEvent(started time.Time, result PlanTickResult, tickErr error, traceID string) {
	finished := p.now().UTC()
	durationMs := finished.Sub(started).Milliseconds()
	if durationMs < 0 {
		durationMs = 0
	}
	event := domain.SchedulePlanEvent{
		ID:          domain.NewTraceID(),
		TraceID:     traceID,
		Type:        domain.SchedulePlanEventTickCompleted,
		Phase:       "scheduler",
		DurationMs:  durationMs,
		MetricName:  domain.SchedulePlanMetricTickDurationMs,
		MetricValue: float64(durationMs),
		MetricUnit:  "ms",
		Message:     fmt.Sprintf("scheduler tick completed: triggered=%d queued=%d skipped=%d recovered=%d failed=%d", result.Triggered, result.Queued, result.Skipped, result.Recovered, result.Failed),
		Attributes: map[string]string{
			"triggered": strconv.Itoa(result.Triggered),
			"queued":    strconv.Itoa(result.Queued),
			"skipped":   strconv.Itoa(result.Skipped),
			"recovered": strconv.Itoa(result.Recovered),
			"failed":    strconv.Itoa(result.Failed),
			"instance":  p.instanceID,
		},
		Timestamp: finished,
	}
	if tickErr != nil {
		event.Phase = "error"
		event.Message = "scheduler tick failed: " + tickErr.Error()
		event.Attributes["error"] = tickErr.Error()
	}
	p.recordPlanEvent(event)
}

func (p *PlanService) recordLeaseContention(ledger domain.SchedulePlanRun, reason string) {
	event := ledgerEventBase(ledger, domain.Run{})
	event.ID = domain.NewTraceID()
	event.Type = domain.SchedulePlanEventLeaseContended
	event.Phase = "lease"
	event.MetricName = domain.SchedulePlanMetricLeaseContention
	event.MetricValue = 1
	event.MetricUnit = "count"
	event.Message = fmt.Sprintf("plan run lease held by another scheduler: %s", reason)
	event.Attributes["reason"] = reason
	event.Attributes["owner"] = ledger.LeaseOwner
	event.Attributes["instance"] = p.instanceID
	p.recordPlanEvent(event)
}

func (p *PlanService) recordRunQueued(ledger domain.SchedulePlanRun) {
	event := ledgerEventBase(ledger, domain.Run{})
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunQueued, ledger.ID, strconv.Itoa(ledger.Revision))
	event.Type = domain.SchedulePlanEventRunQueued
	event.Phase = "queue"
	event.MetricName = domain.SchedulePlanMetricRunsQueued
	event.MetricValue = 1
	event.MetricUnit = "count"
	event.Message = "plan run queued: " + ledger.QueueReason
	event.Attributes["reason"] = ledger.QueueReason
	event.Attributes["queueReason"] = ledger.QueueReason
	event.Attributes["status"] = ledger.Status
	event.Timestamp = ledger.CreatedAt
	p.recordPlanEvent(event)
}

func (p *PlanService) recordRunSkipped(ledger domain.SchedulePlanRun) {
	event := ledgerEventBase(ledger, domain.Run{})
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunSkipped, ledger.ID, strconv.Itoa(ledger.Revision))
	event.Type = domain.SchedulePlanEventRunSkipped
	event.Phase = "queue"
	event.MetricName = domain.SchedulePlanMetricRunsSkipped
	event.MetricValue = 1
	event.MetricUnit = "count"
	event.Message = "plan run skipped: " + ledger.SkipReason
	event.Attributes["reason"] = ledger.SkipReason
	event.Attributes["skipReason"] = ledger.SkipReason
	event.Attributes["queueReason"] = ledger.QueueReason
	event.Attributes["status"] = ledger.Status
	event.Timestamp = ledger.CreatedAt
	p.recordPlanEvent(event)
}

// recordRunQueueLatency records how long a plan run waited from queue entry
// (or creation for a directly claimed row) until it was claimed and started.
func (p *PlanService) recordRunQueueLatency(ledger domain.SchedulePlanRun, run domain.Run) {
	if ledger.StartedAt == nil || ledger.StartedAt.IsZero() {
		return
	}
	started := ledger.StartedAt.UTC()
	base := ledger.CreatedAt.UTC()
	basis := "created"
	if ledger.QueuedAt != nil && !ledger.QueuedAt.IsZero() {
		base = ledger.QueuedAt.UTC()
		basis = "queued"
	}
	if base.IsZero() {
		base = started
	}
	latency := started.Sub(base).Milliseconds()
	if latency < 0 {
		latency = 0
	}
	event := ledgerEventBase(ledger, run)
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunQueueLatency, ledger.ID, strconv.Itoa(ledger.Revision))
	event.Type = domain.SchedulePlanEventRunQueueLatency
	event.Phase = "queue"
	event.DurationMs = latency
	event.MetricName = domain.SchedulePlanMetricQueueLatencyMs
	event.MetricValue = float64(latency)
	event.MetricUnit = domain.SchedulePlanMetricUnitMilliseconds
	event.Message = fmt.Sprintf("plan run queue latency %dms (from %s)", latency, basis)
	event.Timestamp = started
	event.Attributes["queueLatencyMs"] = strconv.FormatInt(latency, 10)
	event.Attributes["latencyFrom"] = basis
	event.Attributes["status"] = ledger.Status
	if ledger.TriggerOrigin != "" {
		event.Attributes["triggerOrigin"] = ledger.TriggerOrigin
	}
	if ledger.QueueReason != "" {
		event.Attributes["queueReason"] = ledger.QueueReason
		event.Attributes["reason"] = ledger.QueueReason
	}
	if ledger.SkipReason != "" {
		event.Attributes["skipReason"] = ledger.SkipReason
		if _, ok := event.Attributes["reason"]; !ok {
			event.Attributes["reason"] = ledger.SkipReason
		}
	}
	p.recordPlanEvent(event)
}

// recordRunStarted emits the scheduler-wide triggered counter metric when a
// ledger is claimed and starts executing.
func (p *PlanService) recordRunStarted(ledger domain.SchedulePlanRun, run domain.Run) {
	if ledger.StartedAt == nil || ledger.StartedAt.IsZero() {
		return
	}
	started := ledger.StartedAt.UTC()
	event := ledgerEventBase(ledger, run)
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunStarted, ledger.ID, strconv.Itoa(ledger.Revision))
	event.Type = domain.SchedulePlanEventRunStarted
	event.Phase = "queue"
	event.MetricName = domain.SchedulePlanMetricRunsTriggered
	event.MetricValue = 1
	event.MetricUnit = domain.SchedulePlanMetricUnitCount
	event.Message = "plan run started"
	event.Timestamp = started
	event.Attributes["status"] = ledger.Status
	if ledger.TriggerOrigin != "" {
		event.Attributes["triggerOrigin"] = ledger.TriggerOrigin
	}
	if ledger.QueueReason != "" {
		event.Attributes["queueReason"] = ledger.QueueReason
	}
	p.recordPlanEvent(event)
}

func (p *PlanService) recordRunRecovered(ledger domain.SchedulePlanRun, reason string) {
	event := ledgerEventBase(ledger, domain.Run{})
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunRecovered, ledger.ID, strconv.Itoa(ledger.Revision), reason)
	event.Type = domain.SchedulePlanEventRunRecovered
	event.Phase = "recovery"
	event.MetricName = domain.SchedulePlanMetricRunsRecovered
	event.MetricValue = 1
	event.MetricUnit = "count"
	event.Message = "plan run recovered: " + reason
	event.Attributes["reason"] = reason
	event.Attributes["status"] = ledger.Status
	p.recordPlanEvent(event)
}

func (p *PlanService) recordTransition(prev, updated domain.SchedulePlanRun, run domain.Run, reason string) {
	if prev.Status == updated.Status {
		return
	}
	event := ledgerEventBase(updated, run)
	event.ID = schedulePlanEventID(domain.SchedulePlanEventRunTransitioned, updated.ID, strconv.Itoa(updated.Revision), prev.Status, updated.Status)
	event.Type = domain.SchedulePlanEventRunTransitioned
	event.Phase = "transition"
	event.MetricName = domain.SchedulePlanMetricStateTransitions
	event.MetricValue = 1
	event.MetricUnit = "count"
	event.Message = fmt.Sprintf("plan run status changed from %s to %s", prev.Status, updated.Status)
	event.Attributes["from"] = prev.Status
	event.Attributes["to"] = updated.Status
	event.Attributes["status"] = updated.Status
	if reason != "" {
		event.Attributes["reason"] = reason
	}
	if updated.RootCauseNodeID != "" {
		event.NodeID = updated.RootCauseNodeID
		event.Attributes["nodeId"] = updated.RootCauseNodeID
	}
	if updated.Error != "" {
		event.Attributes["error"] = domain.NotificationText(updated.Error, 300)
	}
	if updated.Status == "failed" && reason == "materialization_failed" {
		event.Type = domain.SchedulePlanEventMaterializeFailed
	}
	p.recordPlanEvent(event)
}

func (p *PlanService) recordRunDurations(ledger domain.SchedulePlanRun, run domain.Run) {
	if len(run.Nodes) == 0 {
		return
	}
	nodeIDs := make([]string, 0, len(run.Nodes))
	for id := range run.Nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	nodeDefs := make(map[string]domain.WorkflowNode, len(run.WorkflowSnapshot.Nodes))
	for _, node := range run.WorkflowSnapshot.Nodes {
		nodeDefs[node.ID] = node
	}
	for _, nodeID := range nodeIDs {
		node := run.Nodes[nodeID]
		if node == nil || node.StartedAt.IsZero() || node.FinishedAt.IsZero() || node.FinishedAt.Before(node.StartedAt) {
			continue
		}
		duration := node.FinishedAt.Sub(node.StartedAt).Milliseconds()
		if duration < 0 {
			duration = 0
		}
		def := nodeDefs[nodeID]
		event := ledgerEventBase(ledger, run)
		event.ID = schedulePlanEventID(domain.SchedulePlanEventNodeDuration, ledger.ID, nodeID, node.StartedAt.UTC().Format(time.RFC3339Nano), node.FinishedAt.UTC().Format(time.RFC3339Nano))
		event.Type = domain.SchedulePlanEventNodeDuration
		event.Phase = "node"
		event.NodeID = nodeID
		event.DurationMs = duration
		event.MetricName = domain.SchedulePlanMetricNodeDurationMs
		event.MetricValue = float64(duration)
		event.MetricUnit = "ms"
		event.Timestamp = node.FinishedAt.UTC()
		event.Message = fmt.Sprintf("node %s completed in %dms", nodeID, duration)
		event.Attributes["nodeId"] = nodeID
		event.Attributes["nodeName"] = nodeDefsName(def, nodeID)
		event.Attributes["nodeType"] = def.Type
		event.Attributes["status"] = node.Status
		if node.Model != "" {
			event.Attributes["model"] = node.Model
		}
		if node.Provider != "" {
			event.Attributes["provider"] = node.Provider
		}
		p.recordPlanEvent(event)
	}
}

func nodeDefsName(def domain.WorkflowNode, fallback string) string {
	if def.Name != "" {
		return def.Name
	}
	return fallback
}

func waitingApprovalNodeID(run domain.Run) string {
	nodeIDs := make([]string, 0, len(run.Nodes))
	for id := range run.Nodes {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)
	for _, id := range nodeIDs {
		if node := run.Nodes[id]; node != nil && node.Status == "waiting_approval" {
			return id
		}
	}
	return ""
}

func (p *PlanService) recordApprovalWait(prev, updated domain.SchedulePlanRun, run domain.Run) time.Time {
	now := p.now().UTC()
	if prev.Status == "waiting_approval" && updated.Status != "waiting_approval" {
		started := prev.UpdatedAt
		if started.IsZero() {
			started = now
		}
		duration := now.Sub(started).Milliseconds()
		if duration < 0 {
			duration = 0
		}
		event := ledgerEventBase(updated, run)
		event.ID = schedulePlanEventID(domain.SchedulePlanEventApprovalWaitEnded, updated.ID, strconv.Itoa(updated.Revision))
		event.Type = domain.SchedulePlanEventApprovalWaitEnded
		event.Phase = "approval"
		event.NodeID = waitingApprovalNodeID(run)
		if event.NodeID == "" {
			event.NodeID = updated.RootCauseNodeID
		}
		event.DurationMs = duration
		event.MetricName = domain.SchedulePlanMetricApprovalWaitMs
		event.MetricValue = float64(duration)
		event.MetricUnit = "ms"
		event.Message = fmt.Sprintf("approval wait ended after %dms", duration)
		event.Attributes["from"] = prev.Status
		event.Attributes["to"] = updated.Status
		if event.NodeID != "" {
			event.Attributes["nodeId"] = event.NodeID
		}
		p.recordPlanEvent(event)
	}
	if prev.Status != "waiting_approval" && updated.Status == "waiting_approval" {
		event := ledgerEventBase(updated, run)
		event.ID = schedulePlanEventID(domain.SchedulePlanEventApprovalWaitStarted, updated.ID, strconv.Itoa(updated.Revision))
		event.Type = domain.SchedulePlanEventApprovalWaitStarted
		event.Phase = "approval"
		event.NodeID = waitingApprovalNodeID(run)
		event.Message = "approval wait started"
		event.Attributes["status"] = updated.Status
		if event.NodeID != "" {
			event.Attributes["nodeId"] = event.NodeID
		}
		event.Timestamp = now
		p.recordPlanEvent(event)
		return now
	}
	return time.Time{}
}

func notificationTriggerForStatus(status string) string {
	switch status {
	case "succeeded":
		return "succeeded"
	case "failed":
		return "failed"
	case "cancelled":
		return "cancelled"
	case "waiting_approval":
		return "waiting"
	default:
		return ""
	}
}

// observeLedgerChange records usage, durations, approval waits, the state
// transition event, and dispatches any notification for a ledger update.
// Errors from recording or notifications are logged and never returned so the
// already durable scheduler transition stands.
func (p *PlanService) observeLedgerChange(prev, updated domain.SchedulePlanRun, run domain.Run, reason string) domain.SchedulePlanRun {
	traceID := schedulePlanTraceID(updated, run)
	if updated.RunID != "" {
		if run.ID != "" {
			usage, nodeUsage := domain.SchedulePlanRunUsageFromRun(run)
			if recorded, _, err := p.repo.RecordSchedulePlanRunUsage(updated.ID, usage, nodeUsage, traceID); err == nil {
				updated = recorded
			}
			p.recordRunDurations(updated, run)
		}
	}
	if updated.StartedAt != nil && !updated.StartedAt.IsZero() && (prev.StartedAt == nil || prev.StartedAt.IsZero()) {
		p.recordRunQueueLatency(updated, run)
		p.recordRunStarted(updated, run)
	}
	if prev.Status != updated.Status {
		p.recordApprovalWait(prev, updated, run)
		p.recordTransition(prev, updated, run, reason)
		if trigger := notificationTriggerForStatus(updated.Status); trigger != "" {
			nodeID := updated.RootCauseNodeID
			if updated.Status == "waiting_approval" {
				nodeID = waitingApprovalNodeID(run)
			}
			result := updated.Status
			p.notifyPlanRun(updated, trigger, nodeID, result, updated.Error)
		}
	}
	return updated
}
