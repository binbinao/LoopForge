package domain

import "time"

// Schedule plan observability event types cover scheduler ticks, lease
// contention, queue/skip decisions, transitions, node duration, approval
// waits and recovery. Metrics ride on the same durable event row so queries
// can correlate a counter or duration with its trace context.
const (
	SchedulePlanEventTickCompleted       = "scheduler.tick.completed"
	SchedulePlanEventLeaseContended      = "scheduler.lease.contended"
	SchedulePlanEventRunQueued           = "plan.run.queued"
	SchedulePlanEventRunSkipped          = "plan.run.skipped"
	SchedulePlanEventRunRecovered        = "plan.run.recovered"
	SchedulePlanEventRunStarted          = "plan.run.started"
	SchedulePlanEventRunQueueLatency     = "plan.run.queue_latency"
	SchedulePlanEventRunTransitioned     = "plan.run.transitioned"
	SchedulePlanEventMaterializeFailed   = "plan.run.materialization_failed"
	SchedulePlanEventNodeDuration        = "plan.node.duration"
	SchedulePlanEventApprovalWaitStarted = "plan.approval.wait.started"
	SchedulePlanEventApprovalWaitEnded   = "plan.approval.wait.ended"

	SchedulePlanMetricTickDurationMs   = "scheduler.tick.duration_ms"
	SchedulePlanMetricLeaseContention  = "scheduler.lease_contention"
	SchedulePlanMetricRunsQueued       = "scheduler.runs.queued"
	SchedulePlanMetricRunsSkipped      = "scheduler.runs.skipped"
	SchedulePlanMetricRunsRecovered    = "scheduler.runs.recovered"
	SchedulePlanMetricRunsTriggered    = "scheduler.runs.triggered"
	SchedulePlanMetricQueueLatencyMs   = "plan.queue.latency_ms"
	SchedulePlanMetricStateTransitions = "plan.run.transitions"
	SchedulePlanMetricNodeDurationMs   = "plan.node.duration_ms"
	SchedulePlanMetricApprovalWaitMs   = "plan.approval.wait_ms"
	SchedulePlanMetricUnitMilliseconds = "ms"
	SchedulePlanMetricUnitCount        = "count"
)

// SchedulePlanEvent is a structured, queryable scheduler/execution event.
// Message and Attributes must only contain whitelisted non-secret context.
type SchedulePlanEvent struct {
	ID          string            `json:"id"`
	PlanID      string            `json:"planId,omitempty"`
	PlanRunID   string            `json:"planRunId,omitempty"`
	ProjectID   string            `json:"projectId,omitempty"`
	RunID       string            `json:"runId,omitempty"`
	NodeID      string            `json:"nodeId,omitempty"`
	TraceID     string            `json:"traceId,omitempty"`
	SpanID      string            `json:"spanId,omitempty"`
	Type        string            `json:"type"`
	Phase       string            `json:"phase,omitempty"`
	MetricName  string            `json:"metricName,omitempty"`
	MetricValue float64           `json:"metricValue,omitempty"`
	MetricUnit  string            `json:"metricUnit,omitempty"`
	DurationMs  int64             `json:"durationMs,omitempty"`
	Message     string            `json:"message,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
	Timestamp   time.Time         `json:"timestamp"`
}

// SchedulePlanEventFilter selects durable event rows. PlanID and RunID are
// authorization-scoped by the HTTP layer; the repo filters all supplied fields.
type SchedulePlanEventFilter struct {
	PlanID    string
	PlanRunID string
	ProjectID string
	RunID     string
	NodeID    string
	TraceID   string
	Type      string
	Metric    string
	After     *time.Time
	Before    *time.Time
	Limit     int
	Offset    int
}

// SchedulePlanMetricSummary aggregates one metric name/unit over a filter.
type SchedulePlanMetricSummary struct {
	Name  string  `json:"name"`
	Unit  string  `json:"unit,omitempty"`
	Count int64   `json:"count"`
	Sum   float64 `json:"sum"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Avg   float64 `json:"avg"`
}

// SchedulePlanEventPage is the bounded event query result.
type SchedulePlanEventPage struct {
	Items   []SchedulePlanEvent `json:"items"`
	Total   int64               `json:"total"`
	Limit   int                 `json:"limit"`
	Offset  int                 `json:"offset"`
	HasMore bool                `json:"hasMore"`
}
