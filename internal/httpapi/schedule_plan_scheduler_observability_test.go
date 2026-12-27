package httpapi

import (
	"context"
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func metricSummary(t *testing.T, metrics []domain.SchedulePlanMetricSummary, name string) domain.SchedulePlanMetricSummary {
	t.Helper()
	for _, metric := range metrics {
		if metric.Name == name {
			return metric
		}
	}
	t.Fatalf("metric %q missing in %+v", name, metrics)
	return domain.SchedulePlanMetricSummary{}
}

func TestSchedulePlanSchedulerObservabilityTickQueueSkipRecovery(t *testing.T) {
	f, exec := newFakePlanRunFixture(t, nil)
	if _, err := f.store.GrantPlatformAdmin(f.owner.LoginName); err != nil {
		t.Fatalf("grant admin: %v", err)
	}

	queuePlan := createPlanRunPlan(t, f, "scheduler-queue-plan", map[string]any{
		"concurrencyPolicy": "queue", "maxConcurrent": 1,
	})
	running := triggerPlanRun(t, f, queuePlan.ID, "queue-a")
	if running.Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("first queue run = %+v", running)
	}
	f.clock.Advance(time.Second)
	queued := triggerPlanRun(t, f, queuePlan.ID, "queue-b")
	if queued.Status != domain.SchedulePlanRunStatusQueued || queued.QueueReason != domain.SchedulePlanRunQueueMaxConcurrent {
		t.Fatalf("queued run = %+v", queued)
	}
	f.clock.Advance(2 * time.Second)
	exec.finish(t, f, running.ID, "succeeded")
	result, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatalf("drain tick: %v", err)
	}
	if result.Triggered != 1 {
		t.Fatalf("drain tick = %+v", result)
	}
	drained, ok := f.store.SchedulePlanRun(queued.ID)
	if !ok || drained.Status != domain.SchedulePlanRunStatusRunning || drained.StartedAt == nil {
		t.Fatalf("drained queued run = %+v ok=%v", drained, ok)
	}

	queuedEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+queuePlan.ID+"/events?type="+domain.SchedulePlanEventRunQueued, nil), http.StatusOK)
	if queuedEvents.Total != 1 || queuedEvents.Items[0].PlanRunID != queued.ID ||
		queuedEvents.Items[0].Attributes["queueReason"] != domain.SchedulePlanRunQueueMaxConcurrent ||
		queuedEvents.Items[0].Attributes["reason"] != domain.SchedulePlanRunQueueMaxConcurrent {
		t.Fatalf("queued events = %+v", queuedEvents)
	}

	latencyEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+queuePlan.ID+"/events?type="+domain.SchedulePlanEventRunQueueLatency+"&planRunId="+queued.ID, nil), http.StatusOK)
	if latencyEvents.Total != 1 || latencyEvents.Items[0].DurationMs != 2000 ||
		latencyEvents.Items[0].MetricValue != 2000 ||
		latencyEvents.Items[0].Attributes["latencyFrom"] != "queued" ||
		latencyEvents.Items[0].Attributes["queueReason"] != domain.SchedulePlanRunQueueMaxConcurrent {
		t.Fatalf("queue latency events = %+v", latencyEvents)
	}
	latencyMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+queuePlan.ID+"/metrics?planRunId="+queued.ID, nil), http.StatusOK)
	latencyMetric := metricSummary(t, latencyMetrics.Metrics, domain.SchedulePlanMetricQueueLatencyMs)
	if latencyMetric.Count != 1 || latencyMetric.Sum != 2000 || latencyMetric.Min != 2000 || latencyMetric.Max != 2000 || latencyMetric.Unit != "ms" {
		t.Fatalf("queue latency metric = %+v (all %+v)", latencyMetric, latencyMetrics.Metrics)
	}

	// Tick metrics and events are scheduler-wide and therefore only visible
	// through the admin/global observability API.
	tickEvents := decodePlanResponse[schedulePlanEventsResponse](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet,
			"/api/schedule-observability/events?type="+domain.SchedulePlanEventTickCompleted, nil), http.StatusOK)
	if tickEvents.Total == 0 || tickEvents.Scope != "scheduler" {
		t.Fatalf("global tick events = %+v", tickEvents)
	}
	for _, event := range tickEvents.Items {
		if event.Type != domain.SchedulePlanEventTickCompleted || event.TraceID == "" {
			t.Fatalf("global tick event = %+v", event)
		}
		if event.ProjectID != "" || event.PlanID != "" {
			t.Fatalf("global tick event unexpectedly scoped: %+v", event)
		}
		if event.Attributes["triggered"] == "" || event.Attributes["queued"] == "" || event.Attributes["skipped"] == "" {
			t.Fatalf("global tick event missing counters: %+v", event)
		}
	}
	globalMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-observability/metrics", nil), http.StatusOK)
	if globalMetrics.Scope != "scheduler" {
		t.Fatalf("global metrics scope = %+v", globalMetrics)
	}
	tickMetric := metricSummary(t, globalMetrics.Metrics, domain.SchedulePlanMetricTickDurationMs)
	if tickMetric.Count < 1 || tickMetric.Unit != "ms" {
		t.Fatalf("tick duration metric = %+v", tickMetric)
	}
	triggeredMetric := metricSummary(t, globalMetrics.Metrics, domain.SchedulePlanMetricRunsTriggered)
	if triggeredMetric.Sum < 1 || triggeredMetric.Unit != "count" {
		t.Fatalf("triggered metric = %+v", triggeredMetric)
	}
	globalLatency := metricSummary(t, globalMetrics.Metrics, domain.SchedulePlanMetricQueueLatencyMs)
	if globalLatency.Sum < 2000 {
		t.Fatalf("global queue latency metric = %+v", globalLatency)
	}

	// Non-admins need a readable projectId and only see project-scoped rows.
	if rec := planRequestAuthed(t, f.server, f.member, http.MethodGet, "/api/schedule-observability/events", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("member unscoped global events = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.member, http.MethodGet, "/api/schedule-observability/metrics", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("member unscoped global metrics = %d: %s", rec.Code, rec.Body.String())
	}
	scopedEvents := decodePlanResponse[schedulePlanEventsResponse](t,
		planRequestAuthed(t, f.server, f.member, http.MethodGet, "/api/schedule-observability/events?projectId=spr-project", nil), http.StatusOK)
	if scopedEvents.Total == 0 || scopedEvents.ProjectID != "spr-project" {
		t.Fatalf("project-scoped events = %+v", scopedEvents)
	}
	foundQueued := false
	for _, event := range scopedEvents.Items {
		if event.ProjectID != "spr-project" {
			t.Fatalf("project-scoped events leaked other project: %+v", event)
		}
		if event.Type == domain.SchedulePlanEventTickCompleted {
			t.Fatalf("project-scoped events leaked scheduler-global tick: %+v", event)
		}
		if event.Type == domain.SchedulePlanEventRunQueued && event.PlanRunID == queued.ID {
			foundQueued = true
		}
	}
	if !foundQueued {
		t.Fatalf("project-scoped events missing queued run: %+v", scopedEvents.Items)
	}
	scopedMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.member, http.MethodGet, "/api/schedule-observability/metrics?projectId=spr-project", nil), http.StatusOK)
	if metric := metricSummary(t, scopedMetrics.Metrics, domain.SchedulePlanMetricQueueLatencyMs); metric.Sum < 2000 {
		t.Fatalf("project-scoped queue latency metric = %+v", metric)
	}
	for _, metric := range scopedMetrics.Metrics {
		if metric.Name == domain.SchedulePlanMetricTickDurationMs {
			t.Fatalf("project-scoped metrics leaked scheduler-global tick: %+v", metric)
		}
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-observability/events?projectId=spr-project", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider project global events = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, "/api/schedule-observability/metrics?projectId=spr-project", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider project global metrics = %d: %s", rec.Code, rec.Body.String())
	}

	skipPlan := createPlanRunPlan(t, f, "scheduler-skip-plan", map[string]any{
		"concurrencyPolicy": "skip", "maxConcurrent": 1,
	})
	skipRunning := triggerPlanRun(t, f, skipPlan.ID, "skip-a")
	if skipRunning.Status != domain.SchedulePlanRunStatusRunning {
		t.Fatalf("skip policy running = %+v", skipRunning)
	}
	f.clock.Advance(time.Second)
	skipped := triggerPlanRun(t, f, skipPlan.ID, "skip-b")
	if skipped.Status != domain.SchedulePlanRunStatusSkipped || skipped.SkipReason != domain.SchedulePlanRunSkipMaxConcurrent {
		t.Fatalf("skipped run = %+v", skipped)
	}
	skipEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+skipPlan.ID+"/events?type="+domain.SchedulePlanEventRunSkipped, nil), http.StatusOK)
	if skipEvents.Total != 1 || skipEvents.Items[0].PlanRunID != skipped.ID ||
		skipEvents.Items[0].Attributes["skipReason"] != domain.SchedulePlanRunSkipMaxConcurrent ||
		skipEvents.Items[0].Attributes["reason"] != domain.SchedulePlanRunSkipMaxConcurrent {
		t.Fatalf("skip events = %+v", skipEvents)
	}
	skipMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+skipPlan.ID+"/metrics", nil), http.StatusOK)
	if metric := metricSummary(t, skipMetrics.Metrics, domain.SchedulePlanMetricRunsSkipped); metric.Count != 1 || metric.Sum != 1 {
		t.Fatalf("skip metric = %+v (all %+v)", metric, skipMetrics.Metrics)
	}

	recoveryPlan := createPlanRunPlan(t, f, "scheduler-recovery-plan", map[string]any{
		"concurrencyPolicy": "skip", "maxConcurrent": 1,
	})
	f.clock.Advance(time.Second)
	admission, err := f.store.AdmitManualSchedulePlanRun(recoveryPlan.ID, "recover-key", map[string]string{}, f.owner.ID,
		"spr-dead-scheduler", time.Second, f.clock.Now())
	if err != nil || admission.Ledger.Status != domain.SchedulePlanRunStatusPending {
		t.Fatalf("seed pending ledger = %+v err=%v", admission, err)
	}
	f.clock.Advance(2 * time.Second)
	recoveredTick, err := f.service.Tick(context.Background())
	if err != nil {
		t.Fatalf("recovery tick: %v", err)
	}
	if recoveredTick.Recovered != 1 {
		t.Fatalf("recovery tick = %+v", recoveredTick)
	}
	recoveryEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+recoveryPlan.ID+"/events?type="+domain.SchedulePlanEventRunRecovered, nil), http.StatusOK)
	if recoveryEvents.Total != 1 || recoveryEvents.Items[0].PlanRunID != admission.Ledger.ID ||
		recoveryEvents.Items[0].Attributes["reason"] != "pending_ledger_recovered" {
		t.Fatalf("recovery events = %+v", recoveryEvents)
	}
	recoveryMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+recoveryPlan.ID+"/metrics", nil), http.StatusOK)
	if metric := metricSummary(t, recoveryMetrics.Metrics, domain.SchedulePlanMetricRunsRecovered); metric.Count != 1 || metric.Sum != 1 {
		t.Fatalf("recovery metric = %+v (all %+v)", metric, recoveryMetrics.Metrics)
	}
	projectMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet, "/api/schedule-observability/metrics?projectId=spr-project", nil), http.StatusOK)
	for _, check := range []struct {
		name string
		sum  float64
	}{
		{domain.SchedulePlanMetricRunsQueued, 1},
		{domain.SchedulePlanMetricRunsSkipped, 1},
		{domain.SchedulePlanMetricRunsRecovered, 1},
	} {
		metric := metricSummary(t, projectMetrics.Metrics, check.name)
		if metric.Count != 1 || metric.Sum != check.sum || metric.Unit != "count" {
			t.Fatalf("global project metric %s = %+v (all %+v)", check.name, metric, projectMetrics.Metrics)
		}
	}
}

func TestSchedulePlanSchedulerLeaseContentionObservable(t *testing.T) {
	var f *planRunFixture
	f = newPlanRunFixture(t, nil, func(_ context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
		// Let the materialization lease expire before completion so another
		// scheduler would be able to claim the row.
		f.clock.Advance(31 * time.Second)
		now := f.clock.Now()
		return domain.Run{
			ID:                domain.SchedulePlanRunRunID(launch.PlanRunID),
			Status:            "running",
			SchedulePlanID:    launch.Plan.ID,
			SchedulePlanRunID: launch.PlanRunID,
			WorkflowSnapshot:  launch.Plan.WorkflowSnapshot,
			CreatedAt:         now,
			UpdatedAt:         now,
		}, nil
	}, nil)
	if _, err := f.store.GrantPlatformAdmin(f.owner.LoginName); err != nil {
		t.Fatalf("grant admin: %v", err)
	}
	plan := createPlanRunPlan(t, f, "scheduler-lease-plan", nil)
	ledger := triggerPlanRun(t, f, plan.ID, "lease-1")

	events := decodePlanResponse[schedulePlanEventsResponse](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodGet,
			"/api/schedule-observability/events?projectId=spr-project&type="+domain.SchedulePlanEventLeaseContended, nil), http.StatusOK)
	if events.Total != 1 || events.Items[0].PlanRunID != ledger.ID ||
		events.Items[0].Attributes["reason"] != "materialization_lease_lost" ||
		events.Items[0].TraceID == "" || events.Items[0].ProjectID != "spr-project" {
		t.Fatalf("lease contention events = %+v", events)
	}
	planEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-plans/"+plan.ID+"/events?type="+domain.SchedulePlanEventLeaseContended, nil), http.StatusOK)
	if planEvents.Total != 1 || planEvents.Items[0].PlanRunID != ledger.ID {
		t.Fatalf("plan-scoped lease contention events = %+v", planEvents)
	}
	metrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.member, http.MethodGet,
			"/api/schedule-observability/metrics?projectId=spr-project&metric="+domain.SchedulePlanMetricLeaseContention, nil), http.StatusOK)
	metric := metricSummary(t, metrics.Metrics, domain.SchedulePlanMetricLeaseContention)
	if metric.Count != 1 || metric.Sum != 1 || metric.Unit != "count" {
		t.Fatalf("lease contention metric = %+v (all %+v)", metric, metrics.Metrics)
	}
	// Existing plan-scoped observability results remain readable by project viewers.
	if rec := planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/metrics", nil); rec.Code != http.StatusOK {
		t.Fatalf("viewer plan metrics = %d: %s", rec.Code, rec.Body.String())
	}
}
