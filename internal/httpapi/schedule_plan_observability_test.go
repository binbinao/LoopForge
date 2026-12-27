package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedule"
)

type fakePlanRunNotifier struct {
	mu     sync.Mutex
	events []schedule.PlanRunNotification
	err    error
}

func (f *fakePlanRunNotifier) NotifySchedulePlanRun(notification schedule.PlanRunNotification) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, notification)
	return f.err
}

func (f *fakePlanRunNotifier) snapshot() []schedule.PlanRunNotification {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]schedule.PlanRunNotification(nil), f.events...)
}

func persistedPlanRun(
	t *testing.T, f *planRunFixture, launch domain.SchedulePlanLaunch,
	status, errText string, usage domain.TokenUsage, nodeStatus string, started, finished time.Time,
) domain.Run {
	t.Helper()
	nodeUsage := usage
	run := domain.Run{
		ID:                domain.SchedulePlanRunRunID(launch.PlanRunID),
		WorkflowSnapshot:  launch.Plan.WorkflowSnapshot,
		SchedulePlanID:    launch.Plan.ID,
		SchedulePlanRunID: launch.PlanRunID,
		Status:            status,
		Input:             launch.Input,
		Usage:             usage,
		ExecutionContext:  domain.TelemetryContext{ProjectID: launch.Plan.ProjectID, TraceID: launch.TraceID},
		CreatedAt:         started.UTC(),
		UpdatedAt:         finished.UTC(),
		RootCauseNodeID:   "",
		Nodes: map[string]*domain.NodeRun{
			"work": {
				NodeID: "work", Status: nodeStatus, Error: errText, Model: "claude-sonnet", Provider: "anthropic",
				StartedAt: started.UTC(), FinishedAt: func() time.Time {
					if nodeStatus == "waiting_approval" || nodeStatus == "running" {
						return time.Time{}
					}
					return finished.UTC()
				}(),
				Usage: nodeUsage,
			},
		},
	}
	if err := f.store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	return run
}

func TestSchedulePlanUsageObservabilityAndNotificationIsolation(t *testing.T) {
	notifier := &fakePlanRunNotifier{err: errors.New("通知渠道不可用")}
	var f *planRunFixture
	createRun := func(_ context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
		now := f.clock.Now().Add(-1500 * time.Millisecond)
		usage := domain.TokenUsage{
			InputTokens: 120, OutputTokens: 30, CacheReadTokens: 10, TotalTokens: 160,
			CostUSD: 0.42, CostStatus: "reported", CostPricingVersion: "pricing-v1",
		}
		return persistedPlanRun(t, f, launch, "succeeded", "", usage, "succeeded", now, now.Add(1500*time.Millisecond)), nil
	}
	f = newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.Notifier = notifier
	}, createRun, nil)
	plan := createPlanRunPlan(t, f, "usage-plan", nil)

	trigger := decodePlanResponse[domain.SchedulePlanRun](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "usage-1"}),
		http.StatusCreated)
	if trigger.Status != domain.SchedulePlanRunStatusSucceeded {
		t.Fatalf("ledger = %+v", trigger)
	}
	if trigger.Usage.TotalTokens != 160 || trigger.Usage.CostUSD != 0.42 || trigger.Usage.CostStatus != "reported" {
		t.Fatalf("ledger usage = %+v", trigger.Usage)
	}
	if len(trigger.NodeUsage) != 1 || trigger.NodeUsage[0].NodeID != "work" || trigger.NodeUsage[0].NodeName != "Work" ||
		trigger.NodeUsage[0].Type != "script" || trigger.NodeUsage[0].Usage.TotalTokens != 160 {
		t.Fatalf("ledger node usage = %+v", trigger.NodeUsage)
	}
	if trigger.TraceID == "" {
		t.Fatalf("ledger trace id missing: %+v", trigger)
	}
	if trigger.RunID == "" {
		t.Fatalf("ledger run id missing: %+v", trigger)
	}

	notifications := notifier.snapshot()
	if len(notifications) != 1 || notifications[0].Trigger != "succeeded" || notifications[0].Ledger.ID != trigger.ID {
		t.Fatalf("notifications after failure isolation = %+v", notifications)
	}

	detail := decodePlanResponse[domain.SchedulePlanRun](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+trigger.ID, nil), http.StatusOK)
	if detail.Usage.TotalTokens != 160 || detail.Usage.CostUSD != 0.42 || len(detail.NodeUsage) != 1 {
		t.Fatalf("detail usage = %+v nodes %+v", detail.Usage, detail.NodeUsage)
	}
	list := decodePlanResponse[schedulePlanRunListPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/runs", nil), http.StatusOK)
	if len(list.Items) != 1 || list.Items[0].Usage.TotalTokens != 160 || list.Items[0].Usage.CostUSD != 0.42 {
		t.Fatalf("list usage = %+v", list.Items)
	}

	summary := decodePlanResponse[domain.SchedulePlanUsageSummary](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/usage", nil), http.StatusOK)
	if summary.TotalRuns != 1 || summary.SucceededRuns != 1 || summary.Usage.TotalTokens != 160 ||
		summary.Usage.CostUSD != 0.42 || len(summary.Nodes) != 1 || summary.Nodes[0].Runs != 1 ||
		summary.Nodes[0].NodeName != "Work" || summary.Nodes[0].Usage.TotalTokens != 160 {
		t.Fatalf("plan usage summary = %+v", summary)
	}

	events := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/events", nil), http.StatusOK)
	foundTransition, foundDuration := false, false
	for _, event := range events.Items {
		if event.TraceID != trigger.TraceID || event.RunID != trigger.RunID || event.PlanRunID != trigger.ID {
			t.Fatalf("event trace context = %+v", event)
		}
		if event.Type == domain.SchedulePlanEventRunTransitioned && event.Attributes["to"] == "succeeded" {
			foundTransition = true
		}
		if event.Type == domain.SchedulePlanEventNodeDuration && event.DurationMs == 1500 {
			foundDuration = true
		}
	}
	if !foundTransition || !foundDuration {
		t.Fatalf("missing transition=%v or node duration=%v in %+v", foundTransition, foundDuration, events.Items)
	}

	runEvents := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+trigger.ID+"/events?type="+domain.SchedulePlanEventRunTransitioned, nil), http.StatusOK)
	if runEvents.Total == 0 {
		t.Fatalf("run transition events empty: %+v", runEvents)
	}
	for _, event := range runEvents.Items {
		if event.Type != domain.SchedulePlanEventRunTransitioned || event.PlanRunID != trigger.ID {
			t.Fatalf("filtered event = %+v", event)
		}
	}

	metrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/metrics", nil), http.StatusOK)
	metricByName := map[string]domain.SchedulePlanMetricSummary{}
	for _, metric := range metrics.Metrics {
		metricByName[metric.Name] = metric
	}
	if metric := metricByName[domain.SchedulePlanMetricNodeDurationMs]; metric.Count != 1 || metric.Sum != 1500 || metric.Unit != "ms" {
		t.Fatalf("node duration metric = %+v (all %+v)", metric, metrics.Metrics)
	}
	if metric := metricByName[domain.SchedulePlanMetricStateTransitions]; metric.Count != 2 || metric.Sum != 2 || metric.Unit != "count" {
		t.Fatalf("transition metric = %+v (all %+v)", metric, metrics.Metrics)
	}

	if _, err := f.store.GrantPlatformAdmin(f.viewer.LoginName); err != nil {
		t.Fatalf("grant admin: %v", err)
	}
	globalEvents := decodePlanResponse[schedulePlanEventsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-observability/events?projectId=spr-project", nil), http.StatusOK)
	foundGlobalTransition, foundGlobalDuration := false, false
	for _, event := range globalEvents.Items {
		if event.ProjectID != "spr-project" {
			t.Fatalf("global project events leaked other project: %+v", event)
		}
		if event.Type == domain.SchedulePlanEventRunTransitioned {
			foundGlobalTransition = true
		}
		if event.Type == domain.SchedulePlanEventNodeDuration && event.DurationMs == 1500 {
			foundGlobalDuration = true
		}
	}
	if !foundGlobalTransition || !foundGlobalDuration {
		t.Fatalf("global project events missing transition=%v node duration=%v: %+v", foundGlobalTransition, foundGlobalDuration, globalEvents.Items)
	}
	globalMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-observability/metrics?projectId=spr-project", nil), http.StatusOK)
	foundGlobalDurationMetric := false
	for _, metric := range globalMetrics.Metrics {
		if metric.Name == domain.SchedulePlanMetricNodeDurationMs {
			foundGlobalDurationMetric = true
			if metric.Sum != 1500 || metric.Count != 1 {
				t.Fatalf("global node duration metric = %+v", metric)
			}
		}
	}
	if !foundGlobalDurationMetric {
		t.Fatalf("global node duration metric missing: %+v", globalMetrics.Metrics)
	}
	if err := f.store.RevokePlatformAdmin(f.viewer.LoginName); err != nil {
		t.Fatalf("revoke admin: %v", err)
	}

	for _, path := range []string{
		"/api/schedule-plans/" + plan.ID + "/usage",
		"/api/schedule-plans/" + plan.ID + "/events",
		"/api/schedule-plans/" + plan.ID + "/metrics",
		"/api/schedule-plan-runs/" + trigger.ID,
		"/api/schedule-plan-runs/" + trigger.ID + "/events",
		"/api/schedule-plan-runs/" + trigger.ID + "/metrics",
	} {
		rec := planRequestAuthed(t, f.server, f.outsider, http.MethodGet, path, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("outsider GET %s status = %d body %s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestSchedulePlanWaitingApprovalAndCompletionNotifications(t *testing.T) {
	notifier := &fakePlanRunNotifier{}
	var f *planRunFixture
	createRun := func(_ context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
		now := f.clock.Now()
		return persistedPlanRun(t, f, launch, "waiting", "", domain.TokenUsage{}, "waiting_approval", now, now), nil
	}
	f = newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
		opts.Notifier = notifier
	}, createRun, nil)
	plan := createPlanRunPlan(t, f, "approval-plan", nil)

	ledger := decodePlanResponse[domain.SchedulePlanRun](t,
		planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "approval-1"}),
		http.StatusCreated)
	if ledger.Status != domain.SchedulePlanRunStatusWaitingApproval {
		t.Fatalf("waiting ledger = %+v", ledger)
	}
	first := notifier.snapshot()
	if len(first) != 1 || first[0].Trigger != "waiting" || first[0].NodeID != "work" {
		t.Fatalf("waiting notifications = %+v", first)
	}

	f.clock.Advance(2 * time.Minute)
	run, ok := f.store.RunState(ledger.RunID)
	if !ok {
		t.Fatal("linked run missing")
	}
	now := f.clock.Now()
	run.Status = "succeeded"
	run.UpdatedAt = now
	run.Nodes["work"].Status = "succeeded"
	run.Nodes["work"].FinishedAt = now
	run.Usage = domain.TokenUsage{InputTokens: 20, OutputTokens: 10, TotalTokens: 30, CostUSD: 0.05, CostStatus: "reported"}
	run.Nodes["work"].Usage = run.Usage
	if err := f.store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	synced := f.service.SyncRun(ledger)
	if synced.Status != domain.SchedulePlanRunStatusSucceeded {
		t.Fatalf("synced ledger = %+v", synced)
	}
	all := notifier.snapshot()
	if len(all) != 2 || all[1].Trigger != "succeeded" {
		t.Fatalf("notifications after approval = %+v", all)
	}

	events := decodePlanResponse[domain.SchedulePlanEventPage](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+ledger.ID+"/events", nil), http.StatusOK)
	foundStarted, foundEnded := false, false
	for _, event := range events.Items {
		switch event.Type {
		case domain.SchedulePlanEventApprovalWaitStarted:
			foundStarted = true
		case domain.SchedulePlanEventApprovalWaitEnded:
			foundEnded = true
			if event.DurationMs != (2*time.Minute).Milliseconds() || event.MetricValue != float64((2*time.Minute).Milliseconds()) {
				t.Fatalf("approval wait duration = %+v", event)
			}
		}
	}
	if !foundStarted || !foundEnded {
		t.Fatalf("approval events started=%v ended=%v in %+v", foundStarted, foundEnded, events.Items)
	}
	metrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plan-runs/"+ledger.ID+"/metrics", nil), http.StatusOK)
	foundWait := false
	for _, metric := range metrics.Metrics {
		if metric.Name == domain.SchedulePlanMetricApprovalWaitMs {
			foundWait = true
			if metric.Sum != 120000 || metric.Count != 1 {
				t.Fatalf("approval wait metric = %+v", metric)
			}
		}
	}
	if !foundWait {
		t.Fatalf("approval wait metric missing: %+v", metrics.Metrics)
	}
	if _, err := f.store.GrantPlatformAdmin(f.viewer.LoginName); err != nil {
		t.Fatalf("grant admin: %v", err)
	}
	globalEvents := decodePlanResponse[schedulePlanEventsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-observability/events?projectId=spr-project&type="+domain.SchedulePlanEventApprovalWaitEnded, nil), http.StatusOK)
	if globalEvents.Total != 1 || globalEvents.Items[0].DurationMs != 120000 {
		t.Fatalf("global approval wait events = %+v", globalEvents)
	}
	globalMetrics := decodePlanResponse[schedulePlanMetricsResponse](t,
		planRequestAuthed(t, f.server, f.viewer, http.MethodGet,
			"/api/schedule-observability/metrics?projectId=spr-project&metric="+domain.SchedulePlanMetricApprovalWaitMs, nil), http.StatusOK)
	if metric := metricSummary(t, globalMetrics.Metrics, domain.SchedulePlanMetricApprovalWaitMs); metric.Count != 1 || metric.Sum != 120000 {
		t.Fatalf("global approval wait metric = %+v", metric)
	}
}

func TestSchedulePlanFailedAndCancelledNotificationsRedactErrors(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		notifier := &fakePlanRunNotifier{}
		secret := "调用失败 " + "token=" + "plain-secret-value"
		var f *planRunFixture
		createRun := func(_ context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			now := f.clock.Now()
			return persistedPlanRun(t, f, launch, "failed", secret, domain.TokenUsage{
				InputTokens: 5, TotalTokens: 5, CostStatus: "unknown",
			}, "failed", now, now), nil
		}
		f = newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
			opts.Notifier = notifier
		}, createRun, nil)
		plan := createPlanRunPlan(t, f, "failed-plan", nil)

		ledger := decodePlanResponse[domain.SchedulePlanRun](t,
			planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "failed-1"}),
			http.StatusCreated)
		if ledger.Status != domain.SchedulePlanRunStatusFailed || ledger.Usage.CostStatus != "unknown" {
			t.Fatalf("failed ledger = %+v", ledger)
		}
		events := notifier.snapshot()
		if len(events) != 1 || events[0].Trigger != "failed" || strings.Contains(events[0].Error, "plain-secret-value") {
			t.Fatalf("failed notifications = %+v", events)
		}
		page := decodePlanResponse[domain.SchedulePlanEventPage](t,
			planRequestAuthed(t, f.server, f.viewer, http.MethodGet, "/api/schedule-plans/"+plan.ID+"/events", nil), http.StatusOK)
		for _, event := range page.Items {
			if strings.Contains(event.Message, "plain-secret-value") {
				t.Fatalf("event leaked secret: %+v", event)
			}
			for _, value := range event.Attributes {
				if strings.Contains(value, "plain-secret-value") {
					t.Fatalf("event attribute leaked secret: %+v", event)
				}
			}
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		notifier := &fakePlanRunNotifier{}
		var f *planRunFixture
		createRun := func(_ context.Context, launch domain.SchedulePlanLaunch) (domain.Run, error) {
			now := f.clock.Now()
			return persistedPlanRun(t, f, launch, "waiting", "", domain.TokenUsage{}, "waiting_approval", now, now), nil
		}
		f = newPlanRunFixture(t, func(opts *schedule.PlanServiceOptions) {
			opts.Notifier = notifier
		}, createRun, func(string) error { return nil })
		plan := createPlanRunPlan(t, f, "cancel-plan", nil)
		ledger := decodePlanResponse[domain.SchedulePlanRun](t,
			planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/run", map[string]any{"idempotencyKey": "cancel-1"}),
			http.StatusCreated)
		if ledger.Status != domain.SchedulePlanRunStatusWaitingApproval {
			t.Fatalf("pre-cancel ledger = %+v", ledger)
		}
		cancelled := decodePlanResponse[domain.SchedulePlanRun](t,
			planRequestAuthed(t, f.server, f.owner, http.MethodPost, "/api/schedule-plans/"+plan.ID+"/runs/"+ledger.ID+"/cancel", nil),
			http.StatusOK)
		if cancelled.Status != domain.SchedulePlanRunStatusCancelled {
			t.Fatalf("cancelled ledger = %+v", cancelled)
		}
		events := notifier.snapshot()
		found := false
		for _, event := range events {
			if event.Trigger == "cancelled" && event.Ledger.ID == ledger.ID {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing cancelled notification in %+v", events)
		}
	})
}
