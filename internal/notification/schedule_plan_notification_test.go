package notification

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestSchedulePlanNotificationUsesDeepLinkForAllTriggers(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	svc := New(store)
	svc.PublicURL = "https://platform.example"
	provider := &fakeProvider{chats: []domain.BotChat{{ID: "chat", Name: "研发群", Type: "group"}}}
	svc.Provider = provider
	bot := domain.NotificationBot{
		ID: "plan-bot", ProjectID: "p", Name: "计划通知", BotID: "wecom", Enabled: true,
		Target: &provider.chats[0], SecretConfigured: true,
	}
	if err := store.SaveNotificationBot(bot, "temporary-secret"); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	expectedStatus := map[string]string{
		"succeeded": "计划已完成",
		"failed":    "计划失败",
		"cancelled": "计划已取消",
		"waiting":   "计划待审批",
	}
	for _, trigger := range []string{"succeeded", "failed", "cancelled", "waiting"} {
		plan := domain.SchedulePlan{
			ID: "plan-" + trigger, ProjectID: "p", Name: "夜间构建", WorkflowID: "wf-1",
			WorkflowSnapshot: domain.WorkflowDefinition{
				ID: "wf-1", ProjectID: "p", Name: "交付流程",
				Nodes: []domain.WorkflowNode{{ID: "work", Name: "工作", Type: "script"}},
			},
			IntervalSec: 60, Enabled: false, OwnerUserID: 1, RunAsUserID: 1,
			ConcurrencyPolicy: "allow", Timezone: "UTC",
			Notifications: []domain.NotificationBinding{{
				BotID: bot.ID, Events: []string{trigger},
				Template: "{{plan.name}}|{{status}}|{{plan.id}}|{{planRun.id}}|{{url}}",
			}},
		}
		if _, err := store.PutSchedulePlan(plan, 0); err != nil {
			t.Fatalf("put plan %s: %v", trigger, err)
		}
		ledger, _, err := store.CreateManualSchedulePlanRun(plan.ID, "idem-"+trigger, nil, 1, "lease-owner", time.Minute, now)
		if err != nil {
			t.Fatalf("create ledger %s: %v", trigger, err)
		}
		if trigger == "waiting" {
			runID := domain.SchedulePlanRunRunID(ledger.ID)
			run := domain.Run{
				ID: runID, WorkflowSnapshot: plan.WorkflowSnapshot, SchedulePlanID: plan.ID, SchedulePlanRunID: ledger.ID,
				Status: "waiting", ExecutionContext: domain.TelemetryContext{ProjectID: "p", TraceID: ledger.TraceID},
				Nodes: map[string]*domain.NodeRun{"work": {NodeID: "work", Status: "waiting_approval"}},
			}
			if err := store.PutRun(run); err != nil {
				t.Fatal(err)
			}
			ledger, err = store.CompleteSchedulePlanRunMaterialized(ledger.ID, runID, "lease-owner", now)
			if err != nil {
				t.Fatalf("materialize waiting ledger: %v", err)
			}
		}
		if err := store.EnqueueSchedulePlanRunNotification(ledger, trigger, "work", 0, 0, "done", "failed"); err != nil {
			t.Fatalf("enqueue %s: %v", trigger, err)
		}
		ok, err := svc.ProcessOne(context.Background())
		if err != nil || !ok {
			t.Fatalf("process %s: ok=%v err=%v", trigger, ok, err)
		}
		deliveryURL := "https://platform.example/#/schedule-plans/" + url.PathEscape(plan.ID) + "?run=" + url.PathEscape(ledger.ID)
		if provider.content != "夜间构建|"+expectedStatus[trigger]+"|"+plan.ID+"|"+ledger.ID+"|"+deliveryURL {
			t.Fatalf("%s content = %q, want deep link %q", trigger, provider.content, deliveryURL)
		}
		deliveries, err := store.NotificationDeliveries("p")
		if err != nil {
			t.Fatal(err)
		}
		var found bool
		for _, delivery := range deliveries {
			if delivery.SourceType == "schedule_plan" && delivery.SourceID == ledger.ID && delivery.EventType == trigger {
				found = true
				if delivery.Status != "sent" || delivery.RunID != ledger.RunID || delivery.ProjectID != "p" {
					t.Fatalf("%s delivery = %+v", trigger, delivery)
				}
			}
		}
		if !found {
			t.Fatalf("%s delivery missing in %+v", trigger, deliveries)
		}
	}
	if provider.sent != 4 {
		t.Fatalf("sent = %d, want 4", provider.sent)
	}
}

func TestSchedulePlanNotificationCancelledWhenLedgerMissing(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	svc := New(store)
	provider := &fakeProvider{chats: []domain.BotChat{{ID: "chat", Name: "群", Type: "group"}}}
	svc.Provider = provider
	bot := domain.NotificationBot{
		ID: "plan-bot", ProjectID: "p", Name: "计划通知", BotID: "wecom", Enabled: true,
		Target: &provider.chats[0], SecretConfigured: true,
	}
	if err := store.SaveNotificationBot(bot, "temporary-secret"); err != nil {
		t.Fatal(err)
	}
	ledger := domain.SchedulePlanRun{
		ID: "missing-ledger", PlanID: "missing-plan", ProjectID: "p", Revision: 1,
		Status: domain.SchedulePlanRunStatusSucceeded, Notifications: []domain.NotificationBinding{{
			BotID: bot.ID, Events: []string{"succeeded"}, Template: "{{plan.name}} {{status}}",
		}},
	}
	ledger.PlanName = "夜间构建"
	if err := store.EnqueueSchedulePlanRunNotification(ledger, "succeeded", "", 0, 0, "", ""); err != nil {
		t.Fatal(err)
	}
	ok, err := svc.ProcessOne(context.Background())
	if err != nil || !ok {
		t.Fatalf("process: ok=%v err=%v", ok, err)
	}
	if provider.sent != 0 {
		t.Fatalf("sent = %d", provider.sent)
	}
	deliveries, _ := store.NotificationDeliveries("p")
	if len(deliveries) != 1 || deliveries[0].Status != "cancelled" || !strings.Contains(deliveries[0].LastError, "计划运行") {
		t.Fatalf("deliveries = %+v", deliveries)
	}
}
