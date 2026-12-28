package repo

import (
	"encoding/json"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/locale"

	"gorm.io/gorm"
)

// ValidateSchedulePlanNotificationBindings checks plan-level notification
// bindings and that every bot belongs to the plan's project.
func (r *NotificationsRepo) ValidateSchedulePlanNotificationBindings(projectID string, bindings []domain.NotificationBinding) error {
	if len(bindings) > 3 {
		return fmt.Errorf("最多配置 3 个通知 Bot")
	}
	seen := map[string]bool{}
	for _, binding := range bindings {
		if binding.BotID == "" || seen[binding.BotID] {
			return fmt.Errorf("通知 Bot 不能为空或重复")
		}
		seen[binding.BotID] = true
		if err := domain.ValidateSchedulePlanNotificationBinding(binding); err != nil {
			return err
		}
		var row notificationBotRow
		err := r.DB.Where("id = ?", binding.BotID).First(&row).Error
		var bot domain.NotificationBot
		if err == nil {
			err = json.Unmarshal(row.Payload, &bot)
		}
		if err != nil || bot.ProjectID != projectID {
			return fmt.Errorf("通知 Bot 不属于当前项目")
		}
		if bot.Target == nil {
			return fmt.Errorf("请先为通知 Bot 绑定接收会话")
		}
		if binding.Mentions != nil && !binding.Mentions.Empty() && !bot.IsWebhook() {
			return fmt.Errorf("只有企业微信群机器人可以在通知里提醒成员")
		}
	}
	return nil
}

func schedulePlanNotificationStatus(trigger string, lang locale.Language) string {
	switch trigger {
	case "succeeded":
		return lang.Text("计划已完成", "Plan succeeded")
	case "failed":
		return lang.Text("计划失败", "Plan failed")
	case "cancelled":
		return lang.Text("计划已取消", "Plan cancelled")
	case "waiting":
		return lang.Text("计划待审批", "Plan waiting for approval")
	default:
		return lang.Text("计划更新", "Plan updated")
	}
}

// EnqueueSchedulePlanRunNotification writes pending delivery rows for the
// ledger's frozen bindings. Delivery rows are deduplicated by ledger revision,
// event and bot, so retries are idempotent.
func (r *NotificationsRepo) EnqueueSchedulePlanRunNotification(ledger domain.SchedulePlanRun, trigger, nodeID string, attempt, rework int, result, errorText string) error {
	if len(ledger.Notifications) == 0 {
		return nil
	}
	lang := locale.Chinese
	return r.DB.Transaction(func(tx *gorm.DB) error {
		planName := ledger.PlanName
		if planName == "" {
			planName = ledger.PlanSnapshot.Name
		}
		workflowName := ledger.PlanSnapshot.WorkflowSnapshot.Name
		status := schedulePlanNotificationStatus(trigger, lang)
		for _, binding := range ledger.Notifications {
			if !notificationEventSelected(binding, trigger) {
				continue
			}
			values := map[string]string{
				"project":    r.notificationProjectName(tx, ledger.ProjectID),
				"workflow":   workflowName,
				"node":       nodeID,
				"status":     status,
				"task.name":  planName,
				"plan.name":  planName,
				"plan.id":    ledger.PlanID,
				"planRun.id": ledger.ID,
				"run.id":     ledger.RunID,
				"error":      errorText,
			}
			item := domain.NotificationDelivery{
				ProjectID:   ledger.ProjectID,
				BotID:       binding.BotID,
				EventType:   trigger,
				SourceType:  "schedule_plan",
				SourceID:    ledger.ID,
				SourceName:  planName,
				RunID:       ledger.RunID,
				NodeID:      nodeID,
				Attempt:     attempt,
				ReworkCount: rework,
			}
			key := fmt.Sprintf("schedule_plan:%s:%d:%s:%s", ledger.ID, ledger.Revision, trigger, binding.BotID)
			context := domain.NotificationContext{
				Language:   lang,
				Values:     values,
				Result:     result,
				Fallback:   planName + lang.Text("：", ": ") + status + lang.Text("。请在平台查看计划运行详情。", ". View the plan run in LoopForge."),
				SourceType: "schedule_plan",
			}
			if err := r.enqueueNotificationWithRenderer(tx, key, binding, context, item, time.Time{}, domain.RenderSchedulePlanNotification); err != nil {
				return err
			}
		}
		return nil
	})
}
