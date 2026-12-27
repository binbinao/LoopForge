package repo

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

// RecordSchedulePlanRunUsage stores one ledger's node and run-level usage
// rollup. It is an idempotent payload update that never touches status or the
// ledger updatedAt timestamp, so status-based approval wait timing stays stable.
func (r *SchedulePlansRepo) RecordSchedulePlanRunUsage(id string, usage domain.TokenUsage, nodeUsage []domain.SchedulePlanNodeUsage, traceID string) (domain.SchedulePlanRun, bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.SchedulePlanRun{}, false, nil
	}
	usage = domain.NormalizeTokenUsageCostStatus(usage)
	traceID = strings.TrimSpace(traceID)
	var out domain.SchedulePlanRun
	changed := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRunRow
		err := tx.Table("schedule_plan_runs").Where("id = ?", id).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSchedulePlanRunNotFound
		}
		if err != nil {
			return err
		}
		current, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			return err
		}
		out = current
		if reflect.DeepEqual(current.Usage, usage) &&
			reflect.DeepEqual(current.NodeUsage, nodeUsage) &&
			(traceID == "" || current.TraceID == traceID) {
			return nil
		}
		current.Usage = usage
		current.NodeUsage = append([]domain.SchedulePlanNodeUsage(nil), nodeUsage...)
		if traceID != "" {
			current.TraceID = traceID
		}
		current.Revision++
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		changed = true
		return nil
	})
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return out, changed, nil
}

// SchedulePlanUsage aggregates every ledger row for a plan by summing each
// ledger once. Node usage is merged by node id for plan-level breakdown.
func (r *SchedulePlansRepo) SchedulePlanUsage(planID string) (domain.SchedulePlanUsageSummary, error) {
	planID = strings.TrimSpace(planID)
	summary := domain.SchedulePlanUsageSummary{PlanID: planID, Nodes: []domain.SchedulePlanNodeUsage{}}
	if planID == "" {
		return summary, nil
	}
	var rows []schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("plan_id = ?", planID).Find(&rows).Error; err != nil {
		return domain.SchedulePlanUsageSummary{}, err
	}
	runUsages := make([]domain.TokenUsage, 0, len(rows))
	nodeGroups := make([][]domain.SchedulePlanNodeUsage, 0, len(rows))
	for _, row := range rows {
		var ledger domain.SchedulePlanRun
		if err := json.Unmarshal(row.Payload, &ledger); err != nil {
			return domain.SchedulePlanUsageSummary{}, err
		}
		if summary.ProjectID == "" {
			summary.ProjectID = ledger.ProjectID
		}
		summary.TotalRuns++
		switch ledger.Status {
		case domain.SchedulePlanRunStatusSucceeded:
			summary.SucceededRuns++
		case domain.SchedulePlanRunStatusFailed:
			summary.FailedRuns++
		case domain.SchedulePlanRunStatusCancelled:
			summary.CancelledRuns++
		case domain.SchedulePlanRunStatusSkipped:
			summary.SkippedRuns++
		default:
			summary.ActiveRuns++
		}
		if ledger.Status == domain.SchedulePlanRunStatusWaitingApproval {
			summary.WaitingApprovalRuns++
		}
		if ledger.Usage.InputTokens != 0 || ledger.Usage.OutputTokens != 0 || ledger.Usage.CacheReadTokens != 0 ||
			ledger.Usage.CacheWriteTokens != 0 || ledger.Usage.TotalTokens != 0 || ledger.Usage.CostUSD != 0 ||
			ledger.Usage.CostStatus != "" || ledger.Usage.CostPricingVersion != "" {
			runUsages = append(runUsages, ledger.Usage)
		}
		if len(ledger.NodeUsage) > 0 {
			nodeGroups = append(nodeGroups, ledger.NodeUsage)
		}
	}
	summary.Usage = domain.MergeTokenUsage(runUsages...)
	summary.Nodes = domain.MergeSchedulePlanNodeUsages(nodeGroups...)
	return summary, nil
}
