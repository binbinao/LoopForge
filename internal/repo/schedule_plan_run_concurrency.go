package repo

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

// SchedulePlanRunAdmission is the outcome of one trigger admission. Cancelled
// carries the active ledger rows a cancel_previous policy displaced into the
// transitional cancelling state; the service cancels their linked runs before
// it launches the admitted trigger, then marks those rows terminal cancelled.
type SchedulePlanRunAdmission struct {
	Ledger    domain.SchedulePlanRun
	Created   bool
	Cancelled []domain.SchedulePlanRun
}

func schedulePlanConcurrencyPolicy(p domain.SchedulePlan) (string, int) {
	policy := strings.ToLower(strings.TrimSpace(p.ConcurrencyPolicy))
	switch policy {
	case domain.ConcurrencyPolicyQueue, domain.ConcurrencyPolicyCancelPrevious:
	default:
		policy = domain.ConcurrencyPolicySkip
	}
	maxConcurrent := p.MaxConcurrent
	if maxConcurrent < 1 {
		maxConcurrent = domain.DefaultSchedulePlanMaxConcurrent
	}
	return policy, maxConcurrent
}

func schedulePlanRunsFromRows(rows []schedulePlanRunRow) ([]domain.SchedulePlanRun, error) {
	out := make([]domain.SchedulePlanRun, 0, len(rows))
	for _, row := range rows {
		item, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func (r *SchedulePlansRepo) activeSchedulePlanRunsTx(tx *gorm.DB, planID string) ([]domain.SchedulePlanRun, error) {
	var rows []schedulePlanRunRow
	if err := r.locking(tx.Table("schedule_plan_runs")).
		Where("plan_id = ? AND status IN ?", planID, []string{domain.SchedulePlanRunStatusPending, domain.SchedulePlanRunStatusRunning, domain.SchedulePlanRunStatusWaitingApproval, domain.SchedulePlanRunStatusRetrying}).
		Order("queue_seq ASC, created_at ASC, id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	return schedulePlanRunsFromRows(rows)
}

func (r *SchedulePlansRepo) nextSchedulePlanQueueSeqTx(tx *gorm.DB, planID string) (int64, error) {
	row := tx.Table("schedule_plan_runs").Where("plan_id = ?", planID).
		Select("COALESCE(MAX(queue_seq), 0)").Row()
	var maxSeq int64
	if err := row.Scan(&maxSeq); err != nil {
		return 0, err
	}
	return maxSeq + 1, nil
}

func (r *SchedulePlansRepo) cancelSchedulePlanRunTx(tx *gorm.DB, current domain.SchedulePlanRun, now time.Time) (domain.SchedulePlanRun, error) {
	now = now.UTC()
	current.Status = domain.SchedulePlanRunStatusCancelled
	finished := now
	current.FinishedAt = &finished
	current.LeaseOwner = ""
	current.LeaseUntil = nil
	current.UpdatedAt = now
	current.Revision++
	if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
		return domain.SchedulePlanRun{}, err
	}
	return current, nil
}

// displaceSchedulePlanRunTx moves an active ledger row into the durable
// cancelling intent state inside the admission transaction. It must not mark
// the ledger terminal yet: cancel_previous can only commit cancellation after
// the linked run (or its deterministic pending run) is confirmed cancelled,
// otherwise a crash or cancellation error would strand a live run behind a
// terminal ledger that recovery no longer scans.
func (r *SchedulePlansRepo) displaceSchedulePlanRunTx(tx *gorm.DB, current domain.SchedulePlanRun, now time.Time) (domain.SchedulePlanRun, error) {
	now = now.UTC()
	current.Status = domain.SchedulePlanRunStatusCancelling
	current.LeaseOwner = ""
	current.LeaseUntil = nil
	current.UpdatedAt = now
	current.Revision++
	if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
		return domain.SchedulePlanRun{}, err
	}
	return current, nil
}

// admitSchedulePlanRunTx applies the plan's concurrency policy under the plan
// row lock. A ledger pre-marked skipped (missed catch-up grace) is stored as is
// and does not consume or displace an active slot.
func (r *SchedulePlansRepo) admitSchedulePlanRunTx(tx *gorm.DB, p domain.SchedulePlan, ledger domain.SchedulePlanRun, now time.Time, leaseOwner string, leaseTTL time.Duration) (domain.SchedulePlanRun, bool, []domain.SchedulePlanRun, error) {
	now = now.UTC()
	if ledger.Status == domain.SchedulePlanRunStatusSkipped {
		if err := tx.Table("schedule_plan_runs").Create(schedulePlanRunRowValues(ledger)).Error; err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		return ledger, true, nil, nil
	}
	policy, maxConcurrent := schedulePlanConcurrencyPolicy(p)
	active, err := r.activeSchedulePlanRunsTx(tx, p.ID)
	if err != nil {
		return domain.SchedulePlanRun{}, false, nil, err
	}
	startPending := func() (domain.SchedulePlanRun, error) {
		seq, err := r.nextSchedulePlanQueueSeqTx(tx, p.ID)
		if err != nil {
			return domain.SchedulePlanRun{}, err
		}
		ledger.Status = domain.SchedulePlanRunStatusPending
		ledger.LeaseOwner = leaseOwner
		until := now.Add(leaseTTL)
		ledger.LeaseUntil = &until
		ledger.Attempts = 1
		ledger.QueueSeq = seq
		ledger.SkipReason = ""
		ledger.QueueReason = ""
		ledger.QueuedAt = nil
		ledger.UpdatedAt = now
		if err := tx.Table("schedule_plan_runs").Create(schedulePlanRunRowValues(ledger)).Error; err != nil {
			return domain.SchedulePlanRun{}, err
		}
		return ledger, nil
	}
	queueLedger := func() (domain.SchedulePlanRun, error) {
		seq, err := r.nextSchedulePlanQueueSeqTx(tx, p.ID)
		if err != nil {
			return domain.SchedulePlanRun{}, err
		}
		queuedAt := now
		ledger.Status = domain.SchedulePlanRunStatusQueued
		ledger.QueueReason = domain.SchedulePlanRunQueueMaxConcurrent
		ledger.QueuedAt = &queuedAt
		ledger.QueueSeq = seq
		ledger.LeaseOwner = ""
		ledger.LeaseUntil = nil
		ledger.Attempts = 0
		ledger.UpdatedAt = now
		if err := tx.Table("schedule_plan_runs").Create(schedulePlanRunRowValues(ledger)).Error; err != nil {
			return domain.SchedulePlanRun{}, err
		}
		return ledger, nil
	}
	if policy == domain.ConcurrencyPolicyQueue {
		var queuedCount int64
		if err := tx.Table("schedule_plan_runs").
			Where("plan_id = ? AND status = ?", p.ID, domain.SchedulePlanRunStatusQueued).
			Count(&queuedCount).Error; err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		if queuedCount == 0 && len(active) < maxConcurrent {
			admitted, err := startPending()
			if err != nil {
				return domain.SchedulePlanRun{}, false, nil, err
			}
			return admitted, true, nil, nil
		}
		queued, err := queueLedger()
		if err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		return queued, true, nil, nil
	}
	if len(active) < maxConcurrent {
		admitted, err := startPending()
		if err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		return admitted, true, nil, nil
	}
	switch policy {
	case domain.ConcurrencyPolicyCancelPrevious:
		overflow := len(active) - maxConcurrent + 1
		if overflow < 1 {
			overflow = 1
		}
		cancelled := make([]domain.SchedulePlanRun, 0, overflow)
		for i := 0; i < overflow && i < len(active); i++ {
			displaced, err := r.displaceSchedulePlanRunTx(tx, active[i], now)
			if err != nil {
				return domain.SchedulePlanRun{}, false, nil, err
			}
			cancelled = append(cancelled, displaced)
		}
		admitted, err := startPending()
		if err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		return admitted, true, cancelled, nil
	default:
		finished := now
		ledger.Status = domain.SchedulePlanRunStatusSkipped
		ledger.SkipReason = domain.SchedulePlanRunSkipMaxConcurrent
		ledger.FinishedAt = &finished
		ledger.LeaseOwner = ""
		ledger.LeaseUntil = nil
		ledger.Attempts = 0
		ledger.UpdatedAt = now
		if err := tx.Table("schedule_plan_runs").Create(schedulePlanRunRowValues(ledger)).Error; err != nil {
			return domain.SchedulePlanRun{}, false, nil, err
		}
		return ledger, true, nil, nil
	}
}

// DrainQueuedSchedulePlanRuns promotes queued trigger rows into pending rows
// with a materialization lease, oldest queue sequence first, only while the
// plan has free concurrency slots.
func (r *SchedulePlansRepo) DrainQueuedSchedulePlanRuns(now time.Time, leaseOwner string, leaseTTL time.Duration) ([]domain.SchedulePlanRun, error) {
	now = now.UTC()
	var planIDs []string
	if err := r.DB.Table("schedule_plan_runs").
		Where("status = ?", domain.SchedulePlanRunStatusQueued).
		Distinct().Order("plan_id ASC").Pluck("plan_id", &planIDs).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SchedulePlanRun, 0)
	for _, planID := range planIDs {
		promoted, err := r.drainQueuedSchedulePlan(planID, now, leaseOwner, leaseTTL)
		if err != nil {
			return nil, err
		}
		out = append(out, promoted...)
	}
	return out, nil
}

func (r *SchedulePlansRepo) drainQueuedSchedulePlan(planID string, now time.Time, leaseOwner string, leaseTTL time.Duration) ([]domain.SchedulePlanRun, error) {
	now = now.UTC()
	var out []domain.SchedulePlanRun
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var planRow schedulePlanRow
		planFound := true
		if err := r.locking(tx).Where("id = ?", planID).First(&planRow).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				planFound = false
			} else {
				return err
			}
		}
		maxConcurrent := domain.DefaultSchedulePlanMaxConcurrent
		if planFound {
			var p domain.SchedulePlan
			if err := unmarshalSchedulePlanRow(planRow, &p); err != nil {
				return err
			}
			_, maxConcurrent = schedulePlanConcurrencyPolicy(p)
		}
		var queuedRows []schedulePlanRunRow
		if err := r.locking(tx.Table("schedule_plan_runs")).
			Where("plan_id = ? AND status = ?", planID, domain.SchedulePlanRunStatusQueued).
			Order("queue_seq ASC, created_at ASC, id ASC").Limit(100).Find(&queuedRows).Error; err != nil {
			return err
		}
		if len(queuedRows) == 0 {
			return nil
		}
		queued, err := schedulePlanRunsFromRows(queuedRows)
		if err != nil {
			return err
		}
		if !planFound {
			_, maxConcurrent = schedulePlanConcurrencyPolicy(queued[0].PlanSnapshot)
		}
		active, err := r.activeSchedulePlanRunsTx(tx, planID)
		if err != nil {
			return err
		}
		slots := maxConcurrent - len(active)
		if slots <= 0 {
			return nil
		}
		if slots > len(queued) {
			slots = len(queued)
		}
		for i := 0; i < slots; i++ {
			current := queued[i]
			current.Status = domain.SchedulePlanRunStatusPending
			current.LeaseOwner = leaseOwner
			until := now.Add(leaseTTL)
			current.LeaseUntil = &until
			current.Attempts++
			current.UpdatedAt = now
			current.Revision++
			if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
				return err
			}
			out = append(out, current)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func unmarshalSchedulePlanRow(row schedulePlanRow, p *domain.SchedulePlan) error {
	if len(row.Payload) == 0 {
		return nil
	}
	return json.Unmarshal(row.Payload, p)
}

// CancellingSchedulePlanRuns returns ledgers whose displacement or explicit
// cancellation still needs linked-run cleanup before becoming terminal.
func (r *SchedulePlansRepo) CancellingSchedulePlanRuns() ([]domain.SchedulePlanRun, error) {
	var rows []schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("status = ?", domain.SchedulePlanRunStatusCancelling).
		Order("updated_at ASC, id ASC").Limit(500).Find(&rows).Error; err != nil {
		return nil, err
	}
	return schedulePlanRunsFromRows(rows)
}

// CancelledSchedulePlanRunsWithActiveRun finds legacy or crash-stranded
// terminal cancelled ledgers that still point at a non-terminal run, including
// pending-displaced rows whose RunID was never linked. Recovery cancels those
// orphan runs even though the ledger itself is terminal.
func (r *SchedulePlansRepo) CancelledSchedulePlanRunsWithActiveRun(limit int) ([]domain.SchedulePlanRun, error) {
	if limit <= 0 {
		limit = 200
	}
	var rows []schedulePlanRunRow
	err := r.DB.Table("schedule_plan_runs AS l").
		Select("l.*").
		Where("l.status = ?", domain.SchedulePlanRunStatusCancelled).
		Where("EXISTS (SELECT 1 FROM runs r WHERE (r.schedule_plan_run_id = l.id OR (l.run_id <> '' AND r.id = l.run_id)) AND r.status NOT IN ?)",
			[]string{"succeeded", "failed", "cancelled"}).
		Order("l.updated_at ASC, l.id ASC").Limit(limit).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return schedulePlanRunsFromRows(rows)
}

// SchedulePlanRunLinkedRunID resolves the run linked to a ledger row even when
// the ledger has not recorded RunID yet (for example a crash between run
// creation and materialization completion).
func (r *SchedulePlansRepo) SchedulePlanRunLinkedRunID(planRunID string) (string, bool) {
	planRunID = strings.TrimSpace(planRunID)
	if planRunID == "" {
		return "", false
	}
	var row struct {
		ID string `gorm:"column:id"`
	}
	if err := r.DB.Table("runs").Select("id").Where("schedule_plan_run_id = ?", planRunID).
		Order("updated_at DESC, id DESC").Limit(1).Scan(&row).Error; err != nil || row.ID == "" {
		return "", false
	}
	return row.ID, true
}

// RunningSchedulePlanRuns returns running ledger rows so a scheduler tick can
// mirror terminal runs before making concurrency decisions.
func (r *SchedulePlansRepo) RunningSchedulePlanRuns() ([]domain.SchedulePlanRun, error) {
	var rows []schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("status IN ?", []string{domain.SchedulePlanRunStatusRunning, domain.SchedulePlanRunStatusWaitingApproval, domain.SchedulePlanRunStatusRetrying}).
		Order("created_at ASC, id ASC").Limit(500).Find(&rows).Error; err != nil {
		return nil, err
	}
	return schedulePlanRunsFromRows(rows)
}

// RunningSchedulePlanRunsForPlan returns one plan's running ledger rows.
func (r *SchedulePlansRepo) RunningSchedulePlanRunsForPlan(planID string) ([]domain.SchedulePlanRun, error) {
	var rows []schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("plan_id = ? AND status IN ?", strings.TrimSpace(planID), []string{domain.SchedulePlanRunStatusRunning, domain.SchedulePlanRunStatusWaitingApproval, domain.SchedulePlanRunStatusRetrying}).
		Order("created_at ASC, id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	return schedulePlanRunsFromRows(rows)
}

// RequestSchedulePlanRunCancellation moves any non-terminal ledger row into
// the durable cancelling state and clears its materialization lease so an
// in-flight launcher can no longer complete the row. Repeating the request is
// idempotent.
func (r *SchedulePlansRepo) RequestSchedulePlanRunCancellation(id string, now time.Time) (domain.SchedulePlanRun, bool, error) {
	now = now.UTC()
	var out domain.SchedulePlanRun
	changed := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRunRow
		if err := r.locking(tx).Where("id = ?", id).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrSchedulePlanRunNotFound
			}
			return err
		}
		current, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			return err
		}
		if current.Terminal() || current.Status == domain.SchedulePlanRunStatusCancelling {
			out = current
			return nil
		}
		updated, err := r.displaceSchedulePlanRunTx(tx, current, now)
		if err != nil {
			return err
		}
		out = updated
		changed = true
		return nil
	})
	return out, changed, err
}

// ReleaseSchedulePlanRunLease clears a pending materialization lease owned by
// leaseOwner so another scheduler can immediately retry the row.
func (r *SchedulePlansRepo) ReleaseSchedulePlanRunLease(id, leaseOwner string, now time.Time) error {
	now = now.UTC()
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRunRow
		if err := r.locking(tx).Where("id = ?", id).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		current, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			return err
		}
		if current.Terminal() || current.Status != domain.SchedulePlanRunStatusPending || current.LeaseOwner != leaseOwner {
			return nil
		}
		current.LeaseOwner = ""
		current.LeaseUntil = nil
		current.UpdatedAt = now
		current.Revision++
		return upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current))
	})
}

// CancelSchedulePlanRun cancels any non-terminal ledger row. It is used for a
// running ledger whose plan-level cancellation has been requested, so a late
// materialization result can never rewrite the terminal outcome.
func (r *SchedulePlansRepo) CancelSchedulePlanRun(id string, now time.Time) (domain.SchedulePlanRun, bool, error) {
	now = now.UTC()
	var out domain.SchedulePlanRun
	changed := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRunRow
		if err := r.locking(tx).Where("id = ?", id).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrSchedulePlanRunNotFound
			}
			return err
		}
		current, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			return err
		}
		if current.Terminal() {
			out = current
			return nil
		}
		updated, err := r.cancelSchedulePlanRunTx(tx, current, now)
		if err != nil {
			return err
		}
		out = updated
		changed = true
		return nil
	})
	return out, changed, err
}
