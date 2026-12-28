package repo

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

var (
	ErrSchedulePlanRunNotFound     = errors.New("schedule plan run not found")
	ErrSchedulePlanRunLeaseLost    = errors.New("schedule plan run lease lost")
	ErrSchedulePlanRunNotRetryable = errors.New("schedule plan run is not retryable")
)

func newSchedulePlanRunID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("spr-%d", time.Now().UTC().UnixNano())
	}
	return "spr-" + hex.EncodeToString(b[:])
}

func newSchedulePlanRunRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UTC().UnixNano())
	}
	return "req-" + hex.EncodeToString(b[:])
}

func cloneSchedulePlanSnapshot(p domain.SchedulePlan) domain.SchedulePlan {
	raw, err := json.Marshal(p)
	if err != nil {
		return p
	}
	var out domain.SchedulePlan
	if json.Unmarshal(raw, &out) != nil {
		return p
	}
	return out
}

func schedulePlanRunRowValues(v domain.SchedulePlanRun) map[string]any {
	return map[string]any{
		"id": v.ID, "plan_id": v.PlanID, "trigger_key": v.TriggerKey,
		"status": v.Status, "run_id": v.RunID,
		"lease_owner": v.LeaseOwner, "lease_until": v.LeaseUntil,
		"queue_seq": v.QueueSeq, "attempts": v.Attempts, "revision": v.Revision,
		"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}
}

func schedulePlanRunRowFromPayload(row schedulePlanRunRow) (domain.SchedulePlanRun, error) {
	var out domain.SchedulePlanRun
	if err := json.Unmarshal(row.Payload, &out); err != nil {
		return domain.SchedulePlanRun{}, err
	}
	return out, nil
}

func (r *SchedulePlansRepo) schedulePlanRunByTriggerTx(tx *gorm.DB, planID, triggerKey string) (domain.SchedulePlanRun, bool, error) {
	var row schedulePlanRunRow
	err := tx.Table("schedule_plan_runs").Where("plan_id = ? AND trigger_key = ?", planID, triggerKey).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.SchedulePlanRun{}, false, nil
	}
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	out, err := schedulePlanRunRowFromPayload(row)
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return out, true, nil
}

func (r *SchedulePlansRepo) turnSchedulePlanRunTerminalTx(tx *gorm.DB, id, status, errMsg, rootCauseNodeID string, blockedNodeIDs []string, finishedAt, now time.Time) (domain.SchedulePlanRun, error) {
	var row schedulePlanRunRow
	if err := r.locking(tx).Where("id = ?", id).First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.SchedulePlanRun{}, ErrSchedulePlanRunNotFound
		}
		return domain.SchedulePlanRun{}, err
	}
	current, err := schedulePlanRunRowFromPayload(row)
	if err != nil {
		return domain.SchedulePlanRun{}, err
	}
	if current.Terminal() {
		return current, nil
	}
	current.Status = status
	if errMsg != "" {
		current.Error = errMsg
	}
	current.RootCauseNodeID = rootCauseNodeID
	if len(blockedNodeIDs) == 0 {
		current.BlockedNodeIDs = nil
	} else {
		current.BlockedNodeIDs = append([]string(nil), blockedNodeIDs...)
	}
	finished := finishedAt.UTC()
	current.FinishedAt = &finished
	current.LeaseOwner = ""
	current.LeaseUntil = nil
	current.UpdatedAt = now.UTC()
	current.Revision++
	if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
		return domain.SchedulePlanRun{}, err
	}
	return current, nil
}

// SchedulePlanRunsForPlan returns the plan's ledger rows newest first.
func (r *SchedulePlansRepo) SchedulePlanRunsForPlan(planID string, limit, offset int) ([]domain.SchedulePlanRun, int, error) {
	return r.SchedulePlanRunsForPlanStatus(planID, "", limit, offset)
}

func (r *SchedulePlansRepo) SchedulePlanRunsForPlanStatus(planID, status string, limit, offset int) ([]domain.SchedulePlanRun, int, error) {
	planID = strings.TrimSpace(planID)
	status = strings.TrimSpace(status)
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}
	query := r.DB.Table("schedule_plan_runs").Where("plan_id = ?", planID)
	if status != "" {
		query = query.Where("status = ?", status)
	}
	var total int64
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var rows []schedulePlanRunRow
	if err := query.Order("created_at DESC, id DESC").Limit(limit).Offset(offset).Find(&rows).Error; err != nil {
		return nil, 0, err
	}
	out := make([]domain.SchedulePlanRun, 0, len(rows))
	for _, row := range rows {
		item, err := schedulePlanRunRowFromPayload(row)
		if err != nil {
			continue
		}
		out = append(out, item)
	}
	return out, int(total), nil
}

func (r *SchedulePlansRepo) SchedulePlanRun(id string) (domain.SchedulePlanRun, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.SchedulePlanRun{}, false
	}
	var row schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.SchedulePlanRun{}, false
	}
	out, err := schedulePlanRunRowFromPayload(row)
	if err != nil {
		return domain.SchedulePlanRun{}, false
	}
	return out, true
}

func (r *SchedulePlansRepo) SchedulePlanRunByRunID(runID string) (domain.SchedulePlanRun, bool) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return domain.SchedulePlanRun{}, false
	}
	var row schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("run_id = ?", runID).Take(&row).Error; err != nil {
		return domain.SchedulePlanRun{}, false
	}
	out, err := schedulePlanRunRowFromPayload(row)
	if err != nil {
		return domain.SchedulePlanRun{}, false
	}
	return out, true
}

// ClaimDueSchedulePlanRuns atomically advances every due plan and writes its
// trigger ledger row in one transaction per plan. Concurrent schedulers
// compete on the plan row lock plus the unique (plan_id, trigger_key) index.
func (r *SchedulePlansRepo) ClaimDueSchedulePlanRuns(now time.Time, leaseOwner string, leaseTTL, grace time.Duration) ([]domain.SchedulePlanRun, error) {
	admissions, err := r.ClaimDueSchedulePlanRunAdmissions(now, leaseOwner, leaseTTL, grace)
	if err != nil {
		return nil, err
	}
	out := make([]domain.SchedulePlanRun, 0, len(admissions))
	for _, admission := range admissions {
		out = append(out, admission.Ledger)
	}
	return out, nil
}

// ClaimDueSchedulePlanRunAdmissions is ClaimDueSchedulePlanRuns with the
// concurrency decision and any cancel_previous displaced rows exposed to the
// scheduler service.
func (r *SchedulePlansRepo) ClaimDueSchedulePlanRunAdmissions(now time.Time, leaseOwner string, leaseTTL, grace time.Duration) ([]SchedulePlanRunAdmission, error) {
	now = now.UTC()
	var rows []schedulePlanRow
	if err := r.DB.Where("enabled = ? AND archived = ?", boolFlag(true), boolFlag(false)).Order("id ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]SchedulePlanRunAdmission, 0)
	for _, row := range rows {
		var p domain.SchedulePlan
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			continue
		}
		if !p.Enabled || p.ArchivedAt != nil || p.NextRunAt == nil || p.NextRunAt.After(now) {
			continue
		}
		admissions, err := r.claimDueSchedulePlan(p.ID, now, leaseOwner, leaseTTL, grace)
		if err != nil {
			return nil, err
		}
		out = append(out, admissions...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		left, right := out[i].Ledger, out[j].Ledger
		if left.ScheduledFor != nil && right.ScheduledFor != nil && !left.ScheduledFor.Equal(*right.ScheduledFor) {
			return left.ScheduledFor.Before(*right.ScheduledFor)
		}
		return left.ID < right.ID
	})
	return out, nil
}

// maxDueSchedulePlanRunOccurrencesPerClaim bounds the work one database
// transaction can do for a plan after a long downtime. Remaining due
// occurrences stay at NextRunAt and are processed deterministically by the
// next scheduler tick.
const maxDueSchedulePlanRunOccurrencesPerClaim = 128

func (r *SchedulePlansRepo) claimDueSchedulePlan(planID string, now time.Time, leaseOwner string, leaseTTL, grace time.Duration) ([]SchedulePlanRunAdmission, error) {
	out := make([]SchedulePlanRunAdmission, 0)
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		if err := r.locking(tx).Where("id = ?", planID).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		var p domain.SchedulePlan
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			return err
		}
		if !p.Enabled || p.ArchivedAt != nil || p.NextRunAt == nil || p.NextRunAt.After(now) {
			return nil
		}
		due := p.NextRunAt.UTC()
		snapshot := cloneSchedulePlanSnapshot(p)
		runAs := p.RunAsUserID
		if runAs <= 0 {
			runAs = p.OwnerUserID
		}
		cursor := due
		hasNext := true
		for processed := 0; !cursor.After(now) && processed < maxDueSchedulePlanRunOccurrencesPerClaim; processed++ {
			scheduledFor := cursor
			triggerKey := domain.TimerSchedulePlanRunTriggerKey(scheduledFor)
			if existing, found, err := r.schedulePlanRunByTriggerTx(tx, p.ID, triggerKey); err != nil {
				return err
			} else if found {
				out = append(out, SchedulePlanRunAdmission{Ledger: existing})
			} else {
				ledger := domain.SchedulePlanRun{
					ID: newSchedulePlanRunID(), PlanID: p.ID, ProjectID: p.ProjectID,
					PlanRevision: p.Revision, WorkflowID: p.WorkflowID, PlanSnapshot: snapshot,
					TriggerOrigin: domain.SchedulePlanTriggerOriginTimer, TriggerKey: triggerKey,
					ScheduledFor: &scheduledFor, RunAsUserID: runAs,
					PlanName: p.Name, Notifications: append([]domain.NotificationBinding(nil), p.Notifications...),
					TraceID:   domain.NewTraceID(),
					CreatedAt: now, UpdatedAt: now, Revision: 1,
				}
				params, err := domain.ResolveSchedulePlanRunParameters(snapshot, nil)
				if err != nil {
					return err
				}
				ledger.Parameters = params
				if now.Sub(scheduledFor) > grace {
					finished := now
					ledger.Status = domain.SchedulePlanRunStatusSkipped
					ledger.SkipReason = domain.SchedulePlanRunSkipMissedGrace
					ledger.FinishedAt = &finished
				}
				admitted, inserted, cancelled, err := r.admitSchedulePlanRunTx(tx, p, ledger, now, leaseOwner, leaseTTL)
				if err != nil {
					return err
				}
				out = append(out, SchedulePlanRunAdmission{Ledger: admitted, Created: inserted, Cancelled: cancelled})
			}
			nextAt, ok := domain.NextSchedulePlanRunAt(snapshot, scheduledFor)
			if !ok {
				hasNext = false
				break
			}
			cursor = nextAt.UTC()
		}
		if hasNext {
			next := cursor
			p.NextRunAt = &next
		} else {
			p.NextRunAt = nil
		}
		p.UpdatedAt = now
		if len(out) == 0 {
			return nil
		}
		return upsert(tx, "schedule_plans", schedulePlanRowValues(p))
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ClaimPendingSchedulePlanRuns leases pending ledger rows whose materializer
// lease is unset or expired. This is the crash/restart recovery path.
func (r *SchedulePlansRepo) ClaimPendingSchedulePlanRuns(now time.Time, leaseOwner string, leaseTTL time.Duration) ([]domain.SchedulePlanRun, error) {
	now = now.UTC()
	var rows []schedulePlanRunRow
	if err := r.DB.Table("schedule_plan_runs").Where("status = ?", domain.SchedulePlanRunStatusPending).
		Order("created_at ASC, id ASC").Limit(100).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SchedulePlanRun, 0)
	for _, row := range rows {
		ledger, claimed, err := r.claimPendingSchedulePlanRun(row.ID, now, leaseOwner, leaseTTL)
		if err != nil {
			return nil, err
		}
		if claimed {
			out = append(out, ledger)
		}
	}
	return out, nil
}

func (r *SchedulePlansRepo) claimPendingSchedulePlanRun(id string, now time.Time, leaseOwner string, leaseTTL time.Duration) (domain.SchedulePlanRun, bool, error) {
	var out domain.SchedulePlanRun
	claimed := false
	err := r.DB.Transaction(func(tx *gorm.DB) error {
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
		if current.Status != domain.SchedulePlanRunStatusPending {
			return nil
		}
		if current.LeaseOwner != "" && current.LeaseUntil != nil && current.LeaseUntil.After(now) {
			return nil
		}
		until := now.Add(leaseTTL)
		current.LeaseOwner = leaseOwner
		current.LeaseUntil = &until
		current.Attempts++
		current.UpdatedAt = now
		current.Revision++
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		claimed = true
		return nil
	})
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return out, claimed, nil
}

// CreateManualSchedulePlanRun records a manual trigger for the current plan
// snapshot. Repeated calls with the same idempotency key return the original
// ledger row without creating a second trigger.
func (r *SchedulePlansRepo) CreateManualSchedulePlanRun(planID, idempotencyKey string, parameters map[string]string, requestedByUserID int64, leaseOwner string, leaseTTL time.Duration, now time.Time) (domain.SchedulePlanRun, bool, error) {
	admission, err := r.AdmitManualSchedulePlanRun(planID, idempotencyKey, parameters, requestedByUserID, leaseOwner, leaseTTL, now)
	if err != nil {
		return domain.SchedulePlanRun{}, false, err
	}
	return admission.Ledger, admission.Created, nil
}

// AdmitManualSchedulePlanRun records a manual trigger under the plan's
// concurrency policy. Repeated calls with the same idempotency key return the
// original ledger row without consuming another slot.
func (r *SchedulePlansRepo) AdmitManualSchedulePlanRun(planID, idempotencyKey string, parameters map[string]string, requestedByUserID int64, leaseOwner string, leaseTTL time.Duration, now time.Time) (SchedulePlanRunAdmission, error) {
	now = now.UTC()
	planID = strings.TrimSpace(planID)
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if len(idempotencyKey) > domain.MaxSchedulePlanRunIdempotencyKeyLength {
		return SchedulePlanRunAdmission{}, fmt.Errorf("idempotency key is too long")
	}
	if idempotencyKey == "" {
		idempotencyKey = newSchedulePlanRunRequestID()
	}
	var out SchedulePlanRunAdmission
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		if err := r.locking(tx).Where("id = ?", planID).First(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrSchedulePlanNotFound
			}
			return err
		}
		var p domain.SchedulePlan
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			return err
		}
		triggerKey := domain.ManualSchedulePlanRunTriggerKey(idempotencyKey)
		if existing, found, err := r.schedulePlanRunByTriggerTx(tx, p.ID, triggerKey); err != nil {
			return err
		} else if found {
			out = SchedulePlanRunAdmission{Ledger: existing}
			return nil
		}
		if p.ArchivedAt != nil {
			return ErrSchedulePlanArchived
		}
		resolved, err := domain.ResolveSchedulePlanRunParameters(p, parameters)
		if err != nil {
			return err
		}
		runAs := p.RunAsUserID
		if runAs <= 0 {
			runAs = p.OwnerUserID
		}
		ledger := domain.SchedulePlanRun{
			ID: newSchedulePlanRunID(), PlanID: p.ID, ProjectID: p.ProjectID,
			PlanRevision: p.Revision, WorkflowID: p.WorkflowID, PlanSnapshot: cloneSchedulePlanSnapshot(p),
			TriggerOrigin: domain.SchedulePlanTriggerOriginManual, TriggerKey: triggerKey,
			IdempotencyKey: idempotencyKey, Parameters: resolved,
			RequestedByUserID: requestedByUserID, RunAsUserID: runAs,
			PlanName: p.Name, Notifications: append([]domain.NotificationBinding(nil), p.Notifications...),
			TraceID:   domain.NewTraceID(),
			CreatedAt: now, UpdatedAt: now, Revision: 1,
		}
		admitted, inserted, cancelled, err := r.admitSchedulePlanRunTx(tx, p, ledger, now, leaseOwner, leaseTTL)
		if err != nil {
			return err
		}
		out = SchedulePlanRunAdmission{Ledger: admitted, Created: inserted, Cancelled: cancelled}
		return nil
	})
	if err != nil {
		return SchedulePlanRunAdmission{}, err
	}
	return out, nil
}

// AdmitRetrySchedulePlanRun records a new manual plan run cloned from a
// failed ledger's frozen snapshot. The source terminal ledger is left
// untouched; repeating the same idempotency key returns the same new ledger.
func (r *SchedulePlansRepo) AdmitRetrySchedulePlanRun(sourceID, idempotencyKey string, requestedByUserID int64, leaseOwner string, leaseTTL time.Duration, now time.Time) (SchedulePlanRunAdmission, error) {
	now = now.UTC()
	sourceID = strings.TrimSpace(sourceID)
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if len(idempotencyKey) > domain.MaxSchedulePlanRunIdempotencyKeyLength {
		return SchedulePlanRunAdmission{}, fmt.Errorf("idempotency key is too long")
	}
	if idempotencyKey == "" {
		idempotencyKey = newSchedulePlanRunRequestID()
	}
	var out SchedulePlanRunAdmission
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var sourceRow schedulePlanRunRow
		if err := r.locking(tx).Where("id = ?", sourceID).First(&sourceRow).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrSchedulePlanRunNotFound
			}
			return err
		}
		source, err := schedulePlanRunRowFromPayload(sourceRow)
		if err != nil {
			return err
		}
		if source.Status != domain.SchedulePlanRunStatusFailed {
			return ErrSchedulePlanRunNotRetryable
		}
		triggerKey := domain.RetrySchedulePlanRunTriggerKey(source.ID, idempotencyKey)
		if existing, found, err := r.schedulePlanRunByTriggerTx(tx, source.PlanID, triggerKey); err != nil {
			return err
		} else if found {
			out = SchedulePlanRunAdmission{Ledger: existing}
			return nil
		}
		snapshot := cloneSchedulePlanSnapshot(source.PlanSnapshot)
		snapshot.ID = source.PlanID
		if snapshot.ProjectID == "" {
			snapshot.ProjectID = source.ProjectID
		}
		runAs := source.RunAsUserID
		if runAs <= 0 {
			runAs = snapshot.OwnerUserID
		}
		ledger := domain.SchedulePlanRun{
			ID: newSchedulePlanRunID(), PlanID: source.PlanID, ProjectID: source.ProjectID,
			PlanRevision: source.PlanRevision, WorkflowID: source.WorkflowID, PlanSnapshot: snapshot,
			TriggerOrigin: domain.SchedulePlanTriggerOriginManual, TriggerKey: triggerKey,
			IdempotencyKey: idempotencyKey, Parameters: cloneStringMap(source.Parameters),
			RequestedByUserID: requestedByUserID, RunAsUserID: runAs,
			PlanName: source.PlanName, Notifications: append([]domain.NotificationBinding(nil), source.Notifications...),
			TraceID:   domain.NewTraceID(),
			CreatedAt: now, UpdatedAt: now, Revision: 1,
		}
		admitted, inserted, cancelled, err := r.admitSchedulePlanRunTx(tx, snapshot, ledger, now, leaseOwner, leaseTTL)
		if err != nil {
			return err
		}
		out = SchedulePlanRunAdmission{Ledger: admitted, Created: inserted, Cancelled: cancelled}
		return nil
	})
	if err != nil {
		return SchedulePlanRunAdmission{}, err
	}
	return out, nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// RenewSchedulePlanRunLease extends the materialization lease owned by
// leaseOwner. A lost ownership, cleared lease or expiry returns
// ErrSchedulePlanRunLeaseLost so the caller stops heartbeating and lets
// recovery claim the row.
func (r *SchedulePlansRepo) RenewSchedulePlanRunLease(id, leaseOwner string, now time.Time, leaseTTL time.Duration) (domain.SchedulePlanRun, error) {
	now = now.UTC()
	if leaseTTL <= 0 {
		return domain.SchedulePlanRun{}, fmt.Errorf("lease ttl must be positive")
	}
	var out domain.SchedulePlanRun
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
		if current.Terminal() || current.Status != domain.SchedulePlanRunStatusPending ||
			current.LeaseOwner != leaseOwner || current.LeaseUntil == nil || !current.LeaseUntil.After(now) {
			return ErrSchedulePlanRunLeaseLost
		}
		until := now.Add(leaseTTL)
		current.LeaseUntil = &until
		current.UpdatedAt = now
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		return nil
	})
	return out, err
}

// CompleteSchedulePlanRunMaterialized links the created run to the ledger and
// moves it from pending to running. A lost or expired lease returns
// ErrSchedulePlanRunLeaseLost and leaves the row for recovery.
func (r *SchedulePlansRepo) CompleteSchedulePlanRunMaterialized(id, runID, leaseOwner string, now time.Time) (domain.SchedulePlanRun, error) {
	now = now.UTC()
	var out domain.SchedulePlanRun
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
		if current.Status == domain.SchedulePlanRunStatusRunning && current.RunID == runID {
			out = current
			return nil
		}
		if current.LeaseOwner != leaseOwner || current.LeaseUntil == nil || !current.LeaseUntil.After(now) {
			return ErrSchedulePlanRunLeaseLost
		}
		current.RunID = runID
		current.Status = domain.SchedulePlanRunStatusRunning
		if current.StartedAt == nil {
			started := now
			current.StartedAt = &started
		}
		current.LeaseOwner = ""
		current.LeaseUntil = nil
		current.UpdatedAt = now
		current.Revision++
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		return nil
	})
	return out, err
}

// FailSchedulePlanRunMaterialization records a launch failure when the caller
// still owns the materializer lease.
func (r *SchedulePlansRepo) FailSchedulePlanRunMaterialization(id, leaseOwner, errMsg string, now time.Time) (domain.SchedulePlanRun, error) {
	now = now.UTC()
	var out domain.SchedulePlanRun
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
		if current.LeaseOwner != leaseOwner || current.LeaseUntil == nil || !current.LeaseUntil.After(now) {
			return ErrSchedulePlanRunLeaseLost
		}
		current.Status = domain.SchedulePlanRunStatusFailed
		current.Error = errMsg
		finished := now
		current.FinishedAt = &finished
		current.LeaseOwner = ""
		current.LeaseUntil = nil
		current.UpdatedAt = now
		current.Revision++
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		return nil
	})
	return out, err
}

// SyncSchedulePlanRunFromRun mirrors a terminal run state onto its ledger row
// and keeps failure attribution updated while the linked run is still waiting
// or running. Terminal ledger records are never rewritten.
func (r *SchedulePlansRepo) SyncSchedulePlanRunFromRun(id, status, errMsg, rootCauseNodeID string, blockedNodeIDs []string, finishedAt, now time.Time) (domain.SchedulePlanRun, error) {
	var out domain.SchedulePlanRun
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		if domain.TerminalRunStatus(status) {
			var err error
			out, err = r.turnSchedulePlanRunTerminalTx(tx, id, status, errMsg, rootCauseNodeID, blockedNodeIDs, finishedAt, now)
			return err
		}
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
		desiredStatus := strings.TrimSpace(status)
		if desiredStatus == "waiting" {
			desiredStatus = domain.SchedulePlanRunStatusWaitingApproval
		}
		if desiredStatus == "" || (desiredStatus != domain.SchedulePlanRunStatusRunning && desiredStatus != domain.SchedulePlanRunStatusWaitingApproval && desiredStatus != domain.SchedulePlanRunStatusRetrying) {
			desiredStatus = current.Status
		}
		if current.Terminal() || (current.Status == desiredStatus && current.RootCauseNodeID == rootCauseNodeID && slices.Equal(current.BlockedNodeIDs, blockedNodeIDs)) {
			out = current
			return nil
		}
		current.Status = desiredStatus
		current.RootCauseNodeID = rootCauseNodeID
		if len(blockedNodeIDs) == 0 {
			current.BlockedNodeIDs = nil
		} else {
			current.BlockedNodeIDs = append([]string(nil), blockedNodeIDs...)
		}
		current.UpdatedAt = now.UTC()
		current.Revision++
		if err := upsert(tx, "schedule_plan_runs", schedulePlanRunRowValues(current)); err != nil {
			return err
		}
		out = current
		return nil
	})
	return out, err
}

// CancelPendingSchedulePlanRun cancels a trigger that has not yet produced a
// run. It returns changed=false when the ledger already moved past pending.
func (r *SchedulePlansRepo) CancelPendingSchedulePlanRun(id string, now time.Time) (domain.SchedulePlanRun, bool, error) {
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
		if current.Terminal() || (current.Status != domain.SchedulePlanRunStatusPending && current.Status != domain.SchedulePlanRunStatusQueued) {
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
