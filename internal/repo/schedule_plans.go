package repo

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

var (
	ErrSchedulePlanNotFound         = errors.New("schedule plan not found")
	ErrSchedulePlanExists           = errors.New("schedule plan already exists")
	ErrSchedulePlanRevisionConflict = errors.New("schedule plan revision conflict")
	ErrSchedulePlanProjectChanged   = errors.New("schedule plan project cannot be changed")
	ErrSchedulePlanArchived         = errors.New("schedule plan is archived")
	ErrSchedulePlanEnabled          = errors.New("schedule plan must be disabled before deletion")
)

// SchedulePlansRepo owns SchedulePlan persistence, revisions and lifecycle
// transitions. It stores the frozen workflow snapshot inside the plan payload.
type SchedulePlansRepo struct {
	*deps
}

func newSchedulePlanID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("spl-%d", time.Now().UTC().UnixNano())
	}
	return "spl-" + hex.EncodeToString(b[:])
}

func boolFlag(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (r *SchedulePlansRepo) SchedulePlans() []domain.SchedulePlan {
	out := payloadList[domain.SchedulePlan](r.DB, "schedule_plans", "")
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Name == out[j].Name {
			return out[i].ID < out[j].ID
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func (r *SchedulePlansRepo) SchedulePlan(id string) (domain.SchedulePlan, bool) {
	return payloadOne[domain.SchedulePlan](r.DB, "schedule_plans", strings.TrimSpace(id))
}

func schedulePlanRowValues(v domain.SchedulePlan) map[string]any {
	return map[string]any{
		"id": v.ID, "project_id": v.ProjectID, "name": v.Name,
		"enabled": boolFlag(v.Enabled), "archived": boolFlag(v.ArchivedAt != nil),
		"revision": v.Revision, "payload": mustJSON(v),
		"created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	}
}

func schedulePlanRevisionConflict(current int) error {
	return fmt.Errorf("%w: current revision is %d", ErrSchedulePlanRevisionConflict, current)
}

// PutSchedulePlan creates a plan when expectedRevision is zero, or updates it
// under the row lock when the stored revision matches expectedRevision.
// CreatedAt, project ownership, creator and archive state are server managed.
func (r *SchedulePlansRepo) PutSchedulePlan(v domain.SchedulePlan, expectedRevision int) (domain.SchedulePlan, error) {
	var out domain.SchedulePlan
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		err := r.locking(tx).Where("id = ?", v.ID).First(&row).Error
		exists := err == nil
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if exists && expectedRevision == 0 {
			return ErrSchedulePlanExists
		}
		if !exists && expectedRevision > 0 {
			return ErrSchedulePlanNotFound
		}
		now := time.Now().UTC()
		if !exists {
			if strings.TrimSpace(v.ID) == "" {
				v.ID = newSchedulePlanID()
			}
			v.ID = strings.TrimSpace(v.ID)
			if len(v.ID) > 64 {
				v.ID = v.ID[:64]
			}
			v.Revision = 1
			v.CreatedAt = now
			v.ArchivedAt = nil
			v.ArchivedBy = 0
		} else {
			var current domain.SchedulePlan
			if err := json.Unmarshal(row.Payload, &current); err != nil {
				return err
			}
			if expectedRevision <= 0 || current.Revision != expectedRevision {
				return schedulePlanRevisionConflict(current.Revision)
			}
			if current.ArchivedAt != nil {
				return ErrSchedulePlanArchived
			}
			if v.ProjectID != "" && v.ProjectID != current.ProjectID {
				return ErrSchedulePlanProjectChanged
			}
			v.ID = current.ID
			v.ProjectID = current.ProjectID
			v.CreatedAt = current.CreatedAt
			v.OwnerUserID = current.OwnerUserID
			v.ArchivedAt = current.ArchivedAt
			v.ArchivedBy = current.ArchivedBy
			v.Revision = current.Revision + 1
			if v.Enabled {
				if !current.Enabled {
					v.EnabledAt = now
				} else if v.EnabledAt.IsZero() {
					v.EnabledAt = current.EnabledAt
				}
			} else {
				v.EnabledAt = current.EnabledAt
			}
		}
		v.UpdatedAt = now
		if v.Enabled && v.EnabledAt.IsZero() {
			v.EnabledAt = now
		}
		if v.ArchivedAt != nil {
			v.Enabled = false
		}
		if v.Enabled {
			if next, ok := domain.NextSchedulePlanRunAt(v, now); ok {
				v.NextRunAt = &next
			} else {
				v.NextRunAt = nil
			}
		} else {
			v.NextRunAt = nil
		}
		if err := upsert(tx, "schedule_plans", schedulePlanRowValues(v)); err != nil {
			return err
		}
		out = v
		return nil
	})
	if err != nil {
		return domain.SchedulePlan{}, err
	}
	return out, nil
}

// SetSchedulePlanEnabled toggles a plan without touching its configuration.
// A zero expectedRevision is accepted only by the dedicated action endpoint.
func (r *SchedulePlansRepo) SetSchedulePlanEnabled(id string, enabled bool, expectedRevision int) (domain.SchedulePlan, error) {
	var out domain.SchedulePlan
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		err := r.locking(tx).Where("id = ?", id).First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSchedulePlanNotFound
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(row.Payload, &out); err != nil {
			return err
		}
		if expectedRevision > 0 && out.Revision != expectedRevision {
			return schedulePlanRevisionConflict(out.Revision)
		}
		if out.ArchivedAt != nil {
			return ErrSchedulePlanArchived
		}
		if out.Enabled == enabled {
			return nil
		}
		now := time.Now().UTC()
		out.Enabled = enabled
		if enabled {
			out.EnabledAt = now
		}
		out.UpdatedAt = now
		out.Revision++
		if enabled {
			if next, ok := domain.NextSchedulePlanRunAt(out, now); ok {
				out.NextRunAt = &next
			} else {
				out.NextRunAt = nil
			}
		} else {
			out.NextRunAt = nil
		}
		return upsert(tx, "schedule_plans", schedulePlanRowValues(out))
	})
	if err != nil {
		return domain.SchedulePlan{}, err
	}
	return out, nil
}

// ArchiveSchedulePlan disables and hides a plan while retaining the record.
// Archiving an already archived plan is idempotent.
func (r *SchedulePlansRepo) ArchiveSchedulePlan(id string, expectedRevision int, actorID int64) (domain.SchedulePlan, error) {
	var out domain.SchedulePlan
	err := r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		err := r.locking(tx).Where("id = ?", id).First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSchedulePlanNotFound
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(row.Payload, &out); err != nil {
			return err
		}
		if expectedRevision > 0 && out.Revision != expectedRevision {
			return schedulePlanRevisionConflict(out.Revision)
		}
		if out.ArchivedAt != nil {
			return nil
		}
		now := time.Now().UTC()
		out.ArchivedAt = &now
		out.ArchivedBy = actorID
		out.Enabled = false
		out.NextRunAt = nil
		out.UpdatedAt = now
		out.Revision++
		return upsert(tx, "schedule_plans", schedulePlanRowValues(out))
	})
	if err != nil {
		return domain.SchedulePlan{}, err
	}
	return out, nil
}

// DeleteSchedulePlan removes a disabled plan. Active plans must be disabled
// first so a stale client cannot silently discard a live schedule.
func (r *SchedulePlansRepo) DeleteSchedulePlan(id string, expectedRevision int) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var row schedulePlanRow
		err := r.locking(tx).Where("id = ?", id).First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSchedulePlanNotFound
		}
		if err != nil {
			return err
		}
		var current domain.SchedulePlan
		if err := json.Unmarshal(row.Payload, &current); err != nil {
			return err
		}
		if expectedRevision > 0 && current.Revision != expectedRevision {
			return schedulePlanRevisionConflict(current.Revision)
		}
		if current.Enabled {
			return ErrSchedulePlanEnabled
		}
		return tx.Table("schedule_plans").Where("id = ?", id).Delete(nil).Error
	})
}
