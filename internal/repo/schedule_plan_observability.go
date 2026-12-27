package repo

import (
	"encoding/json"
	"strings"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	defaultSchedulePlanEventLimit = 100
	maxSchedulePlanEventLimit     = 500
)

func schedulePlanEventRowValues(event domain.SchedulePlanEvent, now time.Time) schedulePlanEventRow {
	return schedulePlanEventRow{
		ID:          event.ID,
		PlanID:      event.PlanID,
		PlanRunID:   event.PlanRunID,
		ProjectID:   event.ProjectID,
		RunID:       event.RunID,
		NodeID:      event.NodeID,
		TraceID:     event.TraceID,
		SpanID:      event.SpanID,
		EventType:   event.Type,
		Phase:       event.Phase,
		MetricName:  event.MetricName,
		MetricValue: event.MetricValue,
		MetricUnit:  event.MetricUnit,
		DurationMs:  event.DurationMs,
		Message:     event.Message,
		Timestamp:   event.Timestamp.UTC(),
		Payload:     mustJSON(event),
		Created:     timePtr(now),
	}
}

// RecordSchedulePlanEvent persists one event/metric sample. A duplicate ID is
// ignored so retried ticks or status syncs cannot inflate counts.
func (r *SchedulePlansRepo) RecordSchedulePlanEvent(event domain.SchedulePlanEvent) (bool, error) {
	event.Timestamp = event.Timestamp.UTC()
	event.Type = strings.TrimSpace(event.Type)
	if event.Type == "" {
		event.Type = "plan.event"
	}
	if event.ID == "" {
		event.ID = domain.NewTraceID()
	}
	row := schedulePlanEventRowValues(event, time.Now().UTC())
	result := r.DB.Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

func applySchedulePlanEventFilters(q *gorm.DB, filter domain.SchedulePlanEventFilter) *gorm.DB {
	if filter.PlanID != "" {
		q = q.Where("plan_id = ?", filter.PlanID)
	}
	if filter.PlanRunID != "" {
		q = q.Where("plan_run_id = ?", filter.PlanRunID)
	}
	if filter.ProjectID != "" {
		q = q.Where("project_id = ?", filter.ProjectID)
	}
	if filter.RunID != "" {
		q = q.Where("run_id = ?", filter.RunID)
	}
	if filter.NodeID != "" {
		q = q.Where("node_id = ?", filter.NodeID)
	}
	if filter.TraceID != "" {
		q = q.Where("trace_id = ?", filter.TraceID)
	}
	if filter.Type != "" {
		q = q.Where("event_type = ?", filter.Type)
	}
	if filter.Metric != "" {
		q = q.Where("metric_name = ?", filter.Metric)
	}
	if filter.After != nil {
		q = q.Where("timestamp >= ?", filter.After.UTC())
	}
	if filter.Before != nil {
		q = q.Where("timestamp <= ?", filter.Before.UTC())
	}
	return q
}

func normalizeSchedulePlanEventFilter(filter domain.SchedulePlanEventFilter) domain.SchedulePlanEventFilter {
	filter.PlanID = strings.TrimSpace(filter.PlanID)
	filter.PlanRunID = strings.TrimSpace(filter.PlanRunID)
	filter.ProjectID = strings.TrimSpace(filter.ProjectID)
	filter.RunID = strings.TrimSpace(filter.RunID)
	filter.NodeID = strings.TrimSpace(filter.NodeID)
	filter.TraceID = strings.TrimSpace(filter.TraceID)
	filter.Type = strings.TrimSpace(filter.Type)
	filter.Metric = strings.TrimSpace(filter.Metric)
	if filter.Limit <= 0 {
		filter.Limit = defaultSchedulePlanEventLimit
	}
	if filter.Limit > maxSchedulePlanEventLimit {
		filter.Limit = maxSchedulePlanEventLimit
	}
	if filter.Offset < 0 {
		filter.Offset = 0
	}
	return filter
}

// SchedulePlanEvents returns bounded events newest first.
func (r *SchedulePlansRepo) SchedulePlanEvents(filter domain.SchedulePlanEventFilter) (domain.SchedulePlanEventPage, error) {
	filter = normalizeSchedulePlanEventFilter(filter)
	var total int64
	if err := applySchedulePlanEventFilters(r.DB.Table("schedule_plan_events"), filter).Count(&total).Error; err != nil {
		return domain.SchedulePlanEventPage{}, err
	}
	var rows []schedulePlanEventRow
	if err := applySchedulePlanEventFilters(r.DB.Table("schedule_plan_events"), filter).
		Order("timestamp DESC, id DESC").
		Limit(filter.Limit).Offset(filter.Offset).
		Find(&rows).Error; err != nil {
		return domain.SchedulePlanEventPage{}, err
	}
	items := make([]domain.SchedulePlanEvent, 0, len(rows))
	for _, row := range rows {
		var event domain.SchedulePlanEvent
		if err := json.Unmarshal(row.Payload, &event); err != nil {
			return domain.SchedulePlanEventPage{}, err
		}
		items = append(items, event)
	}
	return domain.SchedulePlanEventPage{
		Items:   items,
		Total:   total,
		Limit:   filter.Limit,
		Offset:  filter.Offset,
		HasMore: int64(filter.Offset+len(items)) < total,
	}, nil
}

type schedulePlanMetricAggregate struct {
	MetricName  string  `gorm:"column:metric_name"`
	MetricUnit  string  `gorm:"column:metric_unit"`
	SampleCount int64   `gorm:"column:sample_count"`
	TotalValue  float64 `gorm:"column:total_value"`
	MinValue    float64 `gorm:"column:min_value"`
	MaxValue    float64 `gorm:"column:max_value"`
}

// SchedulePlanMetrics aggregates metric event rows in the database by name and
// unit under the same filters used for events.
func (r *SchedulePlansRepo) SchedulePlanMetrics(filter domain.SchedulePlanEventFilter) ([]domain.SchedulePlanMetricSummary, error) {
	filter = normalizeSchedulePlanEventFilter(filter)
	q := applySchedulePlanEventFilters(r.DB.Table("schedule_plan_events"), filter).Where("metric_name <> ''")
	var rows []schedulePlanMetricAggregate
	if err := q.Select("metric_name, metric_unit, COUNT(*) AS sample_count, SUM(metric_value) AS total_value, MIN(metric_value) AS min_value, MAX(metric_value) AS max_value").
		Group("metric_name, metric_unit").
		Order("metric_name ASC, metric_unit ASC").
		Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SchedulePlanMetricSummary, 0, len(rows))
	for _, row := range rows {
		item := domain.SchedulePlanMetricSummary{
			Name:  row.MetricName,
			Unit:  row.MetricUnit,
			Count: row.SampleCount,
			Sum:   row.TotalValue,
			Min:   row.MinValue,
			Max:   row.MaxValue,
		}
		if row.SampleCount > 0 {
			item.Avg = row.TotalValue / float64(row.SampleCount)
		}
		out = append(out, item)
	}
	return out, nil
}
