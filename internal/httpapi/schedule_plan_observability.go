package httpapi

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"

	"github.com/gin-gonic/gin"
)

type schedulePlanMetricsResponse struct {
	PlanID    string                             `json:"planId,omitempty"`
	PlanRunID string                             `json:"planRunId,omitempty"`
	ProjectID string                             `json:"projectId,omitempty"`
	Scope     string                             `json:"scope,omitempty"`
	Metrics   []domain.SchedulePlanMetricSummary `json:"metrics"`
}

type schedulePlanEventsResponse struct {
	Items     []domain.SchedulePlanEvent `json:"items"`
	Total     int                        `json:"total"`
	Limit     int                        `json:"limit"`
	Offset    int                        `json:"offset"`
	HasMore   bool                       `json:"hasMore"`
	ProjectID string                     `json:"projectId,omitempty"`
	Scope     string                     `json:"scope,omitempty"`
}

// schedulerObservabilityFilter applies the scheduler-wide access rule: platform
// admins may query across all projects (optionally narrowed by projectId/planId);
// other users must pass a projectId they can read, and results stay scoped to
// that project with no cross-project scheduler-global rows.
func (h *schedulePlansHandlers) schedulerObservabilityFilter(c *gin.Context) (domain.SchedulePlanEventFilter, bool) {
	filter, ok := parseSchedulePlanEventFilter(c)
	if !ok {
		return filter, false
	}
	projectID := strings.TrimSpace(c.Query("projectId"))
	planID := strings.TrimSpace(c.Query("planId"))
	if !authRequired() || h.isPlatformAdmin(c.Request) {
		filter.ProjectID = projectID
		filter.PlanID = planID
		return filter, true
	}
	if projectID == "" {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "非平台管理员查询调度可观测性必须指定可访问的 projectId"))
		return filter, false
	}
	project, found := h.repo.Project(projectID)
	if !found || !h.canAccessProject(c, project, false) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权查询该项目的调度可观测性"))
		return filter, false
	}
	filter.ProjectID = project.ID
	filter.PlanID = planID
	return filter, true
}

func (h *schedulePlansHandlers) schedulerEvents(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	filter, ok := h.schedulerObservabilityFilter(c)
	if !ok {
		return
	}
	page, err := h.repo.SchedulePlanEvents(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "events_query_failed", "查询调度事件失败"))
		return
	}
	sanitizeSchedulePlanEventPage(&page)
	c.JSON(http.StatusOK, schedulePlanEventsResponse{
		Items: page.Items, Total: int(page.Total), Limit: page.Limit, Offset: page.Offset, HasMore: page.HasMore,
		ProjectID: filter.ProjectID, Scope: "scheduler",
	})
}

func (h *schedulePlansHandlers) schedulerMetrics(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	filter, ok := h.schedulerObservabilityFilter(c)
	if !ok {
		return
	}
	metrics, err := h.repo.SchedulePlanMetrics(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "metrics_query_failed", "查询调度指标失败"))
		return
	}
	c.JSON(http.StatusOK, schedulePlanMetricsResponse{
		PlanID: filter.PlanID, ProjectID: filter.ProjectID, Scope: "scheduler", Metrics: metrics,
	})
}

func (h *schedulePlansHandlers) schedulePlanUsage(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	plan, ok := h.fetchActionPlan(c, strings.TrimSpace(c.Param("id")), false)
	if !ok {
		return
	}
	h.syncSchedulePlanRunsForUsage(plan.ID)
	summary, err := h.repo.SchedulePlanUsage(plan.ID)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "usage_query_failed", "查询计划用量失败"))
		return
	}
	summary.ProjectID = plan.ProjectID
	c.JSON(http.StatusOK, summary)
}

// syncSchedulePlanRunsForUsage refreshes active ledgers and terminal ledgers
// that still lack usage so the aggregate reflects the latest run state.
func (h *schedulePlansHandlers) syncSchedulePlanRunsForUsage(planID string) {
	const pageSize = 100
	for offset := 0; ; offset += pageSize {
		runs, total, err := h.repo.SchedulePlanRunsForPlan(planID, pageSize, offset)
		if err != nil {
			return
		}
		for _, ledger := range runs {
			if ledger.RunID == "" {
				continue
			}
			if ledger.Terminal() && schedulePlanRunUsageObserved(ledger.Usage) {
				continue
			}
			h.syncSchedulePlanRunForRead(ledger)
		}
		if offset+len(runs) >= total || len(runs) == 0 {
			return
		}
	}
}

func schedulePlanRunUsageObserved(usage domain.TokenUsage) bool {
	return usage.InputTokens != 0 || usage.OutputTokens != 0 ||
		usage.CacheReadTokens != 0 || usage.CacheWriteTokens != 0 ||
		usage.TotalTokens != 0 || usage.CostUSD != 0 ||
		usage.ReasoningTokens != 0 || usage.ContextWindow != 0 ||
		usage.CostStatus != ""
}

func (h *schedulePlansHandlers) schedulePlanEvents(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	plan, ok := h.fetchActionPlan(c, strings.TrimSpace(c.Param("id")), false)
	if !ok {
		return
	}
	filter, ok := parseSchedulePlanEventFilter(c)
	if !ok {
		return
	}
	filter.PlanID = plan.ID
	filter.ProjectID = plan.ProjectID
	page, err := h.repo.SchedulePlanEvents(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "events_query_failed", "查询计划事件失败"))
		return
	}
	sanitizeSchedulePlanEventPage(&page)
	c.JSON(http.StatusOK, page)
}

func (h *schedulePlansHandlers) schedulePlanRunEvents(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	ledger, ok := h.fetchSchedulePlanRun(c, strings.TrimSpace(c.Param("id")), false)
	if !ok {
		return
	}
	filter, ok := parseSchedulePlanEventFilter(c)
	if !ok {
		return
	}
	filter.PlanID = ledger.PlanID
	filter.PlanRunID = ledger.ID
	filter.ProjectID = ledger.ProjectID
	page, err := h.repo.SchedulePlanEvents(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "events_query_failed", "查询计划运行事件失败"))
		return
	}
	sanitizeSchedulePlanEventPage(&page)
	c.JSON(http.StatusOK, page)
}

func (h *schedulePlansHandlers) schedulePlanMetrics(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	plan, ok := h.fetchActionPlan(c, strings.TrimSpace(c.Param("id")), false)
	if !ok {
		return
	}
	filter, ok := parseSchedulePlanEventFilter(c)
	if !ok {
		return
	}
	filter.PlanID = plan.ID
	filter.ProjectID = plan.ProjectID
	metrics, err := h.repo.SchedulePlanMetrics(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "metrics_query_failed", "查询计划指标失败"))
		return
	}
	c.JSON(http.StatusOK, schedulePlanMetricsResponse{PlanID: plan.ID, Metrics: metrics})
}

func (h *schedulePlansHandlers) schedulePlanRunMetrics(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	ledger, ok := h.fetchSchedulePlanRun(c, strings.TrimSpace(c.Param("id")), false)
	if !ok {
		return
	}
	filter, ok := parseSchedulePlanEventFilter(c)
	if !ok {
		return
	}
	filter.PlanID = ledger.PlanID
	filter.PlanRunID = ledger.ID
	filter.ProjectID = ledger.ProjectID
	metrics, err := h.repo.SchedulePlanMetrics(filter)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "metrics_query_failed", "查询计划运行指标失败"))
		return
	}
	c.JSON(http.StatusOK, schedulePlanMetricsResponse{PlanID: ledger.PlanID, PlanRunID: ledger.ID, Metrics: metrics})
}

func parseSchedulePlanEventFilter(c *gin.Context) (domain.SchedulePlanEventFilter, bool) {
	filter := domain.SchedulePlanEventFilter{
		PlanID:    strings.TrimSpace(c.Query("planId")),
		ProjectID: strings.TrimSpace(c.Query("projectId")),
		PlanRunID: strings.TrimSpace(c.Query("planRunId")),
		RunID:     strings.TrimSpace(c.Query("runId")),
		NodeID:    strings.TrimSpace(c.Query("nodeId")),
		TraceID:   strings.TrimSpace(c.Query("traceId")),
		Type:      strings.TrimSpace(c.Query("type")),
		Metric:    strings.TrimSpace(c.Query("metric")),
	}
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "limit 必须是正整数"))
			return filter, false
		}
		filter.Limit = parsed
	}
	if raw := strings.TrimSpace(c.Query("offset")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "offset 必须是非负整数"))
			return filter, false
		}
		filter.Offset = parsed
	}
	if raw := strings.TrimSpace(c.Query("after")); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "after 必须是 RFC3339 时间"))
			return filter, false
		}
		filter.After = &parsed
	}
	if raw := strings.TrimSpace(c.Query("before")); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "before 必须是 RFC3339 时间"))
			return filter, false
		}
		filter.Before = &parsed
	}
	return filter, true
}

func sanitizeSchedulePlanEventPage(page *domain.SchedulePlanEventPage) {
	if page.Items == nil {
		page.Items = []domain.SchedulePlanEvent{}
	}
	for i := range page.Items {
		event := &page.Items[i]
		if event.Message != "" {
			event.Message = domain.NotificationText(event.Message, 500)
		}
		if len(event.Attributes) == 0 {
			continue
		}
		clean := make(map[string]string, len(event.Attributes))
		for key, value := range event.Attributes {
			clean[key] = domain.NotificationText(value, 200)
		}
		event.Attributes = clean
	}
}
