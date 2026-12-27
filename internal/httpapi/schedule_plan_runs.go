package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

type schedulePlanRunListPage struct {
	Items   []domain.SchedulePlanRun `json:"items"`
	Total   int                      `json:"total"`
	Offset  int                      `json:"offset"`
	Limit   int                      `json:"limit"`
	HasMore bool                     `json:"hasMore"`
}

type schedulePlanTriggerPayload struct {
	IdempotencyKey  string            `json:"idempotencyKey"`
	RequestID       string            `json:"requestId"`
	RequestKey      string            `json:"requestKey"`
	ClientRequestID string            `json:"clientRequestId"`
	Parameters      map[string]string `json:"parameters"`
	Params          map[string]string `json:"params"`
	Input           string            `json:"input"`
}

func sanitizeSchedulePlanRunForResponse(run domain.SchedulePlanRun) domain.SchedulePlanRun {
	out := run
	out.PlanSnapshot = sanitizeSchedulePlanForResponse(run.PlanSnapshot)
	out.LeaseOwner = ""
	out.LeaseUntil = nil
	if out.Parameters != nil {
		params := make(map[string]string, len(out.Parameters))
		for k, v := range out.Parameters {
			params[k] = v
		}
		out.Parameters = params
	}
	return out
}

func writeSchedulePlanRunError(c *gin.Context, err error) {
	if err == nil {
		return
	}
	switch {
	case errors.Is(err, repo.ErrSchedulePlanNotFound):
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
	case errors.Is(err, repo.ErrSchedulePlanArchived):
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusConflict, "plan_archived", "计划已归档"))
	case errors.Is(err, repo.ErrSchedulePlanRunNotFound):
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_run_not_found", "计划运行不存在"))
	case errors.Is(err, repo.ErrSchedulePlanRunNotRetryable):
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusConflict, "plan_run_not_retryable", "仅失败的运行可以重跑"))
	case errors.Is(err, repo.ErrSchedulePlanRunLeaseLost):
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusConflict, "plan_run_lease_lost", "计划运行租约已失效"))
	default:
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusInternalServerError, "internal_error", "服务暂时不可用"))
	}
}

func (h *schedulePlansHandlers) syncSchedulePlanRunForRead(ledger domain.SchedulePlanRun) domain.SchedulePlanRun {
	if ledger.RunID == "" {
		return ledger
	}
	if h.planRuns != nil {
		return h.planRuns.SyncRun(ledger)
	}
	if h.repo == nil {
		return ledger
	}
	run, ok := h.repo.RunState(ledger.RunID)
	if !ok {
		return ledger
	}
	updated := ledger
	rootCause, blocked := domain.RunFailureSummary(run.WorkflowSnapshot, run)
	if !domain.TerminalRunStatus(run.Status) {
		status := domain.SchedulePlanRunStatusForRun(run)
		if status != ledger.Status || rootCause != ledger.RootCauseNodeID || !slices.Equal(blocked, ledger.BlockedNodeIDs) {
			if synced, err := h.repo.SyncSchedulePlanRunFromRun(ledger.ID, status, "", rootCause, blocked, run.UpdatedAt, run.UpdatedAt); err == nil {
				updated = synced
			}
		}
	} else {
		message := ""
		if run.Status == "failed" {
			for i := len(run.Events) - 1; i >= 0; i-- {
				if strings.TrimSpace(run.Events[i].Message) != "" {
					message = run.Events[i].Message
					break
				}
			}
			if message == "" {
				message = "run failed"
			}
		}
		if synced, err := h.repo.SyncSchedulePlanRunFromRun(ledger.ID, run.Status, message, rootCause, blocked, run.UpdatedAt, run.UpdatedAt); err == nil {
			updated = synced
		}
	}
	if run.ID != "" {
		usage, nodeUsage := domain.SchedulePlanRunUsageFromRun(run)
		traceID := updated.TraceID
		if traceID == "" {
			traceID = run.ExecutionContext.TraceID
		}
		if recorded, _, err := h.repo.RecordSchedulePlanRunUsage(updated.ID, usage, nodeUsage, traceID); err == nil {
			updated = recorded
		}
	}
	return updated
}

func (h *schedulePlansHandlers) canAccessSchedulePlanRun(c *gin.Context, ledger domain.SchedulePlanRun, write bool) bool {
	if plan, ok := h.repo.SchedulePlan(ledger.PlanID); ok {
		return h.canAccessPlan(c, plan, write)
	}
	if project, ok := h.repo.Project(ledger.ProjectID); ok {
		return h.canAccessProject(c, project, write)
	}
	return !authRequired()
}

func (h *schedulePlansHandlers) fetchSchedulePlanRun(c *gin.Context, id string, write bool) (domain.SchedulePlanRun, bool) {
	id = strings.TrimSpace(id)
	if id == "" || !validSchedulePlanID(id) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划运行 ID 无效"))
		return domain.SchedulePlanRun{}, false
	}
	ledger, ok := h.repo.SchedulePlanRun(id)
	if !ok {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_run_not_found", "计划运行不存在"))
		return domain.SchedulePlanRun{}, false
	}
	if !h.canAccessSchedulePlanRun(c, ledger, write) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权操作该计划运行"))
		return domain.SchedulePlanRun{}, false
	}
	return ledger, true
}

func parseSchedulePlanRunPagination(c *gin.Context) (int, int, bool) {
	limit := 50
	if raw, ok := c.GetQuery("limit"); ok {
		parsed, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "limit 必须是整数"))
			return 0, 0, false
		}
		if parsed >= 1 {
			limit = parsed
		}
		if limit > schedulePlanMaxListLimit {
			limit = schedulePlanMaxListLimit
		}
	}
	offset := 0
	if raw, ok := c.GetQuery("offset"); ok {
		parsed, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || parsed < 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "offset 必须是非负整数"))
			return 0, 0, false
		}
		offset = parsed
	}
	return limit, offset, true
}

func (h *schedulePlansHandlers) listSchedulePlanRuns(c *gin.Context, planID string) {
	if !validSchedulePlanID(planID) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划 ID 无效"))
		return
	}
	plan, planExists := h.repo.SchedulePlan(planID)
	if planExists && !h.canAccessPlan(c, plan, false) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权访问该计划"))
		return
	}
	limit, offset, ok := parseSchedulePlanRunPagination(c)
	if !ok {
		return
	}
	statusFilter := strings.TrimSpace(c.Query("status"))
	items, total, err := h.repo.SchedulePlanRunsForPlanStatus(planID, statusFilter, limit, offset)
	if err != nil {
		writeSchedulePlanRunError(c, err)
		return
	}
	if !planExists {
		if total == 0 && statusFilter == "" {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
			return
		}
		if len(items) > 0 {
			if !h.canAccessSchedulePlanRun(c, items[0], false) {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权访问该计划"))
				return
			}
		} else {
			any, anyTotal, anyErr := h.repo.SchedulePlanRunsForPlan(planID, 1, 0)
			if anyErr != nil {
				writeSchedulePlanRunError(c, anyErr)
				return
			}
			if anyTotal == 0 {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
				return
			}
			if !h.canAccessSchedulePlanRun(c, any[0], false) {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权访问该计划"))
				return
			}
		}
	}
	filtered := make([]domain.SchedulePlanRun, 0, len(items))
	for _, item := range items {
		filtered = append(filtered, sanitizeSchedulePlanRunForResponse(h.syncSchedulePlanRunForRead(item)))
	}
	c.JSON(http.StatusOK, schedulePlanRunListPage{
		Items:   filtered,
		Total:   total,
		Offset:  offset,
		Limit:   limit,
		HasMore: offset+len(items) < total,
	})
}

func decodeSchedulePlanTriggerPayload(raw []byte) (*schedulePlanTriggerPayload, *schedulePlanAPIError) {
	trimmed := bytes.TrimSpace(raw)
	payload := &schedulePlanTriggerPayload{}
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return payload, nil
	}
	if trimmed[0] != '{' {
		return nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
	}
	if err := json.Unmarshal(trimmed, payload); err != nil {
		return nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
	}
	return payload, nil
}

func (h *schedulePlansHandlers) triggerSchedulePlan(c *gin.Context) {
	if c.Request.Method != http.MethodPost {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	planID := strings.TrimSpace(c.Param("id"))
	plan, ok := h.fetchActionPlan(c, planID, true)
	if !ok {
		return
	}
	raw, apiErr := readSchedulePlanBody(c)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	payload, apiErr := decodeSchedulePlanTriggerPayload(raw)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	parameters := payload.Parameters
	if parameters == nil {
		parameters = payload.Params
	}
	if _, err := domain.ResolveSchedulePlanRunParameters(plan, parameters); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_parameters", err.Error()))
		return
	}
	key := strings.TrimSpace(payload.IdempotencyKey)
	if key == "" {
		key = strings.TrimSpace(payload.RequestID)
	}
	if key == "" {
		key = strings.TrimSpace(payload.RequestKey)
	}
	if key == "" {
		key = strings.TrimSpace(payload.ClientRequestID)
	}
	if key == "" {
		key = strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	}
	if key == "" {
		key = strings.TrimSpace(c.GetHeader("X-Idempotency-Key"))
	}
	if len(key) > domain.MaxSchedulePlanRunIdempotencyKeyLength {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_idempotency_key", "幂等键过长"))
		return
	}
	if h.planRuns == nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusServiceUnavailable, "scheduler_unavailable", "计划调度器不可用"))
		return
	}
	ledger, created, err := h.planRuns.TriggerManual(c.Request.Context(), planID, key, parameters, schedulePlanActorID(h, c), payload.Input)
	if err != nil {
		writeSchedulePlanRunError(c, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	c.JSON(status, sanitizeSchedulePlanRunForResponse(ledger))
}

func (h *schedulePlansHandlers) schedulePlanRuns(c *gin.Context) {
	planID := strings.TrimSpace(c.Param("id"))
	switch c.Request.Method {
	case http.MethodGet:
		h.listSchedulePlanRuns(c, planID)
	case http.MethodPost:
		h.triggerSchedulePlan(c)
	default:
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
	}
}

func (h *schedulePlansHandlers) schedulePlanRun(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("id"), false)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanRunForResponse(h.syncSchedulePlanRunForRead(ledger)))
}

func (h *schedulePlansHandlers) schedulePlanRunScoped(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	planID := strings.TrimSpace(c.Param("id"))
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("runId"), false)
	if !ok {
		return
	}
	if ledger.PlanID != planID {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_run_not_found", "计划运行不存在"))
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanRunForResponse(h.syncSchedulePlanRunForRead(ledger)))
}

func (h *schedulePlansHandlers) cancelSchedulePlanRun(c *gin.Context) {
	if c.Request.Method != http.MethodPost {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("id"), true)
	if !ok {
		return
	}
	if h.planRuns == nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusServiceUnavailable, "scheduler_unavailable", "计划调度器不可用"))
		return
	}
	updated, err := h.planRuns.Cancel(c.Request.Context(), ledger.ID)
	if err != nil {
		writeSchedulePlanRunError(c, err)
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanRunForResponse(updated))
}

func (h *schedulePlansHandlers) retrySchedulePlanRun(c *gin.Context) {
	if c.Request.Method != http.MethodPost {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("id"), true)
	if !ok {
		return
	}
	h.retrySchedulePlanRunLedger(c, ledger)
}

func (h *schedulePlansHandlers) retrySchedulePlanRunScoped(c *gin.Context) {
	if c.Request.Method != http.MethodPost {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	planID := strings.TrimSpace(c.Param("id"))
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("runId"), true)
	if !ok {
		return
	}
	if ledger.PlanID != planID {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_run_not_found", "计划运行不存在"))
		return
	}
	h.retrySchedulePlanRunLedger(c, ledger)
}

func (h *schedulePlansHandlers) retrySchedulePlanRunLedger(c *gin.Context, ledger domain.SchedulePlanRun) {
	raw, apiErr := readSchedulePlanBody(c)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	payload, apiErr := decodeSchedulePlanTriggerPayload(raw)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	key := strings.TrimSpace(payload.IdempotencyKey)
	if key == "" {
		key = strings.TrimSpace(payload.RequestID)
	}
	if key == "" {
		key = strings.TrimSpace(payload.RequestKey)
	}
	if key == "" {
		key = strings.TrimSpace(payload.ClientRequestID)
	}
	if key == "" {
		key = strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	}
	if key == "" {
		key = strings.TrimSpace(c.GetHeader("X-Idempotency-Key"))
	}
	if len(key) > domain.MaxSchedulePlanRunIdempotencyKeyLength {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_idempotency_key", "幂等键过长"))
		return
	}
	if h.planRuns == nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusServiceUnavailable, "scheduler_unavailable", "计划调度器不可用"))
		return
	}
	created, isNew, err := h.planRuns.RetryFailed(c.Request.Context(), ledger.ID, key, schedulePlanActorID(h, c), payload.Input)
	if err != nil {
		writeSchedulePlanRunError(c, err)
		return
	}
	status := http.StatusOK
	if isNew {
		status = http.StatusCreated
	}
	c.JSON(status, sanitizeSchedulePlanRunForResponse(created))
}

func (h *schedulePlansHandlers) cancelSchedulePlanRunScoped(c *gin.Context) {
	if c.Request.Method != http.MethodPost {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	planID := strings.TrimSpace(c.Param("id"))
	ledger, ok := h.fetchSchedulePlanRun(c, c.Param("runId"), true)
	if !ok {
		return
	}
	if ledger.PlanID != planID {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_run_not_found", "计划运行不存在"))
		return
	}
	if h.planRuns == nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusServiceUnavailable, "scheduler_unavailable", "计划调度器不可用"))
		return
	}
	updated, err := h.planRuns.Cancel(c.Request.Context(), ledger.ID)
	if err != nil {
		writeSchedulePlanRunError(c, err)
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanRunForResponse(updated))
}
