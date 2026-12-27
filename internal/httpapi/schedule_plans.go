package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

const (
	schedulePlanDefaultListLimit = 50
	schedulePlanMaxListLimit     = 200
	schedulePlanMaxBodyBytes     = 2 << 20
)

var schedulePlanConflictRevision = regexp.MustCompile(`current revision is ([0-9]+)`)

type schedulePlansHandlers struct {
	*deps
}

type schedulePlanListPage struct {
	Items   []domain.SchedulePlan `json:"items"`
	Total   int                   `json:"total"`
	Offset  int                   `json:"offset"`
	Limit   int                   `json:"limit"`
	HasMore bool                  `json:"hasMore"`
}

type schedulePlanWritePayload struct {
	domain.SchedulePlan
	ExpectedRevision        *int `json:"expectedRevision"`
	BaseRevision            *int `json:"baseRevision"`
	RefreshWorkflow         bool `json:"refreshWorkflow"`
	RefreshWorkflowSnapshot bool `json:"refreshWorkflowSnapshot"`
	UseLatestWorkflow       bool `json:"useLatestWorkflow"`
}

type schedulePlanAPIError struct {
	Status          int
	Code            string
	Message         string
	CurrentRevision int
}

func (e *schedulePlanAPIError) Error() string { return e.Message }

func newSchedulePlanAPIError(status int, code, message string) *schedulePlanAPIError {
	return &schedulePlanAPIError{Status: status, Code: code, Message: message}
}

func writeSchedulePlanAPIError(c *gin.Context, e *schedulePlanAPIError) {
	body := gin.H{"error": e.Message, "code": e.Code}
	if e.CurrentRevision > 0 {
		body["currentRevision"] = e.CurrentRevision
	}
	c.JSON(e.Status, body)
}

func schedulePlanRevisionConflictError(current int) *schedulePlanAPIError {
	return &schedulePlanAPIError{
		Status:          http.StatusConflict,
		Code:            "revision_conflict",
		Message:         "计划已被修改，请刷新后重试",
		CurrentRevision: current,
	}
}

func schedulePlanRepoError(err error) *schedulePlanAPIError {
	switch {
	case errors.Is(err, repo.ErrSchedulePlanNotFound):
		return newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在")
	case errors.Is(err, repo.ErrSchedulePlanExists):
		return newSchedulePlanAPIError(http.StatusConflict, "plan_exists", "计划 ID 已存在")
	case errors.Is(err, repo.ErrSchedulePlanRevisionConflict):
		apiErr := schedulePlanRevisionConflictError(0)
		if m := schedulePlanConflictRevision.FindStringSubmatch(err.Error()); len(m) == 2 {
			if current, parseErr := strconv.Atoi(m[1]); parseErr == nil {
				apiErr.CurrentRevision = current
			}
		}
		return apiErr
	case errors.Is(err, repo.ErrSchedulePlanProjectChanged):
		return newSchedulePlanAPIError(http.StatusConflict, "project_immutable", "计划所属项目不可修改")
	case errors.Is(err, repo.ErrSchedulePlanArchived):
		return newSchedulePlanAPIError(http.StatusConflict, "plan_archived", "计划已归档，不能执行该操作")
	case errors.Is(err, repo.ErrSchedulePlanEnabled):
		return newSchedulePlanAPIError(http.StatusConflict, "plan_enabled", "请先禁用计划再删除")
	default:
		return newSchedulePlanAPIError(http.StatusInternalServerError, "internal_error", "服务器内部错误")
	}
}

func readSchedulePlanBody(c *gin.Context) ([]byte, *schedulePlanAPIError) {
	if c.Request.Body == nil {
		return nil, nil
	}
	body := http.MaxBytesReader(c.Writer, c.Request.Body, schedulePlanMaxBodyBytes)
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, newSchedulePlanAPIError(http.StatusRequestEntityTooLarge, "payload_too_large", "请求体超过 2 MiB 限制")
		}
		return nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体读取失败")
	}
	return raw, nil
}

func decodeSchedulePlanJSON(raw []byte, allowEmpty bool) (*schedulePlanWritePayload, map[string]json.RawMessage, *schedulePlanAPIError) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return nil, map[string]json.RawMessage{}, nil
		}
		return nil, nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体不能为空")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || fields == nil {
		return nil, nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
	}
	payload := &schedulePlanWritePayload{}
	if err := json.Unmarshal(trimmed, payload); err != nil {
		return nil, nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
	}
	return payload, fields, nil
}

func schedulePlanField(fields map[string]json.RawMessage, name string) (json.RawMessage, bool) {
	for key, value := range fields {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}
	return nil, false
}

func hasSchedulePlanField(fields map[string]json.RawMessage, name string) bool {
	_, ok := schedulePlanField(fields, name)
	return ok
}

func parseSchedulePlanRevisionValue(raw json.RawMessage) (int, bool) {
	var revision int
	if err := json.Unmarshal(raw, &revision); err != nil {
		return 0, false
	}
	return revision, true
}

// requestedRevision resolves explicit optimistic concurrency input from body
// (`revision`, `expectedRevision`, `baseRevision`), the query string, or
// If-Match. A value present but malformed/non-positive is always rejected.
func requestedSchedulePlanRevision(c *gin.Context, fields map[string]json.RawMessage) (int, bool, *schedulePlanAPIError) {
	if raw, ok := schedulePlanField(fields, "revision"); ok {
		revision, valid := parseSchedulePlanRevisionValue(raw)
		if !valid || revision <= 0 {
			return 0, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_revision", "revision 必须为正整数")
		}
		return revision, true, nil
	}
	for _, alias := range []string{"expectedRevision", "baseRevision"} {
		if raw, ok := schedulePlanField(fields, alias); ok {
			revision, valid := parseSchedulePlanRevisionValue(raw)
			if !valid || revision <= 0 {
				return 0, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_revision", "revision 必须为正整数")
			}
			return revision, true, nil
		}
	}
	if raw, ok := c.GetQuery("revision"); ok {
		revision, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || revision <= 0 {
			return 0, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_revision", "revision 必须为正整数")
		}
		return revision, true, nil
	}
	if header := strings.TrimSpace(c.GetHeader("If-Match")); header != "" {
		header = strings.TrimPrefix(header, "W/")
		header = strings.Trim(header, `"`)
		revision, err := strconv.Atoi(strings.TrimSpace(header))
		if err != nil || revision <= 0 {
			return 0, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_revision", "If-Match 必须为计划 revision")
		}
		return revision, true, nil
	}
	return 0, false, nil
}

func schedulePlanActorID(h *schedulePlansHandlers, c *gin.Context) int64 {
	if user, ok := h.requestUser(c.Request, true); ok {
		return user.ID
	}
	return 0
}

func (h *schedulePlansHandlers) canAccessProject(c *gin.Context, project domain.Project, write bool) bool {
	if !authRequired() {
		return true
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		return true
	}
	if h.isPlatformAdmin(c.Request) {
		return true
	}
	if project.OwnerID == 0 && len(project.Members) == 0 {
		return true
	}
	if write {
		return project.HasWritableMember(user.ID)
	}
	return project.HasMember(user.ID)
}

func (h *schedulePlansHandlers) canAccessPlan(c *gin.Context, plan domain.SchedulePlan, write bool) bool {
	if !authRequired() {
		return true
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		return true
	}
	if h.isPlatformAdmin(c.Request) {
		return true
	}
	if project, found := h.repo.Project(plan.ProjectID); found {
		return h.canAccessProject(c, project, write)
	}
	if plan.OwnerUserID != 0 && plan.OwnerUserID == user.ID {
		return true
	}
	if !write && plan.RunAsUserID != 0 && plan.RunAsUserID == user.ID {
		return true
	}
	return false
}

func sanitizeSchedulePlanForResponse(plan domain.SchedulePlan) domain.SchedulePlan {
	if plan.Parameters == nil {
		plan.Parameters = []domain.SchedulePlanParameter{}
		return plan
	}
	params := make([]domain.SchedulePlanParameter, len(plan.Parameters))
	copy(params, plan.Parameters)
	for i := range params {
		if params[i].Secret || params[i].SecretRef != "" {
			params[i].Secret = true
			params[i].Default = ""
			if ref, ok := domain.NormalizeSchedulePlanSecretRef(params[i].SecretRef); ok {
				params[i].SecretRef = ref
			}
		}
	}
	plan.Parameters = params
	return plan
}

func copyWorkflowSnapshotForSchedulePlan(wf domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	raw, err := json.Marshal(wf)
	if err != nil {
		return domain.WorkflowDefinition{}, err
	}
	var snapshot domain.WorkflowDefinition
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	snapshot.Status = "published"
	return snapshot, nil
}

func sameSchedulePlanWorkflowSnapshot(a, b domain.WorkflowDefinition) bool {
	rawA, errA := json.Marshal(a)
	rawB, errB := json.Marshal(b)
	return errA == nil && errB == nil && bytes.Equal(rawA, rawB)
}

func (h *schedulePlansHandlers) resolvePublishedWorkflow(projectID, workflowID string) (domain.WorkflowDefinition, *schedulePlanAPIError) {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		return domain.WorkflowDefinition{}, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", "必须选择已发布的工作流")
	}
	if _, found := h.repo.Workflow(workflowID); !found {
		return domain.WorkflowDefinition{}, newSchedulePlanAPIError(http.StatusNotFound, "workflow_not_found", "工作流不存在")
	}
	wf, ok := h.repo.PublishedWorkflow(workflowID)
	if !ok {
		return domain.WorkflowDefinition{}, newSchedulePlanAPIError(http.StatusBadRequest, "workflow_not_published", "只能绑定已发布的工作流")
	}
	if !wf.Generic && !wf.Shared && strings.TrimSpace(wf.ProjectID) != strings.TrimSpace(projectID) {
		return domain.WorkflowDefinition{}, newSchedulePlanAPIError(http.StatusForbidden, "workflow_not_accessible", "不能选择其他项目的私有工作流")
	}
	return wf, nil
}

func validSchedulePlanID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, r := range id {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func (h *schedulePlansHandlers) defaultPlanRunAs(project domain.Project, actorID int64) int64 {
	if actorID == 0 {
		return 0
	}
	if project.OwnerID == 0 && len(project.Members) == 0 {
		return actorID
	}
	if project.HasMember(actorID) {
		return actorID
	}
	if project.OwnerID != 0 {
		if owner, ok := h.repo.User(project.OwnerID); ok && !owner.Disabled() {
			return project.OwnerID
		}
	}
	return actorID
}

func (h *schedulePlansHandlers) validatePlanRunAs(projectID string, userID int64) *schedulePlanAPIError {
	if userID == 0 {
		return nil
	}
	user, ok := h.repo.User(userID)
	if !ok || user.Disabled() {
		return newSchedulePlanAPIError(http.StatusBadRequest, "invalid_run_as", "运行身份必须是活跃用户")
	}
	project, ok := h.repo.Project(projectID)
	if !ok {
		return newSchedulePlanAPIError(http.StatusNotFound, "project_not_found", "项目不存在")
	}
	if project.OwnerID == 0 && len(project.Members) == 0 {
		return nil
	}
	if !project.HasMember(userID) {
		return newSchedulePlanAPIError(http.StatusBadRequest, "invalid_run_as", "运行身份必须是项目成员")
	}
	return nil
}

func (h *schedulePlansHandlers) withWorkflowSnapshot(plan *domain.SchedulePlan, wf domain.WorkflowDefinition) *schedulePlanAPIError {
	snapshot, err := copyWorkflowSnapshotForSchedulePlan(wf)
	if err != nil {
		return newSchedulePlanAPIError(http.StatusInternalServerError, "internal_error", "服务器内部错误")
	}
	plan.WorkflowID = strings.TrimSpace(wf.ID)
	plan.WorkflowSnapshot = snapshot
	plan.WorkflowRevision = wf.Revision
	plan.WorkflowVersion = wf.Version
	return nil
}

func (h *schedulePlansHandlers) schedulePlans(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodGet:
		h.listSchedulePlans(c)
	case http.MethodPost:
		raw, apiErr := readSchedulePlanBody(c)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		payload, fields, apiErr := decodeSchedulePlanJSON(raw, false)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		h.createSchedulePlan(c, payload, fields)
	case http.MethodPut:
		raw, apiErr := readSchedulePlanBody(c)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		payload, fields, apiErr := decodeSchedulePlanJSON(raw, false)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		id := strings.TrimSpace(payload.ID)
		if id == "" {
			// PUT on the collection without an id creates when no revision was sent.
			if _, hasRevision := schedulePlanField(fields, "revision"); hasRevision || payload.ExpectedRevision != nil || payload.BaseRevision != nil {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划 ID 必填"))
				return
			}
			h.createSchedulePlan(c, payload, fields)
			return
		}
		h.updateSchedulePlan(c, id, payload, fields)
	default:
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
	}
}

func (h *schedulePlansHandlers) schedulePlan(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	switch c.Request.Method {
	case http.MethodGet:
		h.getSchedulePlan(c, id)
	case http.MethodPut, http.MethodPatch:
		raw, apiErr := readSchedulePlanBody(c)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		payload, fields, apiErr := decodeSchedulePlanJSON(raw, false)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		if bodyID := strings.TrimSpace(payload.ID); bodyID != "" && bodyID != id {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "请求体中的 id 与路径不一致"))
			return
		}
		h.updateSchedulePlan(c, id, payload, fields)
	case http.MethodDelete:
		h.deleteSchedulePlan(c, id)
	default:
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
	}
}

func (h *schedulePlansHandlers) listSchedulePlans(c *gin.Context) {
	limit := schedulePlanDefaultListLimit
	if raw, ok := c.GetQuery("limit"); ok {
		parsed, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "limit 必须是整数"))
			return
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
			return
		}
		offset = parsed
	}
	var enabledFilter *bool
	if raw, ok := c.GetQuery("enabled"); ok {
		value, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "enabled 必须是布尔值"))
			return
		}
		enabledFilter = &value
	}
	var archivedFilter *bool
	if raw, ok := c.GetQuery("archived"); ok {
		value, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "archived 必须是布尔值"))
			return
		}
		archivedFilter = &value
	}
	includeArchived := false
	if raw, ok := c.GetQuery("includeArchived"); ok {
		value, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "includeArchived 必须是布尔值"))
			return
		}
		includeArchived = value
	}
	query := strings.ToLower(strings.TrimSpace(c.Query("q")))

	projectFilter := strings.TrimSpace(c.Query("projectId"))
	if c.Request.URL.Query().Has("projectId") && projectFilter != "" {
		project, ok := h.repo.Project(projectFilter)
		if !ok {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "project_not_found", "项目不存在"))
			return
		}
		if !h.canAccessProject(c, project, false) {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权访问该项目"))
			return
		}
	}

	plans := h.repo.SchedulePlans()
	filtered := make([]domain.SchedulePlan, 0, len(plans))
	for _, plan := range plans {
		if projectFilter != "" && plan.ProjectID != projectFilter {
			continue
		}
		if projectFilter == "" && !h.canAccessPlan(c, plan, false) {
			continue
		}
		archived := plan.ArchivedAt != nil
		if archivedFilter != nil {
			if archived != *archivedFilter {
				continue
			}
		} else if !includeArchived && archived {
			continue
		}
		if enabledFilter != nil && plan.Enabled != *enabledFilter {
			continue
		}
		if query != "" {
			haystack := strings.ToLower(plan.ID + "\n" + plan.Name + "\n" + plan.Description + "\n" + plan.WorkflowID)
			if !strings.Contains(haystack, query) {
				continue
			}
		}
		filtered = append(filtered, sanitizeSchedulePlanForResponse(plan))
	}
	total := len(filtered)
	start := offset
	if start > total {
		start = total
	}
	end := start + limit
	if end > total {
		end = total
	}
	items := make([]domain.SchedulePlan, 0, end-start)
	if start < end {
		items = append(items, filtered[start:end]...)
	}
	c.JSON(http.StatusOK, schedulePlanListPage{
		Items:   items,
		Total:   total,
		Offset:  offset,
		Limit:   limit,
		HasMore: end < total,
	})
}

func (h *schedulePlansHandlers) getSchedulePlan(c *gin.Context, id string) {
	plan, ok := h.repo.SchedulePlan(id)
	if !ok {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
		return
	}
	if !h.canAccessPlan(c, plan, false) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权访问该计划"))
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanForResponse(plan))
}

func (h *schedulePlansHandlers) createSchedulePlan(c *gin.Context, payload *schedulePlanWritePayload, fields map[string]json.RawMessage) {
	plan := payload.SchedulePlan
	plan.ID = strings.TrimSpace(plan.ID)
	if plan.ID != "" && !validSchedulePlanID(plan.ID) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划 ID 只能包含字母、数字、点、短横线和下划线，且最多 64 字节"))
		return
	}
	plan.ProjectID = strings.TrimSpace(plan.ProjectID)
	if plan.ProjectID == "" {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", "所属项目必填"))
		return
	}
	project, ok := h.repo.Project(plan.ProjectID)
	if !ok {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "project_not_found", "项目不存在"))
		return
	}
	if !h.canAccessProject(c, project, true) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权在该项目创建计划"))
		return
	}

	actorID := schedulePlanActorID(h, c)
	requestedRunAs := plan.RunAsUserID
	if hasSchedulePlanField(fields, "runAsUserId") && requestedRunAs < 0 {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_run_as", "运行身份无效"))
		return
	}
	plan.OwnerUserID = actorID
	plan.RunAsUserID = h.defaultPlanRunAs(project, actorID)
	if requestedRunAs > 0 {
		plan.RunAsUserID = requestedRunAs
	}
	plan.Revision = 0
	plan.EnabledAt = time.Time{}
	plan.NextRunAt = nil
	plan.ArchivedAt = nil
	plan.ArchivedBy = 0
	plan.CreatedAt = time.Time{}
	plan.UpdatedAt = time.Time{}

	wf, apiErr := h.resolvePublishedWorkflow(plan.ProjectID, plan.WorkflowID)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if apiErr := h.withWorkflowSnapshot(&plan, wf); apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if apiErr := h.validatePlanRunAs(plan.ProjectID, plan.RunAsUserID); apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if err := domain.NormalizeAndValidateSchedulePlan(&plan); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	if err := validateAssistantTaskWorkflowConfig(h.repo, plan.ProjectID, plan.WorkflowSnapshot.Nodes, plan.RunAsUserID); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	if err := h.repo.ValidateSchedulePlanNotificationBindings(plan.ProjectID, plan.Notifications); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	saved, err := h.repo.PutSchedulePlan(plan, 0)
	if err != nil {
		writeSchedulePlanAPIError(c, schedulePlanRepoError(err))
		return
	}
	c.JSON(http.StatusCreated, sanitizeSchedulePlanForResponse(saved))
}

func applySchedulePlanUpdate(plan *domain.SchedulePlan, payload *schedulePlanWritePayload, fields map[string]json.RawMessage, existing domain.SchedulePlan) *schedulePlanAPIError {
	if raw, ok := schedulePlanField(fields, "projectId"); ok {
		var requested string
		if err := json.Unmarshal(raw, &requested); err != nil {
			return newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
		}
		requested = strings.TrimSpace(requested)
		if requested == "" {
			return newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", "所属项目不可清空")
		}
		if requested != existing.ProjectID {
			return newSchedulePlanAPIError(http.StatusConflict, "project_immutable", "计划所属项目不可修改")
		}
	}
	if hasSchedulePlanField(fields, "name") {
		plan.Name = payload.Name
	}
	if hasSchedulePlanField(fields, "description") {
		plan.Description = payload.Description
	}
	if hasSchedulePlanField(fields, "workflowId") {
		plan.WorkflowID = payload.WorkflowID
	}
	if hasSchedulePlanField(fields, "cron") {
		plan.Cron = payload.Cron
		if !hasSchedulePlanField(fields, "intervalSec") && strings.TrimSpace(payload.Cron) != "" {
			plan.IntervalSec = 0
		}
	}
	if hasSchedulePlanField(fields, "intervalSec") {
		plan.IntervalSec = payload.IntervalSec
		if !hasSchedulePlanField(fields, "cron") && payload.IntervalSec > 0 {
			plan.Cron = ""
		}
	}
	if hasSchedulePlanField(fields, "timezone") {
		plan.Timezone = payload.Timezone
	}
	if hasSchedulePlanField(fields, "parameters") {
		plan.Parameters = payload.Parameters
	}
	if hasSchedulePlanField(fields, "enabled") {
		plan.Enabled = payload.Enabled
	}
	if hasSchedulePlanField(fields, "concurrencyPolicy") {
		plan.ConcurrencyPolicy = payload.ConcurrencyPolicy
	}
	if hasSchedulePlanField(fields, "maxConcurrent") {
		plan.MaxConcurrent = payload.MaxConcurrent
	}
	if hasSchedulePlanField(fields, "timeoutMinutes") {
		plan.TimeoutMinutes = payload.TimeoutMinutes
	}
	if hasSchedulePlanField(fields, "notifications") {
		plan.Notifications = payload.Notifications
	}
	return nil
}

func schedulePlanWorkflowNeedsRefresh(payload *schedulePlanWritePayload, fields map[string]json.RawMessage, existing, merged domain.SchedulePlan) bool {
	if payload.RefreshWorkflow || payload.RefreshWorkflowSnapshot || payload.UseLatestWorkflow {
		return true
	}
	if strings.TrimSpace(merged.WorkflowID) != strings.TrimSpace(existing.WorkflowID) {
		return true
	}
	if raw, ok := schedulePlanField(fields, "workflowRevision"); ok {
		if revision, valid := parseSchedulePlanRevisionValue(raw); valid && revision > existing.WorkflowRevision && revision > 0 {
			return true
		}
	}
	if raw, ok := schedulePlanField(fields, "workflowVersion"); ok {
		if version, valid := parseSchedulePlanRevisionValue(raw); valid && version > existing.WorkflowVersion && version > 0 {
			return true
		}
	}
	if raw, ok := schedulePlanField(fields, "workflowSnapshot"); ok {
		var snapshot domain.WorkflowDefinition
		if err := json.Unmarshal(raw, &snapshot); err == nil && strings.TrimSpace(snapshot.ID) != "" &&
			!sameSchedulePlanWorkflowSnapshot(snapshot, existing.WorkflowSnapshot) {
			return true
		}
	}
	return false
}

func (h *schedulePlansHandlers) updateSchedulePlan(c *gin.Context, id string, payload *schedulePlanWritePayload, fields map[string]json.RawMessage) {
	if !validSchedulePlanID(id) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划 ID 无效"))
		return
	}
	existing, ok := h.repo.SchedulePlan(id)
	if !ok {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
		return
	}
	if !h.canAccessPlan(c, existing, true) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权修改该计划"))
		return
	}
	expectedRevision, present, apiErr := requestedSchedulePlanRevision(c, fields)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if !present || expectedRevision <= 0 {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "revision_required", "更新计划必须提供 revision"))
		return
	}
	if existing.Revision != expectedRevision {
		writeSchedulePlanAPIError(c, schedulePlanRevisionConflictError(existing.Revision))
		return
	}
	if existing.ArchivedAt != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusConflict, "plan_archived", "计划已归档，不能修改"))
		return
	}
	merged := existing
	if apiErr := applySchedulePlanUpdate(&merged, payload, fields, existing); apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	refreshWorkflow := schedulePlanWorkflowNeedsRefresh(payload, fields, existing, merged)
	if refreshWorkflow {
		wf, apiErr := h.resolvePublishedWorkflow(merged.ProjectID, merged.WorkflowID)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		if apiErr := h.withWorkflowSnapshot(&merged, wf); apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
	}
	if hasSchedulePlanField(fields, "runAsUserId") {
		requested := payload.RunAsUserID
		if requested < 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_run_as", "运行身份无效"))
			return
		}
		if requested == 0 {
			project, found := h.repo.Project(merged.ProjectID)
			if !found {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "project_not_found", "项目不存在"))
				return
			}
			requested = h.defaultPlanRunAs(project, schedulePlanActorID(h, c))
		}
		merged.RunAsUserID = requested
		if apiErr := h.validatePlanRunAs(merged.ProjectID, merged.RunAsUserID); apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
	}
	merged.ID = existing.ID
	merged.OwnerUserID = existing.OwnerUserID
	merged.ArchivedAt = existing.ArchivedAt
	merged.ArchivedBy = existing.ArchivedBy
	merged.CreatedAt = existing.CreatedAt
	merged.UpdatedAt = existing.UpdatedAt
	merged.Revision = existing.Revision
	if err := domain.NormalizeAndValidateSchedulePlan(&merged); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	if err := validateAssistantTaskWorkflowConfig(h.repo, merged.ProjectID, merged.WorkflowSnapshot.Nodes, merged.RunAsUserID); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	if err := h.repo.ValidateSchedulePlanNotificationBindings(merged.ProjectID, merged.Notifications); err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_plan", err.Error()))
		return
	}
	saved, err := h.repo.PutSchedulePlan(merged, expectedRevision)
	if err != nil {
		writeSchedulePlanAPIError(c, schedulePlanRepoError(err))
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanForResponse(saved))
}

func decodeSchedulePlanAction(c *gin.Context) (*schedulePlanWritePayload, map[string]json.RawMessage, *schedulePlanAPIError) {
	raw, apiErr := readSchedulePlanBody(c)
	if apiErr != nil {
		return nil, nil, apiErr
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, map[string]json.RawMessage{}, nil
	}
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("true")) || bytes.Equal(trimmed, []byte("false")) {
		var enabled bool
		if err := json.Unmarshal(trimmed, &enabled); err != nil {
			return nil, nil, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效")
		}
		fields := map[string]json.RawMessage{"enabled": json.RawMessage(trimmed)}
		return &schedulePlanWritePayload{SchedulePlan: domain.SchedulePlan{Enabled: enabled}}, fields, nil
	}
	return decodeSchedulePlanJSON(raw, true)
}

func decodeActionEnabled(c *gin.Context, payload *schedulePlanWritePayload, fields map[string]json.RawMessage) (bool, bool, *schedulePlanAPIError) {
	if raw, ok := schedulePlanField(fields, "enabled"); ok {
		var enabled bool
		if err := json.Unmarshal(raw, &enabled); err != nil {
			return false, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "enabled 必须是布尔值")
		}
		return enabled, true, nil
	}
	if raw, ok := c.GetQuery("enabled"); ok {
		enabled, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return false, true, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "enabled 必须是布尔值")
		}
		return enabled, true, nil
	}
	return false, false, nil
}

func (h *schedulePlansHandlers) fetchActionPlan(c *gin.Context, id string, write bool) (domain.SchedulePlan, bool) {
	if !validSchedulePlanID(id) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_id", "计划 ID 无效"))
		return domain.SchedulePlan{}, false
	}
	plan, ok := h.repo.SchedulePlan(id)
	if !ok {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusNotFound, "plan_not_found", "计划不存在"))
		return domain.SchedulePlan{}, false
	}
	if !h.canAccessPlan(c, plan, write) {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusForbidden, "forbidden", "无权操作该计划"))
		return domain.SchedulePlan{}, false
	}
	return plan, true
}

func (h *schedulePlansHandlers) schedulePlanEnabled(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	if c.Request.Method != http.MethodPost && c.Request.Method != http.MethodPatch {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	plan, ok := h.fetchActionPlan(c, id, true)
	if !ok {
		return
	}
	payload, fields, apiErr := decodeSchedulePlanAction(c)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	enabled, hasEnabled, apiErr := decodeActionEnabled(c, payload, fields)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	path := strings.TrimSuffix(c.FullPath(), "/")
	switch {
	case strings.HasSuffix(path, "/enable"):
		enabled, hasEnabled = true, true
	case strings.HasSuffix(path, "/disable"):
		enabled, hasEnabled = false, true
	}
	if !hasEnabled {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "enabled_required", "必须提供 enabled"))
		return
	}
	expectedRevision, present, apiErr := requestedSchedulePlanRevision(c, fields)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if present && plan.Revision != expectedRevision {
		writeSchedulePlanAPIError(c, schedulePlanRevisionConflictError(plan.Revision))
		return
	}
	if plan.ArchivedAt != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusConflict, "plan_archived", "计划已归档，不能切换启用状态"))
		return
	}
	saved, err := h.repo.SetSchedulePlanEnabled(plan.ID, enabled, expectedRevision)
	if err != nil {
		writeSchedulePlanAPIError(c, schedulePlanRepoError(err))
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanForResponse(saved))
}

func (h *schedulePlansHandlers) archiveSchedulePlan(c *gin.Context) {
	if c.Request.Method != http.MethodPost && c.Request.Method != http.MethodPatch && c.Request.Method != http.MethodPut {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	id := strings.TrimSpace(c.Param("id"))
	if _, ok := h.fetchActionPlan(c, id, true); !ok {
		return
	}
	_, fields, apiErr := decodeSchedulePlanAction(c)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	expectedRevision, _, apiErr := requestedSchedulePlanRevision(c, fields)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	actorID := schedulePlanActorID(h, c)
	saved, err := h.repo.ArchiveSchedulePlan(id, expectedRevision, actorID)
	if err != nil {
		writeSchedulePlanAPIError(c, schedulePlanRepoError(err))
		return
	}
	c.JSON(http.StatusOK, sanitizeSchedulePlanForResponse(saved))
}

func (h *schedulePlansHandlers) deleteSchedulePlan(c *gin.Context, id string) {
	if _, ok := h.fetchActionPlan(c, id, true); !ok {
		return
	}
	_, fields, apiErr := decodeSchedulePlanAction(c)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	expectedRevision, _, apiErr := requestedSchedulePlanRevision(c, fields)
	if apiErr != nil {
		writeSchedulePlanAPIError(c, apiErr)
		return
	}
	if err := h.repo.DeleteSchedulePlan(id, expectedRevision); err != nil {
		writeSchedulePlanAPIError(c, schedulePlanRepoError(err))
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (h *schedulePlansHandlers) previewSchedulePlanTrigger(c *gin.Context) {
	var cron string
	var intervalSec int
	count := 3

	switch c.Request.Method {
	case http.MethodGet:
		cron = strings.TrimSpace(c.Query("cron"))
		if raw, ok := c.GetQuery("intervalSec"); ok {
			parsed, err := strconv.Atoi(strings.TrimSpace(raw))
			if err != nil {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "intervalSec 必须是整数"))
				return
			}
			intervalSec = parsed
		}
		if raw, ok := c.GetQuery("count"); ok {
			parsed, err := strconv.Atoi(strings.TrimSpace(raw))
			if err != nil || parsed <= 0 {
				writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "count 必须是正整数"))
				return
			}
			count = parsed
		}
	case http.MethodPost:
		raw, apiErr := readSchedulePlanBody(c)
		if apiErr != nil {
			writeSchedulePlanAPIError(c, apiErr)
			return
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体不能为空"))
			return
		}
		var req struct {
			Cron        string `json:"cron"`
			IntervalSec int    `json:"intervalSec"`
			Count       int    `json:"count"`
		}
		if err := json.Unmarshal(trimmed, &req); err != nil {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_json", "请求体 JSON 无效"))
			return
		}
		cron = strings.TrimSpace(req.Cron)
		intervalSec = req.IntervalSec
		if req.Count != 0 {
			count = req.Count
		}
	default:
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	preview, err := domain.PreviewSchedulePlanTrigger(cron, intervalSec, time.Now().UTC(), count)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_trigger", err.Error()))
		return
	}
	c.JSON(http.StatusOK, preview)
}

func (h *schedulePlansHandlers) schedulePlanPreview(c *gin.Context) {
	if c.Request.Method != http.MethodGet {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusMethodNotAllowed, "method_not_allowed", "不支持的请求方法"))
		return
	}
	id := strings.TrimSpace(c.Param("id"))
	plan, ok := h.fetchActionPlan(c, id, false)
	if !ok {
		return
	}
	count := 3
	if raw, ok := c.GetQuery("count"); ok {
		parsed, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || parsed <= 0 {
			writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_query", "count 必须是正整数"))
			return
		}
		count = parsed
	}
	preview, err := domain.PreviewSchedulePlanTrigger(plan.Cron, plan.IntervalSec, time.Now().UTC(), count)
	if err != nil {
		writeSchedulePlanAPIError(c, newSchedulePlanAPIError(http.StatusBadRequest, "invalid_trigger", err.Error()))
		return
	}
	c.JSON(http.StatusOK, preview)
}
