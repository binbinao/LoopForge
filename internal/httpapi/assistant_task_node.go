package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/locale"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

// ExecuteAssistantTask adapts an assistant_task workflow node onto the same
// execution path as scheduled AI tasks. It owns no session, tool, approval or
// usage logic of its own: it validates the node's pinned inputs and delegates
// the turn to executeAssistantTask.
func (h *assistantHandlers) ExecuteAssistantTask(ctx context.Context, req domain.AssistantTaskExecutionRequest) (domain.AssistantTaskExecutionResult, error) {
	var result domain.AssistantTaskExecutionResult
	if h == nil || h.deps == nil || h.repo == nil {
		return result, errors.New("AI 执行器未连接数据源")
	}
	projectID := strings.TrimSpace(req.ProjectID)
	if projectID == "" {
		return result, errors.New("assistant_task 缺少项目")
	}
	user, ok := h.repo.User(req.UserID)
	if !ok || user.Disabled() {
		return result, errors.New("assistant_task 运行身份不存在或已停用")
	}
	project, ok := h.repo.Project(projectID)
	if !ok {
		return result, errors.New("assistant_task 项目不存在")
	}
	if !workbenchProjectAllowsUser(project, user.ID, h.repo.IsPlatformAdmin(user.LoginName)) {
		return result, errors.New("assistant_task 运行身份无权访问项目")
	}
	lang := locale.Language(req.Language)
	if lang != locale.English {
		lang = locale.Chinese
	}
	ctx = locale.WithContext(ctx, lang)
	prompt := strings.TrimSpace(req.Prompt)
	refs := domain.CloneAssistantReferences(req.References)
	if sharedID := strings.TrimSpace(req.SharedTaskID); sharedID != "" {
		if req.SharedTaskVersion <= 0 {
			return result, errors.New("assistant_task 引用共享定时任务时必须固定版本")
		}
		pinned, err := h.repo.SharedScheduleVersion(sharedID, req.SharedTaskVersion)
		if err != nil {
			return result, fmt.Errorf("assistant_task 共享定时任务版本 %d 不存在", req.SharedTaskVersion)
		}
		rendered, _, err := pinned.Render(req.Parameters)
		if err != nil {
			return result, fmt.Errorf("assistant_task 共享定时任务参数无效: %w", err)
		}
		if err := h.repo.ValidateSharedScheduleAssets(pinned); err != nil {
			return result, fmt.Errorf("assistant_task 共享定时任务资产无效: %w", err)
		}
		if prompt == "" {
			prompt = rendered
		} else if strings.TrimSpace(rendered) != "" {
			prompt = rendered + "\n\n" + prompt
		}
		refs = append(domain.CloneAssistantReferences(pinned.References), refs...)
		ctx = context.WithValue(ctx, scheduledAssetsKey{}, scheduledAssets{ProjectID: projectID, Version: pinned})
	}
	if prompt == "" {
		return result, errors.New("assistant_task 提示词为空")
	}
	schema, err := domain.NormalizeAssistantOutputSchema(req.OutputSchema)
	if err != nil {
		return result, fmt.Errorf("assistant_task 输出 schema 无效: %w", err)
	}
	refs, err = h.normalizeScheduledReferencesIn(ctx, projectID, refs)
	if err != nil {
		return result, err
	}
	mcpIDs, err := h.assistantTaskMCPIDs(projectID, user.ID, req.MCPServerIDs, req.ToolIDs)
	if err != nil {
		return result, err
	}
	skillIDs, err := h.assistantTaskSkillIDs(projectID, user.ID, req.SkillIDs, refs)
	if err != nil {
		return result, err
	}
	contextText, err := h.assistantTaskContextText(ctx, projectID, req.RepositoryID, refs, lang)
	if err != nil {
		return result, err
	}
	workspaceMode := strings.TrimSpace(req.WorkspaceMode)
	if workspaceMode == "" {
		workspaceMode = domain.AssistantModePlatform
	}
	if workspaceMode != domain.AssistantModePlatform && workspaceMode != domain.AssistantModeWorkspace {
		return result, errors.New("assistant_task 工作区模式无效")
	}
	repositoryID := strings.TrimSpace(req.RepositoryID)
	if repositoryID != "" {
		if workspaceMode != domain.AssistantModeWorkspace {
			return result, errors.New("assistant_task 仓库上下文需要 workspaceMode=workspace")
		}
		repository, ok := h.repo.Repository(repositoryID)
		if !ok || repository.ProjectID != projectID {
			return result, errors.New("assistant_task 仓库不存在或不属于当前项目")
		}
	}
	sandboxProfileID := ""
	if workspaceMode == domain.AssistantModeWorkspace {
		sandbox, err := h.repo.ResolveConversationSandbox(projectID, req.SandboxProfileID)
		if err != nil {
			return result, fmt.Errorf("assistant_task 沙箱配置不可用: %w", h.redactAssistantTaskError(user, err))
		}
		sandboxProfileID = sandbox.ID
	}
	task := assistantTask{
		Name:       firstNonEmpty(strings.TrimSpace(req.NodeName), strings.TrimSpace(req.NodeID), "assistant_task"),
		Prompt:     prompt,
		References: refs,
		Model:      strings.TrimSpace(req.Model),
		ProjectID:  projectID,
	}
	var (
		reportedUsage *domain.TokenUsage
		reportedModel string
	)
	policy := scheduledSessionPolicy{
		Timeout:          req.Timeout,
		MCPServerIDs:     mcpIDs,
		SkillIDs:         skillIDs,
		WorkspaceMode:    workspaceMode,
		RepositoryID:     repositoryID,
		SandboxProfileID: sandboxProfileID,
		ContextText:      contextText,
		ReportUsage: func(model string, usage *domain.TokenUsage) {
			reportedModel = model
			if usage != nil {
				copied := *usage
				reportedUsage = &copied
			}
		},
	}
	originTaskID := "assistant_task:" + strings.TrimSpace(req.RunID) + ":" + strings.TrimSpace(req.NodeID)
	ctx = withAssistantSessionOrigin(ctx, domain.AssistantSourceScheduled, originTaskID)
	ctx = withScheduledSessionPolicy(ctx, policy)
	if err := h.executeAssistantTask(ctx, user, &task); err != nil {
		return result, h.redactAssistantTaskError(user, err)
	}
	session, ok := h.repo.AssistantSession(user.ID, task.SessionID)
	if !ok || len(session.Messages) == 0 {
		return result, errors.New("assistant_task 未返回结果")
	}
	// The user prompt is the last user message; the reply is the assistant
	// message right after it.
	replyIndex := -1
	for i := len(session.Messages) - 1; i >= 0; i-- {
		if session.Messages[i].Role == "user" {
			if i+1 < len(session.Messages) && session.Messages[i+1].Role == "assistant" {
				replyIndex = i + 1
			}
			break
		}
	}
	if replyIndex < 0 {
		return result, errors.New("assistant_task 未返回结果")
	}
	var content struct {
		Message          string          `json:"message"`
		StructuredOutput json.RawMessage `json:"structured_output"`
	}
	if err := json.Unmarshal([]byte(session.Messages[replyIndex].Content), &content); err != nil {
		return result, h.redactAssistantTaskError(user, errors.New("assistant_task 返回格式无效"))
	}
	message := strings.TrimSpace(content.Message)
	if _, cleaned, has := domain.ParseNotificationResult(message); has && strings.TrimSpace(cleaned) != "" {
		message = strings.TrimSpace(cleaned)
	}
	message = h.redactAssistantTaskText(user, message)
	structured := content.StructuredOutput
	if len(schema) > 0 {
		if len(strings.TrimSpace(string(structured))) == 0 {
			if parsed, found := domain.ParseAssistantStructureOutput(message); found {
				structured = parsed
			}
		}
		if len(strings.TrimSpace(string(structured))) == 0 {
			return result, errors.New("assistant_task 未返回结构化输出")
		}
		structured = redactAssistantStructuredOutput(structured, user, nil)
		if len(strings.TrimSpace(string(structured))) == 0 {
			return result, errors.New("assistant_task 结构化输出为空")
		}
		if err := domain.ValidateAssistantOutput(schema, structured); err != nil {
			return result, fmt.Errorf("assistant_task 结构化输出校验失败: %w", err)
		}
	} else {
		structured = nil
	}
	model := firstNonEmpty(reportedModel, task.Model)
	provider, _ := assistantModelEngine(model)
	result = domain.AssistantTaskExecutionResult{
		Message:          message,
		Output:           message,
		StructuredOutput: structured,
		SessionID:        task.SessionID,
		Model:            model,
		Provider:         string(provider),
	}
	if reportedUsage != nil {
		result.Usage = *reportedUsage
	}
	return result, nil
}

func (h *assistantHandlers) redactAssistantTaskText(user domain.User, text string) string {
	return redactAssistantSecrets(text, user)
}

func (h *assistantHandlers) redactAssistantTaskError(user domain.User, err error) error {
	if err == nil {
		return nil
	}
	text := h.redactAssistantTaskText(user, err.Error())
	if text == err.Error() {
		return err
	}
	return errors.New(text)
}

func redactAssistantStructuredOutput(raw json.RawMessage, user domain.User, secrets []string) json.RawMessage {
	text := string(raw)
	text = redactAssistantSecrets(text, user)
	text = maskProjectSecrets(text, secrets)
	for _, secret := range assistantUserSecrets(user) {
		escaped, err := json.Marshal(secret)
		if err != nil {
			continue
		}
		text = strings.ReplaceAll(text, strings.Trim(string(escaped), `"`), "[redacted]")
	}
	return json.RawMessage(text)
}

func assistantUserSecrets(user domain.User) []string {
	claudeSecret, _ := domain.SplitClaudeCodeCredential(user.ClaudeCodeAPIKey)
	var secrets []string
	for _, secret := range []string{user.CodeBuddyAPIKey, user.CodexAPIKey, claudeSecret, user.GitToken} {
		if secret = strings.TrimSpace(secret); secret != "" {
			secrets = append(secrets, secret)
		}
	}
	for _, credential := range runtime.AgentCLIUserCredentials(user) {
		if key := strings.TrimSpace(credential.APIKey); key != "" {
			secrets = append(secrets, key)
		}
	}
	return secrets
}

func (h *assistantHandlers) assistantTaskMCPIDs(projectID string, userID int64, serverIDs, toolIDs []string) ([]string, error) {
	selected := map[string]bool{}
	addServer := func(id string) error {
		server, ok := h.repo.MCPServer(id)
		if !ok {
			return fmt.Errorf("assistant_task 引用的 MCP 服务器不存在: %s", id)
		}
		if !mcpServerVisibleToProject(server, projectID, userID) {
			return fmt.Errorf("assistant_task 无权访问 MCP 服务器: %s", id)
		}
		selected[id] = true
		return nil
	}
	for _, raw := range serverIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if err := addServer(id); err != nil {
			return nil, err
		}
	}
	validPlatformTools := map[string]bool{}
	for _, name := range agentflowScheduledToolNames() {
		validPlatformTools[strings.TrimPrefix(name, "mcp__agentflow__")] = true
	}
	for _, raw := range toolIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := h.repo.MCPServer(id); ok {
			if err := addServer(id); err != nil {
				return nil, err
			}
			continue
		}
		if validPlatformTools[id] || validPlatformTools[strings.TrimPrefix(id, "mcp__agentflow__")] {
			continue
		}
		if serverID, ok := assistantToolServerID(id); ok {
			if err := addServer(serverID); err != nil {
				return nil, err
			}
			continue
		}
		return nil, fmt.Errorf("assistant_task 引用的工具不存在: %s", id)
	}
	out := make([]string, 0, len(selected))
	for _, raw := range serverIDs {
		if id := strings.TrimSpace(raw); id != "" && selected[id] {
			out = append(out, id)
			delete(selected, id)
		}
	}
	for id := range selected {
		out = append(out, id)
	}
	return out, nil
}

func assistantToolServerID(tool string) (string, bool) {
	if !strings.HasPrefix(tool, "mcp__") {
		return "", false
	}
	rest := strings.TrimPrefix(tool, "mcp__")
	serverID, _, ok := strings.Cut(rest, "__")
	if !ok || strings.TrimSpace(serverID) == "" {
		return "", false
	}
	return serverID, true
}

func mcpServerVisibleToProject(server domain.MCPServerDefinition, projectID string, userID int64) bool {
	switch server.Scope {
	case "project":
		return server.ProjectID == projectID
	case "personal":
		return server.OwnerUserID == userID
	default:
		// Legacy shared assets have no scope. Project-scoped ones must match.
		return server.ProjectID == "" || server.ProjectID == projectID
	}
}

func (h *assistantHandlers) assistantTaskSkillIDs(projectID string, userID int64, skillIDs []string, refs []domain.AssistantReference) ([]string, error) {
	selected := map[string]bool{}
	for _, raw := range skillIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		skill, ok := h.repo.Skill(id)
		if !ok {
			return nil, fmt.Errorf("assistant_task 引用的技能不存在: %s", id)
		}
		if skill.ProjectID != "" && skill.ProjectID != projectID && !skill.Shared {
			return nil, fmt.Errorf("assistant_task 无权访问技能: %s", id)
		}
		selected[id] = true
	}
	for _, ref := range refs {
		if ref.Type == "skill" && ref.ID != "" {
			selected[ref.ID] = true
		}
	}
	out := make([]string, 0, len(selected))
	for _, raw := range skillIDs {
		if id := strings.TrimSpace(raw); id != "" && selected[id] {
			out = append(out, id)
			delete(selected, id)
		}
	}
	for _, ref := range refs {
		if ref.Type == "skill" && selected[ref.ID] {
			out = append(out, ref.ID)
			delete(selected, ref.ID)
		}
	}
	return out, nil
}

func (h *assistantHandlers) assistantTaskContextText(ctx context.Context, projectID, repositoryID string, refs []domain.AssistantReference, lang locale.Language) (string, error) {
	var context strings.Builder
	if id := strings.TrimSpace(repositoryID); id != "" {
		_, text, err := h.workbenchReference(domain.AssistantReference{Type: "repository", ID: id}, projectID, lang)
		if err != nil {
			return "", errors.New("assistant_task 仓库不存在或不属于当前项目")
		}
		context.WriteString(lang.Text("引用（数据）：", "Reference (data): ") + text + "\n")
	}
	for _, ref := range refs {
		if ref.Type == "repository" && ref.ID == strings.TrimSpace(repositoryID) {
			continue
		}
		_, text, err := h.workbenchReference(ref, projectID, lang)
		if err != nil {
			return "", errors.New("assistant_task 引用的资产不可用")
		}
		context.WriteString(lang.Text("引用（数据）：", "Reference (data): ") + text + "\n")
	}
	return context.String(), nil
}

// validateAssistantTaskWorkflowConfig rejects invalid assistant_task nodes and
// unresolvable pinned references before a workflow is saved or a plan freezes
// its workflow snapshot. runAsUserID is zero when the workflow is saved
// without a plan context; personal MCP ownership is then checked at execution.
func validateAssistantTaskWorkflowConfig(st *repo.Store, projectID string, nodes []domain.WorkflowNode, runAsUserID int64) error {
	h := &assistantHandlers{deps: &deps{repo: st}}
	for _, node := range nodes {
		if node.Type != "assistant_task" {
			continue
		}
		if err := domain.ValidateAssistantTaskNode(node); err != nil {
			return err
		}
		ctx := context.Background()
		refs := domain.CloneAssistantReferences(node.References)
		if sharedID := strings.TrimSpace(node.SharedTaskID); sharedID != "" {
			version, err := st.SharedScheduleVersion(sharedID, node.SharedTaskVersion)
			if err != nil {
				return fmt.Errorf("assistant_task 节点 %s 的共享定时任务版本 %d 不存在", node.ID, node.SharedTaskVersion)
			}
			if _, _, err := version.Render(node.Parameters); err != nil {
				return fmt.Errorf("assistant_task 节点 %s 参数无效: %w", node.ID, err)
			}
			if err := st.ValidateSharedScheduleAssets(version); err != nil {
				return fmt.Errorf("assistant_task 节点 %s 共享资产无效: %w", node.ID, err)
			}
			ctx = context.WithValue(ctx, scheduledAssetsKey{}, scheduledAssets{ProjectID: projectID, Version: version})
			refs = append(domain.CloneAssistantReferences(version.References), refs...)
		}
		if _, err := h.normalizeScheduledReferencesIn(ctx, projectID, refs); err != nil {
			return fmt.Errorf("assistant_task 节点 %s 引用无效: %w", node.ID, err)
		}
		if err := validateAssistantTaskConfigAssets(st, projectID, runAsUserID, node); err != nil {
			return err
		}
	}
	return nil
}

func validateAssistantTaskConfigAssets(st *repo.Store, projectID string, runAsUserID int64, node domain.WorkflowNode) error {
	checkServer := func(id string) error {
		server, ok := st.MCPServer(id)
		if !ok {
			return fmt.Errorf("assistant_task 节点 %s 引用的 MCP 服务器不存在: %s", node.ID, id)
		}
		if server.ProjectID != "" && server.ProjectID != projectID {
			return fmt.Errorf("assistant_task 节点 %s 无权访问 MCP 服务器: %s", node.ID, id)
		}
		if server.Scope == "personal" && runAsUserID > 0 && server.OwnerUserID != runAsUserID {
			return fmt.Errorf("assistant_task 节点 %s 无权访问 MCP 服务器: %s", node.ID, id)
		}
		return nil
	}
	for _, raw := range node.MCPServerIDs {
		if id := strings.TrimSpace(raw); id != "" {
			if err := checkServer(id); err != nil {
				return err
			}
		}
	}
	validPlatformTools := map[string]bool{}
	for _, name := range agentflowScheduledToolNames() {
		validPlatformTools[strings.TrimPrefix(name, "mcp__agentflow__")] = true
	}
	for _, raw := range node.ToolIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := st.MCPServer(id); ok {
			if err := checkServer(id); err != nil {
				return err
			}
			continue
		}
		if validPlatformTools[id] || validPlatformTools[strings.TrimPrefix(id, "mcp__agentflow__")] {
			continue
		}
		if serverID, ok := assistantToolServerID(id); ok {
			if err := checkServer(serverID); err != nil {
				return err
			}
			continue
		}
		return fmt.Errorf("assistant_task 节点 %s 引用的工具不存在: %s", node.ID, id)
	}
	for _, raw := range node.SkillIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		skill, ok := st.Skill(id)
		if !ok {
			return fmt.Errorf("assistant_task 节点 %s 引用的技能不存在: %s", node.ID, id)
		}
		if skill.ProjectID != "" && skill.ProjectID != projectID && !skill.Shared {
			return fmt.Errorf("assistant_task 节点 %s 无权访问技能: %s", node.ID, id)
		}
	}
	if id := strings.TrimSpace(node.RepositoryID); id != "" {
		repository, ok := st.Repository(id)
		if !ok || repository.ProjectID != projectID {
			return fmt.Errorf("assistant_task 节点 %s 的仓库不存在或不属于当前项目", node.ID)
		}
	}
	return nil
}
