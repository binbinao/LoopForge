package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/locale"
	"agentflow/internal/repo"
)

func (e *Engine) executeAssistantTaskNode(ctx context.Context, runID string, lease domain.Run, wf domain.WorkflowDefinition, node domain.WorkflowNode, attempt, generation int, failNode func(error, bool), lang locale.Language) {
	_, planSecrets, resolveErr := resolvePlanRuntimeValues(wf)
	fail := func(err error) {
		if err != nil {
			failNode(redactPlanError(err, planSecrets), false)
		}
	}
	if resolveErr != nil {
		fail(resolveErr)
		return
	}
	if err := domain.ValidateAssistantTaskNode(node); err != nil {
		fail(err)
		return
	}
	if id := strings.TrimSpace(node.SharedTaskID); id != "" {
		version, err := e.repo.SharedScheduleVersion(id, node.SharedTaskVersion)
		if err != nil {
			fail(fmt.Errorf("assistant_task 节点 %s 的共享定时任务版本 %d 不存在: %w", node.ID, node.SharedTaskVersion, err))
			return
		}
		if _, _, err := version.Render(node.Parameters); err != nil {
			fail(fmt.Errorf("assistant_task 节点 %s 参数无效: %w", node.ID, err))
			return
		}
		if err := e.repo.ValidateSharedScheduleAssets(version); err != nil {
			fail(fmt.Errorf("assistant_task 节点 %s 共享资产无效: %w", node.ID, err))
			return
		}
	}
	// Respect the workflow's frozen sandbox selection even though the AI
	// adapter owns its own session workspace.
	profile := domain.SandboxProfile{}
	if lease.WorkflowSnapshot.SandboxSnapshot != nil {
		profile = lease.WorkflowSnapshot.SandboxSnapshot.Profile
	} else {
		var found bool
		profile, found = e.repo.WorkflowSandbox(wf.SandboxProfileID)
		if !found {
			fail(fmt.Errorf("sandbox profile %q not found", wf.SandboxProfileID))
			return
		}
	}
	if err := domain.ValidateFrozenSandbox(profile); err != nil {
		fail(err)
		return
	}
	if e.ExecuteAssistantTask == nil {
		fail(errors.New("assistant_task executor is not configured"))
		return
	}
	runAs := lease.ExecutionContext.ResponsibleUserID
	if runAs <= 0 {
		fail(errors.New("assistant_task 运行身份缺失"))
		return
	}
	execCtx := locale.WithContext(ctx, lang)
	if timeout := domain.AssistantTaskTimeout(node); timeout > 0 {
		var cancel context.CancelFunc
		execCtx, cancel = context.WithTimeout(execCtx, timeout)
		defer cancel()
	}
	normalizedSchema, err := domain.NormalizeAssistantOutputSchema(node.OutputSchema)
	if err != nil {
		fail(err)
		return
	}
	req := domain.AssistantTaskExecutionRequest{
		ProjectID:         lease.ExecutionContext.ProjectID,
		RunID:             runID,
		NodeID:            node.ID,
		NodeName:          node.Name,
		UserID:            runAs,
		Prompt:            node.Prompt,
		Model:             node.Model,
		WorkspaceMode:     node.WorkspaceMode,
		RepositoryID:      node.RepositoryID,
		References:        domain.CloneAssistantReferences(node.References),
		MCPServerIDs:      append([]string(nil), node.MCPServerIDs...),
		SkillIDs:          append([]string(nil), node.SkillIDs...),
		ToolIDs:           append([]string(nil), node.ToolIDs...),
		SharedTaskID:      node.SharedTaskID,
		SharedTaskVersion: node.SharedTaskVersion,
		OutputSchema:      normalizedSchema,
		Timeout:           domain.AssistantTaskTimeout(node),
		SandboxProfileID:  profile.ID,
		Language:          string(lang),
	}
	if len(node.Parameters) > 0 {
		req.Parameters = make(map[string]string, len(node.Parameters))
		for k, v := range node.Parameters {
			req.Parameters[k] = v
		}
	}
	result, err := e.ExecuteAssistantTask(execCtx, req)
	if timeoutErr := nodeTimeoutError(ctx); timeoutErr != nil {
		fail(timeoutErr)
		return
	}
	if err != nil {
		fail(err)
		return
	}
	if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		if timeoutErr := nodeTimeoutError(ctx); timeoutErr != nil {
			fail(timeoutErr)
		} else {
			fail(fmt.Errorf("assistant_task 执行超时: %w", context.DeadlineExceeded))
		}
		return
	}
	output := strings.TrimSpace(result.Output)
	if output == "" {
		output = strings.TrimSpace(result.Message)
	}
	var structured json.RawMessage
	if len(normalizedSchema) > 0 {
		structured = result.StructuredOutput
		if len(strings.TrimSpace(string(structured))) == 0 {
			if parsed, ok := domain.ParseAssistantStructureOutput(firstNonEmptyString(result.Output, result.Message)); ok {
				structured = parsed
			}
		}
		if len(strings.TrimSpace(string(structured))) == 0 {
			fail(errors.New("assistant_task 未返回结构化输出"))
			return
		}
		if err := domain.ValidateAssistantOutput(normalizedSchema, structured); err != nil {
			fail(fmt.Errorf("assistant_task 结构化输出校验失败: %w", err))
			return
		}
	}
	if output == "" && len(structured) > 0 {
		output = string(structured)
	}
	output = redactPlanSecrets(output, planSecrets)
	if len(structured) > 0 {
		structured = redactPlanJSON(structured, planSecrets)
	}
	var (
		artifacts            []domain.Artifact
		outputArtifactID     string
		structuredArtifactID string
	)
	if wf.SchedulePlanInputs != nil || lease.SchedulePlanID != "" {
		displayOutput, structuredOut, planArtifacts, outputID, structuredID, extErr := e.externalizePlanNodeOutputs(runID, node.ID, attempt, output, structured, planSecrets)
		if extErr != nil {
			fail(extErr)
			return
		}
		output = displayOutput
		structured = structuredOut
		artifacts = planArtifacts
		outputArtifactID = outputID
		structuredArtifactID = structuredID
	}
	if nodeTimeoutError(ctx) != nil {
		return
	}
	current, ok := e.repo.RunProgress(runID)
	if !ok || !shouldCommitNodeOutcome(current, current.Nodes[node.ID], generation, attempt, true) || current.Nodes[node.ID].Attempt != attempt {
		return
	}
	commit := func(r *domain.Run) {
		nr := r.Nodes[node.ID]
		if nodeTimeoutError(ctx) != nil || !shouldCommitNodeOutcome(*r, nr, generation, attempt, true) || nr.Attempt != attempt {
			return
		}
		r.Artifacts = append(r.Artifacts, artifacts...)
		nr.Output = output
		nr.OutputArtifact = outputArtifactID
		nr.StructuredOutput = structured
		nr.StructuredArtifact = structuredArtifactID
		nr.Error = ""
		nr.SessionID = result.SessionID
		nr.Model = result.Model
		nr.Provider = result.Provider
		nr.Status = "succeeded"
		nr.FinishedAt = time.Now().UTC()
		recordNodeAttemptAt(nr, nr.Attempt, "succeeded", nil, false, nr.FinishedAt)
		applyUsage(r, nr, result.SessionID, result.Usage)
		e.event(r, node.ID, "node.succeeded", node.Name+lang.Text(" 已完成", " completed"))
	}
	if err := e.updateRunErr(runID, commit); err != nil {
		if ctx.Err() == nil && !errors.Is(err, repo.ErrRunLeaseLost) {
			e.nodeFailedAt(runID, node, attempt, generation, fmt.Errorf("%w：%w", errNodeArtifactCommit, err), false)
		}
		return
	}
}
