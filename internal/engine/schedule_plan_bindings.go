package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// resolvePlanRuntimeValues resolves the frozen schedule plan parameters for
// execution. Secret references are looked up only here, at node execution.
func resolvePlanRuntimeValues(wf domain.WorkflowDefinition) (map[string]string, map[string]string, error) {
	if wf.SchedulePlanInputs == nil {
		return nil, nil, nil
	}
	return domain.ResolveSchedulePlanExecutionParameters(wf.SchedulePlanInputs, func(secretName string) (string, bool) {
		return os.LookupEnv(secretName)
	})
}

func redactPlanSecrets(text string, secrets map[string]string) string {
	if text == "" || len(secrets) == 0 {
		return text
	}
	values := make([]string, 0, len(secrets))
	for _, value := range secrets {
		if value != "" {
			values = append(values, value)
		}
	}
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	for _, value := range values {
		text = strings.ReplaceAll(text, value, "[redacted]")
	}
	return text
}

func redactPlanJSON(raw json.RawMessage, secrets map[string]string) json.RawMessage {
	if len(raw) == 0 || len(secrets) == 0 {
		return raw
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return json.RawMessage(redactPlanSecrets(string(raw), secrets))
	}
	cleaned, err := json.Marshal(redactPlanJSONValue(value, secrets))
	if err != nil {
		return json.RawMessage(redactPlanSecrets(string(raw), secrets))
	}
	return cleaned
}

func redactPlanJSONValue(value any, secrets map[string]string) any {
	switch v := value.(type) {
	case string:
		return redactPlanSecrets(v, secrets)
	case []any:
		for i := range v {
			v[i] = redactPlanJSONValue(v[i], secrets)
		}
		return v
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[redactPlanSecrets(key, secrets)] = redactPlanJSONValue(item, secrets)
		}
		return out
	default:
		return value
	}
}

func redactPlanError(err error, secrets map[string]string) error {
	if err == nil || len(secrets) == 0 {
		return err
	}
	message := redactPlanSecrets(err.Error(), secrets)
	if message == err.Error() {
		return err
	}
	return errors.New(message)
}

func (e *Engine) planTemplateNodeData(run domain.Run, wf domain.WorkflowDefinition) map[string]domain.SchedulePlanTemplateNode {
	schemas := make(map[string]bool, len(wf.Nodes))
	for _, node := range wf.Nodes {
		schemas[node.ID] = len(strings.TrimSpace(string(node.OutputSchema))) > 0
	}
	out := make(map[string]domain.SchedulePlanTemplateNode, len(run.Nodes))
	for id, nr := range run.Nodes {
		if nr == nil {
			continue
		}
		data := domain.SchedulePlanTemplateNode{Output: nr.Output}
		if schemas[id] {
			// Only schema-declared nodes expose structured output fields.
			structured := nr.StructuredOutput
			if len(structured) == 0 && nr.StructuredArtifact != "" {
				if stored, ok := e.planArtifactContent(run, nr.StructuredArtifact); ok {
					structured = json.RawMessage(stored)
				}
			}
			if len(strings.TrimSpace(string(structured))) == 0 && nr.OutputArtifact != "" {
				if stored, ok := e.planArtifactContent(run, nr.OutputArtifact); ok {
					structured = json.RawMessage(stored)
				}
			}
			data.Structured = structured
		}
		data.ArtifactPaths = make(map[string]string)
		for _, artifact := range run.Artifacts {
			if artifact.NodeID != id {
				continue
			}
			if nr.Attempt > 0 && artifact.Attempt > 0 && artifact.Attempt != nr.Attempt {
				continue
			}
			data.Artifacts = append(data.Artifacts, domain.SchedulePlanTemplateArtifact{
				Name: artifact.Name, Path: artifact.Path, MediaType: artifact.MediaType, SHA256: artifact.SHA256, Size: artifact.Size,
			})
			data.ArtifactPaths[artifact.Name] = artifactInputRelPath(run, artifact)
		}
		out[id] = data
	}
	return out
}

func (e *Engine) planArtifactContent(run domain.Run, artifactID string) (string, bool) {
	for _, art := range run.Artifacts {
		if art.ID == artifactID && art.Content != "" {
			return art.Content, true
		}
	}
	if e.repo != nil {
		if stored, ok := e.repo.Artifact(run.ID, artifactID); ok && stored.Content != "" {
			return stored.Content, true
		}
	}
	return "", false
}

// bindSchedulePlanNode validates and renders every plan template in a node's
// execution fields. Prompts receive ${secret:NAME} references instead of
// plaintext secret values; scripts and assistant-task parameters receive the
// runtime value. The returned audit snapshot is fully redacted.
func (e *Engine) bindSchedulePlanNode(wf domain.WorkflowDefinition, run domain.Run, node domain.WorkflowNode) (domain.WorkflowNode, map[string]string, string, error) {
	values, secrets, err := resolvePlanRuntimeValues(wf)
	if err != nil {
		if wf.SchedulePlanInputs == nil {
			return node, nil, "", nil
		}
		return node, nil, "", err
	}
	if wf.SchedulePlanInputs == nil && strings.TrimSpace(run.SchedulePlanID) == "" {
		return node, nil, "", nil
	}
	promptValues := make(map[string]string, len(values))
	for key, value := range values {
		promptValues[key] = value
	}
	if wf.SchedulePlanInputs != nil {
		for _, p := range wf.SchedulePlanInputs.Definitions {
			if p.Secret || strings.TrimSpace(p.SecretRef) != "" {
				ref := strings.TrimSpace(p.SecretRef)
				if stored := strings.TrimSpace(wf.SchedulePlanInputs.Parameters[p.Name]); stored != "" {
					ref = stored
				}
				if normalized, ok := domain.NormalizeSchedulePlanSecretRef(ref); ok {
					promptValues[p.Name] = normalized
				}
			}
		}
	}
	data := domain.SchedulePlanTemplateData{Params: values, Nodes: e.planTemplateNodeData(run, wf)}
	promptData := domain.SchedulePlanTemplateData{Params: promptValues, Nodes: data.Nodes}
	bound := node
	renderField := func(dst *string, field string, d domain.SchedulePlanTemplateData) error {
		rendered, err := domain.RenderSchedulePlanTemplate(*dst, d)
		if err != nil {
			return fmt.Errorf("节点 %s 字段 %s: %w", node.ID, field, err)
		}
		*dst = rendered
		return nil
	}
	for _, item := range []struct {
		dst   *string
		field string
		data  domain.SchedulePlanTemplateData
	}{
		{&bound.Prompt, "prompt", promptData},
		{&bound.NodePrompt, "nodePrompt", promptData},
		{&bound.TaskPrompt, "taskPrompt", promptData},
		{&bound.Script, "script", data},
		{&bound.Command, "command", data},
	} {
		if err := renderField(item.dst, item.field, item.data); err != nil {
			return node, nil, "", err
		}
	}
	if len(bound.Parameters) > 0 {
		renderedParams := make(map[string]string, len(bound.Parameters))
		keys := make([]string, 0, len(bound.Parameters))
		for key := range bound.Parameters {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			value, err := domain.RenderSchedulePlanTemplate(bound.Parameters[key], data)
			if err != nil {
				return node, nil, "", fmt.Errorf("节点 %s 字段 parameters.%s: %w", node.ID, key, err)
			}
			renderedParams[key] = value
		}
		bound.Parameters = renderedParams
	}
	audit := planNodeAuditSnapshot(bound, secrets)
	return bound, secrets, audit, nil
}

func planNodeAuditSnapshot(node domain.WorkflowNode, secrets map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "node: %s\n", node.ID)
	if strings.TrimSpace(node.Prompt) != "" {
		fmt.Fprintf(&b, "prompt:\n%s\n", node.Prompt)
	}
	if strings.TrimSpace(node.NodePrompt) != "" {
		fmt.Fprintf(&b, "nodePrompt:\n%s\n", node.NodePrompt)
	}
	if strings.TrimSpace(node.TaskPrompt) != "" {
		fmt.Fprintf(&b, "taskPrompt:\n%s\n", node.TaskPrompt)
	}
	if strings.TrimSpace(node.Script) != "" {
		fmt.Fprintf(&b, "script:\n%s\n", node.Script)
	}
	if strings.TrimSpace(node.Command) != "" {
		fmt.Fprintf(&b, "command:\n%s\n", node.Command)
	}
	if len(node.Parameters) > 0 {
		keys := make([]string, 0, len(node.Parameters))
		for key := range node.Parameters {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		b.WriteString("parameters:\n")
		for _, key := range keys {
			fmt.Fprintf(&b, "  %s: %s\n", key, node.Parameters[key])
		}
	}
	return redactPlanSecrets(b.String(), secrets)
}

// storePlanNodeInputSnapshot records the redacted resolved input for audit.
// Large snapshots are stored as artifact blobs and referenced from the node.
func (e *Engine) storePlanNodeInputSnapshot(runID, nodeID string, attempt, generation int, snapshot string) error {
	if strings.TrimSpace(snapshot) == "" {
		return nil
	}
	if len(snapshot) <= domain.MaxSchedulePlanInlinePayloadBytes {
		e.updateRun(runID, func(r *domain.Run) {
			nr := r.Nodes[nodeID]
			if nr == nil || nr.Attempt != attempt || r.Generation != generation {
				return
			}
			nr.InputSnapshot = snapshot
			nr.InputSnapshotArtifact = ""
		})
		return nil
	}
	artifact, err := e.externalizePlanPayload(runID, nodeID, attempt, "input-snapshot", "input-snapshot.txt", "text/plain", []byte(snapshot))
	if err != nil {
		return err
	}
	updated := false
	e.updateRun(runID, func(r *domain.Run) {
		nr := r.Nodes[nodeID]
		if nr == nil || nr.Attempt != attempt || r.Generation != generation {
			return
		}
		if !artifactExists(r.Artifacts, artifact.ID) {
			r.Artifacts = append(r.Artifacts, artifact)
		}
		nr.InputSnapshot = fmt.Sprintf("输入快照已保存为工件 %s（sha256: %s，%d bytes）", artifact.Name, artifact.SHA256, artifact.Size)
		nr.InputSnapshotArtifact = artifact.ID
		updated = true
	})
	if !updated {
		return fmt.Errorf("记录节点 %s 输入快照失败", nodeID)
	}
	return nil
}

func artifactExists(artifacts []domain.Artifact, id string) bool {
	for _, art := range artifacts {
		if art.ID == id {
			return true
		}
	}
	return false
}

// externalizePlanPayload stores oversized content as an artifact blob, keeping
// only metadata in the run/artifact row. The returned artifact has no inline
// Content; downstream readers hydrate it through the artifact repository.
func (e *Engine) externalizePlanPayload(runID, nodeID string, attempt int, name, path, mediaType string, content []byte) (domain.Artifact, error) {
	now := time.Now().UTC()
	id := fmt.Sprintf("plan-%s-%s-%d-%d", safePathSegment(name), safePathSegment(nodeID), attempt, now.UnixNano())
	blob, err := e.repo.SaveArtifactBlob(context.Background(), runID, id, bytes.NewReader(content))
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("保存大负载工件 %s 失败: %w", name, err)
	}
	return domain.Artifact{
		ID: id, RunID: runID, NodeID: nodeID, Attempt: attempt,
		Name: name, Path: path, MediaType: mediaType,
		Size: blob.Size, SHA256: blob.SHA256, BlobID: blob.ID, CreatedAt: now,
	}, nil
}

func (e *Engine) externalizePlanNodeOutputs(runID, nodeID string, attempt int, output string, structured json.RawMessage, secrets map[string]string) (displayOutput string, structuredOut json.RawMessage, artifacts []domain.Artifact, outputArtifactID, structuredArtifactID string, err error) {
	displayOutput = redactPlanSecrets(output, secrets)
	if len(displayOutput) > domain.MaxSchedulePlanInlinePayloadBytes {
		art, saveErr := e.externalizePlanPayload(runID, nodeID, attempt, "output", "output.md", "text/markdown", []byte(displayOutput))
		if saveErr != nil {
			return "", nil, nil, "", "", saveErr
		}
		artifacts = append(artifacts, art)
		outputArtifactID = art.ID
		displayOutput = fmt.Sprintf("输出较大，已保存为工件 %s（sha256: %s，%d bytes）", art.Name, art.SHA256, art.Size)
	}
	if len(structured) > 0 {
		redacted := redactPlanJSON(structured, secrets)
		if len(redacted) > domain.MaxSchedulePlanInlinePayloadBytes {
			art, saveErr := e.externalizePlanPayload(runID, nodeID, attempt, "structured-output", "structured-output.json", "application/json", redacted)
			if saveErr != nil {
				return "", nil, nil, "", "", saveErr
			}
			artifacts = append(artifacts, art)
			structuredArtifactID = art.ID
		} else {
			structuredOut = redacted
		}
	}
	return displayOutput, structuredOut, artifacts, outputArtifactID, structuredArtifactID, nil
}

// validateNodeOutputSchema validates a node output against its declared
// schema and returns the parsed structured value. Empty schema disables it.
func validateNodeOutputSchema(node domain.WorkflowNode, output string) (json.RawMessage, error) {
	if len(strings.TrimSpace(string(node.OutputSchema))) == 0 {
		return nil, nil
	}
	normalized, err := domain.NormalizeAssistantOutputSchema(node.OutputSchema)
	if err != nil {
		return nil, fmt.Errorf("节点 %s 的输出 schema 无效: %w", node.ID, err)
	}
	var structured json.RawMessage
	if parsed, ok := domain.ParseAssistantStructureOutput(output); ok {
		structured = parsed
	} else if trimmed := strings.TrimSpace(output); strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		raw := json.RawMessage(trimmed)
		if json.Valid(raw) {
			structured = raw
		}
	}
	if len(strings.TrimSpace(string(structured))) == 0 {
		return nil, fmt.Errorf("节点 %s 缺少结构化输出，不符合声明的输出 schema", node.ID)
	}
	if err := domain.ValidateAssistantOutput(normalized, structured); err != nil {
		return nil, fmt.Errorf("节点 %s 输出校验失败: %w", node.ID, err)
	}
	return structured, nil
}
