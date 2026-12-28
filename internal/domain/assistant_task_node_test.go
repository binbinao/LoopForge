package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateAssistantTaskNodeRequiresPromptOrPinnedSharedTask(t *testing.T) {
	base := WorkflowNode{ID: "ai", Name: "AI", Type: "assistant_task"}
	if err := ValidateAssistantTaskNode(base); err == nil {
		t.Fatal("assistant_task without prompt or shared task accepted")
	}
	prompt := base
	prompt.Prompt = "summarize the project"
	if err := ValidateAssistantTaskNode(prompt); err != nil {
		t.Fatalf("prompt-only assistant_task rejected: %v", err)
	}
	repository := prompt
	repository.RepositoryID = "repo-1"
	if err := ValidateAssistantTaskNode(repository); err == nil {
		t.Fatal("repository context without workspace mode accepted")
	}
	repository.WorkspaceMode = AssistantModePlatform
	if err := ValidateAssistantTaskNode(repository); err == nil {
		t.Fatal("repository context in platform mode accepted")
	}
	repository.WorkspaceMode = AssistantModeWorkspace
	if err := ValidateAssistantTaskNode(repository); err != nil {
		t.Fatalf("repository context in workspace mode rejected: %v", err)
	}
	shared := base
	shared.SharedTaskID = "shared-task"
	if err := ValidateAssistantTaskNode(shared); err == nil || !strings.Contains(err.Error(), "sharedTaskVersion") {
		t.Fatalf("shared task without pinned version error = %v", err)
	}
	shared.SharedTaskVersion = 2
	if err := ValidateAssistantTaskNode(shared); err != nil {
		t.Fatalf("pinned shared task rejected: %v", err)
	}
}

func TestValidateAssistantTaskNodeRejectsInvalidOutputSchema(t *testing.T) {
	node := WorkflowNode{ID: "ai", Name: "AI", Type: "assistant_task", Prompt: "classify"}
	for _, raw := range []string{
		`not-json`,
		`[]`,
		`{"type":"nonsense"}`,
		`{"type":"object","properties":[]}`,
		`{"type":"object","required":"id"}`,
		`{"type":"object","properties":{"id":{"type":"string","pattern":"["}}}`,
	} {
		node.OutputSchema = json.RawMessage(raw)
		if err := ValidateAssistantTaskNode(node); err == nil {
			t.Fatalf("invalid schema %s accepted", raw)
		}
	}
	node.OutputSchema = json.RawMessage(`{"type":"object","required":["status"],"properties":{"status":{"type":"string","enum":["ok","failed"]},"count":{"type":"integer","minimum":0}}}`)
	if err := ValidateAssistantTaskNode(node); err != nil {
		t.Fatalf("valid output schema rejected: %v", err)
	}
}

func TestValidateAssistantOutputAgainstSchema(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","required":["status","items"],"additionalProperties":false,"properties":{"status":{"type":"string","enum":["ok","failed"]},"items":{"type":"array","minItems":1,"items":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}}`)
	valid := json.RawMessage(`{"status":"ok","items":[{"id":1}]}`)
	if err := ValidateAssistantOutput(schema, valid); err != nil {
		t.Fatalf("valid structured output rejected: %v", err)
	}
	for _, raw := range []string{
		`{"status":"ok"}`,
		`{"status":"weird","items":[{"id":1}]}`,
		`{"status":"ok","items":[]}`,
		`{"status":"ok","items":[{"id":"one"}]}`,
		`{"status":"ok","items":[{"id":1}],"extra":true}`,
		`not-json`,
	} {
		if err := ValidateAssistantOutput(schema, json.RawMessage(raw)); err == nil {
			t.Fatalf("invalid output %s accepted", raw)
		}
	}
}

func TestSchedulePlanValidationRejectsInvalidAssistantTaskNode(t *testing.T) {
	plan := SchedulePlan{
		ProjectID: "p", Name: "plan", WorkflowID: "wf", IntervalSec: 60,
		WorkflowSnapshot: WorkflowDefinition{
			ID: "wf", Status: "published",
			Nodes: []WorkflowNode{{ID: "ai", Name: "AI", Type: "assistant_task"}},
		},
	}
	if err := NormalizeAndValidateSchedulePlan(&plan); err == nil {
		t.Fatal("plan with invalid assistant_task frozen without error")
	}
}
