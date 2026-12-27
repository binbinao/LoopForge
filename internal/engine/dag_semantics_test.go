package engine

import (
	"path/filepath"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func dagScriptNode(id, script string) domain.WorkflowNode {
	return domain.WorkflowNode{ID: id, Name: id, Type: "script", Script: script, MaxAttempts: 1}
}

func TestFailureBlocksDownstreamAndPersistsAttribution(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	wf := domain.WorkflowDefinition{
		ID: "dag-failure", Name: "dag failure", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			dagScriptNode("root", "exit 1"),
			dagScriptNode("child", "true"),
			dagScriptNode("grandchild", "true"),
			dagScriptNode("independent", "true"),
		},
		Edges: []domain.WorkflowEdge{
			{ID: "root-child", Source: "root", Target: "child"},
			{ID: "child-grandchild", Source: "child", Target: "grandchild"},
		},
	}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, s, r.ID, "failed")
	got, ok := s.Run(r.ID)
	if !ok {
		t.Fatal("run disappeared")
	}
	if got.Nodes["root"].Status != "failed" {
		t.Fatalf("root status = %+v", got.Nodes["root"])
	}
	for _, id := range []string{"child", "grandchild"} {
		nr := got.Nodes[id]
		if nr.Status != "skipped" || nr.BlockedBy != "root" || nr.SkipReason == "" || nr.Attempt != 0 {
			t.Fatalf("%s should be skipped as blocked by root, got %+v", id, nr)
		}
	}
	if got.Nodes["independent"].Status != "succeeded" || got.Nodes["independent"].Attempt != 1 {
		t.Fatalf("independent node = %+v", got.Nodes["independent"])
	}
	if got.RootCauseNodeID != "root" || len(got.BlockedNodeIDs) != 2 || got.BlockedNodeIDs[0] != "child" || got.BlockedNodeIDs[1] != "grandchild" {
		t.Fatalf("failure attribution = root %q blocked %v", got.RootCauseNodeID, got.BlockedNodeIDs)
	}
}

func TestExplicitFailureAndBypassEdgesExecute(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	wf := domain.WorkflowDefinition{
		ID: "dag-recovery", Name: "dag recovery", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			dagScriptNode("failing", "exit 1"),
			dagScriptNode("recover", "true"),
			dagScriptNode("bypass", "true"),
			dagScriptNode("always", "true"),
			dagScriptNode("normal", "true"),
			dagScriptNode("after-recover", "true"),
		},
		Edges: []domain.WorkflowEdge{
			{ID: "failure-edge", Source: "failing", Target: "recover", When: domain.EdgeWhenFailure},
			{ID: "bypass-edge", Source: "failing", Target: "bypass", When: domain.EdgeWhenBypass},
			{ID: "always-edge", Source: "failing", Target: "always", When: domain.EdgeWhenAlways},
			{ID: "normal-edge", Source: "failing", Target: "normal"},
			{ID: "recover-next", Source: "recover", Target: "after-recover", When: domain.EdgeWhenSuccess},
		},
	}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, s, r.ID, "failed")
	got, ok := s.Run(r.ID)
	if !ok {
		t.Fatal("run disappeared")
	}
	for _, id := range []string{"recover", "bypass", "always", "after-recover"} {
		if got.Nodes[id].Status != "succeeded" || got.Nodes[id].Attempt != 1 {
			t.Fatalf("%s should execute on the explicit failure path, got %+v", id, got.Nodes[id])
		}
	}
	if got.Nodes["normal"].Status != "skipped" || got.Nodes["normal"].BlockedBy != "failing" {
		t.Fatalf("normal success edge must stay blocked, got %+v", got.Nodes["normal"])
	}
	if got.RootCauseNodeID != "failing" || len(got.BlockedNodeIDs) != 1 || got.BlockedNodeIDs[0] != "normal" {
		t.Fatalf("failure attribution = root %q blocked %v", got.RootCauseNodeID, got.BlockedNodeIDs)
	}
}

func TestDAGJoinWaitsForRequiredUpstreamsWithoutDuplicates(t *testing.T) {
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	wf := domain.WorkflowDefinition{
		ID: "dag-diamond", Name: "dag diamond", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			dagScriptNode("start", "true"),
			dagScriptNode("left", "sleep 0.1; echo left"),
			dagScriptNode("right", "echo right"),
			dagScriptNode("join", "echo join"),
		},
		Edges: []domain.WorkflowEdge{
			{ID: "start-left", Source: "start", Target: "left"},
			{ID: "start-right", Source: "start", Target: "right"},
			{ID: "left-join", Source: "left", Target: "join"},
			{ID: "right-join", Source: "right", Target: "join"},
		},
	}
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	r, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, s, r.ID, "succeeded")
	got, ok := s.Run(r.ID)
	if !ok {
		t.Fatal("run disappeared")
	}
	for _, id := range []string{"start", "left", "right", "join"} {
		if got.Nodes[id].Status != "succeeded" || got.Nodes[id].Attempt != 1 {
			t.Fatalf("%s must execute exactly once and succeed, got %+v", id, got.Nodes[id])
		}
	}
}

func TestEdgeWhenValidation(t *testing.T) {
	base := domain.WorkflowDefinition{
		Nodes: []domain.WorkflowNode{{ID: "a"}, {ID: "b"}},
		Edges: []domain.WorkflowEdge{{ID: "e", Source: "a", Target: "b", When: "success"}},
	}
	if err := domain.ValidateWorkflowDAG(base); err != nil {
		t.Fatalf("success edge rejected: %v", err)
	}
	for _, when := range []string{"failure", "always", "bypass"} {
		wf := base
		wf.Edges = []domain.WorkflowEdge{{ID: "e", Source: "a", Target: "b", When: when}}
		if err := domain.ValidateWorkflowDAG(wf); err != nil {
			t.Fatalf("%s edge rejected: %v", when, err)
		}
	}
	invalid := base
	invalid.Edges = []domain.WorkflowEdge{{ID: "e", Source: "a", Target: "b", When: "unknown"}}
	if err := domain.ValidateWorkflowDAG(invalid); err == nil {
		t.Fatal("unknown when must be rejected")
	}
	withCondition := base
	withCondition.Edges = []domain.WorkflowEdge{{ID: "e", Source: "a", Target: "b", When: "failure",
		Condition: &domain.WorkflowCondition{Type: "route", Values: []string{"x"}}}}
	if err := domain.ValidateWorkflowDAG(withCondition); err == nil {
		t.Fatal("failure edge with condition must be rejected")
	}
}
