package domain

import (
	"testing"
	"time"
)

func TestSchedulePlanRunUsageRollsNodesIntoRunOnce(t *testing.T) {
	started := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	run := Run{
		ID: "run-1",
		WorkflowSnapshot: WorkflowDefinition{Nodes: []WorkflowNode{
			{ID: "extract", Name: "Extract", Type: "agent"},
			{ID: "review", Name: "Review", Type: "gate"},
		}},
		Usage: TokenUsage{
			InputTokens: 110, OutputTokens: 55, CacheReadTokens: 20, TotalTokens: 185,
			CostUSD: 0.27, CostStatus: "reported", CostPricingVersion: "reported-first-2026-11-22",
		},
		Nodes: map[string]*NodeRun{
			"extract": {
				NodeID: "extract", Status: "succeeded", Model: "claude", Provider: "anthropic",
				StartedAt: started, FinishedAt: started.Add(time.Second),
				Usage: TokenUsage{InputTokens: 100, OutputTokens: 50, CacheReadTokens: 20, TotalTokens: 170, CostUSD: 0.25, CostStatus: "reported", CostPricingVersion: "reported-first-2026-11-22"},
			},
			"review": {
				NodeID: "review", Status: "succeeded", Model: "gpt", Provider: "openai",
				StartedAt: started, FinishedAt: started.Add(2 * time.Second),
				Usage: TokenUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15, CostUSD: 0.02, CostStatus: "reported", CostPricingVersion: "reported-first-2026-11-22"},
			},
			"skipped": {NodeID: "skipped", Status: "skipped"},
		},
	}

	total, nodes := SchedulePlanRunUsageFromRun(run)
	if total != run.Usage {
		t.Fatalf("run usage changed: got %+v want %+v", total, run.Usage)
	}
	if len(nodes) != 2 {
		t.Fatalf("node usage count = %d, want 2: %+v", len(nodes), nodes)
	}
	if nodes[0].NodeID != "extract" || nodes[0].NodeName != "Extract" || nodes[0].Type != "agent" ||
		nodes[0].Model != "claude" || nodes[0].Provider != "anthropic" || nodes[0].Runs != 1 {
		t.Fatalf("first node metadata = %+v", nodes[0])
	}
	if nodes[1].NodeID != "review" || nodes[1].NodeName != "Review" || nodes[1].Type != "gate" {
		t.Fatalf("second node metadata = %+v", nodes[1])
	}

	// A plan with two identical ledgers must sum each ledger once.
	merged := MergeTokenUsage(total, total)
	if merged.TotalTokens != 370 || merged.CostUSD != 0.54 || merged.InputTokens != 220 || merged.OutputTokens != 110 {
		t.Fatalf("plan usage double counted or dropped: %+v", merged)
	}
	if merged.CostStatus != "reported" || merged.CostPricingVersion != "reported-first-2026-11-22" {
		t.Fatalf("plan cost metadata = %+v", merged)
	}
	grouped := MergeSchedulePlanNodeUsages(nodes, nodes)
	if len(grouped) != 2 || grouped[0].Runs != 2 || grouped[0].Usage.TotalTokens != 340 || grouped[0].Usage.CostUSD != 0.5 {
		t.Fatalf("plan node usage = %+v", grouped)
	}
}

func TestSchedulePlanRunUsageKeepsUnknownCostStatus(t *testing.T) {
	run := Run{
		ID: "run-unknown",
		WorkflowSnapshot: WorkflowDefinition{Nodes: []WorkflowNode{
			{ID: "priced", Name: "Priced", Type: "agent"},
			{ID: "unpriced", Name: "Unpriced", Type: "agent"},
		}},
		Usage: TokenUsage{InputTokens: 20, OutputTokens: 10, TotalTokens: 30, CostUSD: 0.05, CostStatus: "reported", CostPricingVersion: "reported-first-2026-11-22"},
		Nodes: map[string]*NodeRun{
			"priced": {
				NodeID: "priced", Status: "succeeded",
				Usage: TokenUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15, CostUSD: 0.05, CostStatus: "reported", CostPricingVersion: "reported-first-2026-11-22"},
			},
			"unpriced": {
				NodeID: "unpriced", Status: "succeeded",
				Usage: TokenUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15, CostUSD: 0, CostStatus: "unknown"},
			},
		},
	}

	total, nodes := SchedulePlanRunUsageFromRun(run)
	if total.CostStatus != "unknown" {
		t.Fatalf("aggregate masked unknown cost: %+v", total)
	}
	if len(nodes) != 2 || nodes[1].Usage.CostStatus != "unknown" {
		t.Fatalf("node unknown cost status lost: %+v", nodes)
	}
	merged := MergeTokenUsage(total, TokenUsage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2, CostUSD: 1, CostStatus: "estimated"})
	if merged.CostStatus != "unknown" {
		t.Fatalf("merged cost status = %+v, want unknown", merged)
	}
	if merged.CostPricingVersion != "" {
		t.Fatalf("mixed statuses kept single pricing version: %+v", merged)
	}
}
