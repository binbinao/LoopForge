package domain

import (
	"sort"
	"strings"
)

// SchedulePlanNodeUsage is one node's token and cost rollup inside a plan run
// or across a plan's runs. Name, type and model metadata come from the run
// snapshot or node execution and never include prompts or outputs.
type SchedulePlanNodeUsage struct {
	NodeID   string     `json:"nodeId"`
	NodeName string     `json:"nodeName,omitempty"`
	Type     string     `json:"type,omitempty"`
	Model    string     `json:"model,omitempty"`
	Provider string     `json:"provider,omitempty"`
	Usage    TokenUsage `json:"usage"`
	Runs     int        `json:"runs,omitempty"`
}

// SchedulePlanUsageSummary aggregates every plan run ledger for a plan.
type SchedulePlanUsageSummary struct {
	PlanID              string                  `json:"planId"`
	ProjectID           string                  `json:"projectId"`
	TotalRuns           int                     `json:"totalRuns"`
	SucceededRuns       int                     `json:"succeededRuns"`
	FailedRuns          int                     `json:"failedRuns"`
	CancelledRuns       int                     `json:"cancelledRuns"`
	SkippedRuns         int                     `json:"skippedRuns"`
	ActiveRuns          int                     `json:"activeRuns"`
	WaitingApprovalRuns int                     `json:"waitingApprovalRuns"`
	Usage               TokenUsage              `json:"usage"`
	Nodes               []SchedulePlanNodeUsage `json:"nodes"`
}

func usageObserved(usage TokenUsage) bool {
	return usage.InputTokens != 0 || usage.OutputTokens != 0 ||
		usage.CacheReadTokens != 0 || usage.CacheWriteTokens != 0 ||
		usage.TotalTokens != 0 || usage.CostUSD != 0 ||
		usage.ReasoningTokens != 0 || usage.ContextWindow != 0 ||
		usage.CostStatus != "" || usage.CostPricingVersion != ""
}

// NormalizeTokenUsageCostStatus makes an observed total without a cost status
// explicitly unknown, so an unpriced invocation is never presented as costing
// zero. A completely empty usage stays empty for runs that never priced it.
func NormalizeTokenUsageCostStatus(usage TokenUsage) TokenUsage {
	if usage.CostStatus == "" && usageObserved(usage) {
		usage.CostStatus = "unknown"
	}
	return usage
}

// MergeTokenUsage adds token and cost counters without repricing any already
// priced invocation. Any unknown component makes the merged cost unknown and a
// mixed reported/estimated aggregate is never marked as one pricing version.
func MergeTokenUsage(usages ...TokenUsage) TokenUsage {
	var out TokenUsage
	statuses := map[string]bool{}
	versions := map[string]bool{}
	mixedVersion := false
	mergedCount := 0
	for _, raw := range usages {
		if !usageObserved(raw) {
			continue
		}
		u := NormalizeTokenUsageCostStatus(raw)
		mergedCount++
		total := u.TotalTokens
		if total == 0 {
			total = u.InputTokens + u.OutputTokens
		}
		out.InputTokens += u.InputTokens
		out.OutputTokens += u.OutputTokens
		out.CacheReadTokens += u.CacheReadTokens
		out.CacheWriteTokens += u.CacheWriteTokens
		out.TotalTokens += total
		out.CostUSD += u.CostUSD
		out.ReasoningTokens += u.ReasoningTokens
		if u.ContextWindow > out.ContextWindow {
			out.ContextWindow = u.ContextWindow
		}
		statuses[u.CostStatus] = true
		if u.CostPricingVersion == "" {
			versions[""] = true
		} else {
			versions[u.CostPricingVersion] = true
		}
		if len(versions) > 1 {
			mixedVersion = true
		}
	}
	if mergedCount == 0 {
		return out
	}
	switch {
	case statuses["unknown"]:
		out.CostStatus = "unknown"
	case statuses["estimated"]:
		out.CostStatus = "estimated"
	case statuses["reported"]:
		out.CostStatus = "reported"
	default:
		out.CostStatus = "unknown"
	}
	if !mixedVersion && len(versions) == 1 {
		for version := range versions {
			out.CostPricingVersion = version
		}
	}
	return out
}

func nodeUsageParticipates(node *NodeRun) bool {
	if node == nil {
		return false
	}
	if usageObserved(node.Usage) || len(node.Attempts) > 0 {
		return true
	}
	if node.Status == "" || node.Status == "pending" || node.Status == "skipped" {
		return false
	}
	return !node.StartedAt.IsZero() || !node.FinishedAt.IsZero()
}

// SchedulePlanRunUsageFromRun rolls a run's node usages up to run-level usage.
// It prefers the run's recorded usage as the authoritative total and derives
// node usage (and any missing total) from the node runs. The aggregate cost
// status cannot report "unknown" when any contributing node is unknown.
func SchedulePlanRunUsageFromRun(run Run) (TokenUsage, []SchedulePlanNodeUsage) {
	nodeUsages := SchedulePlanRunNodeUsagesFromRun(run)
	derived := MergeTokenUsage(func() []TokenUsage {
		usages := make([]TokenUsage, 0, len(nodeUsages))
		for _, node := range nodeUsages {
			usages = append(usages, node.Usage)
		}
		return usages
	}()...)

	var total TokenUsage
	if usageObserved(run.Usage) {
		total = NormalizeTokenUsageCostStatus(run.Usage)
		if len(nodeUsages) > 0 {
			if derived.CostStatus == "unknown" {
				total.CostStatus = "unknown"
			} else if total.CostStatus == "unknown" && run.Usage.CostStatus == "" {
				total.CostStatus = derived.CostStatus
			}
			if total.CostPricingVersion == "" {
				total.CostPricingVersion = derived.CostPricingVersion
			}
		}
	} else {
		total = derived
	}
	if usageObserved(total) {
		total = NormalizeTokenUsageCostStatus(total)
	}
	return total, nodeUsages
}

// SchedulePlanRunNodeUsagesFromRun returns configured snapshot order first,
// then any executed nodes absent from the snapshot sorted by node id.
func SchedulePlanRunNodeUsagesFromRun(run Run) []SchedulePlanNodeUsage {
	seen := map[string]bool{}
	names := map[string]string{}
	nodeTypes := map[string]string{}
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.ID != "" {
			names[node.ID] = node.Name
			nodeTypes[node.ID] = node.Type
		}
	}
	order := make([]string, 0, len(run.Nodes))
	for _, node := range run.WorkflowSnapshot.Nodes {
		if node.ID == "" || seen[node.ID] {
			continue
		}
		if runNode, ok := run.Nodes[node.ID]; ok && nodeUsageParticipates(runNode) {
			seen[node.ID] = true
			order = append(order, node.ID)
		}
	}
	extra := make([]string, 0)
	for nodeID, node := range run.Nodes {
		if !seen[nodeID] && nodeUsageParticipates(node) {
			extra = append(extra, nodeID)
		}
	}
	sort.Strings(extra)
	order = append(order, extra...)
	result := make([]SchedulePlanNodeUsage, 0, len(order))
	for _, nodeID := range order {
		node := run.Nodes[nodeID]
		name := strings.TrimSpace(names[nodeID])
		usage := NormalizeTokenUsageCostStatus(node.Usage)
		result = append(result, SchedulePlanNodeUsage{
			NodeID:   nodeID,
			NodeName: name,
			Type:     nodeTypes[nodeID],
			Model:    node.Model,
			Provider: node.Provider,
			Usage:    usage,
			Runs:     1,
		})
	}
	return result
}

// MergeSchedulePlanNodeUsages groups node rollups by node id, summing tokens,
// cost, and execution counts. The first nonempty metadata wins.
func MergeSchedulePlanNodeUsages(groups ...[]SchedulePlanNodeUsage) []SchedulePlanNodeUsage {
	byID := map[string]*SchedulePlanNodeUsage{}
	order := make([]string, 0)
	for _, group := range groups {
		for _, node := range group {
			if strings.TrimSpace(node.NodeID) == "" {
				continue
			}
			existing, ok := byID[node.NodeID]
			if !ok {
				copied := node
				copied.Usage = NormalizeTokenUsageCostStatus(copied.Usage)
				if copied.Runs == 0 {
					copied.Runs = 1
				}
				byID[node.NodeID] = &copied
				order = append(order, node.NodeID)
				continue
			}
			existing.Usage = MergeTokenUsage(existing.Usage, node.Usage)
			existing.Runs += max(node.Runs, 1)
			if existing.NodeName == "" {
				existing.NodeName = node.NodeName
			}
			if existing.Type == "" {
				existing.Type = node.Type
			}
			if existing.Model == "" {
				existing.Model = node.Model
			}
			if existing.Provider == "" {
				existing.Provider = node.Provider
			}
		}
	}
	sort.Strings(order)
	result := make([]SchedulePlanNodeUsage, 0, len(order))
	for _, id := range order {
		result = append(result, *byID[id])
	}
	return result
}
