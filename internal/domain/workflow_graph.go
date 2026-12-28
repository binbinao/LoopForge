package domain

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	EdgeWhenSuccess = "success"
	EdgeWhenFailure = "failure"
	EdgeWhenAlways  = "always"
	EdgeWhenBypass  = "bypass"
)

// NormalizeEdgeWhen keeps legacy empty values equivalent to success while
// accepting explicit failure and bypass/always edges.
func NormalizeEdgeWhen(when string) string {
	when = strings.ToLower(strings.TrimSpace(when))
	if when == "" {
		return EdgeWhenSuccess
	}
	return when
}

func EdgeWhenValid(when string) bool {
	switch NormalizeEdgeWhen(when) {
	case EdgeWhenSuccess, EdgeWhenFailure, EdgeWhenAlways, EdgeWhenBypass:
		return true
	default:
		return false
	}
}

func EdgeRunsOnFailure(edge WorkflowEdge) bool {
	when := NormalizeEdgeWhen(edge.When)
	return when == EdgeWhenFailure || when == EdgeWhenAlways || when == EdgeWhenBypass
}

func EdgeRunsOnSuccess(edge WorkflowEdge) bool {
	return NormalizeEdgeWhen(edge.When) == EdgeWhenSuccess
}

func EdgeRunsAlways(edge WorkflowEdge) bool {
	when := NormalizeEdgeWhen(edge.When)
	return when == EdgeWhenAlways || when == EdgeWhenBypass
}

// ValidateWorkflowDAG checks node identities and dependency edges. Failure
// routes are separate from the execution graph and may return to an ancestor.
func ValidateWorkflowDAG(wf WorkflowDefinition) error {
	indegree := make(map[string]int, len(wf.Nodes))
	for _, node := range wf.Nodes {
		if node.ID == "" {
			return fmt.Errorf("node id is required")
		}
		if _, exists := indegree[node.ID]; exists {
			return fmt.Errorf("duplicate node %s", node.ID)
		}
		indegree[node.ID] = 0
	}

	outgoing := make(map[string][]string)
	for _, edge := range wf.Edges {
		_, hasSource := indegree[edge.Source]
		_, hasTarget := indegree[edge.Target]
		if !hasSource || !hasTarget {
			return fmt.Errorf("edge references missing node")
		}
		if !EdgeWhenValid(edge.When) {
			return fmt.Errorf("edge %s has invalid when %q", edge.ID, edge.When)
		}
		if edge.Condition != nil && !EdgeRunsOnSuccess(edge) {
			return fmt.Errorf("edge %s condition requires success", edge.ID)
		}
		indegree[edge.Target]++
		outgoing[edge.Source] = append(outgoing[edge.Source], edge.Target)
	}

	queue := make([]string, 0, len(wf.Nodes))
	for id, count := range indegree {
		if count == 0 {
			queue = append(queue, id)
		}
	}
	for i := 0; i < len(queue); i++ {
		for _, target := range outgoing[queue[i]] {
			indegree[target]--
			if indegree[target] == 0 {
				queue = append(queue, target)
			}
		}
	}
	if len(queue) != len(wf.Nodes) {
		return fmt.Errorf("workflow must be a DAG; use rejectTo for controlled rework")
	}
	return nil
}

func orderedNodeIDs(wf WorkflowDefinition, r Run) []string {
	order := make([]string, 0, len(wf.Nodes)+len(r.Nodes))
	seen := make(map[string]bool, len(wf.Nodes)+len(r.Nodes))
	for _, node := range wf.Nodes {
		if node.ID == "" || seen[node.ID] {
			continue
		}
		seen[node.ID] = true
		order = append(order, node.ID)
	}
	extra := make([]string, 0)
	for id := range r.Nodes {
		if !seen[id] {
			extra = append(extra, id)
		}
	}
	sort.Strings(extra)
	return append(order, extra...)
}

// RunFailureSummary identifies the root-cause failed node (the earliest failed
// node without a failed ancestor) and every skipped node blocked by a failure.
// Definition order and FinishedAt make the result deterministic across reads,
// including legacy runs that predate persisted summary fields.
func RunFailureSummary(wf WorkflowDefinition, r Run) (string, []string) {
	order := orderedNodeIDs(wf, r)
	rank := make(map[string]int, len(order))
	for i, id := range order {
		rank[id] = i
	}
	failed := map[string]bool{}
	for id, nr := range r.Nodes {
		if nr != nil && nr.Status == "failed" {
			failed[id] = true
		}
	}
	incoming := map[string][]string{}
	for _, edge := range wf.Edges {
		incoming[edge.Target] = append(incoming[edge.Target], edge.Source)
	}
	root := ""
	var rootFinished time.Time
	for _, id := range order {
		if !failed[id] || hasFailedAncestor(id, incoming, failed) {
			continue
		}
		nr := r.Nodes[id]
		var finished time.Time
		if nr != nil {
			finished = nr.FinishedAt
		}
		if root == "" {
			root, rootFinished = id, finished
			continue
		}
		if rootFinished.IsZero() && !finished.IsZero() {
			root, rootFinished = id, finished
			continue
		}
		if !rootFinished.IsZero() && !finished.IsZero() && finished.Before(rootFinished) {
			root, rootFinished = id, finished
			continue
		}
		if !rootFinished.IsZero() && !finished.IsZero() && finished.Equal(rootFinished) && rank[id] < rank[root] {
			root, rootFinished = id, finished
		}
	}
	if root == "" {
		for _, id := range order {
			if failed[id] {
				root = id
				break
			}
		}
	}
	blocked := make([]string, 0)
	for _, id := range order {
		if nr := r.Nodes[id]; nr != nil && nr.Status == "skipped" && strings.TrimSpace(nr.BlockedBy) != "" {
			blocked = append(blocked, id)
		}
	}
	return root, blocked
}

func hasFailedAncestor(id string, incoming map[string][]string, failed map[string]bool) bool {
	seen := map[string]bool{id: true}
	queue := append([]string(nil), incoming[id]...)
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		if seen[next] {
			continue
		}
		seen[next] = true
		if failed[next] {
			return true
		}
		queue = append(queue, incoming[next]...)
	}
	return false
}

// SyncRunFailureSummary persists the derived summary fields on a run. It
// reports whether anything changed.
func SyncRunFailureSummary(wf WorkflowDefinition, r *Run) bool {
	if r == nil {
		return false
	}
	root, blocked := RunFailureSummary(wf, *r)
	same := r.RootCauseNodeID == root && len(r.BlockedNodeIDs) == len(blocked)
	if same {
		for i := range blocked {
			if r.BlockedNodeIDs[i] != blocked[i] {
				same = false
				break
			}
		}
	}
	if same {
		return false
	}
	r.RootCauseNodeID = root
	if len(blocked) == 0 {
		r.BlockedNodeIDs = nil
	} else {
		r.BlockedNodeIDs = blocked
	}
	return true
}
