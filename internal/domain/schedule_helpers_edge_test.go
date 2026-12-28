package domain

import (
	"strings"
	"testing"
	"time"
)

func TestScheduleExecutionHelperEdges(t *testing.T) {
	exec := ScheduleJobExecution{}
	if exec.Finished() {
		t.Fatal("empty execution considered finished")
	}
	exec.Status = "running"
	if exec.Finished() {
		t.Fatal("running execution considered finished")
	}
	exec.Status = "success"
	if !exec.Finished() {
		t.Fatal("successful execution not finished")
	}
	if exec.ExecutionTotalTokens() != 0 {
		t.Fatal("nil usage should have zero tokens")
	}
	exec.RecordUsage(" claude:claude-x ", &TokenUsage{InputTokens: 10, OutputTokens: 5})
	if exec.ExecutionTotalTokens() != 15 {
		t.Fatalf("execution total = %d", exec.ExecutionTotalTokens())
	}
	exec.RecordUsage("", &TokenUsage{TotalTokens: 3})
	if exec.ExecutionTotalTokens() != 3 {
		t.Fatalf("replaced total = %d", exec.ExecutionTotalTokens())
	}
	exec.RecordUsage("model", &TokenUsage{})
	if exec.ExecutionTotalTokens() != 3 {
		t.Fatal("empty usage overwrote recorded usage")
	}
	if got := ScheduleJobExecutionID("trace"); got != "sjx-trace" {
		t.Fatalf("execution id = %q", got)
	}
	exec.JobName = "Nightly Loop"
	exec.JobID = "job-1"
	exec.Error = "boom"
	exec.AssistantMessage = "All done"
	exec.Runs = []ScheduleJobExecutionRun{{IssueID: "i-1", IssueTitle: "Fix", RunID: "r-1"}}
	if !exec.MatchesSearch("") || !exec.MatchesSearch("nightly") || !exec.MatchesSearch("boom") || !exec.MatchesSearch("done") || !exec.MatchesSearch("r-1") {
		t.Fatal("execution search missed a field")
	}
	if exec.MatchesSearch("missing") {
		t.Fatal("execution search matched unknown text")
	}
}

func TestScheduleSessionAndTraceHelpers(t *testing.T) {
	for _, tc := range []struct {
		in      int
		want    int
		wantErr bool
	}{
		{0, DefaultScheduleTimeoutMinutes, false},
		{MaxScheduleTimeoutMinutes, MaxScheduleTimeoutMinutes, false},
		{MaxScheduleTimeoutMinutes + 1, 0, true},
		{-1, 0, true},
	} {
		got, err := NormalizeScheduleTimeoutMinutes(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Fatalf("NormalizeScheduleTimeoutMinutes(%d) = %d, %v", tc.in, got, err)
		}
	}
	if got := (ScheduleJob{TimeoutMinutes: 5}).ExecutionTimeout(); got != 5*time.Minute {
		t.Fatalf("execution timeout = %v", got)
	}
	if got := (ScheduleJob{TimeoutMinutes: 999}).ExecutionTimeout(); got != DefaultScheduleTimeoutMinutes*time.Minute {
		t.Fatalf("invalid timeout fallback = %v", got)
	}
	if (ScheduleJob{SkipDispatch: true, SessionMode: ScheduleSessionFixed}).UsesFixedSession() != true {
		t.Fatal("fixed session not detected")
	}
	if (ScheduleJob{SkipDispatch: true, SessionMode: "new"}).UsesFixedSession() {
		t.Fatal("non-fixed session treated as fixed")
	}
	for _, tc := range []struct {
		in      int
		want    int
		wantErr bool
	}{
		{0, ScheduleSessionKeepDefault, false},
		{-1, ScheduleSessionKeepUnlimited, false},
		{10, 10, false},
		{5, 0, true},
	} {
		got, err := NormalizeScheduleSessionKeep(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Fatalf("NormalizeScheduleSessionKeep(%d) = %d, %v", tc.in, got, err)
		}
	}
	for _, tc := range []struct {
		job  ScheduleJob
		want int
	}{
		{ScheduleJob{}, 0},
		{ScheduleJob{SkipDispatch: true, SessionMode: ScheduleSessionFixed, SessionKeep: 10}, 0},
		{ScheduleJob{SkipDispatch: true, SessionKeep: ScheduleSessionKeepUnlimited}, 0},
		{ScheduleJob{SkipDispatch: true}, ScheduleSessionKeepDefault},
		{ScheduleJob{SkipDispatch: true, SessionKeep: 10}, 10},
	} {
		if got := tc.job.SessionKeepLimit(); got != tc.want {
			t.Fatalf("SessionKeepLimit(%+v) = %d, want %d", tc.job, got, tc.want)
		}
	}
	if ScheduleJobKind(ScheduleJob{SkipDispatch: true}) != "assistant" || ScheduleJobKind(ScheduleJob{}) != "trigger" {
		t.Fatal("schedule job kind wrong")
	}
	trace := NewTraceID()
	if len(trace) != 32 || strings.ToLower(trace) != trace {
		t.Fatalf("trace id = %q", trace)
	}
	v := SharedScheduleVersion{Assets: []SharedScheduleAsset{{Type: "skill", ID: "s1"}}}
	if !v.HasAsset("skill", "s1") || v.HasAsset("skill", "s2") {
		t.Fatal("HasAsset result wrong")
	}
}

func TestSchedulePlanRunHelperEdges(t *testing.T) {
	cases := []struct {
		run  Run
		want string
	}{
		{Run{Status: "waiting", Nodes: map[string]*NodeRun{"a": {Status: "waiting_approval"}}}, SchedulePlanRunStatusWaitingApproval},
		{Run{Status: "waiting", Nodes: map[string]*NodeRun{"a": {Status: "retrying"}}}, SchedulePlanRunStatusRetrying},
		{Run{Status: "waiting"}, SchedulePlanRunStatusWaitingApproval},
		{Run{Status: "running"}, SchedulePlanRunStatusRunning},
		{Run{Status: "succeeded"}, "succeeded"},
	}
	for _, tc := range cases {
		if got := SchedulePlanRunStatusForRun(tc.run); got != tc.want {
			t.Fatalf("status for %+v = %q, want %q", tc.run, got, tc.want)
		}
	}
	if !SchedulePlanRunTerminal(" succeeded ") || SchedulePlanRunTerminal("running") {
		t.Fatal("terminal status detection wrong")
	}
	if !(SchedulePlanRun{Status: "failed"}).Terminal() {
		t.Fatal("failed run not terminal")
	}
	if got := SchedulePlanRunRunID(" p-1 "); got != "run-p-1" {
		t.Fatalf("run id = %q", got)
	}
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if got := TimerSchedulePlanRunTriggerKey(when); got != "timer:2026-01-02T03:04:05Z" {
		t.Fatalf("timer key = %q", got)
	}
	if got := ManualSchedulePlanRunTriggerKey(" key "); got != "manual:key" {
		t.Fatalf("manual key = %q", got)
	}
	if got := RetrySchedulePlanRunTriggerKey(" src ", " key "); got != "retry:src:key" {
		t.Fatalf("retry key = %q", got)
	}
	if got := SchedulePlanRunInput(SchedulePlan{Description: " desc ", Name: "name"}); got != "desc" {
		t.Fatalf("run input = %q", got)
	}
	if got := SchedulePlanRunInput(SchedulePlan{Name: " name "}); got != "name" {
		t.Fatalf("fallback run input = %q", got)
	}
}

func TestSchedulePlanUsageMergeEdges(t *testing.T) {
	if _, err := ResolveSchedulePlanRunParameters(SchedulePlan{Parameters: []SchedulePlanParameter{
		{Name: " "}, {Name: "optional", Secret: true}, {Name: "secret", Secret: true},
	}}, map[string]string{"secret": "bad secret"}); err == nil {
		t.Fatal("malformed secret override accepted")
	}
	if got := SchedulePlanRunInputsSnapshot(SchedulePlan{}, nil); got != nil {
		t.Fatalf("empty snapshot = %+v", got)
	}
	inputs := &SchedulePlanRunInputs{Definitions: []SchedulePlanParameter{
		{Name: " "},
		{Name: "optional", Secret: true},
		{Name: "defaulted", Type: "integer", Default: "5"},
		{Name: "bad", Type: "integer", Default: "many"},
	}}
	if _, _, err := ResolveSchedulePlanExecutionParameters(inputs, func(string) (string, bool) { return "", false }); err == nil {
		t.Fatal("invalid frozen parameter accepted")
	}
	if err := (SharedScheduleVersion{Name: "n", Prompt: "p", Description: strings.Repeat("d", 2001)}).Validate(); err == nil {
		t.Fatal("oversized shared description accepted")
	}
	if _, _, err := (SharedScheduleVersion{Name: " ", Prompt: "p"}).Render(nil); err == nil {
		t.Fatal("invalid shared version rendered")
	}
	if got := MergeTokenUsage(TokenUsage{}, TokenUsage{TotalTokens: 1, ContextWindow: 100}, TokenUsage{TotalTokens: 2, ContextWindow: 50}); got.TotalTokens != 3 || got.ContextWindow != 100 {
		t.Fatalf("zero/context merge = %+v", got)
	}
	if got := MergeTokenUsage(TokenUsage{TotalTokens: 1, CostStatus: "custom"}); got.CostStatus != "unknown" {
		t.Fatalf("custom cost status merge = %+v", got)
	}
	reportedRun := Run{
		Usage: TokenUsage{InputTokens: 1, CostStatus: ""},
		Nodes: map[string]*NodeRun{"a": {Status: "succeeded", StartedAt: time.Now(), Usage: TokenUsage{TotalTokens: 1, CostStatus: "reported", CostPricingVersion: "v1"}}},
	}
	if total, _ := SchedulePlanRunUsageFromRun(reportedRun); total.CostStatus != "reported" || total.CostPricingVersion != "v1" {
		t.Fatalf("reported run usage merge = %+v", total)
	}
	modelMerge := MergeSchedulePlanNodeUsages(
		[]SchedulePlanNodeUsage{{NodeID: "x"}},
		[]SchedulePlanNodeUsage{{NodeID: "x", Model: "m2"}},
	)
	if len(modelMerge) != 1 || modelMerge[0].Model != "m2" {
		t.Fatalf("model merge = %+v", modelMerge)
	}
	if got := NormalizeTokenUsageCostStatus(TokenUsage{}); got.CostStatus != "" {
		t.Fatal("empty usage gained a cost status")
	}
	if got := NormalizeTokenUsageCostStatus(TokenUsage{InputTokens: 1}); got.CostStatus != "unknown" {
		t.Fatalf("observed usage status = %q", got.CostStatus)
	}
	if got := NormalizeTokenUsageCostStatus(TokenUsage{InputTokens: 1, CostStatus: "reported"}); got.CostStatus != "reported" {
		t.Fatal("reported cost status overwritten")
	}
	if got := MergeTokenUsage(); usageObserved(got) {
		t.Fatal("empty merge returned usage")
	}
	if got := MergeTokenUsage(
		TokenUsage{TotalTokens: 10, CostStatus: "estimated", CostPricingVersion: "v1"},
		TokenUsage{TotalTokens: 5, CostStatus: "reported", CostPricingVersion: "v2"},
	); got.TotalTokens != 15 || got.CostStatus != "estimated" || got.CostPricingVersion != "" {
		t.Fatalf("mixed merge = %+v", got)
	}
	if got := MergeTokenUsage(
		TokenUsage{InputTokens: 3, CostStatus: "unknown"},
		TokenUsage{OutputTokens: 4, CostStatus: "estimated"},
	); got.TotalTokens != 7 || got.CostStatus != "unknown" {
		t.Fatalf("unknown merge = %+v", got)
	}
	if nodeUsageParticipates(nil) || nodeUsageParticipates(&NodeRun{Status: "pending"}) ||
		nodeUsageParticipates(&NodeRun{Status: "succeeded"}) {
		t.Fatal("inactive node considered participating")
	}
	if !nodeUsageParticipates(&NodeRun{Status: "succeeded", StartedAt: time.Now()}) {
		t.Fatal("started node not participating")
	}
	if !nodeUsageParticipates(&NodeRun{Status: "skipped", Attempts: []NodeAttemptResult{{}}}) {
		t.Fatal("attempted node not participating")
	}
	run := Run{
		WorkflowSnapshot: WorkflowDefinition{Nodes: []WorkflowNode{{ID: "b", Name: "B"}, {ID: "a", Type: "agent"}, {ID: ""}}},
		Nodes: map[string]*NodeRun{
			"b": {Status: "succeeded", Model: "m", Provider: "p", Usage: TokenUsage{TotalTokens: 2}},
			"a": {Status: "succeeded", Usage: TokenUsage{TotalTokens: 3}},
			"z": {Status: "succeeded", Usage: TokenUsage{TotalTokens: 4}},
		},
	}
	usages := SchedulePlanRunNodeUsagesFromRun(run)
	if len(usages) != 3 || usages[0].NodeID != "b" || usages[1].NodeID != "a" || usages[2].NodeID != "z" || usages[0].NodeName != "B" || usages[0].Type != "" {
		t.Fatalf("usages = %+v", usages)
	}
	merged := MergeSchedulePlanNodeUsages(
		[]SchedulePlanNodeUsage{{NodeID: "a", Usage: TokenUsage{TotalTokens: 1}, Model: "m1"}, {NodeID: ""}},
		[]SchedulePlanNodeUsage{{NodeID: "a", NodeName: "A", Type: "agent", Provider: "p", Usage: TokenUsage{TotalTokens: 2}}, {NodeID: "b", Usage: TokenUsage{TotalTokens: 3}}},
	)
	if len(merged) != 2 || merged[0].NodeID != "a" || merged[0].NodeName != "A" || merged[0].Type != "agent" || merged[0].Provider != "p" ||
		merged[0].Usage.TotalTokens != 3 || merged[0].Runs != 2 || merged[1].Runs != 1 {
		t.Fatalf("merged usages = %+v", merged)
	}
	total, _ := SchedulePlanRunUsageFromRun(run)
	if total.TotalTokens != 9 {
		t.Fatalf("derived run usage = %+v", total)
	}
}
