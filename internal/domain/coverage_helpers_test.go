package domain

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWorkflowGraphHelperEdges(t *testing.T) {
	if NormalizeEdgeWhen("") != EdgeWhenSuccess || NormalizeEdgeWhen(" ALWAYS ") != EdgeWhenAlways {
		t.Fatal("edge normalization mismatch")
	}
	if EdgeWhenValid("success") == false || EdgeWhenValid("failure") == false || EdgeWhenValid("always") == false || EdgeWhenValid("bypass") == false || EdgeWhenValid("bogus") {
		t.Fatal("edge when validation mismatch")
	}
	if !EdgeRunsOnFailure(WorkflowEdge{When: "bypass"}) || !EdgeRunsOnFailure(WorkflowEdge{When: "always"}) || !EdgeRunsOnFailure(WorkflowEdge{When: "failure"}) || EdgeRunsOnFailure(WorkflowEdge{}) {
		t.Fatal("failure edge routing mismatch")
	}
	if !EdgeRunsOnSuccess(WorkflowEdge{}) || EdgeRunsOnSuccess(WorkflowEdge{When: "always"}) || !EdgeRunsAlways(WorkflowEdge{When: "always"}) || !EdgeRunsAlways(WorkflowEdge{When: "bypass"}) || EdgeRunsAlways(WorkflowEdge{}) {
		t.Fatal("success/always edge routing mismatch")
	}

	valid := WorkflowDefinition{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b"}}}
	if err := ValidateWorkflowDAG(valid); err != nil {
		t.Fatalf("valid DAG rejected: %v", err)
	}
	condition := &WorkflowCondition{Type: "route", Values: []string{"yes"}}
	for _, wf := range []WorkflowDefinition{
		{Nodes: []WorkflowNode{{}}},
		{Nodes: []WorkflowNode{{ID: "a"}, {ID: "a"}}},
		{Nodes: []WorkflowNode{{ID: "a"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b"}}},
		{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b", When: "bad"}}},
		{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b", When: "failure", Condition: condition}}},
		{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b"}, {Source: "b", Target: "a"}}},
	} {
		if err := ValidateWorkflowDAG(wf); err == nil {
			t.Fatalf("invalid DAG accepted: %+v", wf)
		}
	}

	order := orderedNodeIDs(WorkflowDefinition{Nodes: []WorkflowNode{{}, {ID: "a"}, {ID: "a"}, {ID: "b"}}}, Run{Nodes: map[string]*NodeRun{"c": nil, "a": nil, "z": nil}})
	if strings.Join(order, ",") != "a,b,c,z" {
		t.Fatalf("ordered node IDs = %v", order)
	}

	earlier := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	later := earlier.Add(time.Minute)
	wf := WorkflowDefinition{
		Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}, {ID: "e"}},
		Edges: []WorkflowEdge{{Source: "a", Target: "b"}, {Source: "b", Target: "c"}, {Source: "c", Target: "d"}},
	}
	run := Run{Nodes: map[string]*NodeRun{
		"a": {Status: "failed", FinishedAt: later},
		"b": {Status: "failed", FinishedAt: earlier},
		"c": {Status: "failed"},
		"d": {Status: "skipped", BlockedBy: "b"},
		"e": {Status: "skipped"},
	}}
	root, blocked := RunFailureSummary(wf, run)
	if root != "a" || len(blocked) != 1 || blocked[0] != "d" {
		t.Fatalf("failure summary = %q %v", root, blocked)
	}
	// Two independent failures: the one with the earlier finish wins; an equal
	// finish falls back to definition order.
	independent := WorkflowDefinition{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}}
	equal := Run{Nodes: map[string]*NodeRun{
		"a": {Status: "failed", FinishedAt: earlier},
		"b": {Status: "failed", FinishedAt: earlier},
	}}
	if root, _ := RunFailureSummary(independent, equal); root != "a" {
		t.Fatalf("equal finish root = %q", root)
	}
	zero := Run{Nodes: map[string]*NodeRun{
		"a": {Status: "failed"},
		"b": {Status: "failed", FinishedAt: earlier},
	}}
	if root, _ := RunFailureSummary(independent, zero); root != "b" {
		t.Fatalf("zero finish root = %q", root)
	}
	// A cycle of failed nodes has no root without a failed ancestor; the first
	// failed node in order is the fallback.
	cyclic := WorkflowDefinition{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}, Edges: []WorkflowEdge{{Source: "a", Target: "b"}, {Source: "b", Target: "a"}}}
	if root, _ := RunFailureSummary(cyclic, Run{Nodes: map[string]*NodeRun{"a": {Status: "failed"}, "b": {Status: "failed"}}}); root != "a" {
		t.Fatalf("cyclic root = %q", root)
	}

	var copyRun Run
	if SyncRunFailureSummary(wf, nil) || SyncRunFailureSummary(wf, &copyRun) {
		t.Fatal("empty summary should be unchanged")
	}
	if SyncRunFailureSummary(wf, &copyRun) || copyRun.RootCauseNodeID != "" || copyRun.BlockedNodeIDs != nil {
		t.Fatalf("empty summary unexpectedly changed = %+v", copyRun)
	}
	copyRun.Nodes = run.Nodes
	if !SyncRunFailureSummary(wf, &copyRun) || copyRun.RootCauseNodeID != "a" || len(copyRun.BlockedNodeIDs) != 1 {
		t.Fatalf("summary sync = %+v", copyRun)
	}
	if SyncRunFailureSummary(wf, &copyRun) {
		t.Fatal("already synchronized summary changed")
	}
	copyRun.BlockedNodeIDs = []string{"other"}
	if !SyncRunFailureSummary(wf, &copyRun) || len(copyRun.BlockedNodeIDs) != 1 || copyRun.BlockedNodeIDs[0] != "d" {
		t.Fatalf("summary did not restore blocked nodes: %+v", copyRun)
	}
	copyRun.BlockedNodeIDs = []string{}
	if !SyncRunFailureSummary(wf, &copyRun) || len(copyRun.BlockedNodeIDs) != 1 || copyRun.BlockedNodeIDs[0] != "d" {
		t.Fatalf("summary did not restore blocked nodes: %+v", copyRun)
	}
}

func TestVerificationHelperEdges(t *testing.T) {
	if got := uniqueGateID("", map[string]bool{}); got != "gate-git" {
		t.Fatalf("empty gate ID = %q", got)
	}
	if got := uniqueGateID("gate", map[string]bool{"gate": true, "gate-2": true}); got != "gate-3" {
		t.Fatalf("unique gate ID = %q", got)
	}
	if CommandNeedsRepository("") || CommandNeedsRepository("set -e") || !CommandNeedsRepository("set -e git status") || !CommandNeedsRepository("test -d .git/") || !CommandNeedsRepository("echo $(git rev-parse HEAD)") {
		t.Fatal("repository command detection mismatch")
	}
	if got := rewriteRepositoryWorkspaceRefs("cat .agentflow/a && git add change-report.md fix-report.md e2e-cases.md"); !strings.Contains(got, `$AGENTFLOW_WORKSPACE/.agentflow/a`) || !strings.Contains(got, `$AGENTFLOW_WORKSPACE/change-report.md`) {
		t.Fatalf("workspace rewrite = %q", got)
	}
	if got := rewriteRepositoryWorkspaceRefs("git add :!change-report.md"); strings.Contains(got, "$AGENTFLOW_WORKSPACE/change-report.md") {
		t.Fatalf("excluded report was rewritten: %q", got)
	}

	bad := []VerificationGate{
		{ID: "x", Mode: "nope"},
		{ID: "x", Mode: "command", ExecutionScope: "bad"},
		{ID: "x", Mode: VerificationModeMR, Commands: []string{"git status"}},
		{ID: "x", Mode: "command", Commands: []string{"echo hi"}},
		{Name: "named", Mode: "command", Commands: []string{"echo hi"}},
		{Mode: "command", Commands: []string{"echo hi"}},
	}
	for _, gate := range bad {
		if err := ValidateVerificationGate(gate); err == nil {
			t.Fatalf("invalid gate accepted: %+v", gate)
		}
	}
	for _, gate := range []VerificationGate{
		{Mode: "manual", ID: "manual"},
		{ID: "empty"},
		{ID: "mr", Mode: VerificationModeMR},
		{ID: "ok", ExecutionScope: ExecutionScopeRun, Commands: []string{"echo hi"}},
	} {
		if err := ValidateVerificationGate(gate); err != nil {
			t.Fatalf("valid gate rejected %+v: %v", gate, err)
		}
	}
	if err := ValidateVerificationGates([]VerificationGate{{ID: "x", Mode: "nope"}}); err == nil {
		t.Fatal("invalid gate list accepted")
	}
	if err := ValidateVerificationGates(nil); err != nil {
		t.Fatal(err)
	}

	gates := SplitVerificationGates([]VerificationGate{
		{ID: "scoped", ExecutionScope: ExecutionScopeRun, Name: "scoped", Commands: []string{"echo hi"}},
		{ID: "empty"},
		{ID: "run", Commands: []string{"echo hi"}},
		{ID: "repo", Commands: []string{"git status"}},
		{ID: "mixed", Name: "mixed", Commands: []string{"", "echo a", "git status"}},
		{ID: "mixed", Name: "mixed", Commands: []string{"echo b", "git diff"}},
		{Commands: []string{"echo c", "git log"}},
	})
	if len(gates) != 10 {
		t.Fatalf("split gates len = %d: %+v", len(gates), gates)
	}
	if gates[0].ExecutionScope != ExecutionScopeRun || gates[1].ExecutionScope != "" || gates[2].ExecutionScope != ExecutionScopeRun || gates[3].ExecutionScope != ExecutionScopeRepositories {
		t.Fatalf("split scopes = %+v", gates)
	}
	if gates[4].ExecutionScope != ExecutionScopeRun || gates[5].ExecutionScope != ExecutionScopeRepositories || gates[5].Name != "mixed · Git 检查" || gates[5].ID != "mixed-git" {
		t.Fatalf("mixed split = %+v", gates)
	}
	if gates[7].ID != "mixed-git-2" || gates[9].ID != "gate-git" || gates[9].Name != "Git 检查" {
		t.Fatalf("unique/unnamed git gates = %+v", gates[6:])
	}
}

func TestProjectCredentialHelperEdges(t *testing.T) {
	for _, name := range []string{"", "1bad", "bad-name", "A_B"} {
		if name == "A_B" {
			continue
		}
		if err := ValidateProjectCredentialVariable(name); err == nil {
			t.Fatalf("bad credential name accepted: %q", name)
		}
	}
	for _, name := range []string{"home", "AGENTFLOW_FOO", "OPENAI_KEY"} {
		if err := ValidateProjectCredentialVariable(name); err == nil {
			t.Fatalf("reserved credential name accepted: %q", name)
		}
	}
	if err := ValidateProjectCredentialVariable("my_token"); err != nil {
		t.Fatal(err)
	}

	field := func(name string) ProjectCredentialVariableInput { return ProjectCredentialVariableInput{Name: name} }
	invalid := []ProjectCredentialInput{
		{Name: "", Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("TOKEN")}},
		{Name: strings.Repeat("x", 81), Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("TOKEN")}},
		{Name: "x", Kind: "unknown", Fields: []ProjectCredentialVariableInput{field("TOKEN")}},
		{Name: "x", Kind: ProjectCredentialPassword, Fields: []ProjectCredentialVariableInput{field("USER")}},
		{Name: "x", Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("A"), field("B")}},
		{Name: "x", Kind: ProjectCredentialAKSK, Fields: []ProjectCredentialVariableInput{field("A")}},
		{Name: "x", Kind: ProjectCredentialAKSK, Fields: []ProjectCredentialVariableInput{field("A"), field("B"), field("C"), field("D")}},
		{Name: "x", Kind: ProjectCredentialCustom, Fields: nil},
		{Name: "x", Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("bad-name")}},
		{Name: "x", Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("A"), field("B")}},
		{Name: "x", Kind: ProjectCredentialAKSK, Fields: []ProjectCredentialVariableInput{field("a"), field("A")}},
	}
	for _, input := range invalid {
		if err := input.Validate(); err == nil {
			t.Fatalf("invalid credential input accepted: %+v", input)
		}
	}
	for _, input := range []ProjectCredentialInput{
		{Name: "x", Kind: ProjectCredentialPassword, Fields: []ProjectCredentialVariableInput{field("USER"), field("PASS")}},
		{Name: "x", Kind: ProjectCredentialToken, Fields: []ProjectCredentialVariableInput{field("TOKEN")}},
		{Name: "x", Kind: ProjectCredentialAKSK, Fields: []ProjectCredentialVariableInput{field("AK"), field("SK"), field("SESSION")}},
		{Name: "x", Kind: ProjectCredentialCustom, Fields: []ProjectCredentialVariableInput{field("ONE")}},
	} {
		if err := input.Validate(); err != nil {
			t.Fatalf("valid credential input rejected: %+v: %v", input, err)
		}
	}

	archived := time.Now()
	if use, manage := ProjectCredentialAccess(Project{}, 1, true); use || manage {
		t.Fatal("anonymous/no project access granted")
	}
	if use, manage := ProjectCredentialAccess(Project{ID: "p", ArchivedAt: &archived}, 1, true); use || manage {
		t.Fatal("archived project access granted")
	}
	project := Project{ID: "p", OwnerID: 1, Members: []ProjectMember{{UserID: 2, Role: "member"}, {UserID: 3, Role: "maintainer"}, {UserID: 4, Role: "viewer"}}}
	if use, manage := ProjectCredentialAccess(project, 1, false); !use || !manage {
		t.Fatal("owner access missing")
	}
	if use, manage := ProjectCredentialAccess(project, 9, true); !use || !manage {
		t.Fatal("admin access missing")
	}
	if use, manage := ProjectCredentialAccess(project, 2, false); !use || manage {
		t.Fatal("member access mismatch")
	}
	if use, manage := ProjectCredentialAccess(project, 3, false); !use || !manage {
		t.Fatal("maintainer access mismatch")
	}
	if use, manage := ProjectCredentialAccess(project, 4, false); use || manage {
		t.Fatal("viewer access granted")
	}
	if use, manage := ProjectCredentialAccess(project, 9, false); use || manage {
		t.Fatal("non-member access granted")
	}
}

func TestSecretRedactionHelperEdges(t *testing.T) {
	if got := RedactSecrets("abc", nil); got != "abc" {
		t.Fatal(got)
	}
	if got := RedactSecrets("x-secret-y", []string{"", "secret", "secret"}); got != "x-[redacted]-y" {
		t.Fatal(got)
	}
	if got := RedactSecretMap("x", nil); got != "x" {
		t.Fatal(got)
	}
	if got := RedactSecretMap("token=abc", map[string]string{"a": "abc", "b": ""}); got != "token=[redacted]" {
		t.Fatal(got)
	}
	if raw := json.RawMessage(`{"a":"secret","b":["secret",1,true,null],"secret":"v"}`); string(RedactJSON(raw, []string{"secret"})) == string(raw) {
		t.Fatal("valid JSON secret was not redacted")
	}
	if raw := json.RawMessage(`{"a":"secret"`); string(RedactJSON(raw, []string{"secret"})) != `{"a":"[redacted]"` {
		t.Fatalf("invalid JSON fallback = %s", RedactJSON(raw, []string{"secret"}))
	}
	if raw := json.RawMessage(`{"a":"line\nsecret"}`); string(RedactJSON(raw, []string{"line\nsecret"})) == string(raw) {
		t.Fatal("JSON-escaped secret was not redacted")
	}
	if raw := json.RawMessage(`{}`); string(RedactJSON(raw, nil)) != `{}` {
		t.Fatal("empty secret list changed raw")
	}
	if raw := json.RawMessage(`{}`); string(RedactJSONMap(raw, nil)) != `{}` {
		t.Fatal("empty secret map changed raw")
	}
	if got := RedactJSONMap(json.RawMessage(`{"a":"secret"}`), map[string]string{"x": "secret", "empty": ""}); string(got) != `{"a":"[redacted]"}` {
		t.Fatalf("redact map = %s", got)
	}
}

func TestAssistantActivityHelperEdges(t *testing.T) {
	dispatch := AssistantActivityEvent{Kind: "tool", Tool: "agent", ID: "d"}
	if !dispatch.IsDispatch() || !dispatch.BelongsToDispatch("") || !dispatch.BelongsToDispatch("d") || dispatch.BelongsToDispatch("other") {
		t.Fatal("dispatch classification mismatch")
	}
	if (AssistantActivityEvent{Kind: "toolDone", ID: "d"}).BelongsToDispatch("d") == false {
		t.Fatal("toolDone root missing")
	}
	long := strings.Repeat("x", 130)
	events := []AssistantActivityEvent{
		{Kind: "text", Text: "hello"},
		{Kind: "text", Text: ""},
		{Kind: "answerReset"},
		{Kind: "tool", Tool: "bash", ID: "t1", Text: long, Input: "in", Output: "out", Detail: "d"},
		{Kind: "tool", Tool: "agent", ID: "d2", Parent: "p"},
		{Kind: "agentModel", Parent: "p", Model: "m"},
		{Kind: "tool", Tool: "交付物", ID: "del", Parent: "p", Input: "i"},
		{Kind: "toolDone", ID: "del", Parent: "p"},
		{Kind: "tool", ID: "mystery", Parent: "p"},
		{Kind: "toolDone", ID: "unknown", Failed: true},
		{Kind: "toolDone", ID: "ignored"},
	}
	preview := CompactAssistantActivity(events, 1)
	foundSynthetic := false
	for _, event := range preview {
		if event.Parent == "p" && event.Kind == "agentModel" {
			foundSynthetic = true
		}
		if event.ID == "t1" && (len([]rune(event.Text)) > 120 || event.Input != "" || event.Output != "" || event.Detail != "") {
			t.Fatalf("recent tool was not compacted: %+v", event)
		}
	}
	if !foundSynthetic {
		t.Fatalf("synthetic model row missing: %+v", preview)
	}
	if got := CompactAssistantActivity([]AssistantActivityEvent{{Kind: "tool", ID: "d", Text: ""}}, 1); len(got) != 0 {
		t.Fatalf("empty top-level tool unexpectedly kept: %+v", got)
	}
}

func TestHTTPHostAndKnowledgeHelperEdges(t *testing.T) {
	for _, raw := range []string{"https://Git.Example.com/", "http://git.example.com:80", "https://[fd00::2]:8443", "git.example.com"} {
		endpoint, err := ParseGitHTTPEndpoint(raw)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		if endpoint.URL() == "" || endpoint.Hostname() == "" || endpoint.Port() == "" || endpoint.Scope() == "" {
			t.Fatalf("endpoint fields empty for %q: %+v", raw, endpoint)
		}
	}
	for _, raw := range []string{"", "ftp://git.example.com", "https://git.example.com/repo", "https://user@git.example.com", "https://git.example.com:99999", "https://1.2.3.4", "http://1.2.3.4", "http://git.example.com/", "https://bad_host", "https://-bad.example.com", "http://0x7f000001"} {
		if raw == "http://git.example.com/" || raw == "http://1.2.3.4" {
			if _, err := ParseGitHTTPEndpoint(raw); err != nil {
				t.Fatalf("expected valid %q: %v", raw, err)
			}
			continue
		}
		if _, err := ParseGitHTTPEndpoint(raw); err == nil {
			t.Fatalf("expected invalid endpoint %q", raw)
		}
	}
	if _, err := HTTPSHostScope("http://git.example.com"); err == nil {
		t.Fatal("HTTP scope accepted by HTTPSHostScope")
	}
	if got, err := HTTPSHostScope("https://git.example.com:443/"); err != nil || got != "git.example.com" {
		t.Fatalf("https scope = %q %v", got, err)
	}

	if (KnowledgeConnectorSecret{}).HasCredential() || !(KnowledgeConnectorSecret{Token: "x"}).HasCredential() || !(KnowledgeConnectorSecret{RefreshToken: "x"}).HasCredential() || !(KnowledgeConnectorSecret{OAuthClientSecret: "x"}).HasCredential() || !(KnowledgeConnectorSecret{Headers: map[string]string{"Authorization": "x"}}).HasCredential() {
		t.Fatal("credential presence mismatch")
	}
	if got := (&KnowledgeConnector{SecretEnc: "sealed", Type: ConnectorTypeWeKnora, Endpoint: "https://user:pass@example.com/api?token=1#frag"}).Public(); got.SecretEnc != "" || strings.Contains(got.Endpoint, "user:pass") || strings.Contains(got.Endpoint, "token=1") || strings.Contains(got.Endpoint, "#frag") {
		t.Fatalf("public connector leaked endpoint data: %+v", got)
	}
	if got := publicConnectorEndpoint("", ConnectorTypeWeKnora); got != "" {
		t.Fatal(got)
	}
	if got := publicConnectorEndpoint("http://[::1%25bad?token=x#frag", ConnectorTypeWeKnora); got != "http://[::1%25bad" {
		t.Fatalf("native rest fallback = %q", got)
	}
	if got := publicConnectorEndpoint("http://[::1%25bad", "other"); got != "http://[::1%25bad" {
		t.Fatalf("non-native invalid URL = %q", got)
	}
}

func TestBranchAndBotHelperEdges(t *testing.T) {
	if _, err := (WorkBranchNaming{Mode: WorkBranchNamingPrefix, Prefix: "bad prefix"}).Normalize(); err == nil {
		t.Fatal("invalid prefix accepted")
	}
	if n, err := (WorkBranchNaming{Mode: WorkBranchNamingAI, ExecutorID: " cli ", Model: " model ", Prompt: " p ", Prefix: "ignored"}).Normalize(); err != nil || n.ExecutorID != "cli" || n.Model != "model" || n.Prefix != "" {
		t.Fatalf("normalize AI naming = %+v %v", n, err)
	}
	for _, naming := range []WorkBranchNaming{
		{Mode: WorkBranchNamingAI},
		{Mode: WorkBranchNamingAI, ExecutorID: "cli", Model: "default"},
		{Mode: WorkBranchNamingAI, ExecutorID: "cli", Model: "default-model"},
		{Mode: WorkBranchNamingAI, ExecutorID: "cli", Model: "-bad"},
		{Mode: WorkBranchNamingAI, ExecutorID: "cli", Model: "model", Prompt: strings.Repeat("x", 2001)},
		{Mode: "bogus"},
	} {
		if _, err := naming.Normalize(); err == nil {
			t.Fatalf("invalid naming accepted: %+v", naming)
		}
	}
	for _, branch := range []string{"", "HEAD", "-x", "x.", "a..b", "a@{b}", "a~b", "a^b", "a:b", "a?b", "a*b", "a[b", "a\\b", "a b", "a/b/../c", ".a", "a/.b", "a.lock", "a/"} {
		if ValidGitBranchName(branch) {
			t.Fatalf("invalid branch accepted: %q", branch)
		}
	}
	if !ValidGitBranchName("feature/x-1_2") || ValidNewWorkBranchName("@") || ValidNewWorkBranchName("refs/heads/x") || !ValidNewWorkBranchName("feature/x") {
		t.Fatal("branch validity mismatch")
	}
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if got := DefaultWorkBranch(Issue{Source: "tapd", ExternalRef: &ExternalRef{ExternalID: "42"}}, now); !strings.HasPrefix(got, "feature/story-42-") {
		t.Fatal(got)
	}
	if got := DefaultWorkBranch(Issue{Source: "gongfeng", ExternalRef: &ExternalRef{ExternalIID: 7}}, now); !strings.HasPrefix(got, "feature/fix-issue-7-") {
		t.Fatal(got)
	}
	if got := DefaultWorkBranch(Issue{Kind: "requirement", Number: 3}, now); !strings.HasPrefix(got, "feature/requirement-3-") {
		t.Fatal(got)
	}
	if got := DefaultWorkBranch(Issue{Number: 4}, now); !strings.HasPrefix(got, "feature/requirement-4-") {
		t.Fatal(got)
	}
	if got := DefaultWorkBranch(Issue{ID: "weird/id"}, now); !strings.HasPrefix(got, "feature/weird-id-") {
		t.Fatal(got)
	}
	if got := DefaultWorkBranch(Issue{}, now); !strings.HasPrefix(got, "feature/fix-") {
		t.Fatal(got)
	}
	if got := SafeGitRefSegment("--A B!@/"); got != "a-b" {
		t.Fatal(got)
	}
	if got := SafeGitRefSegment("---"); got != "run" {
		t.Fatal(got)
	}

	if got := NodeAnswerHint(BotChannelDingTalk, "group", "en"); !strings.Contains(got, "Mention the bot") || strings.Contains(got, "reply to this message") {
		t.Fatalf("English dingtalk group hint = %q", got)
	}
	if got := NodeAnswerHint("other", "direct", "en"); !strings.Contains(got, "reply to this message") {
		t.Fatalf("English direct hint = %q", got)
	}
	if got := NodeAnswerHint(BotChannelDingTalk, "group"); !strings.Contains(got, "@我") || strings.Contains(got, "引用") {
		t.Fatalf("Chinese dingtalk group hint = %q", got)
	}
	if got := NodeAnswerHint("other", "direct"); !strings.Contains(got, "引用本条消息") || strings.Contains(got, "@我") {
		t.Fatalf("Chinese direct hint = %q", got)
	}

	var nilSOP *BotDraftSOP
	if nilSOP.Allows("x") || nilSOP.AllowsRepository("x") {
		t.Fatal("nil SOP allowed choices")
	}
	sop := &BotDraftSOP{WorkflowID: "w1", RepositoryID: "r1", Workflows: []BotDraftSOPOption{{ID: "w2"}}, Repositories: []BotDraftSOPOption{{ID: "r2"}}}
	if !sop.Allows(BotDraftDefaultSOP) || !sop.Allows("w2") || sop.Allows("nope") || !sop.AllowsRepository(BotDraftDefaultSOP) || !sop.AllowsRepository("r2") || sop.AllowsRepository("nope") {
		t.Fatal("SOP choices mismatch")
	}
	if got := (BotPendingDraft{SOP: sop}).Selected(); got != "w1" {
		t.Fatal(got)
	}
	if got := (BotPendingDraft{SOP: sop}).SelectedRepository(); got != "r1" {
		t.Fatal(got)
	}
	if got := (BotPendingDraft{Choice: "chosen", RepoChoice: "chosen-repo", SOP: sop}).Selected(); got != "chosen" {
		t.Fatal(got)
	}
	if got := (BotPendingDraft{RepoChoice: "chosen-repo", SOP: sop}).SelectedRepository(); got != "chosen-repo" {
		t.Fatal(got)
	}
	if got := (BotPendingDraft{}).Selected(); got != BotDraftDefaultSOP {
		t.Fatal(got)
	}
	if got := (BotPendingDraft{}).SelectedRepository(); got != BotDraftDefaultSOP {
		t.Fatal(got)
	}
}

func TestProjectAndPreviewHelperEdges(t *testing.T) {
	project := Project{OwnerID: 1, Members: []ProjectMember{{UserID: 2, Role: "viewer"}, {UserID: 3, Role: "member"}}}
	if project.HasMember(0) || !project.HasMember(1) || !project.HasMember(2) || project.HasMember(9) {
		t.Fatal("HasMember mismatch")
	}
	if project.HasWritableMember(0) || !project.HasWritableMember(1) || project.HasWritableMember(2) || !project.HasWritableMember(3) || project.HasWritableMember(9) {
		t.Fatal("HasWritableMember mismatch")
	}
	if _, ok := ParseGongfengRepoURL("git clone https://git.example.com/group/repo.git extra"); !ok {
		t.Fatal("clone command repo rejected")
	}
	if _, ok := ParseGongfengRepoURL("bad repo"); ok {
		t.Fatal("invalid repo accepted")
	}
	if info, ok := ParseGongfengRepoURL("ssh://git@git.example.com:2222/group/repo.git"); !ok || info.Project != "group/repo" {
		t.Fatalf("ssh repo = %+v %v", info, ok)
	}
	if _, ok := ParseGongfengRepoURL("group//repo"); ok {
		t.Fatal("empty segment accepted")
	}
	if IsSafeGongfengProjectID("") || IsSafeGongfengProjectID("..") || IsSafeGongfengProjectID("a/b") || !IsSafeGongfengProjectID("proj-1_2") {
		t.Fatal("safe project ID mismatch")
	}
	if !(RepositoryContext{}).IsZero() || (RepositoryContext{RepositoryID: "x"}).IsZero() {
		t.Fatal("repository zero mismatch")
	}
	if got := NormalizeRepositoryDirName(RepositoryContext{Name: "  My Repo! "}); got != "My-Repo" {
		t.Fatal(got)
	}
	if got := NormalizeRepositoryDirName(RepositoryContext{RepositoryID: "repo-id"}); got != "repo-id" {
		t.Fatal(got)
	}
	if got := NormalizeRepositoryDirName(RepositoryContext{}); got != "repo" {
		t.Fatal(got)
	}
	repos := []RepositoryContext{{Name: "repo"}, {Name: "repo"}, {Name: "repo"}}
	AssignRepositoryDirs(repos)
	if repos[0].WorkspaceDir != "repo" || repos[1].WorkspaceDir != "repo-2" || repos[2].WorkspaceDir != "repo-3" {
		t.Fatalf("assigned dirs = %+v", repos)
	}

	if hit, reason := DetectFrontendProject("", ""); hit || reason == "" {
		t.Fatal("empty root detected")
	}
	if hit, reason := DetectFrontendProject(filepath.Join(t.TempDir(), "missing")); hit || reason == "" {
		t.Fatal("missing root detected")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "package.json"), []byte(`{"dependencies":{"react":"1"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if hit, reason := DetectFrontendProject(root); !hit || !strings.Contains(reason, "package.json") {
		t.Fatalf("package frontend not detected: %v %q", hit, reason)
	}
	scriptRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(scriptRoot, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scriptRoot, "app", "index.html"), []byte("<html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	if hit, reason := DetectFrontendProject(scriptRoot); !hit || reason != "app/index.html" {
		t.Fatalf("index frontend not detected: %v %q", hit, reason)
	}
	empty := t.TempDir()
	if hit, reason := DetectFrontendProject(empty); hit || reason == "" {
		t.Fatal("empty frontend detected")
	}
	if hit, _ := packageJSONFrontend(filepath.Join(empty, "missing.json")); hit {
		t.Fatal("missing package found")
	}
	badPkg := filepath.Join(empty, "package.json")
	if err := os.WriteFile(badPkg, []byte(`{`), 0o644); err != nil {
		t.Fatal(err)
	}
	if hit, _ := packageJSONFrontend(badPkg); hit {
		t.Fatal("bad package found")
	}
	if !previewDetectSkipDir("node_modules", "node_modules") || !previewDetectSkipDir("x", "a/b/c/d/e/f/g/h/i") || previewDetectSkipDir("src", "src") {
		t.Fatal("skip dir mismatch")
	}
}

func TestAssetsAndMCPHelperEdges(t *testing.T) {
	if (SandboxProfile{}).HasCPUMemoryLimits() || !(SandboxProfile{CPUMillicores: 1}).HasCPUMemoryLimits() {
		t.Fatal("CPU/memory limit detection mismatch")
	}
	if !(SandboxProfile{Driver: SandboxDriverDocker}).SupportsIsolatedCommandGate() || (SandboxProfile{Driver: SandboxDriverDocker, Privileged: true}).SupportsIsolatedCommandGate() {
		t.Fatal("isolated gate detection mismatch")
	}
	if !(SandboxProfile{Driver: SandboxDriverDocker}).SupportsDependencyCache() || (SandboxProfile{Driver: SandboxDriverDocker, ReadOnlyRootFS: true}).SupportsDependencyCache() || (SandboxProfile{Driver: SandboxDriverDocker, NetworkDisabled: true}).SupportsDependencyCache() {
		t.Fatal("dependency cache detection mismatch")
	}
	if err := (SandboxProfile{}).ValidateResourceLimits(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []SandboxProfile{
		{Driver: SandboxDriverNative, CPUMillicores: 1},
		{Driver: SandboxDriverDocker, CPUMillicores: -1},
		{Driver: SandboxDriverDocker, MemoryMiB: -1},
		{Driver: SandboxDriverDocker, StorageMiB: -1},
		{Driver: SandboxDriverDocker, StorageMiB: DockerSandboxMaxStorageMiB + 1},
	} {
		if err := p.ValidateResourceLimits(); err == nil {
			t.Fatalf("invalid resources accepted: %+v", p)
		}
	}
	if err := (SandboxProfile{Driver: SandboxDriverDocker, CPUMillicores: DockerSandboxMinCPUMillicores, MemoryMiB: DockerSandboxMinMemoryMiB}).ValidateResourceLimits(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []SandboxProfile{
		{Driver: SandboxDriverLocal},
		{Driver: "unknown"},
		{Driver: SandboxDriverDocker},
		{Driver: SandboxDriverDocker, DependencyCache: true, Privileged: true, Dockerfile: &SandboxDockerfile{Content: "FROM scratch"}},
		{Driver: SandboxDriverNative, Dockerfile: &SandboxDockerfile{Content: "x"}},
		{Driver: SandboxDriverDocker, Dockerfile: &SandboxDockerfile{Content: "FROM scratch", Files: map[string]string{"../bad": "x"}}},
		{Driver: SandboxDriverNative, Environment: map[string]string{"A": "bad\x00"}},
	} {
		if err := ValidateSandboxAssets(p); err == nil {
			t.Fatalf("invalid sandbox assets accepted: %+v", p)
		}
	}
	if err := ValidateSandboxAssets(SandboxProfile{Driver: SandboxDriverDocker, Dockerfile: &SandboxDockerfile{Content: "FROM scratch", Files: map[string]string{"a.txt": "x"}}, Environment: map[string]string{"A": "x"}}); err != nil {
		t.Fatal(err)
	}
	if !ConversationSandboxDriver(SandboxDriverNative) || ConversationSandboxDriver("bad") {
		t.Fatal("conversation sandbox driver mismatch")
	}
	if err := ValidateFrozenSandbox(SandboxProfile{Driver: SandboxDriverLocal}); err == nil {
		t.Fatal("frozen local sandbox accepted")
	}
	if err := ValidateFrozenSandbox(SandboxProfile{Driver: SandboxDriverDocker, CPUMillicores: DockerSandboxMinCPUMillicores}); err != nil {
		t.Fatal(err)
	}
	if got := NormalizeSkillFileMode(0); got != 0o644 {
		t.Fatal(got)
	}
	if got := NormalizeSkillFileMode(0o1755); got != 0o755 {
		t.Fatal(got)
	}
	if err := ValidateSkillFileRefs([]SkillFileRef{{Path: "a.txt", Size: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateSkillFileRefs([]SkillFileRef{{Path: "a.txt", Size: SkillFileMaxBytes + 1}}); err == nil {
		t.Fatal("oversized skill file accepted")
	}
	for _, path := range []string{"", ".", "/abs", "a/b", "../x", "a//b", "a/./b", "a:b"} {
		if path == "a/b" {
			continue
		}
		if err := ValidateRelativeFilePath(path); err == nil {
			t.Fatalf("invalid relative path accepted: %q", path)
		}
	}
	if err := ValidateRelativeFilePath("a/b.txt"); err != nil {
		t.Fatal(err)
	}

	validMCP := MCPServerDefinition{ID: "m", Name: "m", Transport: "stdio", Command: "node"}
	if err := ValidateMCPServer(validMCP); err != nil {
		t.Fatal(err)
	}
	invalidMCP := []MCPServerDefinition{
		{},
		{ID: "m", Name: "m", Transport: "http", URL: "ftp://x"},
		{ID: "m", Name: "m", Transport: "weird"},
		{ID: "m", Name: "m", Transport: "stdio"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", InstallScript: "a\x00b"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", WorkingDirectory: "/abs"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", PathEntries: []string{"../bad"}},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", FileRefs: []MCPFileRef{{Path: "a.txt", Size: MCPFileMaxBytes + 1}}},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", TimeoutSec: -1},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "project"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "project", ProjectID: "p", OwnerUserID: 1},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "personal"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "personal", OwnerUserID: 1, ProjectID: "p"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "personal", OwnerUserID: 1, MarketID: "m"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "weird"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", AuthType: "bad"},
		{ID: "m", Name: "m", Transport: "stdio", Command: "node", AuthType: "github-token"},
		{ID: "m", Name: "m", Transport: "http", URL: "https://x", AuthType: "github-token", Headers: map[string]string{"Authorization": "x"}},
		{ID: "m", Name: "m", Transport: "http", URL: "https://x", AuthType: "credential"},
		{ID: "m", Name: "m", Transport: "http", URL: "https://x", AuthType: "credential", CredentialKind: "token", Headers: map[string]string{"authorization": "x"}},
	}
	for _, def := range invalidMCP {
		if err := ValidateMCPServer(def); err == nil {
			t.Fatalf("invalid MCP accepted: %+v", def)
		}
	}
	if err := ValidateMCPServer(MCPServerDefinition{ID: "m", Name: "m", Transport: "http", URL: "https://x", AuthType: "github-token"}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateMCPServer(MCPServerDefinition{ID: "m", Name: "m", Transport: "http", URL: "https://x", AuthType: "credential", CredentialKind: "token"}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateMCPServer(MCPServerDefinition{ID: "m", Name: "m", Transport: "stdio", Command: "node", Scope: "personal", OwnerUserID: 1, WorkingDirectory: "wd", PathEntries: []string{"bin"}, FileRefs: []MCPFileRef{{Path: "a.txt", Size: 1}}}); err != nil {
		t.Fatal(err)
	}

	for raw, want := range map[string]int{
		`[{"id":"a","name":"a","command":"x"}]`:                1,
		`{"id":"a","name":"a","command":"x"}`:                  1,
		`{"mcpServers":[{"id":"a","name":"a","command":"x"}]}`: 1,
		`{"servers":[{"id":"a","name":"a","command":"x"}]}`:    1,
		`{"a":{"name":"a","command":"x"}}`:                     1,
	} {
		got, err := ParseMCPImport(json.RawMessage(raw))
		if err != nil || len(got) != want {
			t.Fatalf("ParseMCPImport(%s) = %+v %v", raw, got, err)
		}
	}
	for _, raw := range []string{"", "[]", "null", `{"a":1}`, `{"mcpServers":[]}`, `"text"`} {
		if _, err := ParseMCPImport(json.RawMessage(raw)); err == nil {
			t.Fatalf("invalid MCP import accepted: %s", raw)
		}
	}
}

func TestCoverageExtraBranches(t *testing.T) {
	earlier := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	later := earlier.Add(time.Minute)
	wf := WorkflowDefinition{Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}}}
	if root, _ := RunFailureSummary(wf, Run{Nodes: map[string]*NodeRun{
		"a": {Status: "failed", FinishedAt: later},
		"b": {Status: "failed", FinishedAt: earlier},
	}}); root != "b" {
		t.Fatalf("earlier root = %q", root)
	}
	cycleWF := WorkflowDefinition{
		Nodes: []WorkflowNode{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		Edges: []WorkflowEdge{{Source: "b", Target: "a"}, {Source: "c", Target: "b"}, {Source: "b", Target: "c"}},
	}
	if root, _ := RunFailureSummary(cycleWF, Run{Nodes: map[string]*NodeRun{
		"a": {Status: "failed"}, "b": {Status: "ok"}, "c": {Status: "ok"},
	}}); root != "a" {
		t.Fatalf("cycle root = %q", root)
	}

	if err := ValidateWorkflowRunnerBindings(WorkflowDefinition{Generic: true, Nodes: []WorkflowNode{{ID: "a", Type: "agent", ExecutionRunnerID: "runner"}}}); err == nil {
		t.Fatal("generic runner binding accepted")
	}
	if err := ValidateWorkflowRunnerBindings(WorkflowDefinition{ProjectID: "p", Nodes: []WorkflowNode{{ID: "a", Type: "agent", ExecutionRunnerID: "runner"}}}); err != nil {
		t.Fatalf("project runner binding rejected: %v", err)
	}

	var decoded WorkflowDefinition
	if err := json.Unmarshal([]byte(`{"id":"wf","nodes":[{"id":"a","sandboxProfileId":"one"},{"id":"b","sandboxProfileId":"two"}]}`), &decoded); err == nil {
		t.Fatal("conflicting legacy node sandbox profiles accepted")
	}
	if err := json.Unmarshal([]byte(`{"id":"wf","sandboxProfileId":"one","nodes":[{"id":"a","sandboxProfileId":"two"}]}`), &decoded); err == nil {
		t.Fatal("conflicting workflow and legacy node sandbox profiles accepted")
	}

	var nilIssue *Issue
	nilIssue.AppendOperation(IssueOperation{Action: "ignored"})
	issue := &Issue{}
	issue.AppendOperation(IssueOperation{Action: "  "})
	if len(issue.Operations) != 0 {
		t.Fatalf("blank operation recorded: %+v", issue.Operations)
	}
	for i := 0; i < 205; i++ {
		issue.AppendOperation(IssueOperation{Action: "op"})
	}
	if len(issue.Operations) != 200 {
		t.Fatalf("operations len = %d", len(issue.Operations))
	}

	var rv RouteValues
	if err := json.Unmarshal([]byte("123"), &rv); err == nil {
		t.Fatal("invalid route values accepted")
	}
	var run Run
	if err := json.Unmarshal([]byte(`{"id":"run1","nodes":{"a":{"sandboxId":"x"},"b":{"sandboxId":"y"}}}`), &run); err == nil {
		t.Fatal("conflicting legacy node sandbox ids accepted")
	}
	if got := RedactJSON(json.RawMessage(`{"a":"secret"}`), []string{""}); string(got) != `{"a":"secret"}` {
		t.Fatalf("empty secret redaction = %s", got)
	}

	if _, err := parsePlanTemplate("{{ input }} tail"); err != nil {
		t.Fatalf("trailing template text rejected: %v", err)
	}
	if _, err := renderPlanTemplateRef(planTemplateRef{Kind: planTemplateRefKind(99)}, SchedulePlanTemplateData{}); err == nil {
		t.Fatal("unknown template ref accepted")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"$ref":"#/missing"}}}`), []string{"a", "b"}); err == nil {
		t.Fatal("missing schema ref accepted")
	}
	if err := validatePlanOutputField(json.RawMessage(`{"type":"object","properties":{"a":{"$ref":"#/x/y"}},"x":1}`), []string{"a", "b"}); err == nil {
		t.Fatal("non-map schema ref accepted")
	}
	if _, err := ResolveSchedulePlanRunParameters(SchedulePlan{Parameters: []SchedulePlanParameter{{Name: "s", Secret: true, SecretRef: "bad ref"}}}, nil); err == nil {
		t.Fatal("invalid secret ref accepted")
	}

	if err := ValidateCLIModelID(""); err == nil {
		t.Fatal("empty CLI model id accepted")
	}
	if err := ValidateCLIModelID(strings.Repeat("x", 129)); err == nil {
		t.Fatal("long CLI model id accepted")
	}
	if _, err := (WorkBranchNaming{Mode: WorkBranchNamingAI, ExecutorID: "e", Model: "bad\"model"}).Normalize(); err == nil {
		t.Fatal("invalid AI branch model accepted")
	}
	if got := NormalizeSOPLane("unknown-lane"); got != SOPLaneOther {
		t.Fatalf("sop lane = %q", got)
	}
	if pricingModel("kimi-k2.7") != "kimi-k2.7-code" || pricingModel("gemini-3.1-pro") != "gemini-3.1-pro-preview" {
		t.Fatal("pricing model aliases mismatch")
	}
	if err := ValidateWorkflowRejectTargets(WorkflowDefinition{Nodes: []WorkflowNode{{ID: "a", RejectTo: "missing"}}}); err == nil {
		t.Fatal("missing reject target accepted")
	}
	if reason, next := (&NodeRun{Status: "failed", RecoveryState: RunRecoveryMissingResult}).RecoverySummary(); reason == "" || next == "" {
		t.Fatal("missing recovery summary")
	}
	if reason, next := (&NodeRun{Status: "failed", RecoveryState: RunRecoveryRepositoryMismatch}).RecoverySummary(); reason == "" || next == "" {
		t.Fatal("repository mismatch recovery summary")
	}
}
