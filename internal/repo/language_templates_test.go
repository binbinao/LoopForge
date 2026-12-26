package repo

import (
	"agentflow/internal/domain"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublicLanguageTemplatesBindSandboxAndGates(t *testing.T) {
	templates := publicCatalogTemplates(t)
	cases := []struct {
		id, name, sandbox        string
		implementGate, testGate  string
		promptMarkers, domainHit []string
	}{
		{
			id: GenericGoDeliveryWorkflowID, name: "Go 开发交付 LOOP", sandbox: "generic-go",
			implementGate: "go-build", testGate: "go-tests",
			promptMarkers: []string{"gofmt", "go vet", "go test"},
			domainHit:     []string{"Go 服务"},
		},
		{
			id: GenericRustDeliveryWorkflowID, name: "Rust 开发交付 LOOP", sandbox: "generic-rust",
			implementGate: "rust-quality", testGate: "rust-tests",
			promptMarkers: []string{"cargo fmt", "cargo clippy", "cargo test"},
			domainHit:     []string{"Rust 服务"},
		},
		{
			id: GenericPythonDeliveryWorkflowID, name: "Python 开发交付 LOOP", sandbox: "generic-python",
			implementGate: "python-static", testGate: "python-tests",
			promptMarkers: []string{"ruff", "pytest", "unittest"},
			domainHit:     []string{"Python 服务"},
		},
	}
	wantNodes := []string{"clarify", "design", "implement", "review", "test", "accept", "deliver", "mr"}
	wantChain := []string{"clarify", "design", "implement", "review", "test", "accept", "mr", "deliver"}
	wantAgents := []string{"clarify", "design", "implement", "review", "test", "deliver", "mr"}
	for _, tc := range cases {
		template, ok := templates[tc.id]
		if !ok {
			t.Fatalf("%s missing from public catalog", tc.id)
		}
		wf := template.Workflow
		if wf.Name != tc.name || wf.SandboxProfileID != tc.sandbox {
			t.Errorf("%s: name=%q sandbox=%q, want %q / %q", tc.id, wf.Name, wf.SandboxProfileID, tc.name, tc.sandbox)
		}
		nodes := make([]string, 0, len(wf.Nodes))
		for _, node := range wf.Nodes {
			nodes = append(nodes, node.ID)
		}
		if strings.Join(nodes, ",") != strings.Join(wantNodes, ",") {
			t.Errorf("%s: nodes=%v, want %v", tc.id, nodes, wantNodes)
		}
		next := map[string]string{}
		for _, edge := range wf.Edges {
			if next[edge.Source] != "" {
				t.Errorf("%s: node %s has more than one outgoing edge", tc.id, edge.Source)
			}
			next[edge.Source] = edge.Target
		}
		for i := 0; i+1 < len(wantChain); i++ {
			if next[wantChain[i]] != wantChain[i+1] {
				t.Errorf("%s: edge %s -> %q, want %s", tc.id, wantChain[i], next[wantChain[i]], wantChain[i+1])
			}
		}
		agents := make([]string, 0, len(template.Agents))
		for _, agent := range template.Agents {
			agents = append(agents, strings.TrimPrefix(agent.ID, tc.id+"-"))
		}
		if strings.Join(agents, ",") != strings.Join(wantAgents, ",") {
			t.Errorf("%s: agents=%v, want %v", tc.id, agents, wantAgents)
		}
		for _, role := range []string{"implement", "test"} {
			agent := agentByID(t, template, tc.id+"-"+role)
			wantGate := tc.implementGate
			if role == "test" {
				wantGate = tc.testGate
			}
			if len(agent.Verification) != 1 {
				t.Fatalf("%s %s: verification=%+v, want one command gate", tc.id, role, agent.Verification)
			}
			gate := agent.Verification[0]
			if gate.ID != wantGate || gate.Mode != "command" || !gate.Required || gate.OnFailure != "loop" || gate.ExecutionScope != "run" || len(gate.Commands) != 1 || strings.TrimSpace(gate.Commands[0]) == "" {
				t.Errorf("%s %s: gate=%+v, want command loop gate %s on run scope", tc.id, role, gate, wantGate)
			}
			if !agent.Loop.Enabled || agent.Loop.OnExhausted != "human" || agent.Loop.MaxIterations != 2 {
				t.Errorf("%s %s: loop=%+v, want enabled maxIterations=2 onExhausted=human", tc.id, role, agent.Loop)
			}
		}
		var allPrompts string
		for _, agent := range template.Agents {
			allPrompts += "\n" + agent.Prompt
		}
		for _, marker := range tc.promptMarkers {
			if !strings.Contains(allPrompts, marker) {
				t.Errorf("%s: prompts missing language verification guidance %q", tc.id, marker)
			}
		}
		for _, marker := range tc.domainHit {
			if !strings.Contains(allPrompts, marker) {
				t.Errorf("%s: prompts missing domain guidance %q", tc.id, marker)
			}
		}
	}
}

func agentByID(t *testing.T, template GenericTemplate, id string) domain.AgentDefinition {
	t.Helper()
	for _, agent := range template.Agents {
		if agent.ID == id {
			return agent
		}
	}
	t.Fatalf("agent %s missing from %s", id, template.Workflow.ID)
	return domain.AgentDefinition{}
}

func languageGateScript(t *testing.T, templateID, role, gateID string) string {
	t.Helper()
	template, ok := publicCatalogTemplates(t)[templateID]
	if !ok {
		t.Fatalf("%s missing", templateID)
	}
	agent := agentByID(t, template, templateID+"-"+role)
	for _, gate := range agent.Verification {
		if gate.ID != gateID {
			continue
		}
		if len(gate.Commands) != 1 {
			t.Fatalf("%s %s gate %s has %d commands, want 1", templateID, role, gateID, len(gate.Commands))
		}
		return gate.Commands[0]
	}
	t.Fatalf("%s %s gate %s missing", templateID, role, gateID)
	return ""
}

func writeTestExecutable(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func runLanguageGate(t *testing.T, script, dir string, env ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("sh", "-lc", script)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func fakeLanguageBin(t *testing.T, name, body string) string {
	t.Helper()
	dir := t.TempDir()
	writeTestExecutable(t, filepath.Join(dir, name), "#!/bin/sh\n"+body)
	return dir
}

// Each language LOOP runs a fast implement gate and a full test gate inside
// the run's work-branch checkouts, falling back to the workspace root.
func TestPublicLanguageGatesRunInWorkBranches(t *testing.T) {
	goDir := t.TempDir()
	writeTestFile(t, filepath.Join(goDir, "go.mod"), "module example.com/gate\n\ngo 1.26\n")
	writeTestFile(t, filepath.Join(goDir, "main.go"), "package main\n")
	goBin := fakeLanguageBin(t, "gofmt", "exit 0\n")
	writeTestExecutable(t, filepath.Join(goBin, "go"), `#!/bin/sh
printf '%s|go %s\n' "$PWD" "$*" >> "$GATE_LOG"
if [ -n "${GATE_FAIL:-}" ]; then
  case "$*" in *"$GATE_FAIL"*) exit 1 ;; esac
fi
exit 0
`)
	goLog := filepath.Join(t.TempDir(), "go.log")
	manifest := goDir + "\twork-a\tbase-a"
	goImplement := languageGateScript(t, GenericGoDeliveryWorkflowID, "implement", "go-build")
	goTest := languageGateScript(t, GenericGoDeliveryWorkflowID, "test", "go-tests")
	env := []string{"PATH=" + goBin + ":" + os.Getenv("PATH"), "AGENTFLOW_WORK_BRANCHES=" + manifest, "GATE_LOG=" + goLog}
	if out, err := runLanguageGate(t, goImplement, t.TempDir(), env...); err != nil {
		t.Fatalf("Go implement gate failed: %v\n%s", err, out)
	}
	if out, err := runLanguageGate(t, goTest, t.TempDir(), env...); err != nil {
		t.Fatalf("Go test gate failed: %v\n%s", err, out)
	}
	raw, err := os.ReadFile(goLog)
	if err != nil {
		t.Fatal(err)
	}
	log := string(raw)
	for _, want := range []string{goDir + "|go vet ./...", goDir + "|go build ./...", goDir + "|go test ./..."} {
		if !strings.Contains(log, want) {
			t.Errorf("Go gate log missing %q:\n%s", want, log)
		}
	}
	if out, err := runLanguageGate(t, goTest, t.TempDir(), append(env, "GATE_FAIL=test")...); err == nil {
		t.Fatalf("Go test gate passed despite failing test command:\n%s", out)
	}
	if out, err := runLanguageGate(t, goImplement, t.TempDir(), append(env, "GATE_FAIL=test")...); err != nil {
		t.Fatalf("Go implement gate must not run the test command: %v\n%s", err, out)
	}

	rustDir := t.TempDir()
	writeTestFile(t, filepath.Join(rustDir, "Cargo.toml"), "[package]\nname = \"gate\"\n")
	rustBin := fakeLanguageBin(t, "cargo", `#!/bin/sh
printf '%s|cargo %s\n' "$PWD" "$*" >> "$GATE_LOG"
if [ -n "${GATE_FAIL:-}" ]; then
  case "$*" in *"$GATE_FAIL"*) exit 1 ;; esac
fi
exit 0
`)
	rustLog := filepath.Join(t.TempDir(), "rust.log")
	rustEnv := []string{"PATH=" + rustBin + ":" + os.Getenv("PATH"), "AGENTFLOW_WORK_BRANCHES=" + rustDir + "\twork-a\tbase-a", "GATE_LOG=" + rustLog}
	rustImplement := languageGateScript(t, GenericRustDeliveryWorkflowID, "implement", "rust-quality")
	rustTest := languageGateScript(t, GenericRustDeliveryWorkflowID, "test", "rust-tests")
	if out, err := runLanguageGate(t, rustImplement, t.TempDir(), rustEnv...); err != nil {
		t.Fatalf("Rust implement gate failed: %v\n%s", err, out)
	}
	if out, err := runLanguageGate(t, rustTest, t.TempDir(), rustEnv...); err != nil {
		t.Fatalf("Rust test gate failed: %v\n%s", err, out)
	}
	raw, err = os.ReadFile(rustLog)
	if err != nil {
		t.Fatal(err)
	}
	log = string(raw)
	for _, want := range []string{"fmt --all -- --check", "clippy --all-targets -- -D warnings", "test --all-targets"} {
		if !strings.Contains(log, want) {
			t.Errorf("Rust gate log missing %q:\n%s", want, log)
		}
	}
	if out, err := runLanguageGate(t, rustTest, t.TempDir(), append(rustEnv, "GATE_FAIL=test")...); err == nil {
		t.Fatalf("Rust test gate passed despite failing cargo test:\n%s", out)
	}

	pyDir := t.TempDir()
	writeTestFile(t, filepath.Join(pyDir, "app.py"), "def ok():\n    return 1\n")
	pyBin := filepath.Join(pyDir, ".venv", "bin")
	if err := os.MkdirAll(pyBin, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestExecutable(t, filepath.Join(pyBin, "python"), `#!/bin/sh
printf '%s|python %s\n' "$PWD" "$*" >> "$GATE_LOG"
case "$*" in
  *"-m pytest --version"*) exit 0 ;;
  *"-m pytest -q"*)
    if [ "${GATE_FAIL:-}" = "pytest" ]; then exit 1; fi
    exit 0 ;;
  *"-m compileall"*)
    if [ "${GATE_FAIL:-}" = "compileall" ]; then exit 1; fi
    exit 0 ;;
esac
exit 0
`)
	writeTestExecutable(t, filepath.Join(pyBin, "ruff"), `#!/bin/sh
printf '%s|ruff %s\n' "$PWD" "$*" >> "$GATE_LOG"
if [ "${GATE_FAIL:-}" = "ruff" ]; then exit 1; fi
exit 0
`)
	pyLog := filepath.Join(t.TempDir(), "py.log")
	pyEnv := []string{"PATH=" + os.Getenv("PATH"), "AGENTFLOW_WORK_BRANCHES=" + pyDir + "\twork-a\tbase-a", "GATE_LOG=" + pyLog}
	pyImplement := languageGateScript(t, GenericPythonDeliveryWorkflowID, "implement", "python-static")
	pyTest := languageGateScript(t, GenericPythonDeliveryWorkflowID, "test", "python-tests")
	if out, err := runLanguageGate(t, pyImplement, t.TempDir(), pyEnv...); err != nil {
		t.Fatalf("Python implement gate failed: %v\n%s", err, out)
	}
	if out, err := runLanguageGate(t, pyTest, t.TempDir(), pyEnv...); err != nil {
		t.Fatalf("Python test gate failed: %v\n%s", err, out)
	}
	raw, err = os.ReadFile(pyLog)
	if err != nil {
		t.Fatal(err)
	}
	log = string(raw)
	for _, want := range []string{"python -m compileall", "ruff check .", "python -m pytest -q"} {
		if !strings.Contains(log, want) {
			t.Errorf("Python gate log missing %q:\n%s", want, log)
		}
	}
	if out, err := runLanguageGate(t, pyTest, t.TempDir(), append(pyEnv, "GATE_FAIL=pytest")...); err == nil {
		t.Fatalf("Python test gate passed despite failing pytest:\n%s", out)
	}
	if out, err := runLanguageGate(t, pyImplement, t.TempDir(), append(pyEnv, "GATE_FAIL=pytest")...); err != nil {
		t.Fatalf("Python implement gate must not run pytest: %v\n%s", err, out)
	}
}

func writeTestFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}
