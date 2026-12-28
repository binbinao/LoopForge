package domain

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

func TestAssistantTaskNodeValidationCoversLimitsAndReferences(t *testing.T) {
	if got := AssistantTaskTimeout(WorkflowNode{}); got != 0 {
		t.Fatalf("zero timeout = %v", got)
	}
	if got := AssistantTaskTimeout(WorkflowNode{TimeoutMinutes: 15}); got != 15*time.Minute {
		t.Fatalf("timeout = %v", got)
	}

	base := func() WorkflowNode {
		return WorkflowNode{ID: "ai", Name: "AI", Type: "assistant_task", Prompt: "run"}
	}
	cases := []struct {
		name string
		node WorkflowNode
		want string
	}{
		{"wrong type", WorkflowNode{ID: "ai", Type: "script"}, "not an assistant_task"},
		{"empty prompt and shared", WorkflowNode{ID: "ai", Type: "assistant_task"}, "必须填写提示词或引用共享定时任务"},
		{"long prompt", func() WorkflowNode { n := base(); n.Prompt = strings.Repeat("x", 20001); return n }(), "提示词过长"},
		{"version without shared id", func() WorkflowNode { n := base(); n.SharedTaskVersion = 1; return n }(), "缺少 sharedTaskId"},
		{"parameters without shared id", func() WorkflowNode { n := base(); n.Parameters = map[string]string{"x": "y"}; return n }(), "需要 sharedTaskId"},
		{"long shared id", func() WorkflowNode {
			n := base()
			n.Prompt = ""
			n.SharedTaskID = strings.Repeat("a", 256)
			n.SharedTaskVersion = 1
			return n
		}(), "sharedTaskId 过长"},
		{"too many shared parameters", func() WorkflowNode {
			n := base()
			n.Prompt = ""
			n.SharedTaskID = "shared"
			n.SharedTaskVersion = 1
			n.Parameters = map[string]string{}
			for i := range 21 {
				n.Parameters["p"+string(rune('a'+i))] = "v"
			}
			return n
		}(), "参数数量超过上限"},
		{"invalid parameter name", func() WorkflowNode {
			n := base()
			n.Prompt = ""
			n.SharedTaskID = "shared"
			n.SharedTaskVersion = 1
			n.Parameters = map[string]string{"1bad": "v"}
			return n
		}(), "参数名无效"},
		{"invalid workspace mode", func() WorkflowNode { n := base(); n.WorkspaceMode = "remote"; return n }(), "workspaceMode 无效"},
		{"repository without workspace", func() WorkflowNode { n := base(); n.RepositoryID = "repo-1"; return n }(), "工作区模式不是"},
		{"too many references", func() WorkflowNode {
			n := base()
			for range 13 {
				n.References = append(n.References, AssistantReference{Type: "agent", ID: "a"})
			}
			return n
		}(), "最多引用 12"},
		{"invalid reference type", func() WorkflowNode {
			n := base()
			n.References = []AssistantReference{{Type: "unknown", ID: "x"}}
			return n
		}(), "资产类型无效"},
		{"reference missing id", func() WorkflowNode {
			n := base()
			n.References = []AssistantReference{{Type: "agent", ID: " "}}
			return n
		}(), "缺少 id"},
		{"too many mcp servers", func() WorkflowNode {
			n := base()
			for range 13 {
				n.MCPServerIDs = append(n.MCPServerIDs, "mcp")
			}
			return n
		}(), "MCP 服务器数量超过上限"},
		{"blank skill id", func() WorkflowNode { n := base(); n.SkillIDs = []string{""}; return n }(), "技能引用不能为空"},
		{"too many tools", func() WorkflowNode {
			n := base()
			for range 33 {
				n.ToolIDs = append(n.ToolIDs, "tool")
			}
			return n
		}(), "工具数量超过上限"},
		{"negative timeout", func() WorkflowNode { n := base(); n.TimeoutMinutes = -1; return n }(), "超时必须在"},
		{"too large timeout", func() WorkflowNode { n := base(); n.TimeoutMinutes = MaxScheduleTimeoutMinutes + 1; return n }(), "超时必须在"},
		{"negative attempts", func() WorkflowNode { n := base(); n.MaxAttempts = -1; return n }(), "重试次数不能为负数"},
		{"invalid output schema", func() WorkflowNode { n := base(); n.OutputSchema = json.RawMessage(`{`); return n }(), "输出 schema 无效"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateAssistantTaskNode(tc.node)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want substring %q", err, tc.want)
			}
		})
	}

	valid := base()
	valid.WorkspaceMode = AssistantModeWorkspace
	valid.RepositoryID = "repo-1"
	valid.References = []AssistantReference{{Type: "agent", ID: "a"}, {Type: "skill", ID: "s"}, {Type: "sop", ID: "so"}, {Type: "issue", ID: "i"}, {Type: "run", ID: "r"}, {Type: "repository", ID: "repo"}}
	valid.MCPServerIDs = []string{"mcp"}
	valid.SkillIDs = []string{"skill"}
	valid.ToolIDs = []string{"tool"}
	valid.TimeoutMinutes = MaxScheduleTimeoutMinutes
	valid.MaxAttempts = 2
	valid.Prompt = ""
	valid.SharedTaskID = "shared"
	valid.SharedTaskVersion = 1
	valid.Parameters = map[string]string{"target": "main"}
	if err := ValidateAssistantTaskNode(valid); err != nil {
		t.Fatalf("valid node rejected: %v", err)
	}
}

func TestNormalizeAssistantOutputSchemaCoversSchemaFeatures(t *testing.T) {
	for _, raw := range []string{"", "  ", "null", `""`} {
		if got, err := NormalizeAssistantOutputSchema(json.RawMessage(raw)); err != nil || got != nil {
			t.Fatalf("empty schema %q = %q, %v", raw, got, err)
		}
	}
	for _, raw := range []string{
		`"not-json"`,
		`{"type":`,
		`[]`,
		`{"type":"string"} {"type":"number"}`,
		`{"type":[]}`,
		`{"type":["string",1]}`,
		`{"type":["string","bogus"]}`,
		`{"type":12}`,
		`{"type":"object","properties":[]}`,
		`{"required":["a","a"]}`,
		`{"required":[""]}`,
		`{"required":[1]}`,
		`{"additionalProperties":"yes"}`,
		`{"additionalProperties":{"type":"bogus"}}`,
		`{"items":12}`,
		`{"items":[{"type":"string"},{"type":12}]}`,
		`{"enum":"x"}`,
		`{"enum":[]}`,
		`{"pattern":12}`,
		`{"pattern":"["}`,
		`{"minLength":-1}`,
		`{"maxLength":"a"}`,
		`{"minItems":-1}`,
		`{"maxItems":1.5}`,
		`{"minProperties":"x"}`,
		`{"maxProperties":-2}`,
		`{"minimum":"x"}`,
		`{"maximum":true}`,
		`{"exclusiveMinimum":"x"}`,
		`{"exclusiveMaximum":false}`,
		`{"uniqueItems":"yes"}`,
		`{"anyOf":[]}`,
		`{"allOf":"x"}`,
		`{"oneOf":[{"type":"bogus"}]}`,
		`{"not":[]}`,
		`{"$defs":[]}`,
		`{"definitions":[]}`,
		`{"$defs":{"bad":{"type":"bogus"}}}`,
		`{"$ref":"http://example.com/schema"}`,
		`{"$ref":12}`,
	} {
		if _, err := NormalizeAssistantOutputSchema(json.RawMessage(raw)); err == nil {
			t.Fatalf("schema should be rejected: %s", raw)
		}
	}
	encodedString := json.RawMessage(`"{\"type\":\"string\"}"`)
	if got, err := NormalizeAssistantOutputSchema(encodedString); err != nil || string(got) != `{"type":"string"}` {
		t.Fatalf("encoded schema = %q, %v", got, err)
	}
	complex := json.RawMessage(`{
		"type":"object",
		"properties":{
			"maybe":{"type":["string","null"]},
			"kind":{"type":"string","enum":["a","b"],"pattern":"^[ab]$","minLength":1,"maxLength":2},
			"nested":{"$ref":"#/$defs/thing"},
			"map":{"type":"object","additionalProperties":{"type":"string"}},
			"list":{"type":"array","items":[{"type":"string"},{"type":"number"}]},
			"any":{"anyOf":[{"type":"string"},{"type":"number"}]},
			"all":{"allOf":[{"type":"string","minLength":1},{"type":"string","maxLength":4}]},
			"one":{"oneOf":[{"type":"string"},{"type":"number"}]},
			"notString":{"not":{"type":"string"}}
		},
		"required":["kind"],
		"additionalProperties":false,
		"minProperties":1,"maxProperties":20,
		"minimum":0,"maximum":10,"exclusiveMinimum":-1,"exclusiveMaximum":11,
		"uniqueItems":true,
		"$defs":{"thing":{"type":"object","properties":{"id":{"type":"integer"}}}},
		"definitions":{"legacy":{"type":"boolean"}}
	}`)
	if _, err := NormalizeAssistantOutputSchema(complex); err != nil {
		t.Fatalf("complex valid schema rejected: %v", err)
	}
}

func TestAssistantOutputValidationCoversKeywordsAndReferences(t *testing.T) {
	if err := ValidateAssistantOutput(nil, json.RawMessage(`not-json`)); err != nil {
		t.Fatalf("no schema should not validate output: %v", err)
	}
	complex := json.RawMessage(`{
		"type":"object",
		"properties":{
			"kind":{"type":"string","enum":["a","b"]},
			"num":{"type":"number","minimum":1,"maximum":10,"exclusiveMinimum":0,"exclusiveMaximum":11},
			"int":{"type":"integer"},
			"const":{"const":"fixed"},
			"tags":{"type":"array","minItems":1,"maxItems":2,"uniqueItems":true,"items":{"type":"string","pattern":"^[a-z]+$","minLength":1,"maxLength":3}},
			"tuple":{"type":"array","items":[{"type":"string"},{"type":"number"}]},
			"map":{"type":"object","additionalProperties":{"type":"boolean"}},
			"maybe":{"type":["string","null"]},
			"all":{"allOf":[{"type":"string","minLength":1},{"type":"string","maxLength":3}]},
			"any":{"anyOf":[{"type":"string"},{"type":"number"}]},
			"one":{"oneOf":[{"type":"string"},{"type":"number"}]},
			"notString":{"not":{"type":"string"}}
		},
		"required":["kind"],
		"additionalProperties":false,
		"minProperties":1,"maxProperties":20,
		"$defs":{"thing":{"type":"object","properties":{"id":{"type":"integer"}}}}
	}`)
	valid := `{"kind":"a","num":5.5,"int":1.0,"const":"fixed","tags":["ab"],"tuple":["x",2,true],"map":{"k":true},"maybe":null,"all":"abc","any":2,"one":"x","notString":2}`
	if err := ValidateAssistantOutput(complex, json.RawMessage(valid)); err != nil {
		t.Fatalf("valid output rejected: %v", err)
	}
	if err := ValidateAssistantOutput(json.RawMessage(`{"$ref":"#/$defs/thing","$defs":{"thing":{"type":"object","properties":{"id":{"type":"integer"}}}}}`), json.RawMessage(`{"id":3}`)); err != nil {
		t.Fatalf("root $ref output rejected: %v", err)
	}
	for _, raw := range []string{
		`{}`,
		`{"kind":1}`,
		`not-json`,
		`{"kind":"c"}`,
		`{"kind":"a","extra":1}`,
		`{"kind":"a","const":"other"}`,
		`{"kind":"a","num":0}`,
		`{"kind":"a","num":11}`,
		`{"kind":"a","num":1e999}`,
		`{"kind":"a","int":1.5}`,
		`{"kind":"a","tags":[]}`,
		`{"kind":"a","tags":["ab","ab"]}`,
		`{"kind":"a","tags":["too-long"]}`,
		`{"kind":"a","tags":["A"]}`,
		`{"kind":"a","tuple":[1,2]}`,
		`{"kind":"a","map":{"k":"no"}}`,
		`{"kind":"a","maybe":true}`,
		`{"kind":"a","all":""}`,
		`{"kind":"a","all":"abcd"}`,
		`{"kind":"a","any":true}`,
		`{"kind":"a","one":true}`,
		`{"kind":"a","notString":"text"}`,
	} {
		if err := ValidateAssistantOutput(complex, json.RawMessage(raw)); err == nil {
			t.Fatalf("invalid output accepted: %s", raw)
		}
	}
	minMax := json.RawMessage(`{"type":"object","minProperties":2,"maxProperties":2}`)
	for _, raw := range []string{`{"a":1}`, `{"a":1,"b":2,"c":3}`, `{"a":1,"b":2,"c":3,"d":4}`} {
		if raw == `{"a":1,"b":2,"c":3}` {
			continue
		}
		if err := ValidateAssistantOutput(minMax, json.RawMessage(raw)); err == nil {
			t.Fatalf("object size %s should fail", raw)
		}
	}
	if err := ValidateAssistantOutput(minMax, json.RawMessage(`{"a":1,"b":2}`)); err != nil {
		t.Fatalf("exact object size rejected: %v", err)
	}
	if err := ValidateAssistantOutput(json.RawMessage(`{"$ref":"#/$defs/missing"}`), json.RawMessage(`1`)); err == nil {
		t.Fatal("missing $ref target accepted")
	}
	if err := validateAssistantOutputValue(map[string]any{"$ref": "#/x"}, 1, "$"); err == nil {
		t.Fatal("$ref to missing key accepted")
	}
	if err := validateAssistantOutputValue(map[string]any{"$ref": "#/x", "x": 1}, 1, "$"); err == nil {
		t.Fatal("$ref to scalar accepted")
	}
	if err := validateAssistantOutputValue(map[string]any{"$ref": "#/x/y", "x": 1}, 1, "$"); err == nil {
		t.Fatal("$ref through scalar accepted")
	}
	escaped := map[string]any{"$ref": "#/$defs/a~1b~0c", "$defs": map[string]any{"a/b~c": map[string]any{"type": "integer"}}}
	if err := validateAssistantOutputValue(escaped, json.Number("2"), "$"); err != nil {
		t.Fatalf("escaped $ref rejected: %v", err)
	}
	// tuple items beyond the schema list are ignored and valid.
	tupleOnly := json.RawMessage(`{"type":"array","items":[{"type":"string"}]}`)
	if err := ValidateAssistantOutput(tupleOnly, json.RawMessage(`["a",2,true]`)); err != nil {
		t.Fatalf("tuple extras rejected: %v", err)
	}
}

func TestAssistantStructureOutputParsingAndJsonHelpers(t *testing.T) {
	for _, raw := range []string{`{"a":1}`, "```json\n{\"a\":1}\n```", "```\n[1,2]\n```", "  {\"a\": 1}  "} {
		got, ok := ParseAssistantStructureOutput(raw)
		if !ok || len(got) == 0 || !json.Valid(got) {
			t.Fatalf("ParseAssistantStructureOutput(%q) = %q, %v", raw, got, ok)
		}
	}
	for _, raw := range []string{"", "  ", "not json", "```\n{\"a\":1}\nnot-a-fence", "{\"a\":1} {\"b\":2}"} {
		if got, ok := ParseAssistantStructureOutput(raw); ok {
			t.Fatalf("invalid structure output %q accepted: %q", raw, got)
		}
	}
	if !assistantOutputMatchesType([]any{"integer", "null"}, json.Number("1.0")) {
		t.Fatal("integer union did not accept 1.0")
	}
	if assistantOutputMatchesType("integer", json.Number("1.5")) || assistantOutputMatchesType("integer", "1") {
		t.Fatal("integer type accepted fractional/string")
	}
	if assistantOutputMatchesType([]any{1}, json.Number("1")) || assistantOutputMatchesType(1, json.Number("1")) || assistantOutputMatchesType("bogus", json.Number("1")) {
		t.Fatal("invalid type declaration matched")
	}
	if !assistantOutputMatchesType("number", json.Number("1e999")) {
		// overflow is not a finite number
	} else {
		t.Fatal("infinite number accepted")
	}
	for _, value := range []any{nil, map[string]any{}, []any{}, "s", true, json.Number("1"), 1.5, 1} {
		if jsonKind(value) == "" {
			t.Fatalf("empty kind for %T", value)
		}
	}
	if got := jsonKind(complex(1, 2)); got == "" {
		t.Fatal("unknown kind empty")
	}
	for _, tc := range []struct {
		value any
		ok    bool
	}{{json.Number("1.5"), true}, {json.Number("NaN"), false}, {float64(2), true}, {float32(2), true}, {int(2), true}, {int64(2), true}, {math.NaN(), false}, {math.Inf(1), false}, {"1", false}} {
		if _, ok := jsonFloat(tc.value); ok != tc.ok {
			t.Fatalf("jsonFloat(%#v) ok=%v want %v", tc.value, ok, tc.ok)
		}
	}
	for _, tc := range []struct {
		value any
		ok    bool
	}{{json.Number("2"), true}, {json.Number("2.5"), false}, {float64(2), true}, {2.5, false}, {int(2), true}, {int64(2), false}} {
		if _, ok := schemaInteger(tc.value); ok != tc.ok {
			t.Fatalf("schemaInteger(%#v) ok=%v want %v", tc.value, ok, tc.ok)
		}
	}
	if !jsonValuesEqual(json.Number("1"), float64(1)) || jsonValuesEqual(json.Number("1"), 2) {
		t.Fatal("numeric equality wrong")
	}
	if !jsonValuesEqual(map[string]any{"a": 1}, map[string]any{"a": 1}) || jsonValuesEqual(map[string]any{"a": 1}, map[string]any{"a": 1, "b": 2}) || jsonValuesEqual(map[string]any{"a": 1}, map[string]any{"b": 1}) || jsonValuesEqual(map[string]any{"a": 1}, map[string]any{"a": 2}) {
		t.Fatal("object equality wrong")
	}
	if !jsonValuesEqual([]any{1, "a"}, []any{1, "a"}) || jsonValuesEqual([]any{1}, []any{1, 2}) || jsonValuesEqual([]any{1}, []any{2}) {
		t.Fatal("array equality wrong")
	}
}
