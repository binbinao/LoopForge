package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// MaxSchedulePlanInlinePayloadBytes is the threshold above which plan run
// inputs and node outputs are stored as artifact blobs instead of inline text.
const MaxSchedulePlanInlinePayloadBytes = 64 << 10

var (
	planTemplateRefName    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,31}$`)
	planTemplateNodeID     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	planTemplateFieldPart  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)
	planTemplateArtifactID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
)

type planTemplateRefKind int

const (
	planRefParam planTemplateRefKind = iota + 1
	planRefNodeOutputs
	planRefNodeOutputField
	planRefNodeArtifacts
	planRefNodeArtifact
)

type planTemplateRef struct {
	Kind     planTemplateRefKind
	Param    string
	NodeID   string
	Field    []string
	Artifact string
}

// SchedulePlanTemplateNode is the upstream node data available to a plan
// template. Output is the standard node summary/status text; Structured is
// only available for nodes that declared an output schema.
type SchedulePlanTemplateNode struct {
	Output        string
	Structured    json.RawMessage
	Artifacts     []SchedulePlanTemplateArtifact
	ArtifactPaths map[string]string
}

type SchedulePlanTemplateArtifact struct {
	Name      string
	Path      string
	MediaType string
	SHA256    string
	Size      int64
}

// SchedulePlanTemplateData is the restricted runtime data set exposed to a
// plan template. Params must include every declared parameter name (optional
// values may be empty) so that undeclared references still fail.
type SchedulePlanTemplateData struct {
	Params map[string]string
	Nodes  map[string]SchedulePlanTemplateNode
}

// ValidateSchedulePlanBindings validates all plan template references and node
// output schemas. Legacy workflow placeholders (input, artifacts, node.x.output)
// remain valid and are ignored by the plan template resolver.
func ValidateSchedulePlanBindings(p SchedulePlan) error {
	params := make(map[string]SchedulePlanParameter, len(p.Parameters))
	for _, param := range p.Parameters {
		params[param.Name] = param
	}
	nodes := make(map[string]WorkflowNode, len(p.WorkflowSnapshot.Nodes))
	for _, node := range p.WorkflowSnapshot.Nodes {
		nodes[node.ID] = node
		if len(strings.TrimSpace(string(node.OutputSchema))) > 0 {
			if err := ValidateAssistantOutputSchema(node.OutputSchema); err != nil {
				return fmt.Errorf("节点 %s 的输出 schema 无效: %v", node.ID, err)
			}
		}
	}
	ancestors := planAncestors(p.WorkflowSnapshot.Edges, nodes)
	for _, node := range p.WorkflowSnapshot.Nodes {
		for _, field := range planTemplateNodeFields(node) {
			if err := ValidatePlanTemplate(field.Value, field.Name, node.ID, params, nodes, ancestors[node.ID], p.WorkflowSnapshot.Nodes); err != nil {
				return err
			}
		}
	}
	return nil
}

type planTemplateField struct {
	Name  string
	Value string
}

func planTemplateNodeFields(node WorkflowNode) []planTemplateField {
	fields := []planTemplateField{
		{Name: "prompt", Value: node.Prompt},
		{Name: "nodePrompt", Value: node.NodePrompt},
		{Name: "taskPrompt", Value: node.TaskPrompt},
		{Name: "script", Value: node.Script},
		{Name: "command", Value: node.Command},
	}
	for _, key := range sortedPlanTemplateKeys(node.Parameters) {
		fields = append(fields, planTemplateField{Name: "parameters." + key, Value: node.Parameters[key]})
	}
	return fields
}

func sortedPlanTemplateKeys(in map[string]string) []string {
	keys := make([]string, 0, len(in))
	for key := range in {
		keys = append(keys, key)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

// ValidatePlanTemplate validates a single template string deterministically.
func ValidatePlanTemplate(template, fieldName, nodeID string, params map[string]SchedulePlanParameter, nodes map[string]WorkflowNode, ancestors map[string]bool, allNodes []WorkflowNode) error {
	refs, err := parsePlanTemplate(template)
	if err != nil {
		return fmt.Errorf("节点 %s 字段 %s: %v", nodeID, fieldName, err)
	}
	byID := make(map[string]WorkflowNode, len(allNodes))
	for _, node := range allNodes {
		byID[node.ID] = node
	}
	for _, ref := range refs {
		loc := fmt.Sprintf("节点 %s 字段 %s", nodeID, fieldName)
		switch ref.Kind {
		case planRefParam:
			if _, ok := params[ref.Param]; !ok {
				return fmt.Errorf("%s: 模板引用了未定义的参数 params.%s", loc, ref.Param)
			}
		case planRefNodeOutputs, planRefNodeOutputField, planRefNodeArtifacts, planRefNodeArtifact:
			if !ancestors[ref.NodeID] {
				return fmt.Errorf("%s: 模板引用了未知或非上游节点 nodes.%s", loc, ref.NodeID)
			}
			upstream, ok := byID[ref.NodeID]
			if !ok {
				return fmt.Errorf("%s: 模板引用了未知或非上游节点 nodes.%s", loc, ref.NodeID)
			}
			switch ref.Kind {
			case planRefNodeOutputField:
				if len(strings.TrimSpace(string(upstream.OutputSchema))) == 0 {
					return fmt.Errorf("%s: 上游节点 %s 未声明输出 schema，只能引用 nodes.%s.outputs 整体", loc, ref.NodeID, ref.NodeID)
				}
				if err := validatePlanOutputField(upstream.OutputSchema, ref.Field); err != nil {
					return fmt.Errorf("%s: 节点 %s 的输出字段 %s 无效: %v", loc, ref.NodeID, strings.Join(ref.Field, "."), err)
				}
			case planRefNodeArtifact:
				if !planNodeDeclaresArtifact(upstream, ref.Artifact) {
					return fmt.Errorf("%s: 上游节点 %s 未声明工件 %s", loc, ref.NodeID, ref.Artifact)
				}
			}
		}
	}
	return nil
}

func planNodeDeclaresArtifact(node WorkflowNode, name string) bool {
	for _, contract := range node.ArtifactOutputs {
		if contract.Name == name {
			return true
		}
	}
	switch name {
	case "result", "output", "structured-output", "input-snapshot":
		return true
	}
	return false
}

func planAncestors(edges []WorkflowEdge, nodes map[string]WorkflowNode) map[string]map[string]bool {
	incoming := make(map[string][]string)
	for _, edge := range edges {
		if _, ok := nodes[edge.Source]; !ok {
			continue
		}
		if _, ok := nodes[edge.Target]; !ok {
			continue
		}
		incoming[edge.Target] = append(incoming[edge.Target], edge.Source)
	}
	out := make(map[string]map[string]bool, len(nodes))
	for id := range nodes {
		seen := map[string]bool{}
		stack := append([]string(nil), incoming[id]...)
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if seen[cur] {
				continue
			}
			seen[cur] = true
			stack = append(stack, incoming[cur]...)
		}
		out[id] = seen
	}
	return out
}

// RenderSchedulePlanTemplate resolves all plan template references and leaves
// legacy workflow placeholders untouched for the existing prompt renderer.
func RenderSchedulePlanTemplate(template string, data SchedulePlanTemplateData) (string, error) {
	if !strings.Contains(template, "{{") && !strings.Contains(template, "}}") {
		return template, nil
	}
	var out strings.Builder
	for i := 0; i < len(template); {
		start := strings.Index(template[i:], "{{")
		if start < 0 {
			if strings.Contains(template[i:], "}}") {
				return "", fmt.Errorf("模板包含未匹配的 }}")
			}
			out.WriteString(template[i:])
			break
		}
		start += i
		if strings.Contains(template[i:start], "}}") {
			return "", fmt.Errorf("模板包含未匹配的 }}")
		}
		out.WriteString(template[i:start])
		end := strings.Index(template[start+2:], "}}")
		if end < 0 {
			return "", fmt.Errorf("模板表达式缺少结束符 }}：%q", clipTemplateText(template[start:]))
		}
		end += start + 2
		inner := template[start+2 : end]
		if strings.Contains(inner, "{{") {
			return "", fmt.Errorf("不支持的模板表达式 {{%s}}", strings.TrimSpace(inner))
		}
		ref, legacy, err := parsePlanTemplateToken(inner)
		if err != nil {
			return "", err
		}
		if legacy {
			out.WriteString(template[start : end+2])
		} else {
			rendered, err := renderPlanTemplateRef(ref, data)
			if err != nil {
				return "", err
			}
			out.WriteString(rendered)
		}
		i = end + 2
	}
	return out.String(), nil
}

func parsePlanTemplate(template string) ([]planTemplateRef, error) {
	if !strings.Contains(template, "{{") {
		if strings.Contains(template, "}}") {
			return nil, fmt.Errorf("模板包含未匹配的 }}")
		}
		return nil, nil
	}
	var refs []planTemplateRef
	for i := 0; i < len(template); {
		start := strings.Index(template[i:], "{{")
		if start < 0 {
			if strings.Contains(template[i:], "}}") {
				return nil, fmt.Errorf("模板包含未匹配的 }}")
			}
			break
		}
		start += i
		if strings.Contains(template[i:start], "}}") {
			return nil, fmt.Errorf("模板包含未匹配的 }}")
		}
		end := strings.Index(template[start+2:], "}}")
		if end < 0 {
			return nil, fmt.Errorf("模板表达式缺少结束符 }}：%q", clipTemplateText(template[start:]))
		}
		end += start + 2
		inner := template[start+2 : end]
		if strings.Contains(inner, "{{") {
			return nil, fmt.Errorf("不支持的模板表达式 {{%s}}", strings.TrimSpace(inner))
		}
		ref, legacy, err := parsePlanTemplateToken(inner)
		if err != nil {
			return nil, err
		}
		if !legacy {
			refs = append(refs, ref)
		}
		i = end + 2
	}
	return refs, nil
}

func parsePlanTemplateToken(inner string) (planTemplateRef, bool, error) {
	raw := strings.TrimSpace(inner)
	if raw == "" {
		return planTemplateRef{}, false, fmt.Errorf("不支持的模板表达式 {{}}")
	}
	if strings.ContainsAny(raw, "\n\r\t") || strings.Contains(raw, "  ") {
		return planTemplateRef{}, false, fmt.Errorf("不支持的模板表达式 {{%s}}", clipTemplateText(raw))
	}
	if isLegacyPlanTemplateToken(raw) {
		return planTemplateRef{}, true, nil
	}
	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return planTemplateRef{}, false, fmt.Errorf("不支持的模板表达式 {{%s}}", clipTemplateText(raw))
	}
	switch parts[0] {
	case "params":
		if len(parts) != 2 || !planTemplateRefName.MatchString(parts[1]) {
			return planTemplateRef{}, false, fmt.Errorf("不支持的参数引用 {{%s}}", clipTemplateText(raw))
		}
		return planTemplateRef{Kind: planRefParam, Param: parts[1]}, false, nil
	case "nodes":
		if len(parts) < 3 || !planTemplateNodeID.MatchString(parts[1]) {
			return planTemplateRef{}, false, fmt.Errorf("不支持的节点引用 {{%s}}", clipTemplateText(raw))
		}
		nodeID := parts[1]
		switch parts[2] {
		case "outputs":
			if len(parts) == 3 {
				return planTemplateRef{Kind: planRefNodeOutputs, NodeID: nodeID}, false, nil
			}
			field := parts[3:]
			if len(field) > 8 {
				return planTemplateRef{}, false, fmt.Errorf("节点输出字段路径过长 {{%s}}", clipTemplateText(raw))
			}
			for _, seg := range field {
				if !planTemplateFieldPart.MatchString(seg) && !isPlanArrayIndex(seg) {
					return planTemplateRef{}, false, fmt.Errorf("不支持的节点输出字段 {{%s}}", clipTemplateText(raw))
				}
			}
			return planTemplateRef{Kind: planRefNodeOutputField, NodeID: nodeID, Field: field}, false, nil
		case "artifacts":
			if len(parts) == 3 {
				return planTemplateRef{Kind: planRefNodeArtifacts, NodeID: nodeID}, false, nil
			}
			name := strings.Join(parts[3:], ".")
			if !planTemplateArtifactID.MatchString(name) {
				return planTemplateRef{}, false, fmt.Errorf("不支持的工件引用 {{%s}}", clipTemplateText(raw))
			}
			return planTemplateRef{Kind: planRefNodeArtifact, NodeID: nodeID, Artifact: name}, false, nil
		default:
			return planTemplateRef{}, false, fmt.Errorf("不支持的模板表达式 {{%s}}", clipTemplateText(raw))
		}
	default:
		return planTemplateRef{}, false, fmt.Errorf("不支持的模板表达式 {{%s}}", clipTemplateText(raw))
	}
}

func isLegacyPlanTemplateToken(raw string) bool {
	switch raw {
	case "input", "repository", "pipelineUrl", "existingMR", "rejectTo", "subject", "feedback", "humanContext", "upstream", "artifacts":
		return true
	}
	parts := strings.Split(raw, ".")
	if len(parts) == 3 && parts[0] == "node" && parts[2] == "output" && planTemplateNodeID.MatchString(parts[1]) {
		return true
	}
	if len(parts) == 3 && parts[0] == "artifact" && planTemplateNodeID.MatchString(parts[1]) && planTemplateArtifactID.MatchString(parts[2]) {
		return true
	}
	return false
}

func isPlanArrayIndex(seg string) bool {
	if seg == "" {
		return false
	}
	for _, r := range seg {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func renderPlanTemplateRef(ref planTemplateRef, data SchedulePlanTemplateData) (string, error) {
	switch ref.Kind {
	case planRefParam:
		value, ok := data.Params[ref.Param]
		if !ok {
			return "", fmt.Errorf("模板变量 params.%s 未解析", ref.Param)
		}
		return value, nil
	case planRefNodeOutputs:
		node, ok := data.Nodes[ref.NodeID]
		if !ok {
			return "", fmt.Errorf("上游节点 %s 没有可用输出", ref.NodeID)
		}
		if len(strings.TrimSpace(string(node.Structured))) > 0 {
			return compactPlanJSON(node.Structured)
		}
		if strings.TrimSpace(node.Output) == "" {
			return "", fmt.Errorf("上游节点 %s 没有可用输出", ref.NodeID)
		}
		return node.Output, nil
	case planRefNodeOutputField:
		node, ok := data.Nodes[ref.NodeID]
		if !ok || len(strings.TrimSpace(string(node.Structured))) == 0 {
			return "", fmt.Errorf("上游节点 %s 没有结构化输出，无法读取字段 %s", ref.NodeID, strings.Join(ref.Field, "."))
		}
		var value any
		if err := json.Unmarshal(node.Structured, &value); err != nil {
			return "", fmt.Errorf("上游节点 %s 的输出不是有效 JSON: %v", ref.NodeID, err)
		}
		for _, seg := range ref.Field {
			switch cur := value.(type) {
			case map[string]any:
				next, exists := cur[seg]
				if !exists {
					return "", fmt.Errorf("上游节点 %s 的输出字段 %s 不存在", ref.NodeID, strings.Join(ref.Field, "."))
				}
				value = next
			case []any:
				idx, err := strconv.Atoi(seg)
				if err != nil || idx < 0 || idx >= len(cur) {
					return "", fmt.Errorf("上游节点 %s 的输出字段 %s 类型不匹配", ref.NodeID, strings.Join(ref.Field, "."))
				}
				value = cur[idx]
			default:
				return "", fmt.Errorf("上游节点 %s 的输出字段 %s 类型不匹配", ref.NodeID, strings.Join(ref.Field, "."))
			}
		}
		switch v := value.(type) {
		case nil:
			return "null", nil
		case string:
			return v, nil
		case bool:
			return strconv.FormatBool(v), nil
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64), nil
		default:
			raw, _ := json.Marshal(v)
			return string(raw), nil
		}
	case planRefNodeArtifacts:
		node, ok := data.Nodes[ref.NodeID]
		if !ok || len(node.Artifacts) == 0 {
			return "", fmt.Errorf("上游节点 %s 没有可用工件", ref.NodeID)
		}
		lines := make([]string, 0, len(node.Artifacts))
		for _, art := range node.Artifacts {
			path := node.ArtifactPaths[art.Name]
			if path == "" {
				path = art.Path
			}
			lines = append(lines, fmt.Sprintf("- %s: %s (mediaType: %s, bytes: %d, sha256: %s)", art.Name, path, art.MediaType, art.Size, art.SHA256))
		}
		return strings.Join(lines, "\n"), nil
	case planRefNodeArtifact:
		node, ok := data.Nodes[ref.NodeID]
		if !ok {
			return "", fmt.Errorf("上游节点 %s 没有可用工件", ref.NodeID)
		}
		for _, art := range node.Artifacts {
			if art.Name != ref.Artifact {
				continue
			}
			if path := node.ArtifactPaths[art.Name]; path != "" {
				return path, nil
			}
			return art.Path, nil
		}
		return "", fmt.Errorf("上游节点 %s 没有工件 %s", ref.NodeID, ref.Artifact)
	}
	return "", fmt.Errorf("不支持的模板表达式")
}

func compactPlanJSON(raw json.RawMessage) (string, error) {
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return "", fmt.Errorf("输出不是有效 JSON: %v", err)
	}
	return b.String(), nil
}

func validatePlanOutputField(schemaRaw json.RawMessage, field []string) error {
	normalized, err := NormalizeAssistantOutputSchema(schemaRaw)
	if err != nil {
		return err
	}
	var root any
	if err := json.Unmarshal(normalized, &root); err != nil {
		return err
	}
	cur := root
	for _, seg := range field {
		cur = derefPlanSchema(root, cur)
		if cur == nil {
			return fmt.Errorf("schema 不允许该字段")
		}
		schema, ok := cur.(map[string]any)
		if !ok {
			return fmt.Errorf("schema 类型不匹配")
		}
		props, _ := schema["properties"].(map[string]any)
		if next, ok := props[seg]; ok {
			cur = next
			continue
		}
		if isPlanArrayIndex(seg) {
			if items, ok := schema["items"]; ok {
				cur = items
				continue
			}
		}
		if add, ok := schema["additionalProperties"].(bool); ok && add {
			return nil
		}
		if add, ok := schema["additionalProperties"].(map[string]any); ok && len(seg) > 0 {
			cur = add
			continue
		}
		return fmt.Errorf("字段 %s 不存在或未在 properties 中声明", seg)
	}
	return nil
}

func derefPlanSchema(root any, node any) any {
	for depth := 0; depth < 16; depth++ {
		schema, ok := node.(map[string]any)
		if !ok {
			return node
		}
		ref, _ := schema["$ref"].(string)
		if !strings.HasPrefix(ref, "#/") {
			return node
		}
		var cur any = root
		for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
			part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
			m, ok := cur.(map[string]any)
			if !ok {
				return nil
			}
			cur, ok = m[part]
			if !ok {
				return nil
			}
		}
		node = cur
	}
	return nil
}

func clipTemplateText(s string) string {
	if len(s) > 120 {
		return s[:120] + "…"
	}
	return s
}
