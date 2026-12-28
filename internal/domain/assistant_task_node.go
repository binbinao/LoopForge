package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// AssistantTaskExecutionRequest is the engine-to-adapter contract. The adapter
// resolves the pinned shared task version and reuses the scheduled AI task
// execution path (session, tools, approvals, usage) without copying it.
type AssistantTaskExecutionRequest struct {
	ProjectID         string
	RunID             string
	NodeID            string
	NodeName          string
	UserID            int64
	Prompt            string
	Model             string
	WorkspaceMode     string
	RepositoryID      string
	References        []AssistantReference
	MCPServerIDs      []string
	SkillIDs          []string
	ToolIDs           []string
	SharedTaskID      string
	SharedTaskVersion int
	Parameters        map[string]string
	OutputSchema      json.RawMessage
	Timeout           time.Duration
	SandboxProfileID  string
	Language          string
}

// AssistantTaskExecutionResult is what an assistant_task node records.
type AssistantTaskExecutionResult struct {
	Message          string
	Output           string
	StructuredOutput json.RawMessage
	SessionID        string
	Model            string
	Provider         string
	Usage            TokenUsage
}

// AssistantTaskTimeout returns the node timeout or zero when the scheduler
// default applies.
func AssistantTaskTimeout(n WorkflowNode) time.Duration {
	if n.TimeoutMinutes <= 0 {
		return 0
	}
	return time.Duration(n.TimeoutMinutes) * time.Minute
}

// ValidateAssistantTaskNode validates an assistant_task node before a plan is
// frozen and again before the node starts.
func ValidateAssistantTaskNode(n WorkflowNode) error {
	if strings.TrimSpace(n.Type) != "assistant_task" {
		return fmt.Errorf("node %s is not an assistant_task", n.ID)
	}
	prompt := strings.TrimSpace(n.Prompt)
	sharedID := strings.TrimSpace(n.SharedTaskID)
	if prompt == "" && sharedID == "" {
		return fmt.Errorf("assistant_task 节点 %s 必须填写提示词或引用共享定时任务", n.ID)
	}
	if len(prompt) > 20000 {
		return fmt.Errorf("assistant_task 节点 %s 的提示词过长", n.ID)
	}
	if sharedID == "" {
		if n.SharedTaskVersion != 0 {
			return fmt.Errorf("assistant_task 节点 %s 指定了共享版本但缺少 sharedTaskId", n.ID)
		}
		if len(n.Parameters) > 0 {
			return fmt.Errorf("assistant_task 节点 %s 的参数映射需要 sharedTaskId", n.ID)
		}
	} else {
		if len(sharedID) > 255 {
			return fmt.Errorf("assistant_task 节点 %s 的 sharedTaskId 过长", n.ID)
		}
		if n.SharedTaskVersion <= 0 {
			return fmt.Errorf("assistant_task 节点 %s 引用共享定时任务时必须固定 sharedTaskVersion，不能使用最新版本", n.ID)
		}
		if len(n.Parameters) > 20 {
			return fmt.Errorf("assistant_task 节点 %s 的参数数量超过上限 20", n.ID)
		}
		for name := range n.Parameters {
			if !scheduleParameterName.MatchString(strings.TrimSpace(name)) {
				return fmt.Errorf("assistant_task 节点 %s 的参数名无效：%s", n.ID, name)
			}
		}
	}
	mode := strings.TrimSpace(n.WorkspaceMode)
	if mode != "" && mode != AssistantModePlatform && mode != AssistantModeWorkspace {
		return fmt.Errorf("assistant_task 节点 %s 的 workspaceMode 无效：%s", n.ID, mode)
	}
	if strings.TrimSpace(n.RepositoryID) != "" && mode != AssistantModeWorkspace {
		return fmt.Errorf("assistant_task 节点 %s 指定了仓库但工作区模式不是 %s", n.ID, AssistantModeWorkspace)
	}
	if len(n.References) > 12 {
		return fmt.Errorf("assistant_task 节点 %s 最多引用 12 个项目资产", n.ID)
	}
	for _, ref := range n.References {
		typ := strings.TrimSpace(ref.Type)
		switch typ {
		case "agent", "skill", "sop", "issue", "run", "repository":
		default:
			return fmt.Errorf("assistant_task 节点 %s 引用的资产类型无效：%s", n.ID, typ)
		}
		if strings.TrimSpace(ref.ID) == "" {
			return fmt.Errorf("assistant_task 节点 %s 引用的资产缺少 id", n.ID)
		}
	}
	if err := validateAssistantTaskIDs("MCP 服务器", n.ID, n.MCPServerIDs, 12); err != nil {
		return err
	}
	if err := validateAssistantTaskIDs("技能", n.ID, n.SkillIDs, 12); err != nil {
		return err
	}
	if err := validateAssistantTaskIDs("工具", n.ID, n.ToolIDs, 32); err != nil {
		return err
	}
	if n.TimeoutMinutes < 0 || n.TimeoutMinutes > MaxScheduleTimeoutMinutes {
		return fmt.Errorf("assistant_task 节点 %s 的超时必须在 1 到 %d 分钟之间", n.ID, MaxScheduleTimeoutMinutes)
	}
	if n.MaxAttempts < 0 {
		return fmt.Errorf("assistant_task 节点 %s 的重试次数不能为负数", n.ID)
	}
	if err := ValidateAssistantOutputSchema(n.OutputSchema); err != nil {
		return fmt.Errorf("assistant_task 节点 %s 的输出 schema 无效: %w", n.ID, err)
	}
	return nil
}

func validateAssistantTaskIDs(label, nodeID string, ids []string, limit int) error {
	if len(ids) > limit {
		return fmt.Errorf("assistant_task 节点 %s 的%s数量超过上限 %d", nodeID, label, limit)
	}
	for _, id := range ids {
		if strings.TrimSpace(id) == "" {
			return fmt.Errorf("assistant_task 节点 %s 的%s引用不能为空", nodeID, label)
		}
	}
	return nil
}

// NormalizeAssistantOutputSchema unwraps a JSON-encoded schema string and
// returns compact raw JSON.
func NormalizeAssistantOutputSchema(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var encoded string
		if err := json.Unmarshal(trimmed, &encoded); err != nil {
			return nil, fmt.Errorf("schema must be a JSON object")
		}
		trimmed = bytes.TrimSpace([]byte(encoded))
		if len(trimmed) == 0 {
			return nil, nil
		}
	}
	var schema any
	if err := decodeJSONUseNumber(trimmed, &schema); err != nil {
		return nil, fmt.Errorf("schema is not valid JSON: %w", err)
	}
	if _, ok := schema.(map[string]any); !ok {
		return nil, fmt.Errorf("schema must be a JSON object")
	}
	if _, err := validateAssistantSchema(schema, "$"); err != nil {
		return nil, err
	}
	return json.RawMessage(trimmed), nil
}

// ValidateAssistantOutputSchema checks that a declared output schema is a
// valid JSON Schema subset.
func ValidateAssistantOutputSchema(raw json.RawMessage) error {
	_, err := NormalizeAssistantOutputSchema(raw)
	return err
}

func decodeJSONUseNumber(raw []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if decoder.More() {
		return fmt.Errorf("unexpected trailing JSON")
	}
	var extra any
	if err := decoder.Decode(&extra); err == nil {
		return fmt.Errorf("unexpected trailing JSON")
	}
	return nil
}

var assistantSchemaTypes = map[string]bool{
	"object": true, "array": true, "string": true, "number": true, "integer": true, "boolean": true, "null": true,
}

func validateAssistantSchema(schema any, path string) (map[string]any, error) {
	m, ok := schema.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s: schema must be an object", path)
	}
	if rawType, ok := m["type"]; ok {
		switch typ := rawType.(type) {
		case string:
			if !assistantSchemaTypes[typ] {
				return nil, fmt.Errorf("%s.type: unsupported type %q", path, typ)
			}
		case []any:
			if len(typ) == 0 {
				return nil, fmt.Errorf("%s.type: type array cannot be empty", path)
			}
			for _, entry := range typ {
				name, ok := entry.(string)
				if !ok || !assistantSchemaTypes[name] {
					return nil, fmt.Errorf("%s.type: unsupported type %v", path, entry)
				}
			}
		default:
			return nil, fmt.Errorf("%s.type: must be a string or array of strings", path)
		}
	}
	if props, ok := m["properties"]; ok {
		propMap, ok := props.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s.properties: must be an object", path)
		}
		for name, sub := range propMap {
			if _, err := validateAssistantSchema(sub, path+".properties."+name); err != nil {
				return nil, err
			}
		}
	}
	if required, ok := m["required"]; ok {
		list, ok := required.([]any)
		if !ok {
			return nil, fmt.Errorf("%s.required: must be an array of strings", path)
		}
		seen := map[string]bool{}
		for _, entry := range list {
			name, ok := entry.(string)
			if !ok || strings.TrimSpace(name) == "" || seen[name] {
				return nil, fmt.Errorf("%s.required: entries must be unique non-empty strings", path)
			}
			seen[name] = true
		}
	}
	if addl, ok := m["additionalProperties"]; ok {
		switch value := addl.(type) {
		case bool:
		case map[string]any:
			if _, err := validateAssistantSchema(value, path+".additionalProperties"); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%s.additionalProperties: must be a boolean or schema object", path)
		}
	}
	if items, ok := m["items"]; ok {
		switch value := items.(type) {
		case map[string]any:
			if _, err := validateAssistantSchema(value, path+".items"); err != nil {
				return nil, err
			}
		case []any:
			for i, entry := range value {
				if _, err := validateAssistantSchema(entry, fmt.Sprintf("%s.items[%d]", path, i)); err != nil {
					return nil, err
				}
			}
		default:
			return nil, fmt.Errorf("%s.items: must be a schema object or array of schemas", path)
		}
	}
	if enum, ok := m["enum"]; ok {
		list, ok := enum.([]any)
		if !ok || len(list) == 0 {
			return nil, fmt.Errorf("%s.enum: must be a non-empty array", path)
		}
	}
	if pattern, ok := m["pattern"]; ok {
		text, ok := pattern.(string)
		if !ok {
			return nil, fmt.Errorf("%s.pattern: must be a string", path)
		}
		if _, err := regexp.Compile(text); err != nil {
			return nil, fmt.Errorf("%s.pattern: invalid regular expression: %w", path, err)
		}
	}
	for _, key := range []string{"minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties"} {
		if raw, ok := m[key]; ok {
			n, ok := schemaInteger(raw)
			if !ok || n < 0 {
				return nil, fmt.Errorf("%s.%s: must be a non-negative integer", path, key)
			}
		}
	}
	for _, key := range []string{"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"} {
		if raw, ok := m[key]; ok {
			if _, ok := jsonFloat(raw); !ok {
				return nil, fmt.Errorf("%s.%s: must be a number", path, key)
			}
		}
	}
	if raw, ok := m["uniqueItems"]; ok {
		if _, ok := raw.(bool); !ok {
			return nil, fmt.Errorf("%s.uniqueItems: must be a boolean", path)
		}
	}
	for _, key := range []string{"anyOf", "allOf", "oneOf"} {
		if raw, ok := m[key]; ok {
			list, ok := raw.([]any)
			if !ok || len(list) == 0 {
				return nil, fmt.Errorf("%s.%s: must be a non-empty array of schemas", path, key)
			}
			for i, entry := range list {
				if _, err := validateAssistantSchema(entry, fmt.Sprintf("%s.%s[%d]", path, key, i)); err != nil {
					return nil, err
				}
			}
		}
	}
	if raw, ok := m["not"]; ok {
		if _, err := validateAssistantSchema(raw, path+".not"); err != nil {
			return nil, err
		}
	}
	for _, key := range []string{"$defs", "definitions"} {
		if raw, ok := m[key]; ok {
			defs, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s.%s: must be an object", path, key)
			}
			for name, sub := range defs {
				if _, err := validateAssistantSchema(sub, path+"."+key+"."+name); err != nil {
					return nil, err
				}
			}
		}
	}
	if raw, ok := m["$ref"]; ok {
		if ref, ok := raw.(string); !ok || !strings.HasPrefix(ref, "#/") {
			return nil, fmt.Errorf("%s.$ref: only local JSON Pointer references are supported", path)
		}
	}
	return m, nil
}

// ValidateAssistantOutput validates a structured output document against the
// node's declared output schema.
func ValidateAssistantOutput(schemaRaw json.RawMessage, output json.RawMessage) error {
	normalized, err := NormalizeAssistantOutputSchema(schemaRaw)
	if err != nil {
		return err
	}
	if len(normalized) == 0 {
		return nil
	}
	if len(bytes.TrimSpace(output)) == 0 {
		return fmt.Errorf("structured output is required by the declared schema")
	}
	var schema any
	if err := decodeJSONUseNumber(normalized, &schema); err != nil {
		return fmt.Errorf("invalid output schema: %w", err)
	}
	var value any
	if err := decodeJSONUseNumber(output, &value); err != nil {
		return fmt.Errorf("structured output is not valid JSON: %w", err)
	}
	return validateAssistantOutputValue(schema.(map[string]any), value, "$")
}

// ParseAssistantStructureOutput extracts a JSON document from model text,
// allowing a single surrounding Markdown code fence.
func ParseAssistantStructureOutput(text string) (json.RawMessage, bool) {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(trimmed, "```") {
		lines := strings.Split(trimmed, "\n")
		if len(lines) >= 3 {
			lines = lines[1:]
			if last := len(lines) - 1; strings.HasPrefix(strings.TrimSpace(lines[last]), "```") {
				lines = lines[:last]
			}
			trimmed = strings.TrimSpace(strings.Join(lines, "\n"))
		}
	}
	if trimmed == "" {
		return nil, false
	}
	var probe any
	if err := decodeJSONUseNumber([]byte(trimmed), &probe); err != nil {
		return nil, false
	}
	return json.RawMessage(trimmed), true
}

func validateAssistantOutputValue(m map[string]any, value any, path string) error {
	if ref, ok := m["$ref"].(string); ok {
		return validateAssistantOutputRef(m, ref, value, path)
	}
	if rawType, ok := m["type"]; ok {
		if !assistantOutputMatchesType(rawType, value) {
			return fmt.Errorf("%s: expected %v, got %s", path, rawType, jsonKind(value))
		}
	}
	if rawEnum, ok := m["enum"]; ok {
		matched := false
		for _, candidate := range rawEnum.([]any) {
			if jsonValuesEqual(candidate, value) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s: value is not one of the allowed enum values", path)
		}
	}
	if constraint, ok := m["const"]; ok && !jsonValuesEqual(constraint, value) {
		return fmt.Errorf("%s: value does not match const", path)
	}
	if allOf, ok := m["allOf"].([]any); ok {
		for _, sub := range allOf {
			if err := validateAssistantOutputValue(sub.(map[string]any), value, path); err != nil {
				return err
			}
		}
	}
	if anyOf, ok := m["anyOf"].([]any); ok {
		matched := false
		for _, sub := range anyOf {
			if validateAssistantOutputValue(sub.(map[string]any), value, path) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s: value does not match any allowed schema", path)
		}
	}
	if oneOf, ok := m["oneOf"].([]any); ok {
		count := 0
		for _, sub := range oneOf {
			if validateAssistantOutputValue(sub.(map[string]any), value, path) == nil {
				count++
			}
		}
		if count != 1 {
			return fmt.Errorf("%s: value must match exactly one allowed schema", path)
		}
	}
	if notSchema, ok := m["not"].(map[string]any); ok {
		if validateAssistantOutputValue(notSchema, value, path) == nil {
			return fmt.Errorf("%s: value matches a disallowed schema", path)
		}
	}

	switch typed := value.(type) {
	case map[string]any:
		props, _ := m["properties"].(map[string]any)
		if required, ok := m["required"].([]any); ok {
			for _, entry := range required {
				name := entry.(string)
				if _, exists := typed[name]; !exists {
					return fmt.Errorf("%s.%s: required property is missing", path, name)
				}
			}
		}
		if min, ok := m["minProperties"]; ok {
			if limit, ok := schemaInteger(min); ok && len(typed) < limit {
				return fmt.Errorf("%s: object has fewer than %d properties", path, limit)
			}
		}
		if max, ok := m["maxProperties"]; ok {
			if limit, ok := schemaInteger(max); ok && len(typed) > limit {
				return fmt.Errorf("%s: object has more than %d properties", path, limit)
			}
		}
		for name, entry := range typed {
			subPath := path + "." + name
			if propSchema, ok := props[name].(map[string]any); ok {
				if err := validateAssistantOutputValue(propSchema, entry, subPath); err != nil {
					return err
				}
				continue
			}
			if rawAdditional, ok := m["additionalProperties"]; ok {
				switch additional := rawAdditional.(type) {
				case bool:
					if !additional {
						return fmt.Errorf("%s: additional property %q is not allowed", path, name)
					}
				case map[string]any:
					if err := validateAssistantOutputValue(additional, entry, subPath); err != nil {
						return err
					}
				}
			}
		}
	case []any:
		if min, ok := m["minItems"]; ok {
			if limit, ok := schemaInteger(min); ok && len(typed) < limit {
				return fmt.Errorf("%s: array has fewer than %d items", path, limit)
			}
		}
		if max, ok := m["maxItems"]; ok {
			if limit, ok := schemaInteger(max); ok && len(typed) > limit {
				return fmt.Errorf("%s: array has more than %d items", path, limit)
			}
		}
		if unique, ok := m["uniqueItems"].(bool); ok && unique {
			for i := 0; i < len(typed); i++ {
				for j := i + 1; j < len(typed); j++ {
					if jsonValuesEqual(typed[i], typed[j]) {
						return fmt.Errorf("%s: array items must be unique", path)
					}
				}
			}
		}
		switch items := m["items"].(type) {
		case map[string]any:
			for i, entry := range typed {
				if err := validateAssistantOutputValue(items, entry, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		case []any:
			for i, entry := range typed {
				if i >= len(items) {
					break
				}
				if err := validateAssistantOutputValue(items[i].(map[string]any), entry, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
	case string:
		if min, ok := m["minLength"]; ok {
			if limit, ok := schemaInteger(min); ok && len([]rune(typed)) < limit {
				return fmt.Errorf("%s: string is shorter than %d characters", path, limit)
			}
		}
		if max, ok := m["maxLength"]; ok {
			if limit, ok := schemaInteger(max); ok && len([]rune(typed)) > limit {
				return fmt.Errorf("%s: string is longer than %d characters", path, limit)
			}
		}
		if pattern, ok := m["pattern"].(string); ok {
			re, err := regexp.Compile(pattern)
			if err != nil || !re.MatchString(typed) {
				return fmt.Errorf("%s: string does not match pattern %q", path, pattern)
			}
		}
	case json.Number:
		n, ok := jsonFloat(typed)
		if !ok {
			return fmt.Errorf("%s: invalid number", path)
		}
		if min, ok := m["minimum"]; ok {
			if limit, ok := jsonFloat(min); ok && n < limit {
				return fmt.Errorf("%s: number is below minimum %v", path, limit)
			}
		}
		if max, ok := m["maximum"]; ok {
			if limit, ok := jsonFloat(max); ok && n > limit {
				return fmt.Errorf("%s: number is above maximum %v", path, limit)
			}
		}
		if min, ok := m["exclusiveMinimum"]; ok {
			if limit, ok := jsonFloat(min); ok && n <= limit {
				return fmt.Errorf("%s: number must be greater than %v", path, limit)
			}
		}
		if max, ok := m["exclusiveMaximum"]; ok {
			if limit, ok := jsonFloat(max); ok && n >= limit {
				return fmt.Errorf("%s: number must be less than %v", path, limit)
			}
		}
	}
	return nil
}

func validateAssistantOutputRef(m map[string]any, ref string, value any, path string) error {
	parts := strings.Split(strings.TrimPrefix(ref, "#/"), "/")
	var current any = m
	for _, part := range parts {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		obj, ok := current.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: unresolvable $ref %q", path, ref)
		}
		current, ok = obj[part]
		if !ok {
			return fmt.Errorf("%s: unresolvable $ref %q", path, ref)
		}
	}
	target, ok := current.(map[string]any)
	if !ok {
		return fmt.Errorf("%s: $ref %q must point to a schema object", path, ref)
	}
	return validateAssistantOutputValue(target, value, path)
}

func assistantOutputMatchesType(expected any, value any) bool {
	matches := func(typ string) bool {
		switch typ {
		case "object":
			_, ok := value.(map[string]any)
			return ok
		case "array":
			_, ok := value.([]any)
			return ok
		case "string":
			_, ok := value.(string)
			return ok
		case "boolean":
			_, ok := value.(bool)
			return ok
		case "null":
			return value == nil
		case "number":
			_, ok := jsonFloat(value)
			return ok
		case "integer":
			if n, ok := value.(json.Number); ok {
				if _, err := strconv.ParseInt(string(n), 10, 64); err == nil {
					return true
				}
				f, err := strconv.ParseFloat(string(n), 64)
				return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f
			}
			return false
		default:
			return false
		}
	}
	switch typ := expected.(type) {
	case string:
		return matches(typ)
	case []any:
		for _, entry := range typ {
			if name, ok := entry.(string); ok && matches(name) {
				return true
			}
		}
		return false
	}
	return false
}

func jsonFloat(value any) (float64, bool) {
	switch n := value.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(string(n), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case float32:
		return float64(n), !math.IsNaN(float64(n)) && !math.IsInf(float64(n), 0)
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

func schemaInteger(value any) (int, bool) {
	switch n := value.(type) {
	case json.Number:
		i, err := strconv.Atoi(string(n))
		return i, err == nil
	case float64:
		if math.Trunc(n) == n {
			return int(n), true
		}
	case int:
		return n, true
	}
	return 0, false
}

func jsonKind(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case string:
		return "string"
	case bool:
		return "boolean"
	case json.Number, float64, int:
		return "number"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func jsonValuesEqual(a, b any) bool {
	if fa, ok := jsonFloat(a); ok {
		if fb, ok := jsonFloat(b); ok {
			return fa == fb
		}
	}
	if am, ok := a.(map[string]any); ok {
		bm, ok := b.(map[string]any)
		if !ok || len(am) != len(bm) {
			return false
		}
		for key, av := range am {
			bv, ok := bm[key]
			if !ok || !jsonValuesEqual(av, bv) {
				return false
			}
		}
		return true
	}
	if al, ok := a.([]any); ok {
		bl, ok := b.([]any)
		if !ok || len(al) != len(bl) {
			return false
		}
		for i := range al {
			if !jsonValuesEqual(al[i], bl[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}
