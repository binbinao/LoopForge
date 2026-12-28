package domain

import (
	"encoding/json"
	"sort"
	"strings"
)

const RedactedPlaceholder = "[redacted]"

// RedactSecrets replaces literal secret values in text, longest first.
func RedactSecrets(text string, values []string) string {
	if text == "" || len(values) == 0 {
		return text
	}
	cleaned := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		cleaned = append(cleaned, value)
	}
	sort.Slice(cleaned, func(i, j int) bool { return len(cleaned[i]) > len(cleaned[j]) })
	for _, value := range cleaned {
		text = strings.ReplaceAll(text, value, RedactedPlaceholder)
	}
	return text
}

// RedactSecretMap replaces values from a secret map in text.
func RedactSecretMap(text string, secrets map[string]string) string {
	if text == "" || len(secrets) == 0 {
		return text
	}
	values := make([]string, 0, len(secrets))
	for _, value := range secrets {
		if value != "" {
			values = append(values, value)
		}
	}
	return RedactSecrets(text, values)
}

// RedactJSON redacts secrets inside a JSON payload. Parsed string values and
// keys are redacted directly; invalid JSON falls back to literal redaction,
// including JSON-escaped spellings of secret values.
func RedactJSON(raw json.RawMessage, values []string) json.RawMessage {
	if len(raw) == 0 || len(values) == 0 {
		return raw
	}
	expanded := expandJSONSecretValues(values)
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return json.RawMessage(RedactSecrets(string(raw), expanded))
	}
	cleaned, err := json.Marshal(redactJSONValue(value, expanded))
	if err != nil {
		return json.RawMessage(RedactSecrets(string(raw), expanded))
	}
	return cleaned
}

// RedactJSONMap redacts values from a secret map inside a JSON payload.
func RedactJSONMap(raw json.RawMessage, secrets map[string]string) json.RawMessage {
	if len(raw) == 0 || len(secrets) == 0 {
		return raw
	}
	values := make([]string, 0, len(secrets))
	for _, value := range secrets {
		if value != "" {
			values = append(values, value)
		}
	}
	return RedactJSON(raw, values)
}

func expandJSONSecretValues(values []string) []string {
	expanded := make([]string, 0, len(values)*2)
	for _, value := range values {
		if value == "" {
			continue
		}
		expanded = append(expanded, value)
		encoded, err := json.Marshal(value)
		if err != nil {
			continue
		}
		if escaped := strings.Trim(string(encoded), `"`); escaped != "" && escaped != value {
			expanded = append(expanded, escaped)
		}
	}
	return expanded
}

func redactJSONValue(value any, secrets []string) any {
	switch v := value.(type) {
	case string:
		return RedactSecrets(v, secrets)
	case []any:
		for i := range v {
			v[i] = redactJSONValue(v[i], secrets)
		}
		return v
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[RedactSecrets(key, secrets)] = redactJSONValue(item, secrets)
		}
		return out
	default:
		return value
	}
}
