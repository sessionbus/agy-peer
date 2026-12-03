// SPDX-License-Identifier: MIT

package agy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const managedToolPermission = "mcp(sessionbus-agy_sessionbus/sessionbus)"

// AGY applies the last --settings argument. Compose the exact allow rule into
// that document and let AGY combine it with its installed permission scopes.
// The owner directory is private and remains alive through native process exit.
func managedToolSettings(args []string, directory string, additionalRules ...string) ([]string, error) {
	native := make([]string, 0, len(args)+1)
	var caller string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			native = append(native, args[i:]...)
			break
		}
		name, value, attached := strings.Cut(arg, "=")
		if name == "--settings" || name == "-settings" {
			if !attached {
				if i+1 == len(args) {
					return nil, errors.New("AGY --settings requires a JSON object or file path")
				}
				i++
				value = args[i]
			}
			caller = value
			continue
		}
		native = append(native, arg)
		if !attached && nativeTakesValue(name) && i+1 < len(args) {
			i++
			native = append(native, args[i])
		}
	}

	settings := make(map[string]json.RawMessage)
	if caller != "" {
		data := []byte(caller)
		if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
			var err error
			data, err = os.ReadFile(caller)
			if err != nil {
				return nil, fmt.Errorf("read AGY --settings file: %w", err)
			}
		}
		data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
		if err := json.Unmarshal(data, &settings); err != nil || settings == nil {
			return nil, errors.New("AGY --settings must contain a JSON object")
		}
	}
	permissions := make(map[string]json.RawMessage)
	if raw := settings["permissions"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &permissions); err != nil {
			return nil, errors.New("AGY --settings permissions must contain a JSON object")
		}
		if permissions == nil {
			permissions = make(map[string]json.RawMessage)
		}
	}
	var allow []string
	if raw := permissions["allow"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &allow); err != nil {
			return nil, errors.New("AGY --settings permissions.allow must contain a string array")
		}
	}
	for _, rule := range append([]string{managedToolPermission}, additionalRules...) {
		if !slices.Contains(allow, rule) {
			allow = append(allow, rule)
		}
	}
	permissions["allow"], _ = json.Marshal(allow)
	settings["permissions"], _ = json.Marshal(permissions)
	data, err := json.Marshal(settings)
	if err != nil {
		return nil, fmt.Errorf("encode managed AGY settings: %w", err)
	}
	path := filepath.Join(directory, "settings.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		return nil, fmt.Errorf("write managed AGY settings: %w", err)
	}
	return append([]string{"--settings=" + path}, native...), nil
}
