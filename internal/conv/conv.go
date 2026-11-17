// Package conv holds small conversion helpers.
package conv

import "encoding/json"

// AnyToTarget copies src into target (a pointer) by round-tripping through JSON.
func AnyToTarget(src any, target any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, target)
}
