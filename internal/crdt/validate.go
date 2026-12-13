package crdt

import (
	"errors"
	"fmt"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
)

// ErrInvalidPath is returned when an op references a malformed or reserved
// field path. Joined with ErrValidation so callers can detect both classes
// with errors.Is(err, ErrValidation).
var ErrInvalidPath = errors.New("crdt: invalid path")

// ErrUnknownOpType is returned when an op carries an unrecognized OpType.
var ErrUnknownOpType = errors.New("crdt: unknown op type")

// MaxLocalNestingDepth bounds combined path + container nesting depth on local
// writes so authored changes stay well below any-store's 511-level document cap.
const MaxLocalNestingDepth = 64

// STOPGAP: match any-store's max-nesting error text until any-store exports a typed sentinel.
func isStorageDepthErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "nested deeper than ")
}

func validateOpLocalDepth(op Op) error {
	switch op.Type {
	case OpDelete:
		return nil
	case OpSet:
		if len(op.Path) == 0 {
			if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
				return nil
			}
			obj, _ := op.Payload.Object()
			var firstErr error
			obj.Visit(func(k []byte, v *anyenc.Value) {
				if firstErr != nil {
					return
				}
				segLen := strings.Count(string(k), ".") + 1
				rem := MaxLocalNestingDepth - segLen
				if rem < 0 || valueContainerDepth(v, rem) > rem {
					firstErr = fmt.Errorf("%w: key %q exceeds max nesting depth %d", ErrInvalidPath, string(k), MaxLocalNestingDepth)
				}
			})
			return firstErr
		}
		rem := MaxLocalNestingDepth - len(op.Path)
		if rem < 0 || valueContainerDepth(op.Payload, rem) > rem {
			return fmt.Errorf("%w: op exceeds max nesting depth %d", ErrInvalidPath, MaxLocalNestingDepth)
		}
		return nil
	case OpUnset:
		if len(op.Path) == 0 {
			if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
				return nil
			}
			obj, _ := op.Payload.Object()
			var firstErr error
			obj.Visit(func(k []byte, _ *anyenc.Value) {
				if firstErr != nil {
					return
				}
				if strings.Count(string(k), ".")+1 > MaxLocalNestingDepth {
					firstErr = fmt.Errorf("%w: key %q exceeds max nesting depth %d", ErrInvalidPath, string(k), MaxLocalNestingDepth)
				}
			})
			return firstErr
		}
		if len(op.Path) > MaxLocalNestingDepth {
			return fmt.Errorf("%w: path exceeds max nesting depth %d", ErrInvalidPath, MaxLocalNestingDepth)
		}
		return nil
	case OpAddToSet, OpPull:
		rem := MaxLocalNestingDepth - len(op.Path) - 1
		if rem < 0 || valueContainerDepth(op.Payload, rem) > rem {
			return fmt.Errorf("%w: op exceeds max nesting depth %d", ErrInvalidPath, MaxLocalNestingDepth)
		}
		return nil
	case OpInc, OpIncGated:
		if len(op.Path) > MaxLocalNestingDepth {
			return fmt.Errorf("%w: path exceeds max nesting depth %d", ErrInvalidPath, MaxLocalNestingDepth)
		}
		return nil
	default:
		return nil
	}
}

func valueContainerDepth(v *anyenc.Value, limit int) int {
	if v == nil {
		return 0
	}
	switch v.Type() {
	case anyenc.TypeObject:
		if limit < 0 {
			return 1
		}
		obj, _ := v.Object()
		if obj == nil {
			return 1
		}
		maxChild := 0
		obj.Visit(func(_ []byte, child *anyenc.Value) {
			if 1+maxChild > limit {
				return
			}
			if d := valueContainerDepth(child, limit-1); d > maxChild {
				maxChild = d
			}
		})
		return 1 + maxChild
	case anyenc.TypeArray:
		if limit < 0 {
			return 1
		}
		maxChild := 0
		for _, child := range v.GetArray() {
			if d := valueContainerDepth(child, limit-1); d > maxChild {
				maxChild = d
			}
			if 1+maxChild > limit {
				break
			}
		}
		return 1 + maxChild
	default:
		return 0
	}
}

// validateOpPaths checks that `op` targets a legal field path. Called
// during the pre-apply validation pass (alongside handler.Validate); a
// failure drops the entire change.
//
// Rules:
//   - Single-path ops (non-empty `Path`) must pass validatePath.
//   - Multi-field `$set`/`$unset` (empty `Path`) must have an object
//     payload; each key is a dotted path split on "." and each resulting
//     segment must pass validatePath's per-segment rules.
//   - `delete` has no path and is always allowed.
func validateOpPaths(op Op) error {
	switch op.Type {
	case OpDelete:
		return nil
	case OpSet, OpUnset:
		if len(op.Path) == 0 {
			// Multi-field form.
			if op.Payload == nil {
				return nil
			}
			if op.Payload.Type() != anyenc.TypeObject {
				return fmt.Errorf("%w: multi-field %s requires an object payload", ErrInvalidPath, op.Type)
			}
			obj, _ := op.Payload.Object()
			var firstErr error
			obj.Visit(func(k []byte, _ *anyenc.Value) {
				if firstErr != nil {
					return
				}
				segments := strings.Split(string(k), ".")
				if err := validatePath(segments); err != nil {
					firstErr = fmt.Errorf("%w: key %q: %s", ErrInvalidPath, string(k), err)
				}
			})
			return firstErr
		}
		return validatePath(op.Path)
	case OpAddToSet, OpPull, OpInc, OpIncGated:
		return validatePath(op.Path)
	default:
		return fmt.Errorf("%w: %q", ErrUnknownOpType, op.Type)
	}
}

// validatePath enforces structural and reservation rules for a single op
// target path:
//
//   - Path must be non-empty.
//   - No element may be empty ("a..b" style).
//   - No element may contain "." (would silently shadow the dotted-path
//     parsing used by the multi-field form and mongo convention).
//   - No element may be "*" — it is the `_ver` defaultKey: a field named
//     `*` would collide with the per-level default-version entry and
//     corrupt gating for its whole sibling set.
//   - The first element must not be `id` (immutable) or start with `_`
//     (reserved for protocol-owned fields: `_ver`, `_deletedAt`, and any
//     future system field).
func validatePath(path []string) error {
	if len(path) == 0 {
		return fmt.Errorf("%w: path is empty", ErrInvalidPath)
	}
	for i, elem := range path {
		if elem == "" {
			return fmt.Errorf("%w: path element %d is empty", ErrInvalidPath, i)
		}
		if strings.ContainsRune(elem, '.') {
			return fmt.Errorf("%w: path element %d %q contains '.'", ErrInvalidPath, i, elem)
		}
		if elem == "*" {
			return fmt.Errorf("%w: path element %d is %q (reserved for version-map defaults)", ErrInvalidPath, i, elem)
		}
	}
	top := path[0]
	if top == IdField {
		return fmt.Errorf("%w: %q is immutable", ErrInvalidPath, top)
	}
	if strings.HasPrefix(top, "_") {
		return fmt.Errorf("%w: top-level field %q is reserved (underscore prefix is protocol-owned)", ErrInvalidPath, top)
	}
	return nil
}
