package pool

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parseStatus reads box.status (is_ro) and box.info (ro) answers; the
// latter is the only way to get a role from Tarantool before 2.10.
func TestParseStatus(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		field   string
		role    Role
		wantErr error
	}{
		{"box.status master", map[string]any{"status": "running", "is_ro": false}, "is_ro",
			RoleMaster, nil},
		{"box.status replica", map[any]any{"status": "running", "is_ro": true}, "is_ro",
			RoleReplica, nil},
		{"box.info master", map[any]any{"status": "running", "ro": false}, "ro",
			RoleMaster, nil},
		{"box.info replica", map[string]any{"status": "running", "ro": true}, "ro",
			RoleReplica, nil},
		{"orphan", map[string]any{"status": "orphan", "ro": true}, "ro",
			RoleUnknown, errInstanceNotRunning},
		{"no status", map[string]any{"ro": true}, "ro",
			RoleUnknown, errIncorrectStatusResponse},
		{"no ro field", map[string]any{"status": "running"}, "ro",
			RoleUnknown, errIncorrectStatusResponse},
		{"not a map", []any{"running"}, "ro",
			RoleUnknown, errIncorrectStatusResponse},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			role, err := parseStatus(tc.value, tc.field)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.role, role)
		})
	}
}
