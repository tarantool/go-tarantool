package topology_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

func TestUUID(t *testing.T) {
	seen := map[string]bool{}

	for _, s := range []string{
		topology.InstanceUUID("a"), topology.InstanceUUID("b"),
		topology.ReplicasetUUID("a"), topology.ReplicasetUUID("b"),
	} {
		u, err := uuid.Parse(s)
		require.NoError(t, err)
		require.Equal(t, uuid.Version(5), u.Version())
		require.Equal(t, uuid.RFC4122, u.Variant())
		require.Equal(t, u.String(), s)
		require.False(t, seen[s])

		seen[s] = true
	}

	// The values must not depend on anything but the name.
	require.Equal(t, "12f77d1c-dbed-5ac7-9b4e-6a9f4dc79e8e", topology.InstanceUUID("a"))
	require.Equal(t, "2798d675-3770-5683-bd20-59a58a1a5b2e", topology.ReplicasetUUID("r"))
}
