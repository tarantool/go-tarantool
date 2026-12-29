package rocks

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrepare_oldTarantool(t *testing.T) {
	t.Parallel()

	for _, version := range []string{
		"Tarantool 1.10.15-0-g1", "Tarantool 2.11.5-0-g1", "Tarantool Enterprise 2.11.5-0-g1",
	} {
		dir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(dir, ".rocks", "share"), 0o755))
		params := Params{Dir: dir, Version: version}

		_, err := prepare(t.Context(), params, environment{})
		require.ErrorContains(t, err, "need Tarantool 3.0 or newer")
		require.ErrorContains(t, err, "TNT_TEST_TT=off")

		_, err = prepare(t.Context(), params, environment{mode: modeOff})
		require.NoError(t, err)
	}
}
