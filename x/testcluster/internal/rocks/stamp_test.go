package rocks

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const pinnedManifest = `# A comment.
manifest_version = "0.1"

[package]
name = "app" # A comment with [components.app].
authors = [
    "Somebody <a@example.com>", # One more.
    'path = "x"'
]
include = []
generate_version_lua = false

[platform]
tarantool = ">=3.0.0"
tt = ">=3.0.0"
registries = ["https://example.com/a", "../rocks",]

  [ dependencies ]
crud = "1.5.0"
"vshard" = '*'
queue = { version = ">=1.0.0", registry = "https://example.com" }
expirationd = {source = "registry", version = "*"}
# [components.app]
# path = "."

[dev_dependencies]
luatest = "*"`

func TestIsPinned(t *testing.T) {
	t.Parallel()

	require.True(t, isPinned([]byte(pinnedManifest)))
	require.True(t, isPinned([]byte(pinnedManifest+"\n")))
	require.True(t, isPinned([]byte(strings.ReplaceAll(pinnedManifest, "\n", "\r\n"))))
}

func TestIsPinned_unsure(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"component":          "[components.app]\npath = \".\"",
		"quoted component":   "[\"components\".app]\npath = \".\"",
		"hook":               "[hooks.pre_build]\nbackend = \"shell\"",
		"product":            "[products.default]\ncomponents = []",
		"path dependency":    "[dependencies]\nlib = { source = \"path\", path = \"../lib\" }",
		"path only":          "[dependencies]\nlib = { path = \"../lib\" }",
		"escaped path":       "[dependencies]\nlib = { \"p\\u0061th\" = \"../lib\" }",
		"escaped source":     "[dependencies]\nlib = { version = \"1\", source = \"p\\u0061th\" }",
		"dotted key":         "[dependencies]\nlib.path = \"../lib\"",
		"dependency table":   "[dependencies.lib]\npath = \"../lib\"",
		"unknown table":      "[something]\nname = \"x\"",
		"unknown key":        "[package]\nsomething = \"x\"",
		"multiline string":   "[package]\ndescription = \"\"\"\n[components.app]\n\"\"\"",
		"top level":          "components.app.path = \".\"",
		"top level table":    "components = { app = { path = \".\" } }",
		"not closed comment": "[dependencies]\na = \"1\" # b\r[components.app]\npath = \".\"",
		"not a manifest":     "hello",
	}

	for name, manifest := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.False(t, isPinned([]byte("manifest_version = \"0.1\"\n"+manifest+"\n")))
		})
	}
}

func TestTail(t *testing.T) {
	t.Parallel()

	var out tail
	_, _ = out.Write([]byte(" text\n"))
	require.Equal(t, "text", out.String())

	for range 3 {
		n, err := out.Write([]byte(strings.Repeat("a", maxOutput)))
		require.NoError(t, err)
		require.Equal(t, maxOutput, n)
	}
	_, _ = out.Write([]byte("end"))
	require.Equal(t, "..."+strings.Repeat("a", maxOutput-3)+"end", out.String())
}
