package rocks

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"runtime"
	"strings"
)

// stampFormat is increased when the meaning of a stamp changes.
const stampFormat = 1

// reasonSources is the reason of a build for a manifest that is not pinned.
const reasonSources = "the manifest may refer to local sources, they are built every time"

// stamp describes what .rocks was built from.
type stamp struct {
	Format int `json:"format"`
	// Manifest and Lock are hashes of the files.
	Manifest string `json:"manifest"`
	Lock     string `json:"lock"`
	// Tree is a hash of the list of installed rocks. It changes if somebody
	// calls tt or deletes the rocks by hand.
	Tree      string `json:"tree"`
	Tarantool string `json:"tarantool"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	// TT is the version of tt. It is only a note and is not compared.
	TT string `json:"tt"`
}

// check compares .rocks with the manifest. It returns the expected stamp and
// the reason to build .rocks, which is empty if it is up to date.
func (a *app) check() (stamp, string, error) {
	manifest, err := os.ReadFile(a.file(manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return stamp{}, "", fmt.Errorf("%s has no %s, it is not a tt package: %w",
			a.Dir, manifestName, err)
	} else if err != nil {
		return stamp{}, "", err
	}
	lock, err := os.ReadFile(a.file(lockName))
	if errors.Is(err, fs.ErrNotExist) {
		return stamp{}, "", fmt.Errorf("%s has no %s, run %q and commit the file: %w",
			a.Dir, lockName, a.command("resolve"), err)
	} else if err != nil {
		return stamp{}, "", err
	}
	tree, err := a.hashTree()
	if err != nil {
		return stamp{}, "", err
	}

	expected := stamp{
		Format:    stampFormat,
		Manifest:  hash(manifest),
		Lock:      hash(lock),
		Tree:      tree,
		Tarantool: a.Version,
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
	}
	if !isPinned(manifest) {
		return expected, reasonSources, nil
	}

	data, err := os.ReadFile(a.file(stampName))
	if errors.Is(err, fs.ErrNotExist) {
		return expected, "it has no stamp of a finished build", nil
	} else if err != nil {
		return stamp{}, "", err
	}
	var actual stamp
	if err := json.Unmarshal(data, &actual); err != nil {
		return expected, "its stamp is broken", nil //nolint:nilerr // A build replaces it.
	}

	return expected, actual.diff(expected), nil
}

// diff returns a description of the first difference that matters.
func (s stamp) diff(expected stamp) string {
	switch {
	case s.Format != expected.Format:
		return "its stamp has another format"
	case s.Manifest != expected.Manifest:
		return manifestName + " has changed"
	case s.Lock != expected.Lock:
		return lockName + " has changed"
	case s.Tarantool != expected.Tarantool:
		return fmt.Sprintf("it was built for %q, not for %q", s.Tarantool, expected.Tarantool)
	case s.GOOS != expected.GOOS || s.GOARCH != expected.GOARCH:
		return fmt.Sprintf("it was built for %s/%s", s.GOOS, s.GOARCH)
	case s.Tree != expected.Tree:
		return "the installed rocks have changed"
	}

	return ""
}

// writeStamp saves the stamp of a finished build. The caller holds the lock.
func (a *app) writeStamp(s stamp) error {
	var err error
	if s.Tree, err = a.hashTree(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}

	// Other processes read the stamp without the lock, so it is replaced as a
	// whole.
	path := a.file(stampName)
	if err := os.WriteFile(path+".tmp", append(data, '\n'), filePerm); err != nil {
		return err
	}

	return os.Rename(path+".tmp", path)
}

// hashTree returns a hash of the list of installed rocks, or an empty string if
// nothing is installed.
func (a *app) hashTree() (string, error) {
	data, err := os.ReadFile(a.file(treeName))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}

	return hash(data), nil
}

func hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// pinnedRe matches a manifest that consists of the package description and of
// dependencies from a registry.
var pinnedRe = func() *regexp.Regexp {
	const (
		str = `(?:"[^"\\\r\n]*"|'[^'\r\n]*')`
		// The end of a line with a comment.
		eol = `[ \t]*(?:#[^\r\n]*)?(?:\r?\n|$)`
		// Spaces, line breaks and comments inside of an array.
		gap   = `(?:[ \t\r\n]|#[^\r\n]*\r?\n)*`
		array = `\[` + gap + `(?:` + str + gap + `,` + gap + `)*(?:` + str + gap + `)?\]`
		value = `(?:` + str + `|true|false|` + array + `)`
		eq    = `[ \t]*=[ \t]*`

		pair       = `(?:(?:version|registry)` + eq + str + `|source` + eq + `["']registry["'])`
		table      = `\{[ \t]*` + pair + `(?:[ \t]*,[ \t]*` + pair + `)*[ \t]*\}`
		dependency = `(?:[A-Za-z0-9_-]+|` + str + `)` + eq + `(?:` + str + `|` + table + `)`

		packageKeys = `(?:name|description|license|license_files|include|repository|authors|` +
			`generate_version_lua)`
		platformKeys = `(?:tarantool|tt|tcm|platforms|registries)`
	)

	lines := func(line string) string {
		return `(?:[ \t]*(?:` + line + `)?` + eol + `)*`
	}
	section := func(name, line string) string {
		return `[ \t]*\[[ \t]*` + name + `[ \t]*\]` + eol + lines(line)
	}

	return regexp.MustCompile(`^` + lines(`manifest_version`+eq+str) + `(?:` + strings.Join([]string{
		section(`package`, packageKeys+eq+value),
		section(`platform`, platformKeys+eq+value),
		section(`(?:dev_)?dependencies`, dependency),
	}, `|`) + `)*$`)
}()

// isPinned tells whether the manifest and the lock file define the content of
// .rocks. Components, hooks and path dependencies refer to local sources.
//
// There is no TOML parser among the dependencies of the module, so it accepts
// only a subset of the language: what tt itself writes and some more. Anything
// else, including keys and tables added in future versions of tt, is
// considered as not pinned. An error in this direction costs an extra build,
// in the opposite one it would hide changes in the sources.
func isPinned(manifest []byte) bool {
	return pinnedRe.Match(manifest)
}
