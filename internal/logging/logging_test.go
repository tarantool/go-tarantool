package logging_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/tarantool/go-tarantool/v3/internal/logging"
)

// The keys are a part of the public API through the constants of the
// packages that refer to them: a change breaks log filters of users.
func TestKeysAreStable(t *testing.T) {
	assert.Equal(t, "error", logging.KeyError)
	assert.Equal(t, "address", logging.KeyAddress)
	assert.Equal(t, "instance", logging.KeyInstance)
}
