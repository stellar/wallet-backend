package datamigrations

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var namePattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}-[a-z0-9]+(-[a-z0-9]+)*$`)

// Names carry the day the migration was added, and All lists them in that order, so a
// name sorts with the migrations added before it.
func TestAll_NamesAreDatedAndAscending(t *testing.T) {
	require.NotEmpty(t, All)
	for i, m := range All {
		assert.Regexp(t, namePattern, m.Name(), "migration %d", i)
		if i > 0 {
			assert.Less(t, All[i-1].Name(), m.Name(), "All is in strictly ascending order by name")
		}
	}
}
