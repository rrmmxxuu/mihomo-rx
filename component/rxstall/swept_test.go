package rxstall

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rx8k (closing while degraded, §20): a published snapshot that is not empty is handed to
// the swept function once readable, without the hub's lock (it may read and close);
// an empty one is not.
func TestRXStallHubSwept(t *testing.T) {
	defer SetSwept(nil)
	defer SetCloser(nil)
	defer Publish(nil)
	p := Pair{"m1", "fb"}
	w := map[Pair]*Waiting{p: {Targets: []string{"a.com"}, Conns: []Conn{{ID: "x", Target: "a.com", Down: 7}}}}
	Publish(w) // no swept function: nothing happens
	SetCloser(func(id string, down int64) bool { return id == "x" && down == 7 })
	var calls int
	var seen []string
	var closed int
	SetSwept(func(got map[Pair]*Waiting) {
		calls++
		assert.Equal(t, w, got)
		seen = Pending(p) // readable already, no deadlock
		closed, _ = CloseUnanswered(p)
	})
	Publish(nil)
	assert.Zero(t, calls, "an empty snapshot")
	Publish(w)
	require.Equal(t, 1, calls)
	assert.Equal(t, []string{"a.com"}, seen)
	assert.Equal(t, 1, closed)
	SetSwept(nil)
	Publish(w)
	assert.Equal(t, 1, calls)
}
