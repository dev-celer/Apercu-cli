package format

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCountPretty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "999", CountPretty(999))
	assert.Equal(t, "1.5K", CountPretty(1500))
	assert.Equal(t, "48.2M", CountPretty(48_200_000))
	assert.Equal(t, "-2.1M", CountPretty(-2_100_000))
}
