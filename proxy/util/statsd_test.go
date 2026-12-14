package util

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStatsdWithTagsKeepsANilClientNil(t *testing.T) {
	// the proxy started with -statsd off and an Atlas URI with label= used to panic here
	c, err := StatsdWithTags(nil, []string{"cluster:cluster-1"})
	assert.NoError(t, err)
	assert.Nil(t, c)
}
