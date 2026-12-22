package cmd

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReceiverRequestLimitFlagDefaults(t *testing.T) {
	// given / when / then
	assert.Equal(t, "receiver-max-hits-per-request", receiverMaxHitsPerRequestFlag.Name)
	assert.Equal(t, 2000, receiverMaxHitsPerRequestFlag.Value)
	assert.Equal(t, "receiver-max-request-kbytes", receiverMaxRequestKbytesFlag.Name)
	assert.Equal(t, 8192, receiverMaxRequestKbytesFlag.Value)
}
