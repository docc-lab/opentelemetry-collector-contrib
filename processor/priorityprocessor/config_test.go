// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package priorityprocessor

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap/confmaptest"
)

func TestBlueprintCollectorConfig(t *testing.T) {
	// Blueprint copies this file into SockShop and Social Network deployments.
	// Decode the real sample strictly so removed fields cannot break startup.
	cm, err := confmaptest.LoadConf(filepath.Join("..", "..", "test-config-bridges.yaml"))
	require.NoError(t, err)
	priority, err := cm.Sub("processors::priority")
	require.NoError(t, err)
	require.NotEmpty(t, priority.ToStringMap())
	config := NewFactory().CreateDefaultConfig().(*Config)
	require.NoError(t, priority.Unmarshal(config))
	require.NoError(t, config.Validate())
}
