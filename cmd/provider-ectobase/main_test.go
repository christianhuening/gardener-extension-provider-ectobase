// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"
)

func TestRejectInvalidModeAndMissingSettings(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{{[]string{"--mode=unsupported"}, "mode"}, {[]string{"--mode=nodes"}, "network"}, {nil, "image"}} {
		if err := run(t.Context(), test.args); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("want %s in %v", test.want, err)
		}
	}
}
