package engineutil

import (
	"testing"
	"time"
)

func SetExportStallTimeout(t *testing.T, timeout time.Duration) {
	previous := exportStallTimeout
	exportStallTimeout = timeout
	t.Cleanup(func() { exportStallTimeout = previous })
}
