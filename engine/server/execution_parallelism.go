package server

import (
	"github.com/dagger/dagger/engine/engineutil"
)

// The existing OCI setting owns one no-child execution bound shared by every
// session through the shallow-copied engineutil.Opts. Zero remains unlimited.
// The executor excludes services and commands that retain Dagger API access.
func newExecutionParallelism(maxParallelism int) (*engineutil.ExecutionAdmission, error) {
	return engineutil.NewExecutionAdmission(maxParallelism)
}
