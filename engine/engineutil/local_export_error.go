package engineutil

import (
	"context"
	"fmt"

	"github.com/dagger/dagger/engine"
)

// LocalExportError is an infrastructure failure while sending an export to
// its client, not a program exit.
type LocalExportError struct {
	ClientID string
	Path     string
	Err      error
}

func (e *LocalExportError) Error() string {
	return fmt.Sprintf("LocalExportUnavailable: client %s, path %s: %v", e.ClientID, e.Path, e.Err)
}

func (e *LocalExportError) Unwrap() error { return e.Err }

func localExportError(ctx context.Context, path string, err error) error {
	exportError := &LocalExportError{Path: path, Err: err}
	if md, mdErr := engine.ClientMetadataFromContext(ctx); mdErr == nil {
		exportError.ClientID = md.ClientID
	}
	return exportError
}
