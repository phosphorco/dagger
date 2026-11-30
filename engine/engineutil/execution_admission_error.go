package engineutil

import "fmt"

// ExecutionAdmissionError is an infrastructure failure, not a program exit.
type ExecutionAdmissionError struct {
	ExecutionID string
	SessionID   string
	AllowanceMs int
	Cause       string
	Err         error
}

func (e *ExecutionAdmissionError) Error() string {
	cause := e.Cause
	if cause == "" {
		cause = "ShortExecutionUnavailable"
	}
	return fmt.Sprintf("%s: execution %s, session %s, allowance %dms: %v", cause, e.ExecutionID, e.SessionID, e.AllowanceMs, e.Err)
}

func (e *ExecutionAdmissionError) Unwrap() error { return e.Err }
