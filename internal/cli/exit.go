package cli

import (
	"context"
	"errors"
)

// Exit codes of notifyctl.
const (
	ExitOK          = 0 // success; a followed notification ended delivered
	ExitFailed      = 1 // the API rejected the request, or it ended dead
	ExitUsage       = 2 // bad flags or arguments
	ExitUnreachable = 3 // a service could not be reached, or a wait ran out
)

// ExitFor maps an error from this package to an exit code: no answer or no
// time left is ExitUnreachable, anything else (an APIError, say) ExitFailed.
func ExitFor(err error) int {
	var unreachable *UnreachableError
	switch {
	case err == nil:
		return ExitOK
	case errors.As(err, &unreachable),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, context.Canceled):
		return ExitUnreachable
	}
	return ExitFailed
}
