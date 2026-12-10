package main

import (
	"io"
	"os"
)

// colorTerminal reports whether w is a terminal that can show ANSI colours.
func colorTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	st, err := f.Stat()
	if err != nil || st.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	return enableANSI(f)
}
