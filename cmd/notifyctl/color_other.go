//go:build !windows

package main

import "os"

// enableANSI: Unix terminals understand ANSI escapes as they are.
func enableANSI(*os.File) bool { return true }
