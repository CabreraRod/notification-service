// Package migrations embeds the SQL schema migrations so tests and binaries
// can apply them without depending on the working directory.
package migrations

import "embed"

// FS holds every *.sql migration file.
//
//go:embed *.sql
var FS embed.FS
