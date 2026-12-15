package migrations

import "embed"

// FS embeds all Goose SQL migration files directly into the cmd/migrate binary.
//
//go:embed *.sql
var FS embed.FS
