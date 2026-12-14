// Package web holds the dashboard, built into the binary.
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static
var files embed.FS

// Handler serves the dashboard.
func Handler() http.Handler {
	sub, _ := fs.Sub(files, "static")
	return http.FileServer(http.FS(sub))
}
