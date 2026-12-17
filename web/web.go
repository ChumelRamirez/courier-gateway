// Package web embeds the demo browser client served at "/".
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static
var files embed.FS

// Handler serves the static client.
func Handler() http.Handler {
	sub, _ := fs.Sub(files, "static")
	return http.FileServerFS(sub)
}
