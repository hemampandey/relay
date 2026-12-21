// Package ui serves Relay's web dashboard: plain HTML, CSS and JavaScript,
// embedded into the API binary so it ships with every deploy and needs no
// separate web server or build step.
//
// The dashboard talks to the same /v1 API any other client uses, with an API
// key the user types in. It has no special access.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed static
var files embed.FS

// UI serves the dashboard page and its assets.
type UI struct {
	index  []byte
	assets http.Handler
}

// New loads the embedded files.
func New() *UI {
	static, err := fs.Sub(files, "static")
	if err != nil {
		panic(err) // the directory is embedded at compile time, so this can't happen
	}
	index, err := fs.ReadFile(static, "index.html")
	if err != nil {
		panic(err)
	}
	return &UI{index: index, assets: http.FileServerFS(static)}
}

// securityHeaders are sent with every dashboard response.
//
// The Content-Security-Policy only allows scripts, styles and requests from
// this same origin, and no inline scripts. So even if some job data ever
// contained HTML or <script>, the browser would refuse to run it. This
// matters because the page holds an API key.
func securityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; "+
		"img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
	h.Set("X-Content-Type-Options", "nosniff") // don't guess file types
	h.Set("Referrer-Policy", "no-referrer")    // don't leak URLs to other sites
	h.Set("Cache-Control", "no-cache")         // always check for a newer version after a deploy
}

// Index serves the dashboard page.
func (u *UI) Index(w http.ResponseWriter, _ *http.Request) {
	securityHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(u.index)
}

// Assets serves /assets/*. Directory paths get a 404 instead of a file list.
func (u *UI) Assets(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/") {
		http.NotFound(w, r)
		return
	}
	securityHeaders(w)
	u.assets.ServeHTTP(w, r)
}
