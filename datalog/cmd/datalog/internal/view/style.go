package view

import _ "embed"

// OatCSS is vendored oat@0.6.1 CSS, served at /oat.css so the workbench works
// offline without third-party CDN requests.
//
//go:embed oat.css
var OatCSS []byte

// WorkbenchCSS is the workbench's own chrome layer — layout, pane cards,
// editor sizing — served at /workbench.css and linked after oat.css.
//
//go:embed workbench.css
var WorkbenchCSS []byte

// DatastarJS is vendored datastar@v1.0.1, served at /datastar.js so the
// workbench works offline on air-gapped workstations with no CDN dependency.
//
//go:embed datastar.js
var DatastarJS []byte

// WorkbenchJS is the small vanilla-JS helper bundle (transcript auto-scroll,
// SSE disconnect badge, keyboard/composer ergonomics), served at /workbench.js.
//
//go:embed workbench.js
var WorkbenchJS []byte
