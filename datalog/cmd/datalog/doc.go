// Command datalog is a CLI, interactive REPL, MCP server, and local web
// workbench for the swdunlop.dev/pkg/datalog engine.
//
// Modes:
//
//   - datalog [-c config.yaml] [-d data] [rules.dl ...]  — interactive REPL / pipe mode
//   - datalog fmt [-l] [-d] [-w] [-check] [path ...]     — canonical source formatter
//   - datalog mcp -d data [-c config.yaml] [--rules dir] — stdio MCP server (or --proxy)
//   - datalog serve -d data [-c config.yaml] [--rules dir] — local web workbench + /mcp
//   - datalog rules import|export — convert between monolithic .dl files and rules/ stores
package main
