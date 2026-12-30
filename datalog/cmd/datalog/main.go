package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"

	flag "github.com/spf13/pflag"
)

var (
	configPath  = flag.StringP("config", "c", "", "path to a JSON or YAML jsonfacts or parquetedb config file")
	dataDir     = flag.StringP("data-dir", "d", "", "directory or .zip archive containing data files (defaults to config file's directory)")
	showVersion = flag.BoolP("version", "V", false, "print version and exit")
	cpuProfile  = flag.String("cpuprofile", "", "write CPU profile to file")
	memProfile  = flag.String("memprofile", "", "write memory profile to file")
)

func main() {
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage:\n")
		fmt.Fprintf(os.Stderr, "  datalog [flags] [file.dl ...]\n")
		fmt.Fprintf(os.Stderr, "  datalog <subcommand> [flags]\n\n")
		fmt.Fprintf(os.Stderr, "Subcommands:\n")
		fmt.Fprintf(os.Stderr, "  fmt     Format Datalog source files in canonical style\n")
		fmt.Fprintf(os.Stderr, "  mcp     Run an MCP server over stdio\n")
		fmt.Fprintf(os.Stderr, "  serve   Run the web workbench and HTTP MCP server\n")
		fmt.Fprintf(os.Stderr, "  rules   Import or export rules/ directory stores\n\n")
		fmt.Fprintf(os.Stderr, "Flags:\n")
		flag.PrintDefaults()
	}
	if len(os.Args) > 1 && os.Args[1] == "fmt" {
		runFmt(os.Args[2:])
		return
	}
	// datalog mcp dispatches to the MCP server before pflag.Parse touches
	// any global state: mcp owns its own flag.FlagSet (see runMCP) so that
	// registering its flags never interferes with bare mode's pflag
	// registrations above, and vice versa. Checking os.Args directly (not
	// flag.Args() after Parse) is required for that separation to hold.
	if len(os.Args) > 1 && os.Args[1] == "mcp" {
		runMCP(os.Args[2:])
		return
	}

	// datalog serve dispatches to the web workbench the same way; see
	// runServe.
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		runServe(os.Args[2:])
		return
	}

	// datalog rules dispatches to the Import/Export CLI over the rules/
	// directory store (rulestore.go, doc/features/workbench-v2.md design
	// decision 4); see runRules.
	if len(os.Args) > 1 && os.Args[1] == "rules" {
		runRules(os.Args[2:])
		return
	}

	flag.Parse()

	if *showVersion {
		fmt.Printf("datalog %s\n", appVersion())
		return
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			log.Fatal(err)
		}
		defer pprof.StopCPUProfile()
	}

	r := newREPL()
	defer r.close()

	if *configPath != "" {
		dir := *dataDir
		if dir == "" {
			dir = filepath.Dir(*configPath)
		}
		r.setDataSource(*configPath, dir)
		if err := r.loadData(); err != nil {
			log.Fatal(err)
		}
	}

	for _, path := range flag.Args() {
		if err := r.loadFile(path); err != nil {
			log.Fatalf("%s: %v", path, err)
		}
		fmt.Fprintf(os.Stderr, "Loaded %s\n", path)
	}

	if err := r.run(); err != nil {
		log.Fatal(err)
	}

	if *memProfile != "" {
		f, err := os.Create(*memProfile)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		runtime.GC()
		if err := pprof.WriteHeapProfile(f); err != nil {
			log.Fatal(err)
		}
	}
}
