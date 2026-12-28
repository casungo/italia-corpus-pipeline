package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	topJSON := false
	i := 0
	for i < len(args) {
		arg := args[i]
		if arg == "-h" || arg == "--help" {
			printUsage(stdout)
			return 0
		}
		if arg == "--json" || arg == "-json" {
			topJSON = true
			i++
			continue
		}
		if strings.HasPrefix(arg, "--json=") || strings.HasPrefix(arg, "-json=") {
			val := arg[strings.IndexByte(arg, '=')+1:]
			switch val {
			case "true", "1":
				topJSON = true
			case "false", "0":
				topJSON = false
			default:
				fmt.Fprintf(stderr, "invalid boolean value %q for --json\n", val)
				return 2
			}
			i++
			continue
		}
		if strings.HasPrefix(arg, "-") {
			fmt.Fprintf(stderr, "unknown flag: %s\n", arg)
			return 2
		}
		break
	}

	if i >= len(args) {
		printUsage(stderr)
		return 2
	}

	cmd := args[i]
	subArgs := args[i+1:]

	var (
		code int
		err  error
	)
	switch cmd {
	case "get":
		code, err = dispatchGet(subArgs, topJSON, stdout, stderr)
	case "search":
		code, err = dispatchSearch(subArgs, topJSON, stdout, stderr)
	case "verify":
		code, err = dispatchVerify(subArgs, stdout, stderr)
	case "help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command: %s\n", cmd)
		return 2
	}

	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(stderr, err)
		if code == 0 {
			return 2
		}
		return code
	}
	return code
}

func dispatchGet(args []string, topJSON bool, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var opts getOptions
	fs.StringVar(&opts.urn, "urn", "", "document URN (required)")
	fs.StringVar(&opts.article, "article", "", "stable article anchor, for example art-575")
	fs.StringVar(&opts.vigenteAl, "vigente-al", "", "return the article only if valid on YYYY-MM-DD")
	fs.StringVar(&opts.database, "database", "corpus.sqlite", "path to corpus.sqlite")
	fs.BoolVar(&opts.asJSON, "json", false, "machine-readable output")
	fs.Usage = func() {
		fmt.Fprintln(stdout, "Usage: italia-corpus get --urn <urn> [--article <anchor>] [--vigente-al YYYY-MM-DD] [--database <path>] [--json]")
		fs.SetOutput(stdout)
		fs.PrintDefaults()
	}

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return 2, err
	}
	if len(pos) > 0 {
		return 2, fmt.Errorf("unexpected positional arguments: %s", strings.Join(pos, " "))
	}
	if opts.urn == "" {
		return 2, errors.New("--urn is required")
	}
	opts.asJSON = opts.asJSON || topJSON
	return runGet(opts, stdout)
}

func dispatchSearch(args []string, topJSON bool, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("search", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var opts searchOptions
	fs.StringVar(&opts.vigenteAl, "vigente-al", "", "filter articles valid on YYYY-MM-DD")
	fs.IntVar(&opts.limit, "limit", 20, "maximum number of results")
	fs.StringVar(&opts.database, "database", "corpus.sqlite", "path to corpus.sqlite")
	fs.BoolVar(&opts.asJSON, "json", false, "machine-readable output")
	fs.Usage = func() {
		fmt.Fprintln(stdout, "Usage: italia-corpus search <query> [--vigente-al YYYY-MM-DD] [--limit N] [--database <path>] [--json]")
		fs.SetOutput(stdout)
		fs.PrintDefaults()
	}

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return 2, err
	}
	if len(pos) == 0 {
		return 2, errors.New("search query is required")
	}
	if len(pos) > 1 {
		return 2, fmt.Errorf("unexpected positional arguments: %s", strings.Join(pos[1:], " "))
	}
	opts.query = pos[0]
	opts.asJSON = opts.asJSON || topJSON
	return runSearch(opts, stdout)
}

func dispatchVerify(args []string, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ignoredJSON bool
	fs.BoolVar(&ignoredJSON, "json", false, "machine-readable output (always enabled for verify)")
	fs.Usage = func() {
		fmt.Fprintln(stdout, "Usage: italia-corpus verify [directory]")
		fs.SetOutput(stdout)
		fs.PrintDefaults()
	}

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return 2, err
	}
	if len(pos) > 1 {
		return 2, fmt.Errorf("unexpected positional arguments: %s", strings.Join(pos[1:], " "))
	}
	dir := "."
	if len(pos) == 1 {
		dir = pos[0]
	}
	return runVerify(dir, stdout)
}

// parseFlagsInterleaved parses flags even when positional arguments precede them.
func parseFlagsInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var positionals []string
	for len(args) > 0 {
		if args[0] == "--" {
			positionals = append(positionals, args[1:]...)
			break
		}
		if !strings.HasPrefix(args[0], "-") || args[0] == "-" {
			positionals = append(positionals, args[0])
			args = args[1:]
			continue
		}
		dashDash := -1
		for i, a := range args {
			if a == "--" {
				dashDash = i
				break
			}
		}
		chunk := args
		var afterDashDash []string
		if dashDash >= 0 {
			chunk = args[:dashDash]
			afterDashDash = args[dashDash+1:]
		}
		if err := fs.Parse(chunk); err != nil {
			return nil, err
		}
		rem := fs.Args()
		if dashDash >= 0 {
			if len(rem) > 0 {
				positionals = append(positionals, rem[0])
				next := make([]string, 0, len(rem)-1+1+len(afterDashDash))
				next = append(next, rem[1:]...)
				next = append(next, "--")
				next = append(next, afterDashDash...)
				args = next
			} else {
				positionals = append(positionals, afterDashDash...)
				break
			}
		} else {
			args = rem
		}
	}
	return positionals, nil
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: italia-corpus [--json] <command> [options]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Commands:")
	fmt.Fprintln(w, "  get     --urn <urn> [--article <anchor>] [--vigente-al YYYY-MM-DD] [--database <path>] [--json]")
	fmt.Fprintln(w, "  search  <query> [--vigente-al YYYY-MM-DD] [--limit N] [--database <path>] [--json]")
	fmt.Fprintln(w, "  verify  [directory]")
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
