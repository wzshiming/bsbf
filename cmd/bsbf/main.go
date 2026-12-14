package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/wzshiming/bsbf"
)

const usage = `usage: bsbf [flags] <command> <FILE> [key]

commands:
  sort <FILE>        sort FILE in place by key
  get  <FILE> <key>  print the values of every line whose key is <key>

flags:
`

// Exit codes.
const (
	exitOK       = 0
	exitError    = 1
	exitUsage    = 2
	exitNotFound = 3
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bsbf", flag.ContinueOnError)
	fs.SetOutput(stderr)
	k := fs.String("k", " ", "key separator")
	l := fs.String("l", "\n", "line separator")
	s := fs.Int("s", 1<<18, "number of lines per sort chunk")
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return exitOK
		}
		return exitUsage
	}

	args = fs.Args()
	if len(args) < 2 {
		fs.Usage()
		return exitUsage
	}
	command, file := args[0], args[1]

	switch command {
	case "sort":
		if len(args) != 2 {
			fs.Usage()
			return exitUsage
		}
	case "get":
		if len(args) != 3 {
			fs.Usage()
			return exitUsage
		}
		if *k != "" && strings.Contains(args[2], *k) {
			fmt.Fprintf(stderr, "bsbf: key must not contain the key separator %q\n", *k)
			return exitUsage
		}
	default:
		fmt.Fprintf(stderr, "bsbf: unknown command %q\n", command)
		fs.Usage()
		return exitUsage
	}

	bs := bsbf.NewBSBF(
		bsbf.WithPath(file),
		bsbf.WithLineSep([]byte(*l)),
		bsbf.WithKeySepFunc(bsbf.KeySeparator([]byte(*k))),
	)
	defer bs.Close()

	switch command {
	case "sort":
		if err := bs.Sort(*s); err != nil {
			fmt.Fprintln(stderr, "bsbf:", err)
			return exitError
		}
	case "get":
		key := []byte(args[2])
		iter, ok, err := bs.Search(key)
		if err != nil {
			fmt.Fprintln(stderr, "bsbf:", err)
			return exitError
		}
		if !ok {
			fmt.Fprintf(stderr, "bsbf: key %q not found\n", key)
			return exitNotFound
		}
		// Print every line with this key, one value per line.
		for ; ok && string(iter.Key()) == string(key); iter, ok = iter.Next() {
			stdout.Write(iter.Value())
			io.WriteString(stdout, "\n")
		}
	}
	return exitOK
}
