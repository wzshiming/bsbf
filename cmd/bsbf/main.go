package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/wzshiming/bsbf"
)

const usage = `usage: bsbf [flags] <command> <FILE> [args]

commands:
  sort   <FILE>                sort FILE in place by key
  get    <FILE> <key>          print the values of every line whose key is <key>
  range  <FILE> <begin> <end>  print every line with begin <= key < end;
                               an empty begin or end leaves that side open
  prefix <FILE> <prefix>       print every line whose key starts with <prefix>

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
	case "get", "prefix", "range":
		want := 3
		if command == "range" {
			want = 4
		}
		if len(args) != want {
			fs.Usage()
			return exitUsage
		}
		for _, key := range args[2:] {
			if *k != "" && strings.Contains(key, *k) {
				fmt.Fprintf(stderr, "bsbf: key must not contain the key separator %q\n", *k)
				return exitUsage
			}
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
	case "range", "prefix":
		w := bufio.NewWriter(stdout)
		found := false
		var werr error
		print := func(it *bsbf.Iterator) bool {
			found = true
			// Print the line as key, separator, value.
			w.Write(it.Key())
			if v := it.Value(); v != nil {
				w.WriteString(*k)
				w.Write(v)
			}
			_, werr = w.WriteString(*l)
			return werr == nil
		}
		var err error
		if command == "prefix" {
			err = bs.Prefix([]byte(args[2]), print)
		} else {
			err = bs.Range(bound(args[2]), bound(args[3]), print)
		}
		if err == nil {
			err = werr
		}
		if err == nil {
			err = w.Flush()
		}
		if err != nil {
			fmt.Fprintln(stderr, "bsbf:", err)
			return exitError
		}
		if !found {
			fmt.Fprintln(stderr, "bsbf: no matching lines")
			return exitNotFound
		}
	}
	return exitOK
}

// bound turns a range bound argument into a key, with an empty one open.
func bound(s string) []byte {
	if s == "" {
		return nil
	}
	return []byte(s)
}
