package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestCLI(t *testing.T) {
	p := filepath.Join(t.TempDir(), "data.txt")
	err := os.WriteFile(p, []byte("b 2\na 1\nb 3\nc 4"), 0644)
	if err != nil {
		t.Fatal(err)
	}

	if code, _, stderr := runCLI("sort", p); code != exitOK {
		t.Fatalf("sort: code %d, stderr %q", code, stderr)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "a 1\nb 2\nb 3\nc 4\n" {
		t.Fatalf("sorted = %q", got)
	}

	if code, stdout, _ := runCLI("get", p, "a"); code != exitOK || stdout != "1\n" {
		t.Fatalf("get a: code %d, stdout %q", code, stdout)
	}
	if code, stdout, _ := runCLI("get", p, "b"); code != exitOK || stdout != "2\n3\n" {
		t.Fatalf("get b: code %d, stdout %q", code, stdout)
	}
	if code, stdout, stderr := runCLI("get", p, "z"); code != exitNotFound || stdout != "" || !strings.Contains(stderr, "not found") {
		t.Fatalf("get z: code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if code, _, _ := runCLI("-k", ":", "get", p, "a"); code != exitNotFound {
		t.Fatalf("get with other separator: code %d", code)
	}

	for _, tt := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"range", p, "b", "c"}, exitOK, "b 2\nb 3\n"},
		{[]string{"range", p, "", "b"}, exitOK, "a 1\n"},
		{[]string{"range", p, "b", ""}, exitOK, "b 2\nb 3\nc 4\n"},
		{[]string{"range", p, "", ""}, exitOK, "a 1\nb 2\nb 3\nc 4\n"},
		{[]string{"range", p, "x", "z"}, exitNotFound, ""},
		{[]string{"prefix", p, "b"}, exitOK, "b 2\nb 3\n"},
		{[]string{"prefix", p, ""}, exitOK, "a 1\nb 2\nb 3\nc 4\n"},
		{[]string{"prefix", p, "z"}, exitNotFound, ""},
	} {
		if code, stdout, stderr := runCLI(tt.args...); code != tt.code || stdout != tt.out {
			t.Errorf("%q: code %d, stdout %q, stderr %q; want %d %q", tt.args, code, stdout, stderr, tt.code, tt.out)
		}
	}
}

// TestCLIPrefixLengthFirst checks prefix under the default order, where
// keys with the prefix are not contiguous.
func TestCLIPrefixLengthFirst(t *testing.T) {
	p := filepath.Join(t.TempDir(), "data.txt")
	if err := os.WriteFile(p, []byte("9 a\n12 b\n99 c\n120 d\n130 e\n1200 f\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr := runCLI("prefix", p, "12"); code != exitOK || stdout != "12 b\n120 d\n1200 f\n" {
		t.Fatalf("code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

func TestCLIUsage(t *testing.T) {
	p := filepath.Join(t.TempDir(), "data.txt")
	for _, args := range [][]string{
		{},
		{"sort"},
		{"sort", p, "extra"},
		{"get", p},
		{"get", p, "a b"},
		{"range", p, "a"},
		{"range", p, "a", "b", "c"},
		{"prefix", p},
		{"prefix", p, "a b"},
		{"bogus", p},
		{"-nope"},
	} {
		code, stdout, stderr := runCLI(args...)
		if code != exitUsage || stdout != "" || stderr == "" {
			t.Errorf("%q: code %d, stdout %q, stderr %q", args, code, stdout, stderr)
		}
	}
	if code, _, stderr := runCLI("-h"); code != exitOK || !strings.Contains(stderr, "usage: bsbf") {
		t.Errorf("-h: code %d, stderr %q", code, stderr)
	}
}

func TestCLIMissingFile(t *testing.T) {
	code, _, stderr := runCLI("get", filepath.Join(t.TempDir(), "missing"), "a")
	if code != exitError || stderr == "" {
		t.Fatalf("code %d, stderr %q", code, stderr)
	}
}
