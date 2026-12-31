package main

import (
	"io"
	"strings"
	"testing"
)

func TestVersion(t *testing.T) {
	var output strings.Builder
	if err := run([]string{"version"}, &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != "development\n" {
		t.Errorf("version printed %q", output.String())
	}
}

func TestWrongCommand(t *testing.T) {
	for _, arguments := range [][]string{nil, {"start"}, {"version", "now"}} {
		var output strings.Builder
		err := run(arguments, &output)
		if err == nil || !strings.Contains(err.Error(), "opendivdb version") {
			t.Errorf("%q returned %v, which does not say what the commands are", arguments, err)
		}
		if output.Len() > 0 {
			t.Errorf("%q printed %q", arguments, output.String())
		}
	}
	for _, command := range []string{"start", "backup", "promote"} {
		checkError(t, run([]string{command, "--config", "a.yml"}, io.Discard), "this command does not exist")
	}
}

func TestUsage(t *testing.T) {
	for _, arguments := range [][]string{{"help"}, {"--help"}, {"-h"}, {"serve", "--help"}, {"rebuild-list", "--config", "x", "-help"}, {"delete-collection", "-h"}} {
		var output strings.Builder
		if err := run(arguments, &output); err != nil {
			t.Errorf("%q returned %v", arguments, err)
		}
		for _, command := range []string{"serve", "rebuild-list", "collections", "delete-collection", "restore-collection", "version"} {
			if !strings.Contains(output.String(), "opendivdb "+command) {
				t.Errorf("%q does not explain %s: %s", arguments, command, output.String())
			}
		}
	}
	for _, word := range []string{"backup", "promote"} {
		if strings.Contains(usage, word) {
			t.Errorf("the usage has the word %q", word)
		}
	}
}

func TestWrongArguments(t *testing.T) {
	const secret = "hunter2"
	for _, wrong := range []struct {
		arguments []string
		wanted    string
	}{
		{nil, "command"},
		{[]string{secret}, "command"},
		{[]string{"serve"}, "--config"},
		{[]string{"rebuild-list"}, "--config"},
		{[]string{"rebuild-list", "--config"}, "--config"},
		{[]string{"serve", "--config", ""}, "--config"},
		{[]string{"serve", "--config", "a.yml", secret}, "--config"},
		{[]string{"serve", secret}, "--config"},
		{[]string{"serve", "--config", "a.yml", "--password", secret}, "--config"},
		{[]string{"serve", "--=" + secret}, "--config"},
		{[]string{"rebuild-list", "--config", "a.yml", secret}, "--config"},
		{[]string{"collections", "--config", "a.yml", secret}, "--config"},
		{[]string{"delete-collection", "--config", "a.yml"}, "NAME"},
		{[]string{"delete-collection", secret, "--config", "a.yml"}, "NAME"},
		{[]string{"restore-collection", "--config", "a.yml", "Fruits", secret}, "NAME"},
		{[]string{"version", "--config", "a.yml"}, "version"},
	} {
		var output strings.Builder
		err := run(wrong.arguments, &output)
		checkError(t, err, wrong.wanted, "opendivdb serve ")
		checkNotShown(t, err, secret)
		if output.Len() > 0 {
			t.Errorf("%q printed %q", wrong.arguments, output.String())
		}
	}
	for _, command := range []string{"serve", "rebuild-list", "collections"} {
		checkError(t, run([]string{command, "--config", "missing.yml"}, io.Discard), "missing.yml")
	}
	for _, command := range []string{"delete-collection", "restore-collection"} {
		checkError(t, run([]string{command, "--config", "missing.yml", "Fruits"}, io.Discard), "missing.yml")
		checkError(t, run([]string{command, "--config", "missing.yml", "--", "-Fruits"}, io.Discard), "missing.yml")
	}
}

func TestExitCodes(t *testing.T) {
	t.Parallel()
	version := start(t, "version")
	version.expectEnd(0)
	if version.String() != testVersion+"\n" {
		t.Errorf("version printed %q", version)
	}
	start(t, "serve", "--help").expectEnd(0)
	wrong := start(t, "serve")
	wrong.expectEnd(1)
	wrong.waitFor("opendivdb: ", "--config")
}
