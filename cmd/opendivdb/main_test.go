package main

import (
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
}
