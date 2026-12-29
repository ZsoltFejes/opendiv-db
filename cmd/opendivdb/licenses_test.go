package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// licenceFile matches the files of a module that have to come with programs that contain it.
var licenceFile = regexp.MustCompile(`(?i)^(licen[cs]e|notice|patents|copying|copyright)`)

// goOutput returns what the go command prints when it builds for system.
func goOutput(t *testing.T, system string, arguments ...string) string {
	t.Helper()
	command := exec.Command("go", arguments...)
	command.Env = append(os.Environ(), "GOOS="+system, "CGO_ENABLED=0")
	command.Stderr = t.Output()
	content, err := command.Output()
	if err != nil {
		t.Fatalf("go %s: %v", strings.Join(arguments, " "), err)
	}
	return strings.TrimSpace(string(content))
}

// TestLicences checks that LICENSES.txt has the unchanged texts of everything that is in the program.
func TestLicences(t *testing.T) {
	content, err := os.ReadFile("LICENSES.txt")
	if err != nil {
		t.Fatal(err)
	}
	all := string(content)

	// The folders with the texts, by the name of what they are for.
	folders := map[string]string{"opendiv-db": filepath.Join("..", ".."), "Go": goOutput(t, "linux", "env", "GOROOT")}
	for _, system := range []string{"linux", "darwin"} {
		modules := goOutput(t, system, "list", "-deps", "-f", "{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Dir}}{{end}}{{end}}", ".")
		for line := range strings.Lines(modules) {
			if module, folder, found := strings.Cut(strings.TrimSpace(line), "\t"); found {
				folders[module] = folder
			}
		}
	}
	if len(folders) < 3 {
		t.Fatalf("found no modules, only %v", folders)
	}

	for name, folder := range folders {
		files, err := os.ReadDir(folder)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, file := range files {
			if file.IsDir() || !licenceFile.MatchString(file.Name()) {
				continue
			}
			found = true
			text, err := os.ReadFile(filepath.Join(folder, file.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(all, strings.TrimSpace(string(text))) {
				t.Errorf("LICENSES.txt does not have the text of %s of %s", file.Name(), name)
			}
		}
		if !found {
			t.Errorf("%s has no file with a licence in %s", name, folder)
		}
		if !strings.Contains(all, "\n"+name+"\n") {
			t.Errorf("LICENSES.txt has no heading %q", name)
		}
	}

	// A module can only link to this licence, but whoever passes the module on has to add the text.
	if strings.Contains(all, "apache.org/licenses/LICENSE-2.0") && !strings.Contains(all, "END OF TERMS AND CONDITIONS") {
		t.Error("LICENSES.txt does not have the whole text of the Apache License")
	}
}
