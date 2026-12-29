package main

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const (
	// apacheHeading is for the whole Apache License. yaml.v3 only links to it, but whoever passes yaml.v3 on has to add the text.
	apacheHeading = "Apache License, for gopkg.in/yaml.v3"
	// apacheHash is the SHA-256 hash of that text without the line breaks around it.
	apacheHash = "43070e2d4e532684de521b885f385d0841030efa2b1a20bafb76133a5e1379c1"
)

var (
	// licenceFile matches the files of a module that have to come with programs that contain it.
	licenceFile = regexp.MustCompile(`(?i)^(licen[cs]e|notice|patents|copying|copyright)`)
	// licenceHeading matches a heading of LICENSES.txt.
	licenceHeading = regexp.MustCompile(`(?m)^={80}\n(.+)\n={80}$`)
	// goNotices has the files of Go in the program whose notice has to be kept and is not in the license of Go, with the first and
	// the last line of the notice.
	goNotices = map[string][2]string{
		"runtime/memmove_amd64.s": {"Derived from Inferno's", "THE SOFTWARE."},
		"math/log.go":             {"The original C code,", "is preserved."},
	}
)

// goOutput returns what the go command prints when it builds for a system and a processor.
func goOutput(t *testing.T, system, processor string, arguments ...string) string {
	t.Helper()
	command := exec.Command("go", arguments...)
	command.Env = append(os.Environ(), "GOOS="+system, "GOARCH="+processor, "CGO_ENABLED=0")
	command.Stderr = t.Output()
	content, err := command.Output()
	if err != nil {
		t.Fatalf("go %s: %v", strings.Join(arguments, " "), err)
	}
	return strings.TrimSpace(string(content))
}

func readText(t *testing.T, file string) string {
	t.Helper()
	content, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Trim(string(content), "\n")
}

// licencesIn returns the texts of all files with licenses in folder.
func licencesIn(t *testing.T, folder string) string {
	t.Helper()
	files, err := os.ReadDir(folder)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, file := range files {
		if !file.IsDir() && licenceFile.MatchString(file.Name()) {
			texts = append(texts, readText(t, filepath.Join(folder, file.Name())))
		}
	}
	if texts == nil {
		t.Errorf("%s has no file with a license", folder)
	}
	return strings.Join(texts, "\n\n")
}

// noticeIn returns the lines of a comment in file, from the one that starts with first to the one that ends with last.
func noticeIn(t *testing.T, file, first, last string) string {
	t.Helper()
	var notice []string
	for line := range strings.Lines(readText(t, file)) {
		line = strings.TrimPrefix(strings.TrimPrefix(strings.TrimRight(line, "\n"), "//"), " ")
		if notice == nil && !strings.HasPrefix(line, first) {
			continue
		}
		notice = append(notice, line)
		if strings.HasSuffix(line, last) {
			return strings.Join(notice, "\n")
		}
	}
	t.Errorf("%s has no notice from %q to %q", file, first, last)
	return ""
}

// TestLicences checks that LICENSES.txt has the unchanged texts for everything that is in the program, and no others.
func TestLicences(t *testing.T) {
	goFolder := goOutput(t, "linux", "amd64", "env", "GOROOT")
	want := map[string]string{"opendiv-db": licencesIn(t, filepath.Join("..", "..")), "Go": licencesIn(t, goFolder)}
	for file, ends := range goNotices {
		want["Go, "+file] = noticeIn(t, filepath.Join(goFolder, "src", filepath.FromSlash(file)), ends[0], ends[1])
	}
	for _, system := range []string{"linux", "darwin"} {
		for _, processor := range []string{"amd64", "arm64"} {
			modules := goOutput(t, system, processor, "list", "-deps", "-f", "{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Dir}}{{end}}{{end}}", ".")
			for line := range strings.Lines(modules) {
				if module, folder, found := strings.Cut(strings.TrimSpace(line), "\t"); found && want[module] == "" {
					want[module] = licencesIn(t, folder)
				}
			}
		}
	}

	all := readText(t, "LICENSES.txt")
	got := map[string]string{}
	headings := licenceHeading.FindAllStringSubmatchIndex(all, -1)
	for i, heading := range headings {
		end := len(all)
		if i+1 < len(headings) {
			end = headings[i+1][0]
		}
		got[all[heading[2]:heading[3]]] = strings.Trim(all[heading[1]:end], "\n")
	}

	hash := sha256.Sum256([]byte(got[apacheHeading]))
	if hex.EncodeToString(hash[:]) != apacheHash {
		t.Errorf("LICENSES.txt does not have the whole and unchanged text of %q", apacheHeading)
	}
	delete(got, apacheHeading)
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if got[name] != want[name] {
			t.Errorf("the text of %q in LICENSES.txt is missing or not the current one", name)
		}
		delete(got, name)
	}
	for _, name := range slices.Sorted(maps.Keys(got)) {
		t.Errorf("LICENSES.txt has a text for %q, which is not in the program", name)
	}
}
