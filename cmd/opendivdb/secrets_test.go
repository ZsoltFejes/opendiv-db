package main

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

const testPassword = "correct horse battery staple"

// environment returns the function that looks up variables. The arguments are names and values in turn.
func environment(variables ...string) func(string) (string, bool) {
	return func(wanted string) (string, bool) {
		for i := 0; i < len(variables); i += 2 {
			if variables[i] == wanted {
				return variables[i+1], true
			}
		}
		return "", false
	}
}

var testSecret = secretSource{name: "the secret", setting: "secret_file", variable: "TEST_SECRET"}

func TestSecretFromFile(t *testing.T) {
	for content, want := range map[string]string{
		testPassword:             testPassword,
		testPassword + "\n":      testPassword,
		testPassword + "\r\n":    testPassword,
		testPassword + "\n\n":    testPassword + "\n",
		testPassword + "\r":      testPassword + "\r",
		testPassword + " \t\n":   testPassword + " \t",
		"  " + testPassword:      "  " + testPassword,
		"\n" + testPassword:      "\n" + testPassword,
		"line one\r\nline two\n": "line one\r\nline two",
	} {
		secret, err := testSecret.read(writeFile(t, content, t.TempDir(), "secret"), environment())
		if err != nil || secret != want {
			t.Errorf("reading the file %q returned %q, %v, want %q", content, secret, err, want)
		}
	}
}

func TestSecretFromVariable(t *testing.T) {
	for _, want := range []string{testPassword, " " + testPassword + "\n"} {
		secret, err := testSecret.read("", environment("TEST_SECRET", want))
		if err != nil || secret != want {
			t.Errorf("reading the variable returned %q, %v, want %q", secret, err, want)
		}
	}
}

func TestNoSecret(t *testing.T) {
	secret, err := testSecret.read("", environment("OTHER_SECRET", testPassword))
	if err != nil || secret != "" {
		t.Errorf("reading without file and variable returned %q, %v", secret, err)
	}
	checkError(t, testSecret.missing(), "the secret", "secret_file", "TEST_SECRET")
}

func TestWrongSecrets(t *testing.T) {
	folder := t.TempDir()
	good := writeFile(t, testPassword, folder, "good")
	for name, wrong := range map[string]struct {
		file        string
		environment func(string) (string, bool)
		wanted      []string
	}{
		"both":                      {good, environment("TEST_SECRET", testPassword), []string{"secret_file", "TEST_SECRET"}},
		"file and empty variable":   {good, environment("TEST_SECRET", ""), []string{"secret_file", "TEST_SECRET"}},
		"blank variable":            {"", environment("TEST_SECRET", " \t\n"), []string{"TEST_SECRET", "empty"}},
		"only spaces":               {writeFile(t, "  ", folder, "spaces"), environment(), []string{"secret_file", "empty"}},
		"space and line break":      {writeFile(t, " \n", folder, "space"), environment(), []string{"secret_file", "empty"}},
		"only line breaks":          {writeFile(t, "\n\n\r\n", folder, "breaks"), environment(), []string{"secret_file", "empty"}},
		"empty variable":            {"", environment("TEST_SECRET", ""), []string{"TEST_SECRET", "empty"}},
		"empty file":                {writeFile(t, "", folder, "empty"), environment(), []string{"secret_file", "empty"}},
		"only a line break":         {writeFile(t, "\n", folder, "break"), environment(), []string{"secret_file", "empty"}},
		"only a Windows line break": {writeFile(t, "\r\n", folder, "windows"), environment(), []string{"secret_file", "empty"}},
		"folder":                    {folder, environment(), []string{"secret_file"}},
		"missing file":              {filepath.Join(folder, "missing"), environment(), []string{"secret_file"}},
	} {
		secret, err := testSecret.read(wrong.file, wrong.environment)
		if err == nil {
			t.Errorf("%s: there is no error", name)
			continue
		}
		checkError(t, err, wrong.wanted...)
		if secret != "" || strings.Contains(err.Error(), testPassword) {
			t.Errorf("%s returned %q, %v", name, secret, err)
		}
	}
}

// Somebody can write the secret itself where the name of its file belongs.
func TestSecretInsteadOfFile(t *testing.T) {
	_, err := testSecret.read(filepath.Join(t.TempDir(), testPassword), environment())
	if !errors.Is(err, fs.ErrNotExist) || strings.Contains(err.Error(), "horse") {
		t.Errorf("reading returned %v", err)
	}
}
