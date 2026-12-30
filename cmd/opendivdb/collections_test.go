package main

import (
	"encoding/pem"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// commandSettings writes a settings file that has the port of a running program, but no host, and returns it.
func (s *system) commandSettings(serving *program) string {
	s.Helper()
	_, port, err := net.SplitHostPort(serving.address("clients can connect"))
	if err != nil {
		s.Fatal(err)
	}
	return writeFile(s, strings.Replace(withoutBackup, "127.0.0.1:0", ":"+port, 1), s.folder, "commands.yml")
}

// command runs a command with a settings file, and expects its exit code and a part of what it prints.
func (s *system) command(file string, code int, wanted string, arguments ...string) {
	s.Helper()
	running := start(s.T, append([]string{arguments[0], "--config", file}, arguments[1:]...)...)
	running.expectEnd(code)
	if !strings.Contains(running.String(), wanted) {
		s.Errorf("%q printed\n%s\nwant\n%s", arguments, running, wanted)
	}
	running.expectNone(s.folder)
}

func TestCollectionCommands(t *testing.T) {
	t.Parallel()
	main := newSystem(t, withoutBackup)
	main.makeFolder("Old")
	writeFile(t, "{}", main.data(), "Old", "apple")
	testdamage.List(t, disk.System{}, main.data(), "Old", testdamage.Begun)
	serving := main.serve()
	database, file := main.connect(serving), main.commandSettings(serving)
	command := func(code int, wanted string, arguments ...string) {
		t.Helper()
		main.command(file, code, wanted, arguments...)
	}
	expectApple := func(want error) {
		t.Helper()
		if _, err := database.Collection("Fruits").Document(t.Context(), "apple"); !errors.Is(err, want) {
			t.Errorf("reading returned %v, want %v", err, want)
		}
	}

	main.write(database, "Fruits", "apple")
	command(0, "Collections:\n- \"Fruits\"\n- \"Old\" cannot be used: ", "collections")
	command(0, "The collection \"Fruits\" is deleted.\nTime left to restore it, which passes only while the database runs: 89 days and 23 hours\n",
		"delete-collection", "Fruits")
	expectApple(opendivdb.ErrCollectionDeleted)
	command(0, "\nDeleted collections:\n- \"Fruits\", deleted on "+time.Now().UTC().Format("2006-01-02"), "collections")
	command(0, ", time left: 89 days and 23 hours\n", "collections")
	command(0, "The collection \"Fruits\" is not deleted any more.", "restore-collection", "Fruits")
	expectApple(nil)
	command(1, `opendivdb: there is no collection "Missing"`, "delete-collection", "Missing")
	command(1, `opendivdb: there is no collection "Missing", or it cannot be restored any more`, "restore-collection", "Missing")

	main.file = file
	wrong := main.startWith("collections", "OPENDIVDB_PASSWORD=another password with enough characters")
	wrong.expectEnd(1)
	wrong.waitFor("opendivdb: ", "password_file", client.ErrWrongPassword.Error())
	serving.stop()
	command(1, "opendivdb: the database does not run with these settings", "collections")
}

// answering returns a system whose settings lead to a server with the latest answers, by method and path. An error is sent as such, and without
// an answer, the connection breaks.
func answering(t *testing.T, answers *atomic.Pointer[map[string]any]) *system {
	t.Helper()
	web := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		answer, found := (*answers.Load())[request.Method+" "+request.URL.Path]
		failed, isError := answer.(error)
		switch {
		case request.URL.Path == protocol.PingPath, found && answer == nil:
			writer.WriteHeader(http.StatusNoContent)
		case !found:
			panic(http.ErrAbortHandler)
		case isError:
			status, problem := protocol.ProblemOf(failed)
			writer.WriteHeader(status)
			_ = protocol.Encode(writer, protocol.Failure{Problem: problem})
		default:
			_ = protocol.Encode(writer, answer)
		}
	}))
	web.EnableHTTP2 = true
	web.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	web.StartTLS()
	t.Cleanup(web.Close)
	lead := newSystem(t, strings.NewReplacer("127.0.0.1:0", web.Listener.Addr().String(), "self_signed_folder", "certificate").Replace(withoutBackup))
	writeFile(t, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: web.Certificate().Raw})), lead.folder, "certificate")
	return lead
}

func TestUnusualAnswers(t *testing.T) {
	t.Parallel()
	const (
		list, listDeleted = "GET " + protocol.CollectionsPath, "GET " + protocol.DeletedCollectionsPath
		remove            = "DELETE " + protocol.CollectionPath
		mayBeDone         = `. "opendivdb collections" shows whether it was done`
	)
	var answers atomic.Pointer[map[string]any]
	lead := answering(t, &answers)
	atPath := errors.New(lead.data() + "/Fruits is away")
	for _, test := range []struct {
		answers   map[string]any
		arguments []string
		code      int
		wanted    string
	}{
		{map[string]any{list: protocol.CollectionsAnswer{}, listDeleted: protocol.DeletedCollectionsAnswer{}},
			[]string{"collections"}, 0, "There are no collections that can be used or restored.\n"},
		{map[string]any{list: protocol.CollectionsAnswer{Collections: []protocol.Collection{
			protocol.CollectionOf(opendivdb.CollectionState{Name: "Fruits", Err: atPath})}}, listDeleted: protocol.DeletedCollectionsAnswer{}},
			[]string{"collections"}, 0, `"Fruits" cannot be used: database.path/Fruits is away`},
		{map[string]any{list: atPath}, []string{"collections"}, 1, "opendivdb: listing collections: database.path/Fruits is away\n"},
		{map[string]any{remove: nil, listDeleted: protocol.DeletedCollectionsAnswer{Collections: []protocol.DeletedCollection{
			{Name: "Apples", TimeLeft: time.Hour}, {Name: "Fruits", TimeLeft: opendivdb.KeepForever}}}},
			[]string{"delete-collection", "Fruits"}, 0, "while the database runs: no end\n"},
		{map[string]any{remove: nil, listDeleted: protocol.DeletedCollectionsAnswer{}},
			[]string{"delete-collection", "Fruits"}, 0, "The collection \"Fruits\" is deleted.\nIt cannot be restored any more.\n"},
		{map[string]any{remove: nil, listDeleted: atPath},
			[]string{"delete-collection", "Fruits"}, 1, "The collection \"Fruits\" is deleted.\nopendivdb: listing deleted collections: "},
		{nil, []string{"delete-collection", "Fruits"}, 1, mayBeDone},
		{nil, []string{"restore-collection", "Fruits"}, 1, mayBeDone},
	} {
		answers.Store(&test.answers)
		lead.command(lead.file, test.code, test.wanted, test.arguments...)
	}

	content, err := os.ReadFile(lead.file)
	if err != nil {
		t.Fatal(err)
	}
	other := writeFile(t, strings.Replace(string(content), "127.0.0.1", "", 1), lead.folder, "other.yml")
	lead.command(other, 1, "not localhost. The certificate must be valid for the name in address, or for localhost if there is none\n", "collections")
}

func TestCommandBeforeTheFirstStart(t *testing.T) {
	t.Parallel()
	first := newSystem(t, minimalSettings)
	running := first.start("collections")
	running.expectEnd(1)
	running.waitFor("opendivdb: the database does not run with these settings")
	running.expectNone(first.folder)

	writeFile(t, "damaged", first.folder, "certificate", certificateFileName)
	running = first.start("collections")
	running.expectEnd(1)
	running.waitFor("opendivdb: ", "there is no certificate")
	running.expectNone(first.folder)
}

func TestClientConfig(t *testing.T) {
	for address, want := range map[string]string{
		":7500": "localhost:7500", "0.0.0.0:7500": "localhost:7500", "[::]:7500": "localhost:7500", "10.0.0.7:7500": "10.0.0.7:7500",
		"db.example:7500": "db.example:7500", "[::1]:7500": "[::1]:7500",
	} {
		loaded, folder := loadText(t, strings.Replace(minimalSettings, ":7500", address, 1))
		config, err := loaded.clientConfig(environment(testVariables...))
		if wanted := (client.Config{Address: want, Password: testPassword, CAFile: filepath.Join(folder, "certificate", certificateFileName)}); config != wanted || err != nil {
			t.Errorf("%s leads to %v, %v, want %v", address, config, err, wanted)
		}
	}
	loaded, folder := loadText(t, minimalSettings+"\ncertificate: own.crt")
	if config, err := loaded.clientConfig(environment(testVariables...)); err != nil || config.CAFile != filepath.Join(folder, "own.crt") {
		t.Errorf("with an own certificate, the configuration is %v, %v", config, err)
	}
	for missing, wanted := range map[string]string{`address: ":7500"`: "address is missing", `self_signed_folder: "certificate"`: "certificate"} {
		loaded, _ := loadText(t, strings.Replace(minimalSettings, missing, "", 1))
		_, err := loaded.clientConfig(environment(testVariables...))
		checkError(t, err, wanted)
	}
	loaded, _ = loadText(t, minimalSettings)
	_, err := loaded.clientConfig(environment())
	checkError(t, err, "password", "OPENDIVDB_PASSWORD")
}

func TestShownDuration(t *testing.T) {
	for left, want := range map[time.Duration]string{
		opendivdb.KeepForever: "no end", 0: "less than an hour", time.Hour - 1: "less than an hour", 25*time.Hour + time.Minute: "1 days and 1 hours",
	} {
		if text := shownDuration(left); text != want {
			t.Errorf("%v is shown as %q, want %q", left, text, want)
		}
	}
}

func TestDeletedCollectionSurvivesSwitchOver(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	database, file := main.connect(serving), main.commandSettings(serving)
	main.write(database, "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")

	main.command(file, 0, "is deleted", "delete-collection", "Fruits")
	main.command(file, 0, "is not deleted any more", "restore-collection", "Fruits")
	main.write(database, "Fruits", "pear")
	// What is written just before a deletion may never be copied. A new comparison proves that this was.
	copying.stop()
	copying = other.start("backup")
	copying.waitFor("up to date for the first time")
	main.command(file, 0, "is deleted", "delete-collection", "Fruits")
	serving.stop()
	serving.waitFor("a connected backup has every change")
	copying.stop()

	promoting := other.start("promote")
	promoting.expectEnd(0)
	promoting.waitFor(`- "Fruits", deleted on `, ", documents: 2")
	promoted := other.serve()
	other.command(other.commandSettings(promoted), 0, "is not deleted any more", "restore-collection", "Fruits")
	documents, err := other.connect(promoted).Collection("Fruits").Documents(t.Context())
	if err != nil || len(documents) != 2 {
		t.Errorf("the restored collection has %v, %v", documents, err)
	}
	promoted.stop()
}
