//go:build docker

// Package standalone tests the program opendivdb in containers of its own image, with clients outside of them.
package standalone

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/client"
)

const (
	// longestBuild is for the image, whose first build downloads the image of Go.
	longestBuild = 10 * time.Minute
	// longestWait is for everything else. It is long, because the computer can be busy.
	longestWait = time.Minute
	// secondsToStop is after how long docker stop kills a program. The program needs up to 9 seconds. Without this option, some
	// installations of Docker wait for less, although its documentation says 10.
	secondsToStop = "10"
	testVersion   = "1.2.3-test"
	// testContent is in documents and must never be in a log.
	testContent = "content-of-a-document"
	// anyPort lets Docker choose the port, which only this computer can reach.
	anyPort = "127.0.0.1:"
)

var (
	// run is in the name of everything that these tests create in Docker, and label is on all of it except for the image.
	run   = "opendivdb-standalone-" + strings.ToLower(rand.Text()[:10])
	label = "opendivdb-test=" + run
)

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

// runTests builds the image, and removes it after the tests.
func runTests(m *testing.M) int {
	output, err := tryDocker(longestBuild, "build", "--quiet", "--tag", run, "--build-arg", "VERSION="+testVersion,
		"--file", "../../cmd/opendivdb/Dockerfile", "../..")
	if err != nil {
		fmt.Printf("docker build: %v\n%s\n", err, output)
		return 1
	}
	code := m.Run()
	if output, err := tryDocker(longestWait, "image", "rm", run); err != nil {
		fmt.Printf("removing the image: %v\n%s\n", err, output)
		code = 1
	}
	for _, list := range [][]string{{"container", "ls", "--all"}, {"volume", "ls"}, {"network", "ls"}} {
		left, err := tryDocker(longestWait, append(list, "--quiet", "--filter", "label="+label)...)
		if err != nil || left != "" {
			fmt.Printf("docker %s: the tests left these behind: %s %v\n", strings.Join(list, " "), left, err)
			code = 1
		}
	}
	return code
}

func tryDocker(limit time.Duration, arguments ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", arguments...).CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

// environment is a network with the containers and volumes of one test.
type environment struct {
	*testing.T
	prefix string
	// secrets has the content of the files in secretsFolder.
	secrets       map[string]string
	secretsFolder string
	containers    []string
	volumes       []string
	// logs are those of all containers that were removed.
	logs strings.Builder
}

func newEnvironment(t *testing.T) *environment {
	t.Helper()
	e := &environment{T: t, prefix: run + "-" + strings.ToLower(rand.Text()[:6]) + "-", secrets: make(map[string]string), secretsFolder: t.TempDir()}
	for _, name := range []string{"password", "encryption_key", "salt", "backup_key"} {
		e.secrets[name] = rand.Text()
		e.writeFile(filepath.Join(e.secretsFolder, name), e.secrets[name]+"\n")
	}
	t.Cleanup(e.cleanUp)
	e.docker("network", "create", "--label", label, e.prefix+"network")
	return e
}

// writeFile writes a file that the user in the containers can read. On Linux, that is another one than the user of the tests.
func (e *environment) writeFile(file, content string) {
	e.Helper()
	if err := errors.Join(os.WriteFile(file, []byte(content), 0o644), os.Chmod(file, 0o644), os.Chmod(filepath.Dir(file), 0o755)); err != nil {
		e.Fatal(err)
	}
}

// cleanUp removes what the test created and nothing else, and shows the logs if the test failed.
func (e *environment) cleanUp() {
	for _, name := range slices.Clone(e.containers) {
		e.remove(name)
	}
	for _, volume := range e.volumes {
		if output, err := tryDocker(longestWait, "volume", "rm", "--force", volume); err != nil {
			e.Errorf("removing the volume %s: %v\n%s", volume, err, output)
		}
	}
	if output, err := tryDocker(longestWait, "network", "rm", "--force", e.prefix+"network"); err != nil {
		e.Errorf("removing the network: %v\n%s", err, output)
	}
	if e.Failed() {
		e.Logf("the logs of the containers:\n%s", e.logs.String())
	}
}

func (e *environment) docker(arguments ...string) string {
	e.Helper()
	output, err := tryDocker(longestWait, arguments...)
	if err != nil {
		e.Fatalf("docker %s: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return output
}

// system is a computer for the program: its volume, and its settings, which are the same for all commands.
type system struct {
	volume         string
	settingsFolder string
}

const settings = `
address: ":7500"
password_file: "/run/secrets/password"
self_signed_folder: "/data/certificate"
database:
  path: "/data/database"
  encryption_key_file: "/run/secrets/encryption_key"
  salt_file: "/run/secrets/salt"
  flush_writes: true
backup:
  listen: ":7400"
  main: "main:7400"
  key_file: "/run/secrets/backup_key"
`

func (e *environment) newSystem(name string) system {
	e.Helper()
	created := system{volume: e.prefix + name, settingsFolder: e.TempDir()}
	e.writeFile(filepath.Join(created.settingsFolder, "opendivdb.yml"), settings)
	e.volumes = append(e.volumes, created.volume)
	e.docker("volume", "create", "--label", label, created.volume)
	return created
}

// start runs a command of the program in a container, which others reach under its name. Only the volume can be written, so a
// file in another place would be an error. options are for docker run.
func (e *environment) start(name string, on system, command string, options ...string) {
	e.Helper()
	e.containers = append(e.containers, name)
	arguments := []string{"run", "--detach", "--name", e.prefix + name, "--label", label,
		"--network", e.prefix + "network", "--network-alias", name,
		"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--stop-timeout", secondsToStop,
		"--volume", on.volume + ":/data",
		"--volume", on.settingsFolder + ":/etc/opendivdb:ro",
		"--volume", e.secretsFolder + ":/run/secrets:ro"}
	arguments = append(arguments, options...)
	e.docker(append(arguments, run, command, "--config", "/etc/opendivdb/opendivdb.yml")...)
}

// serve runs the database, waits until clients can connect, and returns the address for them. publish is where Docker offers
// the port on this computer.
func (e *environment) serve(name string, on system, publish string) (address string) {
	e.Helper()
	e.start(name, on, "serve", "--publish", publish+":7500")
	e.waitFor(name, `msg="clients can connect"`)
	return e.docker("port", e.prefix+name, "7500/tcp")
}

// remove removes a container, also if it runs, and keeps its log.
func (e *environment) remove(name string) {
	e.Helper()
	e.containers = slices.DeleteFunc(e.containers, func(other string) bool { return other == name })
	log, _ := tryDocker(longestWait, "logs", "--timestamps", e.prefix+name) // docker run can have failed.
	for secret, value := range e.secrets {
		if strings.Contains(log, value) {
			e.Errorf("the log of %s contains the %s", name, secret)
			log = strings.ReplaceAll(log, value, "(removed)")
		}
	}
	if strings.Contains(log, testContent) {
		e.Errorf("the log of %s contains the content of a document", name)
	}
	fmt.Fprintf(&e.logs, "--- %s\n%s\n", name, log)
	if output, err := tryDocker(longestWait, "rm", "--force", e.prefix+name); err != nil {
		e.Errorf("removing %s: %v\n%s", name, err, output)
	}
}

// waitFor waits until a container writes a line with all the texts.
func (e *environment) waitFor(name string, texts ...string) {
	e.Helper()
	for deadline := time.Now().Add(longestWait); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		// This comes first, so that the log of a container that has ended is complete.
		isRunning := e.docker("inspect", "--format", "{{.State.Running}}", e.prefix+name) == "true"
		for line := range strings.Lines(e.docker("logs", e.prefix+name)) {
			if !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(line, text) }) {
				return
			}
		}
		if !isRunning {
			e.Fatalf("%s ended before it wrote %q", name, texts)
		}
	}
	e.Fatalf("%s did not write %q", name, texts)
}

func (e *environment) exitCode(name string) string {
	e.Helper()
	return e.docker("inspect", "--format", "{{.State.ExitCode}}", e.prefix+name)
}

// stop ends the program with docker stop, which kills it after a while. It expects that the program ends by itself and
// without an error, and that its last line has all the texts.
func (e *environment) stop(name string, lastLine ...string) {
	e.Helper()
	started := time.Now()
	e.docker("stop", e.prefix+name)
	e.Logf("%s stopped after %v", name, time.Since(started).Round(100*time.Millisecond))
	if code := e.exitCode(name); code != "0" {
		e.Errorf("%s ended with exit code %s", name, code)
	}
	last := e.docker("logs", "--tail", "1", e.prefix+name)
	for _, text := range lastLine {
		if !strings.Contains(last, text) {
			e.Errorf("the last line of %s is %q, want %q in it", name, last, text)
		}
	}
	e.remove(name)
}

// kill ends the program without giving it a chance to do anything, and removes the container.
func (e *environment) kill(name string) {
	e.Helper()
	e.docker("kill", e.prefix+name)
	if code := e.exitCode(name); code != "137" {
		e.Errorf("%s ended with exit code %s instead of being killed", name, code)
	}
	e.remove(name)
}

// promote makes the backup on a system an ordinary database, in a container only for this.
func (e *environment) promote(on system) {
	e.Helper()
	const name = "promote"
	e.start(name, on, "promote")
	e.waitFor(name, "The backup is an ordinary database now.")
	if code := e.docker("wait", e.prefix+name); code != "0" {
		e.Errorf("promote ended with exit code %s", code)
	}
	e.remove(name)
}

// certificate copies the certificate out of a container that serves, and returns the file for the clients.
func (e *environment) certificate(name string) string {
	e.Helper()
	file := filepath.Join(e.TempDir(), "server.crt")
	e.docker("cp", e.prefix+name+":/data/certificate/server.crt", file)
	return file
}

// connect returns two clients that know nothing of each other.
func (e *environment) connect(address, certificateFile string) [2]*client.Database {
	e.Helper()
	var clients [2]*client.Database
	for i := range clients {
		ctx, cancel := context.WithTimeout(e.Context(), longestWait)
		defer cancel()
		database, err := client.Connect(ctx, client.Config{Address: address, Password: e.secrets["password"], CAFile: certificateFile})
		if err != nil {
			e.Fatal(err)
		}
		e.Cleanup(func() { database.Close() })
		clients[i] = database
	}
	return clients
}

func (e *environment) write(database *client.Database, collection, id, value string) {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	if _, err := database.Collection(collection).Write(ctx, id, value); err != nil {
		e.Fatal(err)
	}
}

func (e *environment) subscribe(database *client.Database, collection string) *client.Subscription {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	subscription, err := database.Collection(collection).Subscribe(ctx)
	if err != nil {
		e.Fatal(err)
	}
	return subscription
}

// contents returns the data of documents by their ID.
func contents(documents []opendivdb.Document) map[string]string {
	found := make(map[string]string)
	for _, document := range documents {
		found[document.ID] = string(document.Data)
	}
	return found
}

// waitForResult waits until a subscription returns exactly the documents in want, whose values are texts.
func (e *environment) waitForResult(subscription *client.Subscription, want map[string]string) {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	inJSON := make(map[string]string)
	for id, value := range want {
		inJSON[id] = `"` + value + `"`
	}
	var last map[string]string
	for !maps.Equal(last, inJSON) || last == nil {
		documents, err := subscription.Next(ctx)
		if err != nil {
			e.Fatalf("waiting for %v: %v. The last result was %v", inJSON, err, last)
		}
		last = contents(documents)
	}
}

func TestImage(t *testing.T) {
	e := newEnvironment(t)
	// Kubernetes can only check that the user is not root if it is a number.
	if user := e.docker("image", "inspect", "--format", "{{.Config.User}}", run); user != "1000:1000" {
		t.Errorf("the image runs the program as the user %q", user)
	}
	if version := e.docker("run", "--rm", "--label", label, run, "version"); version != testVersion {
		t.Errorf("the version is %q, want %q", version, testVersion)
	}
}

func TestClientsSeeChangesOfEachOther(t *testing.T) {
	e := newEnvironment(t)
	address := e.serve("main", e.newSystem("main"), anyPort)
	clients := e.connect(address, e.certificate("main"))
	subscriptions := [2]*client.Subscription{e.subscribe(clients[0], "Room"), e.subscribe(clients[1], "Room")}

	e.write(clients[0], "Room", "first", testContent)
	e.waitForResult(subscriptions[1], map[string]string{"first": testContent})
	e.write(clients[1], "Room", "second", testContent)
	e.write(clients[1], "Room", "first", testContent+" changed")
	e.waitForResult(subscriptions[0], map[string]string{"first": testContent + " changed", "second": testContent})
	if err := clients[0].Collection("Room").Delete(t.Context(), "first"); err != nil {
		t.Fatal(err)
	}
	for _, subscription := range subscriptions {
		e.waitForResult(subscription, map[string]string{"second": testContent})
	}
	// This takes 4 seconds, because the program waits for a backup that never comes.
	e.stop("main", "could not confirm that a backup has every change")
}

// The second container has another name of its machine and only the volume in common with the first one. The clients still accept
// it, because the certificate is on the volume, and they find it, because it gets the same port.
func TestServerIsKilledAndStartedAgain(t *testing.T) {
	e := newEnvironment(t)
	main := e.newSystem("main")
	address := e.serve("main", main, anyPort)
	clients := e.connect(address, e.certificate("main"))
	subscriptions := [2]*client.Subscription{e.subscribe(clients[0], "Room"), e.subscribe(clients[1], "Room")}
	want := map[string]string{"before": testContent}
	e.write(clients[0], "Room", "before", testContent)
	for _, subscription := range subscriptions {
		e.waitForResult(subscription, want)
	}

	e.kill("main")
	if _, err := clients[0].Collection("Room").Document(t.Context(), "before"); err == nil {
		t.Error("something still answers after the server was killed")
	}
	e.serve("main", main, address)

	for i, id := range []string{"after, from the first", "after, from the second"} {
		e.write(clients[i], "Room", id, testContent)
		want[id] = testContent
		for _, subscription := range subscriptions {
			e.waitForResult(subscription, want)
		}
	}
}

// history has all values that a document had or can have had, from first to last. "" means that there was none.
type history struct {
	values []string
	// isConfirmed is whether the last change was confirmed. If not, it was made or not.
	isConfirmed bool
}

// possible returns the values that the document can have on the server after its last change.
func (h history) possible() []string {
	if h.isConfirmed {
		return h.values[len(h.values)-1:]
	}
	return h.values[len(h.values)-2:]
}

// histories has the documents by the name of their collection and their ID.
type histories map[string]map[string]*history

// record notes a change with its result.
func (h histories) record(collection, id, value string, err error) {
	if h[collection] == nil {
		h[collection] = make(map[string]*history)
	}
	if h[collection][id] == nil {
		h[collection][id] = &history{values: []string{""}}
	}
	document := h[collection][id]
	document.values = append(document.values, value)
	document.isConfirmed = err == nil
}

// changeUntilFailure adds, replaces and deletes documents in a collection that nobody else uses, until a change fails. It
// pauses in between, because a backup cannot keep up with clients that never do. confirmed is called for each change that
// succeeded.
func changeUntilFailure(ctx context.Context, database *client.Database, collection string, confirmed func()) histories {
	changes := make(histories)
	documents := database.Collection(collection)
	for number := 0; ; number++ {
		// Of five documents, one is replaced and another one deleted.
		id, value := fmt.Sprint(number), fmt.Sprintf("%s %d", testContent, number)
		if number%5 == 1 {
			id = fmt.Sprint(number - 1)
		}
		var err error
		if number%5 == 4 {
			id = fmt.Sprint(number - 1)
			value, err = "", documents.Delete(ctx, id)
		} else {
			_, err = documents.Write(ctx, id, value)
			value = `"` + value + `"`
		}
		changes.record(collection, id, value, err)
		if err != nil {
			return changes
		}
		confirmed()
		time.Sleep(2 * time.Millisecond)
	}
}

// startChanging lets both clients change documents with two goroutines each. It returns when enough changes were confirmed and
// the clients still go on. wait waits until all of them have failed, and returns what they did.
func (e *environment) startChanging(clients [2]*client.Database) (wait func() histories) {
	e.Helper()
	const enough = 400
	results := make([]histories, 2*len(clients))
	confirmations := make(chan struct{}, enough)
	var changing sync.WaitGroup
	ctx, cancel := context.WithTimeout(e.Context(), 2*longestWait)
	e.Cleanup(func() {
		cancel()
		changing.Wait()
	})
	for i := range results {
		changing.Go(func() {
			results[i] = changeUntilFailure(ctx, clients[i%len(clients)], fmt.Sprintf("Changes %d", i), func() {
				select {
				case confirmations <- struct{}{}:
				default:
				}
			})
		})
	}
	limit := time.After(longestWait)
	for range enough {
		select {
		case <-confirmations:
		case <-limit:
			e.Fatalf("the clients did not get %d changes confirmed", enough)
		}
	}
	return func() histories {
		changing.Wait()
		if ctx.Err() != nil {
			e.Error("the clients ended because of the time and not because of the server")
		}
		all := make(histories)
		for _, result := range results {
			maps.Copy(all, result)
		}
		return all
	}
}

// expectDocuments compares the documents of the collections in expected with the values that allowed returns for each. It returns
// how many have another value than the last one.
func (e *environment) expectDocuments(database *client.Database, expected histories, allowed func(*history) []string) (outdated int) {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	for collection, documents := range expected {
		all, err := database.Collection(collection).Documents(ctx)
		if err != nil {
			e.Fatal(err)
		}
		found := contents(all)
		for id, document := range documents {
			value := found[id]
			delete(found, id)
			if !slices.Contains(allowed(document), value) {
				e.Errorf("%s/%s is %q, want one of %q", collection, id, value, allowed(document))
			}
			if value != document.values[len(document.values)-1] {
				outdated++
			}
		}
		if len(found) > 0 {
			e.Errorf("nobody wrote these documents in %s: %v", collection, found)
		}
	}
	return outdated
}

// The backup compares both copies after it has started, so it has every document from before when it is up to date for the first
// time. Those must all be there. Of what the clients change afterwards until the main copy is killed, the backup can have any
// state that there was, because nobody waited for it.
func TestMainCopyIsLost(t *testing.T) {
	e := newEnvironment(t)
	main, other := e.newSystem("main"), e.newSystem("other")
	address := e.serve("main", main, anyPort)
	clients := e.connect(address, e.certificate("main"))
	before := make(histories)
	for number := range 100 {
		id, value := fmt.Sprint(number), fmt.Sprintf("%s %d", testContent, number)
		e.write(clients[number%2], "Before", id, value)
		before.record("Before", id, `"`+value+`"`, nil)
	}
	e.start("backup", other, "backup")
	e.waitFor("backup", "up to date for the first time since the start", "not_copied=0")

	wait := e.startChanging(clients)
	e.kill("main")
	changes := wait()
	e.docker("volume", "rm", main.volume)
	e.waitFor("backup", "nothing can be copied at the moment")
	e.stop("backup", "msg=stopping")

	e.promote(other)
	promoted := e.connect(e.serve("promoted", other, anyPort), e.certificate("promoted"))
	e.expectDocuments(promoted[0], before, (*history).possible)
	outdated := e.expectDocuments(promoted[1], changes, func(document *history) []string { return document.values })
	t.Logf("%d documents did not have their last state", outdated)

	subscription := e.subscribe(promoted[1], "Afterwards")
	e.write(promoted[0], "Afterwards", "first", testContent)
	e.waitForResult(subscription, map[string]string{"first": testContent})
}

// Every change that a client got confirmed must be in the promoted backup, although the clients go on until the main copy stops.
func TestPlannedSwitchOver(t *testing.T) {
	e := newEnvironment(t)
	main, other := e.newSystem("main"), e.newSystem("other")
	address := e.serve("main", main, anyPort)
	clients := e.connect(address, e.certificate("main"))
	e.start("backup", other, "backup")
	e.waitFor("backup", "up to date for the first time since the start", "not_copied=0")

	wait := e.startChanging(clients)
	e.stop("main", "a connected backup has every change that could be copied")
	changes := wait()
	e.stop("backup", "msg=stopping", "not_copied=0")

	e.promote(other)
	promoted := e.connect(e.serve("promoted", other, anyPort), e.certificate("promoted"))
	e.expectDocuments(promoted[0], changes, (*history).possible)
	e.write(promoted[1], "Afterwards", "first", testContent)
}
