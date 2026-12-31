//go:build docker

// Package standalone tests the program opendivdb in containers of its own image, with clients outside of them. The first run
// downloads the images of Go and Alpine and can need more than the usual time limit:
//
//	go test -tags docker -count 1 -timeout 30m ./test/standalone
package standalone

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
)

const (
	// longestWait is for everything except for getting the images. It is long, because the computer can be busy.
	longestWait = time.Minute
	// secondsToStop is after how long docker stop kills a program. The program needs up to 9 seconds, and what Docker does without
	// this option depends on its settings.
	secondsToStop = "10"
	testVersion   = "1.2.3-test"
	// testContent is in documents and must never be in a log.
	testContent = "content-of-a-document"
	// anyPort lets Docker choose the port, which only this computer can reach.
	anyPort = "127.0.0.1:"
	// shellImage has the shell and the tools that the image of the program does not have.
	shellImage = "alpine:3"
	// noSpace is what the system says when a drive is full.
	noSpace = "no space left on device"
)

var (
	// run is in the name of everything that these tests create in Docker, and label is on all of it. The exceptions are the image,
	// which has no label, and volumes that Docker creates for a container without one, which have neither.
	run   = "opendivdb-standalone-" + strings.ToLower(rand.Text()[:10])
	label = "opendivdb-test=" + run
)

func TestMain(m *testing.M) {
	flag.Parse() // longestPreparation needs the time limit.
	os.Exit(runTests(m))
}

// longestPreparation returns a time for getting the images that ends before the time limit of the tests, because go test would
// end them without an explanation.
func longestPreparation() time.Duration {
	limit, isKnown := flag.Lookup("test.timeout").Value.(flag.Getter).Get().(time.Duration)
	if !isKnown || limit == 0 {
		return time.Hour
	}
	return limit * 4 / 5
}

// prepareImages builds the image of the program, and downloads shellImage if this computer does not have it.
func prepareImages() error {
	end := time.Now().Add(longestPreparation())
	output, err := tryDocker(time.Until(end), "build", "--quiet", "--tag", run, "--build-arg", "VERSION="+testVersion,
		"--file", "../../cmd/opendivdb/Dockerfile", "../..")
	if err != nil {
		return fmt.Errorf("docker build: %w\n%s", err, output)
	}
	if _, err := tryDocker(longestWait, "image", "inspect", shellImage); err == nil {
		return nil
	}
	if output, err := tryDocker(time.Until(end), "pull", "--quiet", shellImage); err != nil {
		return fmt.Errorf("docker pull: %w\n%s", err, output)
	}
	return nil
}

// runTests builds the image, and removes it after the tests.
func runTests(m *testing.M) int {
	if err := prepareImages(); err != nil {
		fmt.Println(err)
		if errors.Is(err, context.DeadlineExceeded) {
			fmt.Println("If the download is slow, use the option -timeout 30m.")
		}
		_, _ = tryDocker(longestWait, "image", "rm", run) // There can be one, also if building it was not finished in time.
		return 1
	}
	code := m.Run()
	if output, err := tryDocker(longestWait, "image", "rm", run); err != nil {
		fmt.Printf("removing the image: %v\n%s\n", err, output)
		code = 1
	}
	for _, list := range [][]string{{"container", "ls", "--all"}, {"volume", "ls"}} {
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
	command := exec.CommandContext(ctx, "docker", arguments...)
	// docker starts other programs, which can keep its output open after it was killed.
	command.WaitDelay = 5 * time.Second
	output, err := command.CombinedOutput()
	if err != nil && ctx.Err() != nil {
		err = fmt.Errorf("not finished after %v: %w", limit, ctx.Err())
	}
	return strings.TrimSpace(string(output)), err
}

// environment has the containers and volumes of one test.
type environment struct {
	*testing.T
	prefix string
	// secrets has the content of the files in secretsFolder.
	secrets       map[string]string
	secretsFolder string
	containers    []string
	// started has the containers that docker run could start, so they have a log.
	started map[string]bool
	volumes []string
	// logs are those of all containers that were removed.
	logs strings.Builder
}

func newEnvironment(t *testing.T) *environment {
	t.Helper()
	e := &environment{T: t, prefix: run + "-" + strings.ToLower(rand.Text()[:6]) + "-", secrets: make(map[string]string), secretsFolder: t.TempDir(), started: make(map[string]bool)}
	for _, name := range []string{"password", "encryption_key", "salt"} {
		e.secrets[name] = rand.Text()
		e.writeFile(filepath.Join(e.secretsFolder, name), e.secrets[name]+"\n")
	}
	t.Cleanup(e.cleanUp)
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
	if e.Failed() {
		e.Logf("the logs of the containers:\n%s", e.logs.String())
	}
}

// docker returns what a command of Docker prints. If that is the log of a container, only withoutSecrets of it can be shown.
func (e *environment) docker(arguments ...string) string {
	e.Helper()
	output, err := tryDocker(longestWait, arguments...)
	if err != nil {
		e.Fatalf("docker %s: %v\n%s", strings.Join(arguments, " "), err, e.withoutSecrets(output))
	}
	return output
}

// withoutSecrets makes a text of a container fit to be shown.
func (e *environment) withoutSecrets(text string) string {
	for name, value := range e.secrets {
		text = strings.ReplaceAll(text, value, "(the "+name+")")
	}
	return text
}

// system is a computer for the program: its volume and its settings. If volume is empty, containers are started without one.
type system struct {
	volume         string
	settingsFolder string
	// isReadOnly says that the program must not write to the volume.
	isReadOnly bool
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
`

func (e *environment) newSystemWithoutVolume() system {
	e.Helper()
	created := system{settingsFolder: e.TempDir()}
	e.writeFile(filepath.Join(created.settingsFolder, "opendivdb.yml"), settings)
	return created
}

// newSystem creates a system with a volume. options are for docker volume create.
func (e *environment) newSystem(name string, options ...string) system {
	e.Helper()
	created := e.newSystemWithoutVolume()
	created.volume = e.prefix + name
	e.volumes = append(e.volumes, created.volume)
	e.docker(append(append([]string{"volume", "create", "--label", label}, options...), created.volume)...)
	return created
}

// start runs the database in a container. publish is where Docker offers the port on this computer. Only the volume can be written,
// so a file in another place would be an error.
func (e *environment) start(name string, on system, publish string) {
	e.Helper()
	e.containers = append(e.containers, name)
	arguments := []string{"run", "--detach", "--name", e.prefix + name, "--label", label, "--publish", publish + ":7500",
		"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--stop-timeout", secondsToStop,
		"--volume", on.settingsFolder + ":/etc/opendivdb:ro",
		"--volume", e.secretsFolder + ":/run/secrets:ro"}
	if on.volume != "" {
		mode := "rw"
		if on.isReadOnly {
			mode = "ro"
		}
		arguments = append(arguments, "--volume", on.volume+":/data:"+mode)
	}
	e.docker(append(arguments, run, "serve", "--config", "/etc/opendivdb/opendivdb.yml")...)
	e.started[name] = true
}

// serve starts the database, waits until clients can connect, and returns the address for them.
func (e *environment) serve(name string, on system, publish string) (address string) {
	e.Helper()
	e.start(name, on, publish)
	e.waitFor(name, `msg="clients can connect"`)
	return e.address(name)
}

// holdVolume starts a container that does nothing but use the volume of a system, for asRoot. A volume in memory is empty again
// when no container uses it.
func (e *environment) holdVolume(name string, on system) {
	e.Helper()
	e.containers = append(e.containers, name)
	e.docker("run", "--detach", "--quiet", "--name", e.prefix+name, "--label", label, "--volume", on.volume+":/data", shellImage, "sleep", "infinity")
	e.started[name] = true
}

// asRoot runs a shell command in a container of holdVolume, and returns what it prints.
func (e *environment) asRoot(holder, command string) string {
	e.Helper()
	return e.docker("exec", e.prefix+holder, "sh", "-c", command)
}

// dataVolume returns the volume of a container, which Docker created if the test did not. It then belongs to the test too.
func (e *environment) dataVolume(name string) (string, error) {
	volume, err := tryDocker(longestWait, "inspect", "--format", `{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}`, e.prefix+name)
	if err == nil && volume != "" && !slices.Contains(e.volumes, volume) {
		e.volumes = append(e.volumes, volume)
	}
	return volume, err
}

// address returns where clients outside of Docker reach a container.
func (e *environment) address(name string) string {
	e.Helper()
	return e.docker("port", e.prefix+name, "7500/tcp")
}

// remove removes a container, also if it runs, and keeps its log. Its volume stays, also if Docker created it.
func (e *environment) remove(name string) {
	e.Helper()
	e.containers = slices.DeleteFunc(e.containers, func(other string) bool { return other == name })
	log, err := tryDocker(longestWait, "logs", "--timestamps", e.prefix+name)
	if err != nil && e.started[name] {
		e.Errorf("reading the log of %s: %v\n%s", name, err, e.withoutSecrets(log))
	}
	for secret, value := range e.secrets {
		if strings.Contains(log, value) {
			e.Errorf("the log of %s contains the %s", name, secret)
		}
	}
	if strings.Contains(log, testContent) {
		e.Errorf("the log of %s contains the content of a document", name)
	}
	fmt.Fprintf(&e.logs, "--- %s\n%s\n", name, e.withoutSecrets(log))
	if _, err := e.dataVolume(name); err != nil && e.started[name] {
		e.Errorf("looking for the volume of %s: %v", name, err)
	}
	delete(e.started, name)
	if output, err := tryDocker(longestWait, "rm", "--force", e.prefix+name); err != nil {
		e.Errorf("removing %s: %v\n%s", name, err, output)
	}
}

// waitFor waits until a container writes a line with all the texts.
func (e *environment) waitFor(name string, texts ...string) {
	e.Helper()
	e.waitForLines(name, 1, texts...)
}

// waitForLines waits until the log of a container has count lines with all the texts. It keeps its log when it is started again.
func (e *environment) waitForLines(name string, count int, texts ...string) {
	e.Helper()
	for deadline := time.Now().Add(longestWait); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		// This comes first, so that the log of a container that has ended is complete.
		isRunning := e.docker("inspect", "--format", "{{.State.Running}}", e.prefix+name) == "true"
		found := 0
		for line := range strings.Lines(e.docker("logs", e.prefix+name)) {
			if !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(line, text) }) {
				found++
			}
		}
		if found >= count {
			return
		}
		if !isRunning {
			e.Fatalf("%s ended before it wrote %q %d times", name, texts, count)
		}
	}
	e.Fatalf("%s did not write %q %d times", name, texts, count)
}

func (e *environment) exitCode(name string) string {
	e.Helper()
	return e.docker("inspect", "--format", "{{.State.ExitCode}}", e.prefix+name)
}

// stop ends the program with docker stop, which kills it after a while. It expects that the program ends by itself and
// without an error. The container stays.
func (e *environment) stop(name string) {
	e.Helper()
	started := time.Now()
	e.docker("stop", e.prefix+name)
	e.Logf("%s stopped after %v", name, time.Since(started).Round(100*time.Millisecond))
	if code := e.exitCode(name); code != "0" {
		e.Errorf("%s ended with exit code %s", name, code)
	}
}

// expectFailure waits until the program ends by itself, and expects that the last line of its log is an error with all the texts.
func (e *environment) expectFailure(name string, texts ...string) {
	e.Helper()
	if code := e.docker("wait", e.prefix+name); code != "1" {
		e.Errorf("%s ended with exit code %s, want 1", name, code)
	}
	last := e.docker("logs", "--tail", "1", e.prefix+name)
	e.Logf("%s: %s", name, e.withoutSecrets(last))
	if !strings.HasPrefix(last, "opendivdb: ") || slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(last, text) }) {
		e.Errorf("the last line of %s is %q, want an error with %q", name, e.withoutSecrets(last), texts)
	}
}

// kill ends the program without giving it a chance to do anything. The container stays.
func (e *environment) kill(name string) {
	e.Helper()
	e.docker("kill", e.prefix+name)
	if code := e.exitCode(name); code != "137" {
		e.Errorf("%s ended with exit code %s instead of being killed", name, code)
	}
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

func (e *environment) delete(database *client.Database, collection, id string) {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	if err := database.Collection(collection).Delete(ctx, id); err != nil {
		e.Fatal(err)
	}
}

// expectDocument expects a document whose value is a text.
func (e *environment) expectDocument(database *client.Database, collection, id, value string) {
	e.Helper()
	ctx, cancel := context.WithTimeout(e.Context(), longestWait)
	defer cancel()
	document, err := database.Collection(collection).Document(ctx, id)
	if err != nil || string(document.Data) != `"`+value+`"` {
		e.Errorf("%s/%s is %s, %v, want %q", collection, id, document.Data, err, value)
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

func TestImageHasLicences(t *testing.T) {
	e := newEnvironment(t)
	name := e.prefix + "licences"
	e.docker("create", "--name", name, "--label", label, run, "version")
	defer e.docker("rm", "--volumes", name)
	file := filepath.Join(t.TempDir(), "LICENSES.txt")
	e.docker("cp", name+":/LICENSES.txt", file)
	got, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("../../cmd/opendivdb/LICENSES.txt")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Error("the image has another LICENSES.txt than the repository")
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
	e.delete(clients[0], "Room", "first")
	for _, subscription := range subscriptions {
		e.waitForResult(subscription, map[string]string{"second": testContent})
	}
	e.stop("main")
	if log := e.docker("logs", e.prefix+"main"); strings.Contains(log, "backup") {
		t.Errorf("the log speaks of a backup:\n%s", e.withoutSecrets(log))
	}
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
	e.remove("main")
	ctx, cancel := context.WithTimeout(t.Context(), longestWait)
	defer cancel()
	if _, err := clients[0].Collection("Room").Document(ctx, "before"); err == nil {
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

// Somebody who forgets the volume must not lose the database with the container.
func TestStartWithoutVolume(t *testing.T) {
	e := newEnvironment(t)
	main := e.newSystemWithoutVolume()
	address := e.serve("main", main, anyPort)
	certificateFile := e.certificate("main")
	e.write(e.connect(address, certificateFile)[0], "Room", "first", testContent)
	volume, err := e.dataVolume("main")
	if err != nil || volume == "" {
		t.Fatalf("the data is in the volume %q, %v, want one that Docker created", volume, err)
	}
	e.remove("main")

	main.volume = volume
	address = e.serve("again", main, anyPort)
	e.expectDocument(e.connect(address, certificateFile)[0], "Room", "first", testContent)
}

func TestContainerIsRestarted(t *testing.T) {
	e := newEnvironment(t)
	address := e.serve("main", e.newSystem("main"), anyPort)
	certificateFile := e.certificate("main")
	e.write(e.connect(address, certificateFile)[0], "Room", "first", testContent)
	e.docker("restart", e.prefix+"main")
	e.waitForLines("main", 2, `msg="clients can connect"`)
	// Docker can have chosen another port.
	e.expectDocument(e.connect(e.address("main"), certificateFile)[0], "Room", "first", testContent)
}

// history has all values that a document had or can have had, from first to last. "" means that there was none.
type history struct {
	values []string
	// err is the error of the last change, or nil if that was confirmed. After an error, it was made or not.
	err error
}

// possible returns the values that the document can have on the server after its last change.
func (h history) possible() []string {
	if h.err == nil {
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
	document.err = err
}

// takeBackFailed forgets the changes that failed. It is for errors that say that nothing was changed.
func (h histories) takeBackFailed() {
	for _, documents := range h {
		for _, document := range documents {
			if document.err != nil {
				document.values, document.err = document.values[:len(document.values)-1], nil
			}
		}
	}
}

// changeUntilFailure adds, replaces and deletes documents in a collection that nobody else uses, until a change fails. confirmed
// is called for each change that succeeded.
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

// expectDocuments expects exactly the documents in expected, each with the last value that was confirmed, or with that of a later change
// that failed.
func (e *environment) expectDocuments(database *client.Database, expected histories) {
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
			if !slices.Contains(document.possible(), value) {
				e.Errorf("%s/%s is %q, want one of %q", collection, id, value, document.possible())
			}
		}
		if len(found) > 0 {
			e.Errorf("nobody wrote these documents in %s: %v", collection, found)
		}
	}
}

// Every change that a client got confirmed must be there after the next start, although the clients go on until the server stops.
func TestConfirmedChangesSurviveStop(t *testing.T) {
	e := newEnvironment(t)
	address := e.serve("main", e.newSystem("main"), anyPort)
	certificateFile := e.certificate("main")
	wait := e.startChanging(e.connect(address, certificateFile))
	e.stop("main")
	changes := wait()

	e.docker("start", e.prefix+"main")
	e.waitForLines("main", 2, `msg="clients can connect"`)
	// Docker can have chosen another port.
	database := e.connect(e.address("main"), certificateFile)[0]
	e.expectDocuments(database, changes)
}

// A change that finds no space is not saved, and the client learns why. When there is space again, the program goes on without a
// restart.
func TestFullVolume(t *testing.T) {
	e := newEnvironment(t)
	main := e.newSystem("main", "--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", "o=size=64m,uid=1000,gid=1000")
	e.holdVolume("holder", main)
	address := e.serve("main", main, anyPort)
	certificateFile := e.certificate("main")
	clients := e.connect(address, certificateFile)
	wait := e.startChanging(clients)
	t.Log(e.asRoot("holder", "dd if=/dev/zero of=/data/filler bs=4k 2>/dev/null; df /data | tail -1"))
	changes := wait()
	for collection, documents := range changes {
		for id, document := range documents {
			// ErrUnavailable would mean that nothing can be changed until the program is started again.
			if err := document.err; err != nil && (!strings.Contains(err.Error(), noSpace) || errors.Is(err, opendivdb.ErrUnavailable)) {
				t.Errorf("changing %s/%s returned %v, want only %q", collection, id, err, noSpace)
			}
		}
	}
	changes.takeBackFailed()
	e.expectDocuments(clients[0], changes)

	e.asRoot("holder", "rm /data/filler")
	for collection := range changes {
		e.write(clients[1], collection, "afterwards", testContent)
		changes.record(collection, "afterwards", `"`+testContent+`"`, nil)
	}
	e.expectDocuments(clients[0], changes)
	e.stop("main")
	e.waitFor("main", "level=ERROR", "could not answer requests because of errors on this side", noSpace)

	e.docker("start", e.prefix+"main")
	e.waitForLines("main", 2, `msg="clients can connect"`)
	// Docker can have chosen another port.
	e.expectDocuments(e.connect(e.address("main"), certificateFile)[0], changes)
}

func TestVolumeWithoutPermission(t *testing.T) {
	const denied, setting = "permission denied", "the folder in database.path cannot be used"
	for name, test := range map[string]struct {
		// prepare is a shell command.
		prepare    string
		isReadOnly bool
		wanted     []string
	}{
		"everything belongs to another user": {prepare: "chown -R 0:0 /data", wanted: []string{denied}},
		"database belongs to another user":   {prepare: "chown -R 0:0 /data/database", wanted: []string{setting, denied}},
		"read-only":                          {prepare: "true", isReadOnly: true, wanted: []string{setting, "read-only file system"}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnvironment(t)
			main := e.newSystem("main")
			address := e.serve("main", main, anyPort)
			e.write(e.connect(address, e.certificate("main"))[0], "Room", "first", testContent)
			e.stop("main")
			e.holdVolume("holder", main)
			e.asRoot("holder", test.prepare)
			const listFiles = "cd /data && find . | sort | xargs stat -c '%n %u:%g %a' && find . -type f | sort | xargs md5sum"
			before := e.asRoot("holder", listFiles)

			main.isReadOnly = test.isReadOnly
			e.start("refused", main, anyPort)
			e.expectFailure("refused", test.wanted...)
			if after := e.asRoot("holder", listFiles); after != before {
				t.Errorf("the files changed from\n%s\nto\n%s", before, after)
			}
		})
	}
}
