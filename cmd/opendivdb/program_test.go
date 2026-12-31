package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/client"
)

const (
	// longestWait is for lines and for the end of a program. It is long, because the computer can be busy with other tests.
	longestWait = time.Minute
	// longestStop is how much time the program may need to stop. Its users have to allow it that much.
	longestStop = 10 * time.Second
	// testContent is in documents and must never be in a log.
	testContent = "content-of-a-document"
	testVersion = "1.2.3-test"
)

// programFolder has the program that buildProgram builds. TestMain removes it.
var programFolder string

func TestMain(m *testing.M) {
	code := m.Run()
	if programFolder != "" {
		os.RemoveAll(programFolder)
	}
	os.Exit(code)
}

// buildProgram builds the program once for all tests, with the race detector if the tests have it, and returns its file.
var buildProgram = sync.OnceValues(func() (string, error) {
	var err error
	if programFolder, err = os.MkdirTemp("", "opendivdb-program-*"); err != nil {
		return "", err
	}
	file := filepath.Join(programFolder, "opendivdb")
	arguments := []string{"build", "-o", file, "-ldflags", "-X main.version=" + testVersion}
	if information, found := debug.ReadBuildInfo(); found && slices.Contains(information.Settings, debug.BuildSetting{Key: "-race", Value: "true"}) {
		arguments = append(arguments, "-race")
	}
	if output, err := exec.Command("go", append(arguments, ".")...).CombinedOutput(); err != nil {
		return "", fmt.Errorf("building the program: %w\n%s", err, output)
	}
	return file, nil
})

// output collects what a program prints.
type output struct {
	mutex   sync.Mutex
	content bytes.Buffer
	// news is closed and replaced with each piece.
	news chan struct{}
}

func (o *output) Write(content []byte) (int, error) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	close(o.news)
	o.news = make(chan struct{})
	return o.content.Write(content)
}

func (o *output) read() (content string, news <-chan struct{}) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return o.content.String(), o.news
}

func (o *output) String() string {
	content, _ := o.read()
	return content
}

// lines returns the finished lines that have all the texts.
func (o *output) lines(texts ...string) []string {
	var found []string
	for line := range strings.Lines(o.String()) {
		isWanted := !slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(line, text) })
		if isWanted && strings.HasSuffix(line, "\n") {
			found = append(found, strings.TrimSuffix(line, "\n"))
		}
	}
	return found
}

// program is the real program in a process of its own.
type program struct {
	*testing.T
	*output
	process *os.Process
	// ended is closed when the program has ended and everything that it printed was read. Its exit code is in code then.
	ended chan struct{}
	code  int
}

// start runs the program with the secrets for tests in its environment. It ends with the test at the latest, also if that runs
// out of time.
func start(t *testing.T, arguments ...string) *program {
	t.Helper()
	started := &output{news: make(chan struct{})}
	return startWith(t, started, func(command *exec.Cmd) { command.Stdout, command.Stderr = started, started }, arguments...)
}

// startWith lets change prepare the command.
func startWith(t *testing.T, printed *output, change func(command *exec.Cmd), arguments ...string) *program {
	t.Helper()
	file, err := buildProgram()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if deadline, found := t.Deadline(); found {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-5*time.Second))
		t.Cleanup(cancel)
	}
	command := exec.CommandContext(ctx, file, arguments...)
	command.Env = os.Environ()
	for i := 0; i < len(testVariables); i += 2 {
		command.Env = append(command.Env, testVariables[i]+"="+testVariables[i+1])
	}
	command.WaitDelay = 5 * time.Second
	change(command)
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	started := &program{T: t, output: printed, process: command.Process, ended: make(chan struct{})}
	go func() {
		defer close(started.ended)
		_ = command.Wait() // The exit code says the same.
		started.code = command.ProcessState.ExitCode()
	}()
	t.Cleanup(func() {
		_ = started.process.Kill() // Usually it has ended already.
		<-started.ended
		for _, secret := range []string{testPassword, testKey, testContent} {
			if strings.Contains(printed.String(), secret) {
				t.Errorf("the program printed %q", secret)
			}
		}
		if t.Failed() {
			t.Logf("opendivdb %q printed:\n%s", arguments, printed)
		}
	})
	return started
}

// waitFor waits for a line with all the texts and returns the first one.
func (p *program) waitFor(texts ...string) string {
	p.Helper()
	limit := time.After(longestWait)
	for hasEnded := false; ; {
		_, news := p.read()
		if found := p.lines(texts...); len(found) > 0 {
			return found[0]
		}
		if hasEnded {
			p.Fatalf("the program ended with code %d before it printed %q", p.code, texts)
		}
		select {
		case <-news:
		case <-p.ended:
			hasEnded = true
		case <-limit:
			p.Fatalf("the program did not print %q", texts)
		}
	}
}

// expectNone reports an error if there is a line with all the texts.
func (p *program) expectNone(texts ...string) {
	p.Helper()
	if found := p.lines(texts...); len(found) > 0 {
		p.Errorf("the program printed %q", found)
	}
}

func (p *program) send(signal os.Signal) {
	p.Helper()
	if err := p.process.Signal(signal); err != nil {
		p.Fatal(err)
	}
}

// expectEnd waits until the program ends by itself.
func (p *program) expectEnd(code int) {
	p.Helper()
	select {
	case <-p.ended:
	case <-time.After(longestWait):
		p.Fatal("the program does not end")
	}
	if p.code != code {
		p.Errorf("the program ended with code %d, want %d", p.code, code)
	}
}

// stop ends the program with the signal that Docker sends, and expects that it ends in time and without an error.
func (p *program) stop() {
	p.Helper()
	started := time.Now()
	p.send(syscall.SIGTERM)
	p.expectEnd(0)
	if took := time.Since(started); took > longestStop {
		p.Errorf("the program needed %v to stop, want at most %v", took, longestStop)
	}
}

// testSettings is for a database whose port the system chooses.
const testSettings = `
address: "127.0.0.1:0"
self_signed_folder: "certificate"
database:
  path: "data"
`

// system is a computer on which the program runs, with a settings file for all commands.
type system struct {
	*testing.T
	folder string
	file   string
}

func newSystem(t *testing.T, content string) *system {
	t.Helper()
	folder := t.TempDir()
	return &system{T: t, folder: folder, file: writeFile(t, content, folder, "opendivdb.yml")}
}

func (s *system) data() string { return filepath.Join(s.folder, "data") }

func (s *system) start(command string) *program {
	s.Helper()
	return start(s.T, command, "--config", s.file)
}

// serve starts the database and waits until clients can connect.
func (s *system) serve() *program {
	s.Helper()
	serving := s.start("serve")
	serving.waitFor("clients can connect")
	return serving
}

var addressPattern = regexp.MustCompile(` address=(\S+)`)

// address returns the address in the line with a message.
func (p *program) address(message string) string {
	p.Helper()
	found := addressPattern.FindStringSubmatch(p.waitFor(message))
	if found == nil {
		p.Fatalf("there is no address with %q", message)
	}
	return found[1]
}

// connect returns the database that a program serves on a system.
func (s *system) connect(serving *program) *client.Database {
	s.Helper()
	return s.connectWith(serving, "certificate")
}

// connectWith does the same with another self_signed_folder.
func (s *system) connectWith(serving *program, certificateFolder string) *client.Database {
	s.Helper()
	database, err := client.Connect(s.Context(), client.Config{
		Address:  serving.address("clients can connect"),
		Password: testPassword,
		CAFile:   filepath.Join(s.folder, certificateFolder, certificateFileName),
	})
	if err != nil {
		s.Fatal(err)
	}
	s.Cleanup(func() { database.Close() })
	return database
}

func (s *system) write(database *client.Database, collection, id string) {
	s.Helper()
	if _, err := database.Collection(collection).Write(s.Context(), id, testContent); err != nil {
		s.Fatal(err)
	}
}

// allFiles returns the paths and the content of all files below a folder.
func allFiles(t testing.TB, folder string) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := filepath.WalkDir(folder, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			found[path] = "folder"
			return err
		}
		content, err := os.ReadFile(path)
		found[path] = string(content)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// occupy listens at an address of this computer until the test ends.
func occupy(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener.Addr().String()
}
