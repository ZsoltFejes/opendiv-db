//go:build docker

package main

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const (
	image = "opendivdb-test"
	// longestWait is enough for a backup to notice a dead connection and to compare both copies.
	longestWait = 2 * time.Minute
	fillCount   = "5000"
)

func TestMain(m *testing.M) {
	build := exec.Command("docker", "build", "--quiet", "--tag", image, "--file", "Dockerfile", "../..")
	if output, err := build.CombinedOutput(); err != nil {
		fmt.Printf("docker build: %v\n%s", err, output)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// environment is a network of its own, with the containers and volumes of one test. All names start with prefix.
type environment struct {
	testing.TB
	prefix string
	// mode is "ro" if the program must not write to the volumes of start.
	mode string
}

func newEnvironment(t *testing.T) *environment {
	t.Parallel()
	e := &environment{TB: t, prefix: fmt.Sprintf("%s-%06d-", image, rand.IntN(1_000_000)), mode: "rw"}
	e.docker("network", "create", e.prefix+"network")
	t.Cleanup(func() { e.docker("network", "rm", e.prefix+"network") })
	return e
}

func (e *environment) try(arguments ...string) (string, error) {
	output, err := exec.Command("docker", arguments...).CombinedOutput()
	return strings.TrimSpace(string(output)), err
}

func (e *environment) docker(arguments ...string) string {
	e.Helper()
	output, err := e.try(arguments...)
	if err != nil {
		e.Fatalf("docker %s: %v\n%s", strings.Join(arguments, " "), err, output)
	}
	return output
}

// volume creates a volume and returns its name.
func (e *environment) volume(name string, options ...string) string {
	e.Helper()
	e.docker(append(append([]string{"volume", "create"}, options...), e.prefix+name)...)
	e.Cleanup(func() { e.docker("volume", "rm", e.prefix+name) })
	return e.prefix + name
}

// start runs the program in a container that the others reach under its name.
func (e *environment) start(name, volume string, command ...string) {
	e.Helper()
	e.Cleanup(func() { _, _ = e.try("rm", "--force", e.prefix+name) }) // The test may have removed it.
	e.docker(append([]string{"run", "--detach", "--name", e.prefix + name, "--network", e.prefix + "network",
		"--network-alias", name, "--env", "OPENDIVDB_KEY=only for tests, 26 characters", "--volume", volume + ":/data:" + e.mode, image},
		command...)...)
}

func (e *environment) startMain(volume string, options ...string) {
	e.Helper()
	e.start("main", volume, append([]string{"main", "/data"}, options...)...)
}

func (e *environment) startBackup(volume string) {
	e.Helper()
	e.start("backup", volume, "backup", "/data", "main:7400")
}

// remove ends a container the way Docker and Kubernetes do, and expects that the program ends without an error.
func (e *environment) remove(name string) {
	e.Helper()
	e.docker("stop", e.prefix+name)
	if code := e.docker("inspect", "--format", "{{.State.ExitCode}}", e.prefix+name); code != "0" {
		e.Errorf("%s ended with exit code %s:\n%s", name, code, e.docker("logs", "--tail", "5", e.prefix+name))
	}
	e.docker("rm", e.prefix+name)
}

// once runs a command of the program until it ends.
func (e *environment) once(volume string, command ...string) {
	e.Helper()
	e.docker(append([]string{"run", "--rm", "--volume", volume + ":/data", image}, command...)...)
}

// asRoot runs a shell command with a volume.
func (e *environment) asRoot(volume, command string) string {
	e.Helper()
	return e.docker("run", "--rm", "--user", "root", "--entrypoint", "sh", "--volume", volume+":/data", image, "-c", command)
}

func (e *environment) expectEqual(mainVolume, backupVolume string) {
	e.Helper()
	e.Log(e.docker("run", "--rm", "--volume", mainVolume+":/main", "--volume", backupVolume+":/backup", image,
		"compare", "/main", "/backup"))
}

// now is the time of the computer that runs the containers, which can be a virtual machine.
func (e *environment) now() time.Time {
	e.Helper()
	now, err := time.Parse(time.RFC3339Nano, e.docker("info", "--format", "{{.SystemTime}}"))
	if err != nil {
		e.Fatal(err)
	}
	return now
}

// waitForStatus waits until the running backup prints a status with which isExpected agrees.
func (e *environment) waitForStatus(description string, isExpected func(statusLine) bool) {
	e.Helper()
	var last string
	for deadline := time.Now().Add(longestWait); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		last = e.docker("logs", "--tail", "1", e.prefix+"backup")
		var status statusLine
		if err := json.Unmarshal([]byte(last), &status); err == nil && isExpected(status) {
			return
		}
	}
	e.Fatalf("the backup is not %s. Its last line is %s", description, last)
}

// waitUntilCopied waits until the backup has every change that was made before the call.
func (e *environment) waitUntilCopied() {
	e.Helper()
	now := e.now()
	e.waitForStatus("up to date", func(status statusLine) bool {
		return status.Connected && status.UpToDate.After(now) && status.NotCopied == 0 && status.Problem == ""
	})
}

// expectFailure waits until a container ends by itself, and expects an error with a text.
func (e *environment) expectFailure(name, text string) {
	e.Helper()
	for deadline := time.Now().Add(longestWait); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		state := e.docker("inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", e.prefix+name)
		if strings.HasPrefix(state, "true") {
			continue
		}
		log := e.docker("logs", "--tail", "1", e.prefix+name)
		e.Logf("%s: %s", name, log)
		if state != "false 1" || !strings.Contains(log, text) {
			e.Errorf("%s ended with state %q and the message %q, want exit code 1 and %q", name, state, log, text)
		}
		e.docker("rm", e.prefix+name)
		return
	}
	e.Fatalf("%s did not end", name)
}

func TestInterruptions(t *testing.T) {
	e := newEnvironment(t)
	mainVolume, backupVolume := e.volume("main"), e.volume("backup")
	e.once(mainVolume, "fill", "/data", fillCount)
	e.startMain(mainVolume, "writing")
	e.startBackup(backupVolume)
	e.waitUntilCopied()

	for range 5 {
		for _, name := range []string{"main", "backup"} {
			time.Sleep(rand.N(time.Second))
			e.docker("kill", e.prefix+name)
			time.Sleep(rand.N(time.Second))
			e.docker("start", e.prefix+name)
		}
	}
	e.waitUntilCopied()

	started := time.Now()
	e.docker("network", "disconnect", e.prefix+"network", e.prefix+"main")
	e.waitForStatus("reporting the interruption", func(status statusLine) bool { return !status.Connected && status.Problem != "" })
	e.Logf("the interruption was noticed after %v", time.Since(started).Round(time.Second))
	started = time.Now()
	e.docker("network", "connect", "--alias", "main", e.prefix+"network", e.prefix+"main")
	e.waitUntilCopied()
	e.Logf("the backup was up to date again after %v", time.Since(started).Round(time.Second))

	// New containers with the old volumes. The main copy no longer writes, so both copies become equal.
	e.remove("main")
	e.remove("backup")
	e.startBackup(backupVolume)
	e.startMain(mainVolume)
	e.waitUntilCopied()
	e.remove("backup")
	e.remove("main")
	e.expectEqual(mainVolume, backupVolume)
}

func TestPromote(t *testing.T) {
	e := newEnvironment(t)
	oldVolume, promotedVolume, newVolume := e.volume("old"), e.volume("promoted"), e.volume("new")
	e.once(oldVolume, "fill", "/data", fillCount)
	e.startMain(oldVolume)
	e.startBackup(promotedVolume)
	e.waitUntilCopied()
	e.remove("main")
	e.remove("backup")

	e.once(promotedVolume, "promote", "/data")
	e.startMain(promotedVolume, "writing")
	e.startBackup(newVolume)
	e.waitUntilCopied()
	e.remove("main")
	e.startMain(promotedVolume)
	e.waitUntilCopied()
	e.remove("backup")
	e.remove("main")
	e.expectEqual(promotedVolume, newVolume)
}

func TestEmptyVolumeInPlaceOfTheMainCopy(t *testing.T) {
	e := newEnvironment(t)
	mainVolume, backupVolume, emptyVolume := e.volume("main"), e.volume("backup"), e.volume("empty")
	e.once(mainVolume, "fill", "/data", fillCount)
	e.startMain(mainVolume)
	e.startBackup(backupVolume)
	e.waitUntilCopied()
	e.remove("main")
	e.startMain(emptyVolume)
	e.expectFailure("backup", "the backup stopped to protect its documents")
	e.remove("main")
	e.expectEqual(mainVolume, backupVolume)

	e.startMain(mainVolume)
	e.startBackup(backupVolume)
	e.waitUntilCopied()
}

func TestVolumeWithoutPermission(t *testing.T) {
	for name, test := range map[string]struct{ owner, mode, text string }{
		"another owner": {owner: "root", mode: "rw", text: "permission denied"},
		"read-only":     {owner: "opendivdb", mode: "ro", text: "read-only file system"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnvironment(t)
			mainVolume, backupVolume := e.volume("main"), e.volume("backup")
			e.once(mainVolume, "fill", "/data", "10")
			for _, volume := range []string{mainVolume, backupVolume} {
				// Docker gives an empty volume to the user of the image again. New Linux volumes have this folder.
				e.asRoot(volume, "mkdir /data/lost+found && chown -R "+test.owner+" /data")
			}
			const listFiles = "cd /data && find . -type f | sort | xargs md5sum"
			before := e.asRoot(mainVolume, listFiles)
			e.mode = test.mode
			e.startMain(mainVolume)
			e.expectFailure("main", test.text)
			e.startBackup(backupVolume)
			e.expectFailure("backup", test.text)
			if after := e.asRoot(mainVolume, listFiles); after != before {
				t.Errorf("the files changed from\n%s\nto\n%s", before, after)
			}
		})
	}
}

// A volume that is full must not damage anything, and copying goes on when there is space again.
func TestFullVolume(t *testing.T) {
	const useSpace, freeSpace = "dd if=/dev/zero of=/data/.filler bs=4k 2>/dev/null; df /data | tail -1", "rm /data/.filler"
	for _, full := range []string{"main", "backup"} {
		t.Run(full, func(t *testing.T) {
			e := newEnvironment(t)
			volumes := make(map[string]string)
			for _, name := range []string{"main", "backup"} {
				volumes[name] = e.volume(name, "--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", "o=size=64m,uid=1000")
				// Such a volume is empty again when no container uses it.
				holder := e.prefix + "holder-" + name
				e.docker("run", "--detach", "--name", holder, "--entrypoint", "sleep", "--volume", volumes[name]+":/data", image, "1000")
				e.Cleanup(func() { e.docker("rm", "--force", holder) })
			}
			e.once(volumes["main"], "fill", "/data", "1000")
			e.startMain(volumes["main"], "writing")
			e.startBackup(volumes["backup"])
			e.waitUntilCopied()

			e.Log(e.docker("exec", e.prefix+full, "sh", "-c", useSpace))
			if full == "backup" {
				e.waitForStatus("reporting the full volume", func(status statusLine) bool {
					return strings.Contains(status.Problem, "no space left on device")
				})
			} else {
				time.Sleep(3 * time.Second)
				if log := e.docker("logs", e.prefix+"main"); !strings.Contains(log, "no space left on device") {
					e.Errorf("the main copy did not report the full volume: %s", log)
				}
			}
			e.docker("exec", e.prefix+full, "sh", "-c", freeSpace)
			e.waitUntilCopied()
			e.remove("main")
			e.startMain(volumes["main"])
			e.waitUntilCopied()
			e.remove("backup")
			e.remove("main")
			e.expectEqual(volumes["main"], volumes["backup"])
		})
	}
}
