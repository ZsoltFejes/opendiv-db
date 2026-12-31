package server

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// The database decides which names are too long, and not the limit for headers.
func TestLongestNames(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		password := strings.Repeat("x", 1024)
		running := started(t, func(config *Config) { config.Password = password })
		client := running.client(t, version)
		client.password = password
		name := strings.Repeat("\U0001f34e", 255) // No disk takes more than 255 characters, which have at most 4 bytes.
		id := strings.Repeat("\U0001f34e", 256)   // This is the longest ID.
		received := client.ask(t, http.MethodGet, documentTarget(name, id), "", "If-Match", `"`+strings.Repeat("x", 100)+`"`)
		if err := received.problem(t); !errors.Is(err, opendivdb.ErrNotFound) && !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("the answer is %d %v", received.status, err)
		}
		client.ask(t, http.MethodPut, documentTarget("Fruits", id), "1").document(t)
		if document := client.ask(t, http.MethodGet, documentTarget("Fruits", id), "").document(t); document.ID != id {
			t.Errorf("the document has the ID %q", document.ID)
		}
		received = client.ask(t, http.MethodPut, documentTarget("Fruits", id+"x"), "1")
		expectProblem(t, "one byte more", received, http.StatusBadRequest, opendivdb.ErrInvalidName)
	})
}

// Whoever runs the server must see that the disk is full, but not what somebody wanted to save.
func TestErrorsOfServerAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		for path, err := range map[string]error{
			"/full":        fmt.Errorf("writing %s: %w", secret, &os.PathError{Op: "write", Path: secret, Err: syscall.ENOSPC}),
			"/unknown":     errors.New(secret),
			"/unavailable": fmt.Errorf("%w: %s: %w", opendivdb.ErrUnavailable, secret, syscall.EIO),
			"/missing":     fmt.Errorf("%w: %s", opendivdb.ErrNotFound, secret),
			"/changed":     fmt.Errorf("%w: %s: %w", opendivdb.ErrChanged, secret, syscall.ENOENT),
		} {
			running.server.routes[path] = map[string]route{http.MethodGet: {answer: func(*exchange, names) error { return err }}}
		}
		running.start(t)
		running.write(t, "Fruits", "apple", 1)
		running.damage(t, "Fruits", "damaged", secret)
		client := running.client(t, http2)
		expect := func(when string, want ...string) {
			t.Helper()
			synctest.Wait()
			var got []string
			for _, line := range running.logged(t, "could not answer") {
				if line["level"] != "ERROR" || line["latest_address"] != "client 1" {
					t.Errorf("%s: a line of the log is %v", when, line)
				}
				got = append(got, fmt.Sprintf("%v %v %v", line["count"], line["code"], line["cause"]))
			}
			slices.Sort(got) // Lines of the same minute have no order.
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: the log has %q, want %q", when, got, want)
			}
		}
		for path, count := range map[string]int{"/full": 30, "/unknown": 2, "/unavailable": 3, "/missing": 1, "/changed": 1,
			documentTarget("Fruits", "damaged"): 4, documentTarget("Fruits", "pear"): 1} {
			for range count {
				client.ask(t, http.MethodGet, path, "")
			}
		}
		expect("before the minute is over")
		time.Sleep(time.Minute)
		want := []string{
			"2 unknown <nil>",
			"3 unavailable " + syscall.EIO.Error(),
			"30 unknown " + syscall.ENOSPC.Error(),
			"4 unreadable <nil>",
		}
		expect("after a minute", want...)
		client.ask(t, http.MethodGet, "/full", "")
		time.Sleep(time.Hour)
		expect("after another error", append([]string{"1 unknown " + syscall.ENOSPC.Error()}, want...)...)
	})
}

func TestErrorOfDiskIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		testdamage.List(t, disk.System{}, folder, "Loop", testdamage.InUse)
		if err := os.Symlink("Loop", filepath.Join(folder, "Loop")); err != nil {
			t.Fatal(err)
		}
		running := prepareIn(t, folder, nil)
		running.start(t)
		received := running.client(t, http2).ask(t, http.MethodPut, documentTarget("Loop", "pear"), `"`+secret+`"`)
		expectProblem(t, "saving in a link that leads to itself", received, http.StatusServiceUnavailable, opendivdb.ErrUnavailable)
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		lines := running.logged(t, "could not answer")
		if len(lines) != 1 || lines[0]["count"] != 1.0 || lines[0]["code"] != "unavailable" || lines[0]["cause"] != syscall.ELOOP.Error() {
			t.Errorf("the log has %v", lines)
		}
	})
}
