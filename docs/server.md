# opendiv-db as a server

The program `opendivdb` offers a database to several programs over the network. Go programs use it with the package `client`, the SDK, which has the same methods as the package `opendivdb`. The connection is always encrypted.

- [First steps](#first-steps)
- [The SDK](#the-sdk)
- [Settings](#settings)
- [Certificates](#certificates)
- [Starting, stopping and the log](#starting-stopping-and-the-log)
- [Deleting and restoring collections](#deleting-and-restoring-collections)
- [Live backup](#live-backup)
- [Switching over to the backup](#switching-over-to-the-backup)
- [When something went wrong](#when-something-went-wrong)
- [Containers](#containers)
- [Offering the database of a Go program](#offering-the-database-of-a-go-program)
- [Speed and limits](#speed-and-limits)
- [Errors](#errors)

## First steps

You need Go 1.27 or newer, Linux or macOS, OpenSSL, and a checkout of this repository in the folder `opendiv-db`. The program and the SDK are used from there.

Build the program into a folder next to the checkout, and create the secrets there:

```sh
mkdir chat
(cd opendiv-db && go build -o ../chat/opendivdb ./cmd/opendivdb)
cd chat
mkdir secrets
(umask 077; for name in password encryption_key salt; do openssl rand -hex 32 > secrets/$name; done)
```

With `umask 077`, only you can read the files.

**Keep a copy of `encryption_key` and `salt` in a safe place.** Without them, nobody can read the documents any more, and neither can be replaced later.

Save the settings as `opendivdb.yml`:

```yaml
address: "localhost:7500"
password_file: "secrets/password"
self_signed_folder: "certificate"
database:
  path: "data"
  encryption_key_file: "secrets/encryption_key"
  salt_file: "secrets/salt"
  flush_writes: true
```

Start the database and leave it running:

```sh
./opendivdb serve --config opendivdb.yml
```

It is ready when the log says `clients can connect`:

```
time=2026-01-15T10:00:00.000Z level=INFO msg="starting the database" version=development
time=2026-01-15T10:00:00.000Z level=INFO msg="clients need this file to trust the server, as their CA file" certificate=/home/anna/chat/certificate/server.crt
time=2026-01-15T10:00:00.000Z level=INFO msg="clients can connect" address=127.0.0.1:7500
```

Now a program that uses it. It is a small chat: it sends each line that you type, and shows what everybody writes. Save it as `main.go`:

```go
// Command chat sends the lines that somebody types, and shows the messages of everybody.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
)

type Message struct {
	Author string
	Text   string
	SentAt time.Time
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: chat NAME")
	}
	if err := chat(context.Background(), os.Args[1]); err != nil {
		log.Fatal(err)
	}
}

func chat(ctx context.Context, author string) error {
	password, err := os.ReadFile("secrets/password")
	if err != nil {
		return err
	}
	connecting, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	database, err := client.Connect(connecting, client.Config{
		Address:  "localhost:7500",
		Password: strings.TrimSpace(string(password)),
		CAFile:   "certificate/server.crt",
	})
	if err != nil {
		return err
	}
	defer database.Close()

	// Each conversation is a collection, and each message a document.
	messages := database.Collection("room-42")

	// A query returns the documents once.
	own, err := messages.Where("Author", "==", author).Documents(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("You have written %d messages. Type a line and press Enter, or Ctrl+D to leave.\n", len(own))

	// A subscription returns the result again each time it changes, whoever changes it.
	latest, err := messages.OrderBy("SentAt", opendivdb.Descending).Limit(50).Subscribe(ctx)
	if err != nil {
		return err
	}
	defer latest.Unsubscribe()
	showing, stop := context.WithCancel(ctx)
	defer stop()
	go show(showing, latest)

	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		if _, err := messages.Add(ctx, Message{Author: author, Text: lines.Text(), SentAt: time.Now()}); err != nil {
			return err
		}
	}
	return lines.Err()
}

// show prints each message once, until ctx or the subscription ends.
func show(ctx context.Context, latest *client.Subscription) {
	shown := make(map[string]bool)
	for {
		documents, err := latest.Next(ctx)
		if ctx.Err() != nil {
			return // The program ends.
		}
		if err != nil {
			log.Print(err)
			if errors.Is(err, opendivdb.ErrSubscriptionClosed) {
				return // The subscription is over, for example because the password was changed.
			}
			continue // The subscription goes on.
		}
		// The latest message is the first one, so this goes from the last to the first.
		for index := len(documents) - 1; index >= 0; index-- {
			document := documents[index]
			if shown[document.ID] {
				continue
			}
			shown[document.ID] = true
			var message Message
			if err := document.DataTo(&message); err != nil {
				log.Print(err)
				continue
			}
			fmt.Printf("%s: %s\n", message.Author, message.Text)
		}
	}
}
```

Open a second terminal in the folder `chat`. Tell Go where the SDK is, and start the program:

```sh
go mod init chat
go mod edit -replace github.com/ZsoltFejes/opendiv-db/v4=../opendiv-db
go mod tidy
go run . Anna
```

Type something. Then open a third terminal and start `go run . Ben` there: both see what the other one writes.

## The SDK

`client.Connect` returns the database, and from there on, everything has the same name as in the package. The [README](../README.md) describes filters, sorting, paging and `WriteIfUnchanged`. These are the differences:

| Package `opendivdb` | Package `client` |
|---|---|
| `opendivdb.Open(config)` | `client.Connect(ctx, config)`, and `Close` at the end |
| `messages.Add(value)` | `messages.Add(ctx, value)`. Each method that uses the network takes a context first |
| One program has the folder | Any number of programs can be connected |
| `ErrNotFound`, `ErrChanged`, `ErrInvalidFilter` and so on | The same errors of the package `opendivdb`, and `client.ErrWrongPassword`, `client.ErrTooLarge`, `client.ErrTooManySubscriptions` and `client.ErrClosed` |
| `DeleteCollection`, `RestoreCollection`, `DeletedCollections` | The same, with a context. The setting `database.keep_deleted` of the server says how long a collection can be restored |
| `Source`, `Replica`, `Promote`, `WatchChanges`, `All`, `AllAfter`, `Stored`, `Check` | Not there. They need the files |

Create one `client.Database` for the whole program and share it. All requests and subscriptions use a few connections together, and everything can be used from several goroutines at once.

A complete result travels over the network and is held in memory on both sides. So ask for one page with `Limit`, and for older documents with `After`:

```go
latest := messages.OrderBy("SentAt", opendivdb.Descending).Limit(50)
documents, err := latest.Documents(ctx)
if err != nil {
	return err
}
if len(documents) > 0 {
	older, err := latest.After(documents[len(documents)-1]).Documents(ctx) // the 50 before them
	if err != nil {
		return err
	}
	documents = append(documents, older...)
}
```

### When the connection breaks

**A change** (`Add`, `Write`, `WriteIfUnchanged`, `Delete`, `DeleteCollection`, `RestoreCollection`) returns the error and is not repeated. The server may have carried it out or not. What you can do:

- To repeat adding safely, create the ID yourself, use `Write` instead of `Add`, and repeat it with the same ID and value.
- Repeating a `Write` to a document that others change too can overwrite their change. Use `WriteIfUnchanged`, and read the document again before you repeat it.

**The next request** connects again by itself. `Connect` is not needed again. A request without a time limit in its context gives up after a minute without a connection, or when the server does not react for 45 seconds.

**A subscription** connects again by itself, after 1 second at first and then at most every 10 seconds. `Next` waits meanwhile **and does not tell you**. After that, it returns the current result if it is another one than before. If you need to know whether the server can be reached, send another request, for example `database.Collections(ctx)`.

**If an error of `Next` is `opendivdb.ErrSubscriptionClosed`, the subscription is over**, and every later call returns the same. Compare with `errors.Is`, because the text starts with the reason. That happens

- if the password, the certificate or the query itself is refused. Write it to your log and tell somebody, because the program gets no more changes. After you have solved it, subscribe again;
- after `Unsubscribe` or `Close`.

After every other error, call `Next` again. The subscription goes on, and `Next` waits, so no pause is needed:

- The server answers but has refused the subscription for about a minute, for example because there are too many. Until it succeeds, the last result can be outdated.
- The query fails, for example with `ErrInvalidFilter` because somebody saved another type in the field. `Next` then waits for the next change.

If the context of `Next` has ended, it returns the error of the context. `show` in the example above treats all three cases.

The context of `Subscribe` is only for starting. The subscription lasts until `Unsubscribe` or `Close`. After `Unsubscribe`, it takes a moment until its place on the server is free.

### Moving from the package to the server

1. Stop the program that uses the folder of the database, for good: [only one program may use it](#settings).
2. When it has ended, make a copy of the folder with `cp -RLp data data-copy`. With `L`, it also has the documents of a collection that is a link to another folder.
3. Write the encryption key and the salt that the program used into the files of the settings, and set `database.path` to the folder. If the database is not encrypted, write `encrypted: false` below `database:` instead.
4. Make sure that the user who runs `opendivdb` may write to the folder and everything in it. If nobody else should read it, use `chmod -R go-rwx data`, and the same for folders that collections link to: files that exist already keep their permissions.
5. Start `serve`, and look for documents that you know before you change any program. **A wrong `database.path` is no error**: `serve` creates the folder and offers an empty database. These lines print what is there:

   ```go
   collections, err := database.Collections(ctx)
   if err != nil {
   	return err
   }
   for _, collection := range collections {
   	documents, err := database.Collection(collection.Name).Documents(ctx)
   	fmt.Println(collection.Name, len(documents), err)
   }
   ```

6. Replace `Open` by `Connect` in the program, and add a context to each call.

## Settings

All commands read the same file, so a system with the backup can become the main copy without another one. Each command checks only what it needs, but an unknown key is always an error. Relative paths start at the folder of the settings file.

```yaml
address: ":7500"
password_file: "/etc/opendivdb/secrets/password"

certificate: "server.crt"
certificate_key: "server.key"
# self_signed_folder: "certificate"
# server_names: ["db.example"]

max_document_size: 16777216
max_connections: 1000
max_subscriptions: 1000

database:
  path: "/var/lib/opendivdb/data"
  encryption_key_file: "/etc/opendivdb/secrets/encryption_key"
  salt_file: "/etc/opendivdb/secrets/salt"
  flush_writes: true
  memory_limit: 64
  keep_deleted: 90

backup:
  listen: ":7400"
  main: "db.example:7400"
  key_file: "/etc/opendivdb/secrets/backup_key"
```

For the default of a number, leave out its line. 0 is an error.

| Key | Meaning |
|---|---|
| `address` | Where clients connect. `":7500"` is every address of this computer, `"localhost:7500"` only programs on it. Needed by `serve`. |
| `password_file` | File with the password, at least 16 characters and at most 1,024 bytes. Needed by `serve`. |
| `certificate`, `certificate_key` | Your own certificate and its key, see [Certificates](#certificates). |
| `self_signed_folder` | Folder for a certificate that `serve` creates. Used if the two above are missing. It must not be inside the folder of the database. |
| `server_names` | More names and IP addresses for that certificate. |
| `max_document_size` | Size of the largest document that clients can save, in bytes. Default: 16777216 (16 MiB). |
| `max_connections` | Default: 1000. One program with the SDK needs one connection for 100 requests and subscriptions at the same time. |
| `max_subscriptions` | For all clients together. Default: 1000. |
| `database.path` | Folder of the database. Needed by all commands. If it does not exist, `serve` creates an empty database there. Only one program can use it at a time. A second one ends with an error. |
| `database.encryption_key_file`, `database.salt_file` | Files with the encryption key, at least 26 characters, and the salt. |
| `database.encrypted` | Write `false` if the documents should not be encrypted. Otherwise, nothing starts without an encryption key, because a key cannot be added later. |
| `database.flush_writes` | `true`: saving waits until the document is on the drive, so that a power failure cannot undo it. Default: `false`, which is faster, but a power failure can undo about the last second. Recommended for a server, because several programs rely on it. |
| `database.memory_limit` | Memory for finding documents quickly, in MB. Default: 64. With less than all documents need, reading becomes slower. Queries, and starting after a crash, need more on top of it, see [Speed and limits](#speed-and-limits). |
| `database.keep_deleted` | How long a deleted collection can be restored: whole days, at least 1, or `never` to keep it for ever. Default: 90. Only the time counts in which the database runs. See [Deleting and restoring collections](#deleting-and-restoring-collections). |
| `backup.listen` | Where a backup connects. Without it, `serve` has no backup. |
| `backup.main` | Address of the main copy. Needed by `backup`. |
| `backup.key_file` | File with the key that the main copy and the backup share, at least 26 characters. |

### Secrets

The settings file never contains a secret. Each one comes from its own file or from an environment variable, but not from both:

| Secret | Setting | Variable |
|---|---|---|
| Password | `password_file` | `OPENDIVDB_PASSWORD` |
| Encryption key | `database.encryption_key_file` | `OPENDIVDB_ENCRYPTION_KEY` |
| Salt | `database.salt_file` | `OPENDIVDB_SALT` |
| Key of the backup | `backup.key_file` | `OPENDIVDB_BACKUP_KEY` |

Create each with `openssl rand -hex 32`, and do not invent one. Whoever reaches the port for clients can try out as many passwords as they like. With the port for backups it is worse: one connection is enough to try out keys on another computer afterwards, which nobody notices, and the right one gives all documents. Only long random secrets help against that. One line break at the end of a file does not count, everything else does. A program that reads the same file must remove the line break too.

There is one password for everything, without users and permissions: whoever has it can read, change and delete everything. Give it to your backends and never to an app or a browser.

**To change it**, change the file, start `serve` again, and give it to the programs. Subscriptions of programs with the old one end. **If you have a backup, change the file on its system too.** This is true for every secret, the certificate and the settings: otherwise, you notice the difference on the day on which the backup takes over. The encryption key and the salt can never be changed.

Only the user of the program can read the files that it creates, except `server.crt`, which is for everybody.

## Certificates

The server uses only TLS 1.3, and a client always checks the certificate. Neither can be switched off. The name in `client.Config.Address` must be in the certificate.

**Self-signed:** With `self_signed_folder`, the first start creates `server.crt` and `server.key` in it, valid for 10 years. The certificate is for `localhost`, `127.0.0.1`, `::1`, the name of the computer, and what `server_names` has. So write the name that clients use into `server_names` before the first start. Copy `server.crt` to the clients and name it in `CAFile`. It is not secret. `server.key` is, and only the systems of the main copy and of the backup have it.

If you add a name later, `serve` does not start until you delete both files. It creates others then, and every client needs the other `server.crt`. Copy both files to the system of the backup too.

**Your own certificate:** Set `certificate` and `certificate_key`. The file of the certificate also has the ones in between, if there are any, with that of the server first. If it comes from a public authority, leave `CAFile` empty. If it comes from your own authority, `CAFile` is the certificate of that authority. This creates an authority and a certificate for `db.example`:

```sh
openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -subj "/CN=Example authority" -addext "basicConstraints=critical,CA:TRUE" -keyout ca.key -out ca.crt
openssl req -newkey rsa:3072 -nodes -subj "/CN=db.example" -keyout server.key -out server.csr
printf "subjectAltName=DNS:db.example,DNS:localhost\nextendedKeyUsage=serverAuth\n" > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -extfile server.ext -out server.crt
chmod 600 ca.key server.key
```

The clients need `ca.crt`, the server needs `server.crt` and `server.key`. Keep `ca.key` away from the server: whoever has it can pretend to be any server.

A renewed certificate is used only after `serve` was started again. Subscriptions survive that. Copy it and its key to the system of the backup too, each time. `CAFile` is read by `Connect`, so programs have to connect again if that file changes. It can contain several certificates, so you can give the clients the next one in advance.

## Starting, stopping and the log

```
opendivdb serve         --config FILE    runs the database
opendivdb backup        --config FILE    runs a live backup of a database on another system
opendivdb promote       --config FILE    makes the backup an ordinary database; the backup must be stopped
opendivdb rebuild-list  --config FILE    writes a damaged or missing list of the collections again; the program that uses the database must be stopped
opendivdb version

opendivdb collections         --config FILE         lists the collections, also the deleted ones that can be restored
opendivdb delete-collection   --config FILE NAME    deletes a collection
opendivdb restore-collection  --config FILE NAME    brings a deleted collection back
```

The last three are described in [Deleting and restoring collections](#deleting-and-restoring-collections).

`serve` and `backup` run until they get SIGTERM or SIGINT (Ctrl+C). `serve` then accepts nothing more, ends the subscriptions, gives other requests up to 5 seconds, waits up to 4 seconds until a backup has the last changes, and closes the database. `backup` closes its database too. **Give both at least 10 seconds before you kill them.** A second signal ends the program at once, without waiting for the backup. The exit code is 0 after one signal, and 1 after an error or a second signal.

The log goes to standard error. It never contains secrets or the content of documents, but names of collections and documents. If a program cannot start, the error follows after all lines of the log and starts with `opendivdb:`. Later, the error is in the log.

Lines of `serve`:

| `msg` | Meaning |
|---|---|
| `starting the database` | With the `version` |
| `other users of this computer can read the password, …` | Use `chmod 600` for the file that the line names, unless it is on purpose, for example in Kubernetes. The same line exists for the other secrets and the key of the certificate |
| `the certificate expired on 2026-01-15, so clients refuse it` | Renew it, see [Certificates](#certificates) |
| `clients need this file to trust the server, as their CA file` | Where the self-signed certificate is |
| `a collection cannot be used` | The `reason` says why, for example because its files are damaged. All others work. With `level=ERROR`, the collection is missing: its folder is gone or empty, although nobody deleted the collection. Bring the folder back, for example by connecting its volume. If it is lost, [delete the collection](#deleting-and-restoring-collections) |
| `a folder is not in the list of the collections, so it is not used` | Only the database creates collections, and the `folder` is usually from somebody else, for example a copy. Move it away. An empty one can be left from a creation that failed, and does no harm. If it is your own collection, see [A damaged or missing list of the collections](#a-damaged-or-missing-list-of-the-collections) |
| `backups can connect` | The port for backups is open |
| `clients can connect` | Everything is ready |
| `a collection was deleted`, `a deleted collection was restored`, `a deleted collection was removed for ever` | With the `collection`. After the last one, nothing can bring it back |
| `the files of a deleted collection could not be removed. The database goes on trying` | Solve the `reason`. Until then, nobody can use the name |
| `refused requests without the right password` | With their `count` and the `latest_address`. Like the next five, at most one line a minute |
| `connections ended before they sent the password` | Clients that refused the certificate, or strangers |
| `closed connections that did not send the password in time` | Strangers, or a very slow network. The limit is 10 seconds |
| `closed connections because there were too many` | See `max_connections` |
| `closed connections to the server for backups, because they did not prove that they have the key, or were too many` | Strangers, or a backup with another key. Backups can have 100 connections together |
| `could not answer requests because of errors on this side` | `code` and `cause` say why, for example `unreadable` for a damaged file. The error at the client names the document |
| `stopping` | With the `reason`. With `backup.listen`, one of the last two lines of this table must be the last one of the log. Otherwise, the program was killed |
| `cut off requests that took too long to stop` | They did not end within 5 seconds |
| `a request ended with a panic, which is a mistake in the program` | Please report it with the whole line |
| `closing the database takes too long, so the program ends before that is done. …` | Nothing that was confirmed is lost. The next start can take longer |
| `closing the database failed. Some of the latest changes may not be on the drive` | The `reason` says what is wrong with the drive. The exit code is 1 |
| `something else failed while the program stopped` | The `reason` says what, in addition to the error with which the program ended |
| `a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not` | The last line, if `backup.listen` is set and a backup confirmed everything |
| `could not confirm that a backup has every change` | The last line, if not. The backup can have everything nevertheless, but nobody knows |

Lines of `backup`:

| `msg` | Meaning |
|---|---|
| `starting the backup` | With the `version` and the address of the main copy. Warnings about the secrets can follow, as above, and lines `a collection cannot be used`. If a collection is missing here, [When something went wrong](#when-something-went-wrong) says what to do |
| `connected to the main copy` | The main copy answers. This does not say that everything is copied |
| `up to date for the first time since the start` | Both copies were compared, and the backup had every change at that moment. `not_copied` is the number of documents that it could not copy |
| `nothing can be copied at the moment` | `problem` says why. The backup keeps trying |
| `up to date again` | The end of such an interruption |
| `some documents could not be copied`, with `, more than are named here` if there are more | One line `not copied` follows for each of the first 10, with `collection`, `id` and `reason`. Without an `id`, it is about a whole collection or a damaged part of it. With `level=ERROR`, the collection is missing on the main copy or in the backup. If the `reason` starts with `in the backup:`, the problem is on this side |
| `there are no documents any more that could not be copied` | That is solved |
| `not up to date for more than an hour` | Repeated every hour. **Raise an alarm** |
| `stopping` | The last line of the log, unless the program was killed. `not_copied` is a number, or `unknown` if both copies were not compared since the start, or if copying did not end in time |

To check from outside whether the server runs, open a connection to the port and close it. That leaves nothing in the log.

## Deleting and restoring collections

These commands work with the database while `serve` runs. Use them on the same system, with the same settings file and as the same user:

```
$ ./opendivdb delete-collection --config opendivdb.yml room-7
The collection "room-7" is deleted.
Time left to restore it, which passes only while the database runs: 89 days and 23 hours

$ ./opendivdb collections --config opendivdb.yml
Collections:
- "room-42"

Deleted collections:
- "room-7", deleted on 2026-01-15 10:00 UTC, time left: 89 days and 23 hours

$ ./opendivdb restore-collection --config opendivdb.yml room-7
The collection "room-7" is not deleted any more. "opendivdb collections" says if there is a problem with it.
```

If the name begins with `-`, write `--` in front of it, for example `-- -x`. Programs can do the same with the [SDK](#the-sdk).

- **A deleted collection can be restored completely** until the time in `database.keep_deleted` is over. Meanwhile, programs that use it get `ErrCollectionDeleted`, and nobody can create another one with the name.
- **After that, its files are removed for ever**, and the name is free. If you make the time in the settings shorter, that counts for collections that are deleted already, from the next start on.
- **Nothing removes a collection earlier.** If you need its space at once, you have to wait, or choose a shorter time for the whole database.
- **Never delete the folder of a collection.** The database then takes it for lost, and so does the backup.
- **A backup follows** when a collection is deleted, restored or removed. One that was started after a deletion does not have the documents of that collection, so only the main copy can restore it. After that, the backup reports the collection as missing, until it is started with an empty folder. What was written shortly before a deletion may never arrive in the backup, and nothing reports that.

The commands connect to the server like any program. With an address without a host, such as `":7500"`, they connect to `localhost`, and otherwise to the one in `address`. The certificate must be valid for that. A [self-signed one](#certificates) always is for `localhost`.

## Live backup

`opendivdb backup` keeps a copy of the database on another system. A change usually arrives there within a fraction of a second. It is not a history: what is deleted or overwritten on the main copy is soon deleted or overwritten in the backup too. The [README](../README.md#live-backup) describes what it does when many documents are missing on the main copy. To go back in time, copy its folder regularly. **Stop `backup` before you copy**, and start it again afterwards: most copies of a folder that is in use cannot be opened.

In this example, the main copy runs on `db.example` and the backup on `db2.example`. Create the key of the backup once, next to the other secrets:

```sh
(umask 077; openssl rand -hex 32 > secrets/backup_key)
```

Write this file, and use it on both systems without a difference. Then each can take the place of the other one. Whatever you change later, in this file, the secrets or the certificate, change it on both:

```yaml
address: ":7500"
password_file: "secrets/password"
self_signed_folder: "certificate"
server_names: ["db.example", "db2.example"]
database:
  path: "data"
  encryption_key_file: "secrets/encryption_key"
  salt_file: "secrets/salt"
  flush_writes: true
backup:
  listen: ":7400"
  main: "db.example:7400"
  key_file: "secrets/backup_key"
```

1. Start `opendivdb serve --config opendivdb.yml` on `db.example`. If it already has a certificate without these names, delete that first, see [Certificates](#certificates).
2. Copy the program, `opendivdb.yml` and the folders `secrets` and `certificate` to `db2.example`, in a way that nobody can read along, such as `scp`. With the same certificate, the clients also trust the backup when it takes over. Do **not** copy the folder `data`. The system of the backup has every secret and all documents then, so protect it like the main copy.
3. Start `opendivdb backup --config opendivdb.yml` on `db2.example`. Port 7400 of `db.example` must be reachable from there, and nothing in between may decrypt the connection.
4. Wait for `up to date for the first time since the start` with `not_copied=0`.

**If the backup had no contact with the main copy for more than 30 days, it ends** with `the backup is outdated and cannot follow the main copy any more`, and changes nothing. Check the clock of its computer, and make sure that the main copy is healthy. Then move the folder `data` of the backup away, for example with `mv data old-data`, and start it again, so that it gets a fresh copy. Delete the old folder when the backup is up to date and you have checked the documents on the main copy.

Watch the backup, because one that has not worked for weeks looks like any other folder. Raise an alarm if the program has ended, and for the lines `not up to date for more than an hour` and `not copied`.

The backup cannot be read over the network. It is there to take over.

## Switching over to the backup

Do this when both systems still run, for example to move to another computer. In the right order, no confirmed change is lost, except in deleted collections: the backup may not have what was written shortly before the deletion. **If you may still need a deleted collection, restore it before you begin.** You can delete it again when the backup is up to date.

**There must never be two main copies at the same time.** Programs would write to one or the other, and nothing can bring the two together again. That is why the program never switches over by itself.

**Going back:**

- Before `promote`, at any time: start `serve` on the old main copy and `backup` on the other system again.
- After `promote`, only **if no client has connected to the promoted database yet**: stop it, start `serve` on the old main copy, move the folder `data` of the other system away, and start `backup` there.
- **As soon as a client has written to the promoted database, never start `serve` on the old main copy again.** It lacks these changes. Go on to step 9, so that the old system becomes a backup and gets them. Then do another switch-over in the other direction.

**1. Prepare.** Choose a quiet moment. While clients write without a pause, the backup can be behind, and `serve` waits only 4 seconds for it. If there are several backups, stop all except the one that takes over, because the main copy cannot say which one has everything. If one of the others was not stopped but lost its network, wait two minutes until the main copy has noticed that.

Compare the settings, the secrets and the certificate of both systems. This prints the same value on both if all of them are the same, and none if a file cannot be read. If you have your own certificate in another place, name its two files instead of `certificate/*`:

```sh
set -- opendivdb.yml secrets/* certificate/*
cat "$@" > /dev/null && cat "$@" | openssl dgst -sha256
```

Do not print a value for each file: that of `encryption_key` alone can be enough to decrypt the documents.

**2. Look at the log of the backup.** The latest line about its state must be one of these three, after the time:

```
level=INFO msg="up to date for the first time since the start" not_copied=0
level=INFO msg="up to date again" not_copied=0
level=INFO msg="there are no documents any more that could not be copied" count=0
```

If `nothing can be copied at the moment` or `not copied` comes later, solve that first. This is only a check before you begin. It can be old, and does not prove that the backup has the latest changes.

**3. Stop `serve` on the main copy** with one signal, and wait until it has ended, which takes up to 9 seconds. From here on, clients cannot save anything until step 8. A change that returns an error at this moment may have been saved or not.

**4. Read the last line of its log.** It must be exactly this, after the time:

```
level=INFO msg="a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not"
```

With any other last line, **do not go on**: the backup may lack changes. Start `serve` on the main copy again and begin with step 1.

| Last line | What happened |
|---|---|
| `could not confirm that a backup has every change` | No backup was connected, or it was not done in time. `reason` says more |
| `closing the database takes too long, …`, `closing the database failed. …` | The program was killed before it could write the last line, so nobody knows whether the backup has every change |
| `stopping`, or something else | The program was killed too early, got a second signal, or was stopped while it started |

If the last line is the right one, but `closing the database failed` is before it, the backup has every change. Look at the drive then before you use this system again.

**5. Stop `backup`** with one signal, and read the last line of its log. Do not start it again in between, because it could not say anything about the documents then. The line must have `not_copied=0`:

```
level=INFO msg=stopping reason="received a signal: terminated" not_copied=0
```

After Ctrl+C, the reason is `received a signal: interrupt`.

| Last line | What to do |
|---|---|
| `not_copied` is above 0 | The lines `not copied` before it name the documents, or the first 100. They are missing in the backup or older there. A line without `id` is about a whole collection or a damaged part of it. Its `reason` says whether documents are damaged or missing on the main copy; the [README](../README.md#when-documents-are-missing-on-the-main-copy) says what to do then. If the `reason` says that a collection is missing `in the backup`, the backup has nothing of it: do not go on without its folder. If **a whole collection** is missing on the main copy, the backup has more than the main copy and not less: going on brings these documents back, also those that somebody deleted on purpose. If single documents are named, go on only if you can do without them. Otherwise, start both programs again, solve the `reason`, for example by saving the document again, and begin with step 1 |
| `not_copied=unknown`, or another line | The backup cannot say anything, for example because it was started again or killed. Start both programs again and begin with step 1 |

**6. Make sure that the old main copy cannot start again**, also not when its computer restarts. Then make the backup an ordinary database:

```sh
./opendivdb promote --config opendivdb.yml
```

It must answer `The backup is an ordinary database now.` **Read the rest of the answer before you go on**, because it is shown only once. If collections were deleted, it names them, how much of their time has passed, and of which there are no documents here. In step 7, `serve` removes those whose time is over by `database.keep_deleted` in the file on this system. If you may still need one of them, choose a longer time first. It also names collections of which there is nothing here. They stay missing, so nobody can read or write them. If you have the folder of one, put it back now. If it is lost, delete the collection after step 7 with `opendivdb delete-collection`. Its name can be used again when the time in `database.keep_deleted` is over and nothing is left in the place of the folder.

**7. Start the database** on this system, and wait for `clients can connect`:

```sh
./opendivdb serve --config opendivdb.yml
```

**8. Lead the clients to this system.** From the first change on, there is no way back except through step 9.

- Either let the name `db.example` point to it. Then programs with the SDK find it by themselves when they connect again.
- Or change the address in the programs and start them again. Then change `backup.main` in the settings of both systems too, because the next backup would look for the main copy at the old address.

**9. Start another backup.** The old system can do it: move its folder `data` away, for example with `mv data old-data`, or with another name if there already is an `old-data`. Then start `opendivdb backup` there with the same file. The address in `backup.main` must lead to the present main copy. If you have more backups, do the same with each of them. They stop with `the main copy is not the database that was copied before` otherwise. Keep the old folders until the backup is up to date and you have checked the documents.

### What the two last lines prove

- The line of `serve` says that a connected backup has stored every change that the main copy could give it. It does not count documents that could not be copied.
- The number in the line of `backup` closes that gap, but **only together with the good line of `serve` from the same switch-over**. Alone, `not_copied=0` can mean that the backup did not know about the latest changes.
- Together, they say that the backup equals the main copy, except for deleted collections. They do not say that the main copy was complete: if it lost something before, for example a few documents that were not on the drive when the power failed, the backup has followed that like any deletion. Compare numbers that you know, such as the number of documents in important collections, before you delete the old folder.

## When something went wrong

**First make a copy of the folder `data` of the backup**, whatever happened. Stop `backup` before: it then follows nothing any more, and only a copy of a folder that nobody uses can be opened for sure. A backup becomes equal to the main copy, so what the main copy has lost can soon be deleted in the backup too:

```sh
cp -RLp data data-copy
```

If there already is a `data-copy`, use another name and keep the older one too. In the [containers](#containers) of the example, `data` is `/data/database`, and the image has no shell, so another one makes the copy:

```sh
docker stop opendivdb-2
docker run --rm --volume opendivdb-2:/data ubuntu:24.04 cp -RLp /data/database /data/database-copy
```

And **never delete a folder of a database** before you have looked for the documents in another one. "Move it away" means to give it another name on the same drive.

| What happened | Go to |
|---|---|
| The computer or the drive of the main copy is broken | [The main copy is gone](#the-main-copy-is-gone) |
| The main copy had no power or its system crashed, and it can start again | [After a power failure](#after-a-power-failure) |
| `document is unreadable` | [Damaged documents](#damaged-documents). After a power failure, go to [that section](#after-a-power-failure) first, because documents can be missing too |
| Documents or a whole collection are missing on the main copy, for example after a line `not copied` without `id` | [Documents that only the copy has](#documents-that-only-the-copy-has) |
| A collection is missing `in the backup`, after a line `not copied`, or after `a collection cannot be used` with `level=ERROR` in the log of `backup` | Bring its folder back, for example by connecting its volume. If it went away while `backup` was running, start `backup` again. If it is lost, make sure that the main copy has the collection, stop `backup`, move the whole folder of the backup away, and start `backup` again, so that it gets a fresh copy. Keep the old folder until you have checked the documents of all collections, also of deleted ones, because it can have the only copy of some |
| Somebody deleted a collection by mistake | [Restore it](#deleting-and-restoring-collections) |
| Somebody deleted or overwrote documents by mistake | The backup did the same, so only an older copy of its folder has them. For deleted ones, go to [Documents that only the copy has](#documents-that-only-the-copy-has) with that copy. For overwritten ones, read them from it with a program like the one there, and save them again |
| `the backup is outdated and cannot follow the main copy any more` | [Live backup](#live-backup) says what to do. If the main copy is gone, `promote` still works, with old documents |
| Programs wrote to two main copies | Stop both, copy both folders, and decide which one goes on. Then go to [Documents that only the copy has](#documents-that-only-the-copy-has), with the other one as `data-copy`. If a document is in both, only the version of the first one stays. Then make the other system a backup with step 9 of [Switching over to the backup](#switching-over-to-the-backup) |
| The computer or the drive of the backup is broken | The main copy is not affected. Do steps 2 to 4 of [Live backup](#live-backup) with another one |
| `the backup stopped to protect its documents` | [The backup stopped to protect its documents](#the-backup-stopped-to-protect-its-documents) |
| `its file .opendivdb-identity is damaged or from another version of the program` | [A damaged identity file](#a-damaged-identity-file). After a power failure, go to [that section](#after-a-power-failure) first too |
| `the list of the collections is damaged` or `is missing` | [A damaged or missing list of the collections](#a-damaged-or-missing-list-of-the-collections). After a power failure, go to [that section](#after-a-power-failure) first too |

### The main copy is gone

The backup can take over. Some of the last changes can be missing then, and no line of a log says which. If only the program stopped, and not the computer, start `serve` there again: the main copy has everything.

1. Make sure that the old main copy is really off and cannot come back, for example after a restart or when the network works again. If you cannot reach it, that does not mean that nobody else can.
2. Stop `backup` and copy its folder, as above. If you have several backups, do that with each.
3. Find out how long the backup worked, for each if you have several. In its log since its folder was last empty, also from before the last start, find the latest `up to date` line, and after it the first of these lines:

   | First line after the latest `up to date` line | The backup worked |
   |---|---|
   | `nothing can be copied at the moment` | Until then. It can take up to 3 minutes until this line shows that the main copy is gone |
   | `stopping` | Until then |
   | `not up to date for more than an hour` | Until then, minus the time in `for` |
   | `starting the backup`, or none of these | Until it was killed, and nobody knows when that was |
   | There is no `up to date` line | Never completely: documents of any age can be missing |

   Nothing after this line counts, not even `stopping` with `not_copied=0`. The time of the `up to date` line does not count either, because it is only written after a start or an interruption.

   **Compare the time that you found with the time when the main copy failed**, which the errors of your programs show. If it is more than 3 minutes later, the system of the backup was paused, for example a virtual machine or a laptop, or its clock is wrong. Then nobody knows how long this backup worked, as if it had been killed.

   If the backup worked until the main copy failed, usually only changes of the last moment are missing. It can be more if clients wrote without a pause, and documents after `not copied` are missing or older.
4. If you have several backups, take the one that worked longest. Less than 3 minutes are no difference: take one without `not copied` then.
   - Take one that was killed or paused, or one from the last row, only if no other worked until the main copy failed, and one from the last row only if there is nothing else. The logs cannot say then which one is the best. Files and their sizes do not show it either: use a copy of each folder, open it with a program like the one in [Documents that only the copy has](#documents-that-only-the-copy-has), and compare how many documents they have and when the latest were saved.
   - Keep the folders of all others until you have checked the documents.
5. Go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).

Programs may have shown their users changes that are gone now. If the old drive can still be read, keep it: it has them. Never start `serve` on it for the clients.

### After a power failure

The main copy can lack its last changes. With `flush_writes`, confirmed changes are only missing if the drive itself lost them. Without it, those of about the last second can be missing. The backup usually has these changes, **but it deletes them as soon as both programs run again**. So before you start `serve` again:

1. Stop `backup` and copy its folder, as above.
2. Find out how long it worked, with step 3 of [The main copy is gone](#the-main-copy-is-gone). If that was until the failure, and there is no `not copied`, it usually has more than the main copy. If the last changes matter to you, let it take over: go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).
3. Otherwise, start `serve` and `backup` again. The copy still has what the main copy lost. [Documents that only the copy has](#documents-that-only-the-copy-has) brings back those that are missing completely. For a document that is there in an older state, the program there only says that the main copy has it.

If `serve` starts by itself with the computer, nobody can do this in time. So start it by hand after a failure, or copy the folder of the backup regularly.

### Documents that only the copy has

Stop `backup`, and bring the copy of its folder to the system of the main copy, next to `data` and with the name `data-copy`. `serve` runs there. This program shows which documents of the copy the main copy does not have, and saves them there if you want:

```go
// Command bring-back saves the documents of a copied folder that the main copy does not have.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
)

func main() {
	if err := bringBack(context.Background(), len(os.Args) == 2 && os.Args[1] == "save"); err != nil {
		log.Fatal(err)
	}
}

func bringBack(ctx context.Context, save bool) error {
	// Open would create an empty database if the folder were not there.
	if _, err := os.Stat("data-copy"); err != nil {
		return err
	}
	// The copy of a backup must become an ordinary database before it can be opened.
	if _, err := opendivdb.Promote("data-copy"); err != nil && !errors.Is(err, opendivdb.ErrNotReplica) {
		return err
	}
	older, err := opendivdb.Open(opendivdb.Config{
		Path: "data-copy", EncryptionKey: secret("encryption_key"), Salt: secret("salt"), KeepDeleted: opendivdb.KeepForever,
	})
	if err != nil {
		return err
	}
	defer older.Close()
	database, err := client.Connect(ctx, client.Config{
		Address: "localhost:7500", Password: secret("password"), CAFile: "certificate/server.crt",
	})
	if err != nil {
		return err
	}
	defer database.Close()

	collections, err := older.Collections()
	if err != nil {
		return err
	}
	for _, collection := range collections {
		for document, err := range older.Collection(collection.Name).All() {
			if err != nil {
				log.Print(err) // The others can still be read.
				continue
			}
			current := database.Collection(collection.Name)
			if _, err := current.Document(ctx, document.ID); !errors.Is(err, opendivdb.ErrNotFound) {
				if err != nil {
					log.Print(err)
				}
				continue // The main copy has it, or nobody knows.
			}
			fmt.Printf("%q %q saved at %s\n", collection.Name, document.ID, document.UpdatedAt)
			if !save {
				continue
			}
			// The empty Document makes sure that nothing is replaced.
			if _, err := current.WriteIfUnchanged(ctx, document.ID, opendivdb.Document{}, document.Data); err != nil {
				log.Print(err)
			}
		}
	}
	return nil
}

func secret(name string) string {
	content, err := os.ReadFile("secrets/" + name)
	if err != nil {
		log.Fatal(err)
	}
	return strings.TrimSpace(string(content))
}
```

Save it as `main.go` in a new folder `bring-back` next to `data-copy`. It runs in the folder with `data-copy`, `secrets` and `certificate`. If the checkout `opendiv-db` is next to that folder, these commands build and start it. Otherwise, correct the path:

```sh
cd bring-back
go mod init bring-back
go mod edit -replace github.com/ZsoltFejes/opendiv-db/v4=../../opendiv-db
go mod tidy
go build -o ../bring-back-documents .
cd ..
./bring-back-documents
```

Without encryption or without a salt, remove `EncryptionKey` or `Salt` from the program first. **Make sure that `data-copy` is the copy that you mean**, and not an older one. Without an argument, it only prints what is missing. **Look at that first**: documents that somebody deleted on purpose are there too. To leave them out, add a condition to the program. With the argument `save`, it saves the rest. They get the present time as `UpdatedAt`. Start `backup` again at the end.

If a whole collection is missing on the main copy, and nobody deleted it, the program cannot save anything in it. Stop `serve`. If `data/room-42` is still there, move it away first, because `cp` would put the copy inside it. Then copy the folder of the collection, for example with `cp -Rp data-copy/room-42 data/room-42`. The files must belong to the user who runs `serve`. This works if both systems have the same encryption key and salt.

### Damaged documents

The error names the document, for example `room-42/7` for the document `7` in the collection `room-42`, or a part of a collection if nobody knows which documents were in it. **Never delete a file in the folder of a collection**: it has many other documents.

**If single documents are named, save them again.** That repairs them. A program can read the content from a copy of the folder of the backup, which it opens like the one in [Documents that only the copy has](#documents-that-only-the-copy-has), and save it with `Write`. The program there does not do this, because it leaves out damaged documents. If nobody has the content, delete the document. Then the collection can be queried again.

**If a part of a collection is damaged, use the collection of the backup.** This works if both systems have the same encryption key and salt:

1. Look at the log of the backup. If a line `not copied` for this collection has a reason that starts with `in the backup:`, the backup has a problem with it too. Do not go on then without a copy of both folders.
2. Stop `serve`, then `backup`, and copy the folder of the backup, as above.
3. Move the folder of the collection away on the main copy: `mv data/room-42 damaged-room-42`
4. Copy the folder `room-42` from `data-copy` to the same place on the main copy. The files must belong to the user who runs `serve`.
5. Start `serve`, query the collection, and start `backup`.

The main copy then has what the backup had. Changes that never arrived there are only in the folder that you moved away, so keep it.

### The backup stopped to protect its documents

The main copy is another database than before, or an earlier state of it. Nothing was changed in the backup. Stop `serve` before programs write more into the wrong database, and find out which case it is:

- **The main copy has the wrong folder**, for example because its volume was not connected. What programs have saved in the meantime is in the wrong folder, so move that away **before** you connect the volume, which would hide it. Then correct the mistake, and start `serve` and `backup` again. To bring the documents that are only in the wrong folder into the right one, follow [Documents that only the copy has](#documents-that-only-the-copy-has), with the wrong folder as `data-copy`. If a document is in both, the right folder keeps its own version, so changes that were saved into the wrong one have to be made again.
- **The backup has the better documents**, for example because the main copy had to be restored from an old copy. Go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).
- **The main copy is right**, for example after a switch-over to another backup. Move the folder `data` of the backup away and start `backup` again.

### A damaged identity file

`.opendivdb-identity` in the folder of the database says which database it is, and whether it is a backup. The documents are not affected. If the file comes from a later version of the program, use that version. Otherwise:

- **On the main copy:** Move the file away and start `serve`. The database counts as another one then, so move the folder `data` of each backup away and start `backup` again.
- **On the backup:** Move the folder `data` away and start `backup` again.
- **On the backup, and the main copy is gone:** Move only the file away. The folder is an ordinary database then, so leave out `promote` and start `serve`. Set `database.keep_deleted` to `never` before, because nobody tells you which deleted collections it would remove. A collection that was empty can be missing then. Delete it, or go on without the name.

### A damaged or missing list of the collections

`serve`, `backup` and `promote` end with `the list of the collections is damaged` if neither `.opendivdb-collections-1` nor `.opendivdb-collections-2` can be read, and with `the list of the collections is missing` if there are collections, but both files are gone. `promote` says that without collections too. If the message also says `nobody can say whether` and a name, that folder cannot be read. Bring it back first, for example by connecting its volume. If it is no collection, move it away. The documents are not affected. `rebuild-list` writes the list again from the folders that are there. [Rebuilding the list of the collections](../README.md#rebuilding-the-list-of-the-collections) says which ones it takes. On the main copy:

1. Stop `backup` if there is one.
2. Put everything in its place, for example connect all volumes.
3. Write the list: `./opendivdb rebuild-list --config opendivdb.yml`
4. If it names folders that are not in the list, do what it says about them. A collection that seems to be missing can be one of them, under another name.
5. Compare the names in the list with what you expect. If the folder of a collection is really lost, copy it from the backup, as described at the end of [Documents that only the copy has](#documents-that-only-the-copy-has). Then write the list again, as the command says.
6. Start `serve`. **Start `backup` only when no collection is missing.** Otherwise, it can remove documents that only it still has.

On the backup, stop `backup`, use the same command, and start `backup` again. It copies what is missing from the main copy. If the main copy is gone, compare the names, and go on with [The main copy is gone](#the-main-copy-is-gone). `promote` does not say then which collections are missing.

If the log says that your own collection is not in the list, for example because you put its folder back after the list was written, stop the program, move both files of the list away, and follow the same steps. Deleted collections are in use again then.

In [containers](#containers), `rebuild-list` also needs the volume with the secrets, unlike `promote`.

## Containers

The repository has a `Dockerfile`. No image is published, so build it in the folder `opendiv-db`:

```sh
docker build -f cmd/opendivdb/Dockerfile --build-arg VERSION=1.0.0 -t opendivdb .
```

The image has only the program and the licenses of what it contains (`/LICENSES.txt`), no shell. It runs as user 1000 and keeps everything in `/data`.

This example runs the main copy and a backup on one computer to try out everything. In an empty folder, create the secrets and a folder for the settings:

```sh
mkdir secrets settings
(umask 077; for name in password encryption_key salt backup_key; do openssl rand -hex 32 > secrets/$name; done)
```

Only the owner can read the secrets then, but the program runs as user 1000. **On Linux**, make that user the owner:

```sh
sudo chown 1000:1000 secrets/*
```

If you are another user yourself, give your programs their own copy of `secrets/password`. **With Docker Desktop**, leave `chown` out: containers can read what you can read.

Save this as `settings/opendivdb.yml`:

```yaml
address: ":7500"
password_file: "/run/secrets/password"
self_signed_folder: "/data/certificate"
server_names: ["db.example"]
database:
  path: "/data/database"
  encryption_key_file: "/run/secrets/encryption_key"
  salt_file: "/run/secrets/salt"
  flush_writes: true
backup:
  listen: ":7400"
  main: "db.example:7400"
  key_file: "/run/secrets/backup_key"
```

Start both:

```sh
docker network create opendivdb
docker run --detach --name opendivdb-1 --stop-timeout 15 \
  --network opendivdb --network-alias db.example --publish 127.0.0.1:7500:7500 \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --volume opendivdb-1:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
  opendivdb serve --config /etc/opendivdb/opendivdb.yml
docker run --detach --name opendivdb-2 --stop-timeout 15 \
  --network opendivdb \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --volume opendivdb-2:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
  opendivdb backup --config /etc/opendivdb/opendivdb.yml
```

Copy the certificate to the volume of the backup, so that clients trust it later, and to this folder for the clients:

```sh
docker run --rm --volume opendivdb-1:/data:ro ubuntu:24.04 tar -C /data -c certificate \
  | docker run --rm --interactive --volume opendivdb-2:/data ubuntu:24.04 tar -C /data -x
docker cp opendivdb-1:/data/certificate/server.crt server.crt
docker logs opendivdb-2
```

Clients on this computer can connect to `localhost:7500` now, with `server.crt` as `CAFile`. To let others connect, use `--publish 7500:7500`, and put the name that they use into `server_names` before the first start. If the backup runs on another computer, the main copy also needs `--publish 7400:7400`. On Linux, ports that Docker publishes usually bypass a firewall on the same computer, such as `ufw`. So check from another computer who can reach them, or publish them only on an address of your private network, such as `--publish 10.0.0.5:7400:7400`.

These are the steps of [Switching over to the backup](#switching-over-to-the-backup) with containers. Read the last line after each `docker logs` before you go on:

```sh
docker logs opendivdb-2
docker stop opendivdb-1
docker logs --tail 1 opendivdb-1
```

```sh
docker stop opendivdb-2
docker logs --tail 1 opendivdb-2
```

Only if both lines are right:

```sh
docker rm opendivdb-1 opendivdb-2
docker run --rm --volume opendivdb-2:/data --volume "$PWD/settings:/etc/opendivdb:ro" \
  opendivdb promote --config /etc/opendivdb/opendivdb.yml
docker run --detach --name opendivdb-2 --stop-timeout 15 \
  --network opendivdb --network-alias db.example --publish 127.0.0.1:7500:7500 \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --volume opendivdb-2:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
  opendivdb serve --config /etc/opendivdb/opendivdb.yml
```

`docker rm` keeps the volumes, so the old database is still in the volume `opendivdb-1`. Step 9 moves it away inside the volume and starts the next backup there. Use another name if there already is an `old-database`:

```sh
docker run --rm --volume opendivdb-1:/data ubuntu:24.04 mv /data/database /data/old-database
docker run --detach --name opendivdb-1 --stop-timeout 15 \
  --network opendivdb \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --volume opendivdb-1:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
  opendivdb backup --config /etc/opendivdb/opendivdb.yml
docker logs opendivdb-1
```

To remove everything of this example, **with all documents**:

```sh
docker rm --force opendivdb-1 opendivdb-2
docker volume rm opendivdb-1 opendivdb-2
docker network rm opendivdb
```

What to look out for:

- **Always use `--stop-timeout 15`**, or `stop_grace_period: 15s` in Compose. `serve` needs up to 9 seconds to stop. Docker usually waits for 10, but Docker Desktop kills a container after 3. The last changes can then be missing in the backup, and all you see is that the last line of the log is `stopping` and the exit code 137. Kubernetes waits for 30 seconds, which is enough.
- **Always give the volume a name.** Without `--volume NAME:/data`, Docker creates a volume with a random name. The next container does not find it and starts with an empty database, and `--rm` or `docker rm -v` deletes it together with the documents. While the container exists, this shows the name: `docker inspect --format '{{range .Mounts}}{{.Name}} {{end}}' CONTAINER`
- **Only one container may use a volume**, see `database.path` under [Settings](#settings). In Kubernetes, use a StatefulSet with one replica.
- **`address` must be `":7500"`.** With `"localhost:7500"`, nobody outside the container can connect. Limit it with `--publish 127.0.0.1:7500:7500` instead.
- **Publish a fixed port.** One that Docker chooses can be another one after each start.
- **The user 1000 needs access.** If you mount a folder at `/data` instead of a volume, it must belong to that user too. A volume that another program used before can belong to root; the error is `permission denied` then.
- **`self_signed_folder` must be on the volume**, but outside of `database.path`. Otherwise, each new container has another certificate, and no client trusts it. To delete a certificate, use a container with a shell: `docker run --rm --volume opendivdb-1:/data ubuntu:24.04 rm /data/certificate/server.crt /data/certificate/server.key`

## Offering the database of a Go program

A Go program that uses its database directly can also offer it to others, with the package `server`. It needs no settings file, and other programs connect with the same SDK:

```go
certificate, err := tls.LoadX509KeyPair("server.crt", "server.key")
if err != nil {
	return err
}
databaseServer, err := server.New(database, server.Config{Password: password, Certificate: certificate})
if err != nil {
	return err
}
return databaseServer.ListenAndServe(ctx, ":7500") // until ctx ends
```

## Speed and limits

All numbers were measured on one computer, a Mac with an M1 processor and an SSD, with encrypted documents of about 150 bytes unless something else is said. The column "Package" is a Go program with the package `opendivdb`, without a server. For the column "SDK", client and server ran on the same computer, connected through TLS. Over a real network, add the time that a message needs there and back.

| | Package | SDK |
|---|---|---|
| Save a document | 0.03 ms | 0.13 ms |
| Save a document with `flush_writes` | 4 ms | 4 ms |
| Read a document | 0.002 ms | 0.09 ms |
| From the beginning of a write until a subscriber has the latest 50 messages, in a collection of 100 | 0.2 ms | 0.4 ms |
| The same in a collection of 1,000 | 2.2 ms | 2.5 ms |

These are the values while nothing else ran. A busy computer or drive makes everything slower. `go test -run '^$' -bench . ./client` in the checkout measures this on your computer, except for `flush_writes`.

**Every query reads its whole collection**, also with a filter or a limit. Measured with the package, the latest 50 of 1,000 documents took 2 ms, and of 10,000 documents 22 ms. So divide data into many collections, for example one for each conversation.

**Each change of a collection runs the query of each subscription to it again.** Subscribe once per conversation in each backend and pass the result on, not once for each chat user.

**Memory:** A result is held in memory completely, on both sides, and the server needs memory for the whole collection while a query runs. At most 8 queries run at the same time, and others wait. That also applies to the first result of a subscription. When many clients connect again after a restart, other queries wait behind these. The results after a change are not limited in this way. Measured through TLS, with 100 subscriptions to one collection of 5,000 documents of 1 KB, the server needed about 180 MB while all of them started, which took 0.6 seconds, and about 800 MB for a moment each time one document changed. Documents that clients save at the same moment have no common limit either. Starting after a crash needs several times the size of the journals, for example 200 to 250 MB for a journal of 67 MB. A journal can have about 150 MB, and 8 collections are opened at the same time, so it can be up to about 4 GB (calculated, not measured).

**Backup:** It stores one document after the other, but the main copy can save several at once. If many clients write without a pause, it falls behind. With 8 writers in the program of the main copy, 374,000 documents were saved in 15 seconds, and the backup needed 76 seconds more to catch up. With `flush_writes`, it was 7,800 documents in 15 seconds, and 24 seconds more. Both copies were on the same drive. More than 100,000 changes behind, the backup compares both copies instead.

**Sizes and names**

- A document can have 16 MiB (`max_document_size`). It is counted as it is sent, in JSON.
- Names of collections and IDs of documents must be valid UTF-8 and can have at most 1,024 bytes. For collections, most disks allow fewer, often 255.
- If a document has 9,997 levels of objects and lists inside each other, the SDK cannot subscribe to its collection, and with more it cannot query it either. The package can do both.

**Security**

- Whoever has the password can do everything, see [Secrets](#secrets).
- Strangers can try to use up the connections. They cannot get at the documents or use much memory, but a few of them a second can make new clients wait for up to 10 seconds, and about 100 a second can lock new clients out (calculated, not measured). Clients that are connected do not notice it. A backup still gets through, because its port lets the oldest stranger go when there are more than 100 (tried with 200 a second). So let a firewall allow only your own computers to reach the ports 7500 and 7400. With containers, check that it works, see [Containers](#containers).

**Other limits**

- A certificate, a password or a setting that was changed is used after the next start.
- If the volume of the database is not connected when `serve` starts, and there is an empty folder in its place, that is an empty database for the program. It starts without an error. A backup notices it and stops without deleting anything. Let the program start only when the volume is there.
- There is no transaction over several documents.

## Errors

### The program

If something is wrong at the start, the last line begins with `opendivdb:`, and the exit code is 1. If the command itself is wrong, that is the first line, and an explanation of the commands follows. Errors name the setting and do not show its value, because that could be a secret in the wrong place. Only addresses that have the right form are shown, and where the settings file is.

| Text | What to do |
|---|---|
| `unknown key "adress"` | Correct the name of the setting in the line that the error shows |
| `unknown key. A key such as database.path must be written as "path" below "database:"` | Write it like in the example under [Settings](#settings) |
| `this is not valid YAML at or after line 14` | Often a tab instead of spaces, or missing quotes |
| `the password is missing`, `the encryption key is missing`, `the key of the backup is missing` | Set the file or the variable that the error names |
| `the password comes from both password_file and the variable OPENDIVDB_PASSWORD, and only one is allowed` | Remove one of them. The same can happen with the other secrets |
| `the password has 5 characters and needs at least 16` | Create one with `openssl rand -hex 32` |
| `reading the file named in password_file, where a relative path starts at the folder of the settings: no such file or directory` | Correct the path. With `permission denied`, the user who runs the program may not read the file |
| `database.encrypted is false, but there is an encryption key` | Remove the line `encrypted: false`, or the key if the database is not encrypted |
| `the encryption key from …, or the salt from …, is not the one of the database in database.path` | Nothing was changed. Bring the right one back. If the error names a collection that comes from another database, move its folder away instead |
| `the folder in database.path is used by another program` | Maybe a second `serve` or a `backup`. Stop it first |
| `there is no certificate` | Set `self_signed_folder`, or `certificate` and `certificate_key` |
| `it is not valid for name 1 in server_names` | You added a name. Delete `server.crt` and `server.key`, start again, and give the other `server.crt` to all clients |
| `server.key is missing and server.crt is there` | Bring the file back, or delete the other one and give the clients the certificate that is created then |
| `the files named in certificate and certificate_key cannot be used` | They do not belong together, or the certificate of the server is not the first one in its file |
| `the key in the file named in certificate_key has a passphrase` | Use the command in the error to write a copy without one |
| `address: listen tcp :7500: bind: address already in use` | Another program has the port, maybe a second `serve` |
| `the folder in database.path cannot be used`, with `permission denied` at the end | The user who runs the program needs to read and write there |
| `the folder in database.path belongs to a backup` | `serve` does not open a backup. If this system should take over, follow [Switching over to the backup](#switching-over-to-the-backup) |
| `the folder in database.path cannot be used for a backup` | It is an ordinary database, and maybe the only one with some of its documents. Never delete it. Move it away, or set `database.path` to another folder |
| `the folder in database.path is not the folder of a backup` | `promote` was used already, or `database.path` is wrong. Nothing was changed |
| `the folder in database.path cannot be used, because its file .opendivdb-identity is damaged or from another version of the program` | See [A damaged identity file](#a-damaged-identity-file) |
| `the list of the collections is damaged` or `is missing` | See [A damaged or missing list of the collections](#a-damaged-or-missing-list-of-the-collections) |
| `the folder in database.path was not changed`, with `the list of the collections can be read, so there is nothing to rebuild` | `rebuild-list` is not needed. The error says what to do if you have to run it again, for example after a wrong key |
| `the backup is outdated and cannot follow the main copy any more` | See [Live backup](#live-backup) |
| `the backup stopped to protect its documents`, with `the main copy is not the database that was copied before` or `the main copy was restored to an earlier state than the backup has` | See [The backup stopped to protect its documents](#the-backup-stopped-to-protect-its-documents) |

`collections`, `delete-collection` and `restore-collection` have these errors too:

| Text | What to do |
|---|---|
| `the database does not run with these settings` | Start `serve` with the same file |
| `the password from … is not the one of the server` | The password was changed, and `serve` was not started again since |
| `The certificate must be valid for the name in address, or for localhost if there is none` | Your certificate is only for another name. Use a certificate that also has this one, or the functions of the SDK |
| `there is no collection "room-7"` | The name is wrong, or the collection was removed already |
| `"opendivdb collections" shows whether it was done` | The text before it says what went wrong. The change may have been made nevertheless |

If `backup` runs and logs `nothing can be copied at the moment`, look at the end of `problem`:

| Text | What to do |
|---|---|
| `connection refused`, `no such host`, `i/o timeout` | The main copy does not run, has no `backup.listen`, or the address or a firewall is wrong |
| `the other side does not have the same key` | The files of `backup.key_file` differ |
| `no space left on device` | The drive is full. Look which one: the main copy needs to write a little too. Make space, but never by deleting files in the folder of a database |

### The SDK

Compare with `errors.Is` and not with the text.

| Error | What to do |
|---|---|
| `client.ErrWrongPassword`: `wrong password` | Often the line break at the end of a password file, which the program must remove |
| `tls: failed to verify certificate`, with `certificate signed by unknown authority`, on a Mac also `certificate is not standards compliant` | `CAFile` is missing or not the certificate of this server |
| `x509: certificate is valid for localhost, not db.example` | The name in `Address` is not in the certificate. Add it to `server_names`, or use another name |
| `there is no certificate in server.crt` | The file is not in PEM format |
| `the address "localhost" is not a name and a port, such as db.example:7500` | The port is missing |
| `connection refused`, `no such host`, `i/o timeout`, `TLS handshake timeout` | The server does not run or is overloaded, the address is wrong, or a firewall is in between |
| `no connection to the server within 1m0s` | The server cannot be reached. The error has the reason of the last attempt |
| `opendivdb.ErrNotFound` | There is no document with this ID, or no such collection |
| `opendivdb.ErrChanged` | Somebody changed, created or deleted the document. Read it again and repeat |
| `opendivdb.ErrInvalidName` | See the [README](../README.md#usage) for the names that are allowed |
| `opendivdb.ErrInvalidFilter` | The text names the document that has another type in the field, or what is wrong with the query |
| `opendivdb.ErrUnreadable` | Documents are damaged. The text says which. **Do not delete the file**, see [Damaged documents](#damaged-documents). The whole collection cannot be queried until then, but its other documents can be read one by one |
| `opendivdb.ErrCollectionDeleted` | Somebody deleted the collection. [Restore it](#deleting-and-restoring-collections), or correct the program |
| `opendivdb.ErrCollectionMissing` | The folder of the collection is gone on the server, although nobody deleted the collection. Bring it back, for example by connecting its volume. If it is lost, [delete the collection](#deleting-and-restoring-collections) |
| `opendivdb.ErrUnavailable` | The collection cannot be used on the server at the moment. The text says why, for example because its folder cannot be read or its drive had an error. After an error of the drive, `serve` has to be started again |
| `permission denied` | The user who runs the server may not read or write the folder or the file that the text names |
| `client.ErrTooLarge` | Make the document smaller, or raise `max_document_size` |
| `client.ErrTooManySubscriptions` | Unsubscribe from what nobody looks at, or raise `max_subscriptions` |
| `client.ErrClosed` | `Close` was called |
| `opendivdb.ErrSubscriptionClosed`: `subscription is closed` at the end | The subscription is over. The text before it is the reason, and the error is that reason too, for example `client.ErrWrongPassword`. Without one, `Unsubscribe` was called. See [When the connection breaks](#when-the-connection-breaks) |
| `this is not an answer of an opendiv-db server`, `the server does not offer HTTP/2` | Something else is at the address, or in between |
| `no space left on device` | The drive of the server is full. The change was not saved |
