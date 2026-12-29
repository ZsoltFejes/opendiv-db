# opendiv-db as a server

The program `opendivdb` offers a database to several programs over the network. Go programs use it with the package `client`, the SDK, which has the same methods as the package `opendivdb`. The connection is always encrypted.

- [First steps](#first-steps)
- [The SDK](#the-sdk)
- [Settings](#settings)
- [Certificates](#certificates)
- [Starting, stopping and the log](#starting-stopping-and-the-log)
- [Live backup](#live-backup)
- [Switching over to the backup](#switching-over-to-the-backup)
- [When something went wrong](#when-something-went-wrong)
- [Containers](#containers)
- [Offering the database of a Go program](#offering-the-database-of-a-go-program)
- [Speed and limits](#speed-and-limits)
- [Errors](#errors)

## First steps

You need Go 1.27 or newer, Linux or macOS, OpenSSL, and a checkout of this repository in the folder `opendiv-db`. No release contains the program or the SDK, so both are used from the checkout.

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

**A change** (`Add`, `Write`, `WriteIfUnchanged`, `Delete`) returns the error and is not repeated. The server may have carried it out or not. What you can do:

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
2. Make a copy of the folder with `cp -RLp data data-copy`. With `L`, it also has the documents of a collection that is a link to another folder.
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
  cache_timeout: 300
  cache_limit: 1000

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
| `database.path` | Folder of the database. Needed by all commands. If it does not exist, `serve` creates an empty database there. **Only one program may use it at a time.** Nothing notices a second one, and changes can get lost then. |
| `database.encryption_key_file`, `database.salt_file` | Files with the encryption key and the salt. |
| `database.encrypted` | Write `false` if the documents should not be encrypted. Otherwise, nothing starts without an encryption key, because a key cannot be added later. |
| `database.flush_writes` | `true`: saving waits until the document is on the drive, so that a power failure cannot damage it. The very last changes can be missing after one nevertheless. Default: `false`, which is faster. Recommended for a server, because several programs rely on it. |
| `database.cache_timeout` | How long a document stays in memory after its last use, in seconds. Default: 300. |
| `database.cache_limit` | Number of documents in memory. Default: 1000. See [Speed and limits](#speed-and-limits). |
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
opendivdb serve    --config FILE    runs the database
opendivdb backup   --config FILE    runs a live backup of a database on another system
opendivdb promote  --config FILE    makes the backup an ordinary database; the backup must be stopped
opendivdb version
```

`serve` and `backup` run until they get SIGTERM or SIGINT (Ctrl+C). `serve` then accepts nothing more, ends the subscriptions, gives other requests up to 5 seconds, and waits up to 4 seconds until a backup has the last changes. **Give it at least 10 seconds before you kill it.** A second signal ends the program at once, without waiting for the backup. The exit code is 0 after one signal, and 1 after an error or a second signal.

The log goes to standard error. It never contains secrets or the content of documents, but names of collections and documents. If a program ends with an error, the error follows after all lines of the log and starts with `opendivdb:`.

Lines of `serve`:

| `msg` | Meaning |
|---|---|
| `starting the database` | With the `version` |
| `other users of this computer can read the password, …` | Use `chmod 600` for the file that the line names, unless it is on purpose, for example in Kubernetes. The same line exists for the other secrets and the key of the certificate |
| `the certificate expired on 2026-01-15, so clients refuse it` | Renew it, see [Certificates](#certificates) |
| `the encryption key has fewer than 16 characters, so somebody who gets the files can find it by trying` | It cannot be changed for this database. Protect the files and all copies of them well |
| `clients need this file to trust the server, as their CA file` | Where the self-signed certificate is |
| `backups can connect` | The port for backups is open |
| `clients can connect` | Everything is ready |
| `refused requests without the right password` | With their `count` and the `latest_address`. Like the next five, at most one line a minute |
| `connections ended before they sent the password` | Clients that refused the certificate, or strangers |
| `closed connections that did not send the password in time` | Strangers, or a very slow network. The limit is 10 seconds |
| `closed connections because there were too many` | See `max_connections` |
| `closed connections to the server for backups, because they did not prove that they have the key, or were too many` | Strangers, or a backup with another key. Backups can have 100 connections together |
| `could not answer requests because of errors on this side` | `code` and `cause` say why, for example `unreadable` for a damaged file. The error at the client names the document |
| `stopping` | With the `reason`. Without `backup.listen`, only lines about refused or cut off requests can follow. With it, one of the last two lines of this table must follow, or the program was killed before it was done |
| `cut off requests that took too long to stop` | They did not end within 5 seconds |
| `a request ended with a panic, which is a mistake in the program` | Please report it with the whole line |
| `a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not` | The last line, if `backup.listen` is set and a backup confirmed everything |
| `could not confirm that a backup has every change` | The last line, if not. The backup can have everything nevertheless, but nobody knows |

Lines of `backup`:

| `msg` | Meaning |
|---|---|
| `starting the backup` | With the `version` and the address of the main copy. Warnings about the secrets can follow, as above |
| `connected to the main copy` | The main copy answers. This does not say that everything is copied |
| `up to date for the first time since the start` | Both copies were compared, and the backup had every change at that moment. `not_copied` is the number of documents that it could not copy |
| `nothing can be copied at the moment` | `problem` says why. The backup keeps trying |
| `up to date again` | The end of such an interruption |
| `some documents could not be copied` | One line `not copied` follows for each of the first 10, with `collection`, `id` and `reason` |
| `there are no documents any more that could not be copied` | That is solved |
| `not up to date for more than an hour` | Repeated every hour. **Raise an alarm** |
| `stopping` | The last line of the log, unless the program was killed. `not_copied` is a number, or `unknown` if both copies were not compared since the start |

To check from outside whether the server runs, open a connection to the port and close it. That leaves nothing in the log.

## Live backup

`opendivdb backup` keeps a copy of the database on another system. A change usually arrives there within a fraction of a second. It is not a history: what is deleted or overwritten on the main copy is soon deleted or overwritten in the backup too. The [README](../README.md#live-backup) describes what it does when many documents are missing on the main copy. To go back in time, copy its folder regularly. That is possible while the program runs.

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

Watch the backup, because one that has not worked for weeks looks like any other folder. Raise an alarm if the program has ended, and for the lines `not up to date for more than an hour` and `not copied`.

The backup cannot be read over the network. It is there to take over.

## Switching over to the backup

Do this when both systems still run, for example to move to another computer. In the right order, no confirmed change is lost.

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
| `stopping`, or something else | The program was killed too early, or got a second signal |

**5. Stop `backup`** with one signal, and read the last line of its log. Do not start it again in between, because it could not say anything about the documents then. The line must have `not_copied=0`:

```
level=INFO msg=stopping reason="received a signal: terminated" not_copied=0
```

After Ctrl+C, the reason is `received a signal: interrupt`.

| Last line | What to do |
|---|---|
| `not_copied` is above 0 | The lines `not copied` before it name the documents, or the first 100. They are missing in the backup or older there. A line without `id` is about a whole collection. Its `reason` says whether many documents of it are missing on the main copy; the [README](../README.md#when-documents-are-missing-on-the-main-copy) says what to do then. If **a whole collection** is missing on the main copy, the backup has more than the main copy and not less: going on brings these documents back, also those that somebody deleted on purpose. If single documents are named, go on only if you can do without them. Otherwise, start both programs again, solve the `reason`, for example by saving the document again, and begin with step 1 |
| `not_copied=unknown`, or another line | The backup cannot say anything, for example because it was started again or killed. Start both programs again and begin with step 1 |

**6. Make sure that the old main copy cannot start again**, also not when its computer restarts. Then make the backup an ordinary database:

```sh
./opendivdb promote --config opendivdb.yml
```

It must answer `The backup is an ordinary database now.`

**7. Start the database** on this system, and wait for `clients can connect`:

```sh
./opendivdb serve --config opendivdb.yml
```

**8. Lead the clients to this system.** From the first change on, there is no way back except through step 9.

- Either let the name `db.example` point to it. Then programs with the SDK find it by themselves when they connect again.
- Or change the address in the programs and start them again. Then change `backup.main` in the settings of both systems too, because the next backup would look for the main copy at the old address.

**9. Start another backup.** The old system can do it: move its folder `data` away, for example with `mv data old-data`, and start `opendivdb backup` there with the same file. The address in `backup.main` must lead to the present main copy. If you have more backups, do the same with each of them. They stop with `the main copy is not the database that was copied before` otherwise. Keep the old folders until the backup is up to date and you have checked the documents.

### What the two last lines prove

- The line of `serve` says that a connected backup has stored every change that the main copy could give it. It does not count documents that could not be copied.
- The number in the line of `backup` closes that gap, but **only together with the good line of `serve` from the same switch-over**. Alone, `not_copied=0` can mean that the backup did not know about the latest changes.
- Together, they say that the backup equals the main copy. They do not say that the main copy was complete: if it lost files before, for example because somebody deleted a few of them, the backup has followed that like any deletion. Compare numbers that you know, such as the number of documents in important collections, before you delete the old folder.

## When something went wrong

**First make a copy of the folder `data` of the backup**, whatever happened. Stop `backup` before, so that it follows nothing any more. A backup becomes equal to the main copy, so what the main copy has lost can soon be deleted in the backup too:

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
| `document is not readable` | [A damaged document](#a-damaged-document). After a power failure, go to [that section](#after-a-power-failure) first, because documents can be missing too |
| Documents or a whole collection are missing on the main copy, for example after a line `not copied` without `id` | [Documents that only the copy has](#documents-that-only-the-copy-has) |
| Somebody deleted or overwrote documents by mistake | The backup did the same, so only an older copy of its folder has them. For deleted ones, go to [Documents that only the copy has](#documents-that-only-the-copy-has), for overwritten ones to [A damaged document](#a-damaged-document), with that copy |
| Programs wrote to two main copies | Stop both, copy both folders, and decide which one goes on. Then go to [Documents that only the copy has](#documents-that-only-the-copy-has), with the other one as `data-copy`. If a document is in both, only the version of the first one stays. Then make the other system a backup with step 9 of [Switching over to the backup](#switching-over-to-the-backup) |
| The computer or the drive of the backup is broken | The main copy is not affected. Do steps 2 to 4 of [Live backup](#live-backup) with another one |
| `the backup stopped to protect its documents` | [The backup stopped to protect its documents](#the-backup-stopped-to-protect-its-documents) |
| `its file .opendivdb-identity is damaged or from another version of the program` | [A damaged identity file](#a-damaged-identity-file). After a power failure, go to [that section](#after-a-power-failure) first too |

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
   - Take one that was killed or paused, or one from the last row, only if no other worked until the main copy failed, and one from the last row only if there is nothing else. The logs cannot say then which one is the best. `ls -lt data/room-42 | head` shows what a backup has stored last in a collection.
   - Then count the files of each: `find -L data -type f | wc -l`. If another backup has clearly more, find out why before you go on. Equal numbers prove nothing, because they do not show documents that were overwritten.
   - Keep the folders of all others until you have checked the documents.
5. Go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).

Programs may have shown their users changes that are gone now. If the old drive can still be read, keep it: it has them. Never start `serve` on it for the clients.

### After a power failure

The main copy can lack its last changes, also those that were confirmed. Without `flush_writes`, it can be many more, and files can be damaged, see [A damaged document](#a-damaged-document). The backup usually has these changes, **but it deletes them as soon as both programs run again**. So before you start `serve` again:

1. Stop `backup` and copy its folder, as above.
2. Find out how long it worked, with step 3 of [The main copy is gone](#the-main-copy-is-gone). If that was until the failure, and there is no `not copied`, it usually has more than the main copy. If the last changes matter to you, let it take over: go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).
3. Otherwise, start `serve` and `backup` again. The copy still has what the main copy lost. [Documents that only the copy has](#documents-that-only-the-copy-has) brings back those that are missing completely. A document that is there in an older state is not found in this way.

If `serve` starts by itself with the computer, nobody can do this in time. So start it by hand after a failure, or copy the folder of the backup regularly.

### Documents that only the copy has

This works if both systems have the same encryption key and salt. Stop `backup` and `serve`. Bring the copy of the folder of the backup to the system of the main copy, next to `data` and with the name `data-copy`. Then list what is only there:

```sh
for folder in data data-copy; do
  (cd $folder && find -L . -type f -not -name .opendivdb-identity -not -path '*/.opendivdb/*' -not -path '*[[:cntrl:]]*' | LC_ALL=C sort) > $folder.txt
done
LC_ALL=C comm -13 data.txt data-copy.txt > missing.txt
cat missing.txt
```

Each line is a collection and a document. Remove the lines of documents that somebody deleted on purpose after the copy was made or just before the failure. Then copy the others, as the user who runs `serve`:

```sh
tar -C data-copy -c -f - -T missing.txt | tar -C data -x -k -P -p -f -
```

With `-k`, this replaces no document that the main copy has. On Linux, `File exists` can say so, for example if `Apple` and `apple` are the same on its disk. Start `serve` and `backup` again.

On a Mac, `tar` leaves out names that start with `._`, so copy their files by hand. Names with a line break or another control character are not in the list. This shows them, and you have to copy their files by hand:

```sh
find -L data-copy -type f -path '*[[:cntrl:]]*'
```

### A damaged document

The error names the document, for example `room-42/7` for the document `7` in the collection `room-42`. **Do not just remove its file.** For the backup, that is a deletion, and it deletes its good version too.

1. Stop `backup`, then `serve`. Copy the folder of the backup, as above.
2. Move the damaged file away on the main copy: `mv data/room-42/7 damaged-7`
3. Copy the file `data/room-42/7` from the system of the backup to the same place on the main copy. It must belong to the user who runs `serve`. This works if both systems have the same encryption key and salt.
4. Start `serve`, read the document, and start `backup`.

If no backup and no other copy has the file, leave out step 3. The document is lost then, but its collection can be queried again. If the file never was a document, step 2 is enough.

### The backup stopped to protect its documents

The main copy is another database than before, or an earlier state of it. Nothing was changed in the backup. Stop `serve` before programs write more into the wrong database, and find out which case it is:

- **The main copy has the wrong folder**, for example because its volume was not connected. What programs have saved in the meantime is in the wrong folder, so move that away **before** you connect the volume, which would hide it. Then correct the mistake, and start `serve` and `backup` again. To bring the documents that are only in the wrong folder into the right one, follow [Documents that only the copy has](#documents-that-only-the-copy-has), with the wrong folder as `data-copy`. If a document is in both, the right folder keeps its own version, so changes that were saved into the wrong one have to be made again.
- **The backup has the better documents**, for example because the main copy had to be restored from an old copy. Go on with steps 6 to 9 of [Switching over to the backup](#switching-over-to-the-backup).
- **The main copy is right**, for example after a switch-over to another backup. Move the folder `data` of the backup away and start `backup` again.

### A damaged identity file

`.opendivdb-identity` in the folder of the database says which database it is, and whether it is a backup. The documents are not affected. If the file comes from a later version of the program, use that version. Otherwise:

- **On the main copy:** Move the file away and start `serve`. The database counts as another one then, so move the folder `data` of each backup away and start `backup` again.
- **On the backup:** Move the folder `data` away and start `backup` again.
- **On the backup, and the main copy is gone:** Move only the file away. The folder is an ordinary database then, so leave out `promote` and start `serve`.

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

`docker rm` keeps the volumes, so the old database is still in the volume `opendivdb-1`. Step 9 moves it away inside the volume and starts the next backup there:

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
| Save a document | 0.16 ms | 0.28 ms |
| Save a document with `flush_writes` | 5 ms | 5 ms |
| Read a document that is in memory | under 0.001 ms | 0.08 ms |
| From the beginning of a write until a subscriber has the latest 50 messages, in a collection of 100 | 0.4 ms | 0.6 ms |
| The same in a collection of 1,000 | 2.6 ms | 2.9 ms |

These are the values while nothing else ran, and three runs differed by up to 6 %. While other programs kept the computer busy, everything took up to three times as long. While they used the drive a lot, everything that saves a document took 2 to 12 ms. `go test -run '^$' -bench . ./client` in the checkout measures this on your computer, except for `flush_writes`.

**Every query reads its whole collection**, also with a filter or a limit. Measured with the package, the latest 50 of 1,000 documents took 2.3 ms, and of 10,000 documents 270 ms with the default settings. Most of that is reading files: with `cache_limit: 20000`, so that all of them stay in memory, it was 25 ms. So:

- Divide data into many collections, for example one for each conversation.
- Set `cache_limit` above the number of documents that are in use, if there is enough memory.

**Each change of a collection runs the query of each subscription to it again.** Subscribe once per conversation in each backend and pass the result on, not once for each chat user.

**Memory:** A result is held in memory completely, on both sides, and the server needs memory for the whole collection while a query runs. At most 8 queries run at the same time, and others wait. That also applies to the first result of a subscription. When many clients connect again after a restart, other queries wait behind these. The results after a change are not limited in this way. Measured through TLS, with 100 subscriptions to one collection of 5,000 documents of 1 KB, the server needed about 190 MB while all of them started, which took 4 seconds, and about 1 GB for 2 seconds each time one document changed. Documents that clients save at the same moment have no common limit either: 20 of 10 MB needed 276 MB.

**Backup:** It stores one document after the other, but the main copy can save several at once. With one client that wrote without a pause, the backup kept up. With 8 clients that wrote other documents without a pause for 30 seconds, about 67,000 were saved, and the backup needed 28 seconds more to catch up. With `flush_writes`, it was 3,800 documents in 20 seconds, and 16 seconds more. Both copies were on the same drive. More than 100,000 changes behind, the backup compares both copies instead.

**Sizes and names**

- A document can have 16 MiB (`max_document_size`). It is counted as it is sent, in JSON.
- Names of collections and documents must be valid UTF-8 and can have at most 1,024 bytes. Most disks allow fewer, often 255.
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
| `documents cannot be read with this key` | The encryption key or the salt is not the one with which the documents were written. Nothing was changed. Bring the right one back |
| `there is no certificate` | Set `self_signed_folder`, or `certificate` and `certificate_key` |
| `it is not valid for name 1 in server_names` | You added a name. Delete `server.crt` and `server.key`, start again, and give the other `server.crt` to all clients |
| `server.key is missing and server.crt is there` | Bring the file back, or delete the other one and give the clients the certificate that is created then |
| `the files named in certificate and certificate_key cannot be used` | They do not belong together, or the certificate of the server is not the first one in its file |
| `the key in the file named in certificate_key has a passphrase` | Use the command in the error to write a copy without one |
| `address: listen tcp :7500: bind: address already in use` | Another program has the port, maybe a second `serve` |
| `the folder in database.path cannot be used: permission denied` | The user who runs the program needs to read and write there |
| `the folder in database.path belongs to a backup` | `serve` does not open a backup. If this system should take over, follow [Switching over to the backup](#switching-over-to-the-backup) |
| `the folder in database.path cannot be used for a backup` | It is an ordinary database, and maybe the only one with some of its documents. Never delete it. Move it away, or set `database.path` to another folder |
| `the folder in database.path is not the folder of a backup` | `promote` was used already, or `database.path` is wrong. Nothing was changed |
| `the folder in database.path cannot be used, because its file .opendivdb-identity is damaged or from another version of the program` | See [A damaged identity file](#a-damaged-identity-file) |
| `the backup stopped to protect its documents`, with `the main copy is not the database that was copied before` or `the main copy was restored to an earlier state than the backup has` | See [The backup stopped to protect its documents](#the-backup-stopped-to-protect-its-documents) |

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
| `opendivdb.ErrNotFound` | There is no document with this ID |
| `opendivdb.ErrChanged` | Somebody changed, created or deleted the document. Read it again and repeat |
| `opendivdb.ErrInvalidName` | See the [README](../README.md#usage) for the names that are allowed |
| `opendivdb.ErrInvalidFilter` | The text names the document that has another type in the field, or what is wrong with the query |
| `opendivdb.ErrUnreadable` | A file is damaged or not a document. The text names it. **Do not delete it**, see [A damaged document](#a-damaged-document). The whole collection cannot be queried until then, but its other documents can be read one by one |
| `opendivdb.ErrUnavailable` | Only in the list that `Collections` returns: the folder of this collection cannot be read on the server, or is a link that leads nowhere |
| `permission denied` | The user who runs the server may not read or write the folder or the file that the text names |
| `client.ErrTooLarge` | Make the document smaller, or raise `max_document_size` |
| `client.ErrTooManySubscriptions` | Unsubscribe from what nobody looks at, or raise `max_subscriptions` |
| `client.ErrClosed` | `Close` was called |
| `opendivdb.ErrSubscriptionClosed`: `subscription is closed` at the end | The subscription is over. The text before it is the reason, and the error is that reason too, for example `client.ErrWrongPassword`. Without one, `Unsubscribe` was called. See [When the connection breaks](#when-the-connection-breaks) |
| `this is not an answer of an opendiv-db server`, `the server does not offer HTTP/2` | Something else is at the address, or in between |
| `no space left on device` | The drive of the server is full. The change was not saved |
