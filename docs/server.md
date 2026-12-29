# opendiv-db as a server

The program `opendivdb` offers a database to several programs over the network. Go programs use it with the package `client`, the SDK, which has the same methods as the package `opendivdb`. The connection is always encrypted, and one password gives full access.

- [First steps](#first-steps)
- [The SDK](#the-sdk)
- [Settings](#settings)
- [Certificates](#certificates)
- [Starting, stopping and the log](#starting-stopping-and-the-log)
- [Live backup](#live-backup)
- [Switching over to the backup](#switching-over-to-the-backup)
- [When the main copy is gone](#when-the-main-copy-is-gone)
- [Containers](#containers)
- [Offering the database of a Go program](#offering-the-database-of-a-go-program)
- [Speed and limits](#speed-and-limits)
- [Errors](#errors)

## First steps

You need Go 1.26 or newer, OpenSSL, and a checkout of this repository in the folder `opendiv-db`. No release contains the program or the SDK, so both are used from the checkout.

Build the program into a folder next to the checkout, and create the secrets there:

```sh
mkdir chat
(cd opendiv-db && go build -o ../chat/opendivdb ./cmd/opendivdb)
cd chat
mkdir secrets
for name in password encryption_key salt; do openssl rand -hex 32 > secrets/$name; done
chmod 600 secrets/*
```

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

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/client"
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
	go show(ctx, latest)

	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		if _, err := messages.Add(ctx, Message{Author: author, Text: lines.Text(), SentAt: time.Now()}); err != nil {
			return err
		}
	}
	return lines.Err()
}

// show prints each message once, until the subscription ends.
func show(ctx context.Context, latest *client.Subscription) {
	shown := make(map[string]bool)
	for {
		documents, err := latest.Next(ctx)
		if ctx.Err() != nil || errors.Is(err, opendivdb.ErrSubscriptionClosed) || errors.Is(err, client.ErrClosed) {
			return // The program ends.
		}
		if err != nil {
			log.Print(err)
			time.Sleep(5 * time.Second) // Some errors are returned again at once.
			continue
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
go mod edit -replace github.com/ZsoltFejes/opendiv-db/v3=../opendiv-db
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
| `Source`, `Replica`, `WatchChanges`, `All`, `Stored`, `Check` | Not there. They need the files |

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

**A subscription** connects again by itself, after 1 second at first and then at most every 10 seconds. `Next` waits meanwhile **and does not tell you**. After that, it returns the current result if it is another one than before. If you need to know whether the server can be reached, send another request, for example `database.Collections(ctx)`. `Next` returns an error only

- if the password, the certificate or the query itself is refused. Then the subscription is over, and `Next` returns the same error each time;
- if the server answers but refuses the subscription for about a minute, for example because there are too many. The subscription goes on trying. Until it succeeds, the last result can be outdated;
- if the query fails, for example with `ErrInvalidFilter` because somebody saved another type in the field. `Next` then waits for the next change;
- after `Unsubscribe` or `Close`, or when its context ends.

So a program can write an error to its log, wait a few seconds and call `Next` again, as `show` does in the example above. Without the pause, it would repeat an error that stays as fast as it can.

The context of `Subscribe` is only for starting. The subscription lasts until `Unsubscribe` or `Close`. After `Unsubscribe`, it takes a moment until its place on the server is free.

### Moving from the package to the server

1. Stop the program that uses the folder of the database. From then on, only the server may use it.
2. Write the encryption key and the salt that the program used into the files of the settings, and set `database.path` to the folder. If the database is not encrypted, write `encrypted: false` below `database:` instead.
3. Make sure that the user who runs `opendivdb` may write to the folder and everything in it.
4. Start `serve`, replace `Open` by `Connect` in the program, and add a context to each call.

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

| Key | Meaning |
|---|---|
| `address` | Where clients connect. `":7500"` is every address of this computer, `"localhost:7500"` only programs on it. Needed by `serve`. |
| `password_file` | File with the password, at least 16 characters. Needed by `serve`. |
| `certificate`, `certificate_key` | Your own certificate and its key, see [Certificates](#certificates). |
| `self_signed_folder` | Folder for a certificate that `serve` creates. Used if the two above are missing. It must not be inside the folder of the database. |
| `server_names` | More names and IP addresses for that certificate. |
| `max_document_size` | Size of the largest document that clients can save, in bytes. Default: 16777216 (16 MiB). |
| `max_connections` | Default: 1000. One program with the SDK needs one connection for 100 requests and subscriptions at the same time. |
| `max_subscriptions` | For all clients together. Default: 1000. |
| `database.path` | Folder of the database. Needed by all commands. Nothing else may use it. |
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

Create each with `openssl rand -hex 32`. Do not invent a password: whoever reaches the port can try out as many as they like, and only a long random one helps against that. One line break at the end of a file does not count, everything else does. A program that reads the same file must remove the line break too.

Whoever has the password can read, change and delete everything. Give it to your backends and never to an app or a browser. To change it, change the file, start `serve` again, and give it to the programs.

## Certificates

The server uses only TLS 1.3, and a client always checks the certificate. Neither can be switched off. The name in `client.Config.Address` must be in the certificate.

**Self-signed:** With `self_signed_folder`, the first start creates `server.crt` and `server.key` in it, valid for 10 years. The certificate is for `localhost`, `127.0.0.1`, `::1`, the name of the computer, and what `server_names` has. So write the name that clients use into `server_names` before the first start. Copy `server.crt` to the clients and name it in `CAFile`. It is not secret. `server.key` is, and stays on the server.

If you add a name later, `serve` does not start until you delete both files. It creates others then, and every client needs the other `server.crt`.

**Your own certificate:** Set `certificate` and `certificate_key`. The file of the certificate also has the ones in between, if there are any, with that of the server first. If it comes from a public authority, leave `CAFile` empty. If it comes from your own authority, `CAFile` is the certificate of that authority. This creates an authority and a certificate for `db.example`:

```sh
openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -subj "/CN=Example authority" -keyout ca.key -out ca.crt
openssl req -newkey rsa:3072 -nodes -subj "/CN=db.example" -keyout server.key -out server.csr
printf "subjectAltName=DNS:db.example,DNS:localhost\nextendedKeyUsage=serverAuth\n" > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -extfile server.ext -out server.crt
chmod 600 ca.key server.key
```

The clients need `ca.crt`, the server needs `server.crt` and `server.key`. Keep `ca.key` away from the server: whoever has it can pretend to be any server.

A renewed certificate is used only after `serve` was started again. Subscriptions survive that. `CAFile` is read by `Connect`, so programs have to connect again if that file changes. It can contain several certificates, so you can give the clients the next one in advance.

## Starting, stopping and the log

```
opendivdb serve    --config FILE    runs the database
opendivdb backup   --config FILE    runs a live backup of a database on another system
opendivdb promote  --config FILE    makes the backup an ordinary database; the backup must be stopped
opendivdb version
```

`serve` and `backup` run until they get SIGTERM or SIGINT (Ctrl+C). `serve` then accepts nothing more, ends the subscriptions, gives other requests up to 5 seconds, and waits up to 4 seconds until a backup has the last changes. **Give it at least 10 seconds before you kill it.** A second signal ends the program at once, without waiting for the backup. The exit code is 0 after one signal, and 1 after an error or a second signal.

The log goes to standard error. It never contains secrets or the content of documents, but names of collections and documents.

Lines of `serve`:

| `msg` | Meaning |
|---|---|
| `clients need this file to trust the server, as their CA file` | Where the self-signed certificate is |
| `backups can connect` | The port for backups is open |
| `clients can connect` | Everything is ready |
| `refused requests without the right password` | With their `count` and the `latest_address`. Like the next four, at most one line a minute |
| `connections ended before they sent the password` | Clients that refused the certificate, or strangers |
| `closed connections that did not send the password in time` | Strangers, or a very slow network. The limit is 10 seconds |
| `closed connections because there were too many` | See `max_connections` |
| `could not answer requests because of errors on this side` | `code` and `cause` say why, for example `unreadable` for a damaged file. The error at the client names the document |
| `stopping` | With the `reason` |
| `cut off requests that took too long to stop` | They did not end within 5 seconds |
| `a request ended with a panic, which is a mistake in the program` | Please report it with the whole line |
| `a connected backup has every change that could be copied. When it is stopped, the end of its log says what could not` | The last line, if `backup.listen` is set and a backup confirmed everything |
| `could not confirm that a backup has every change` | The last line, if not. The backup can have everything nevertheless, but nobody knows |

Lines of `backup`:

| `msg` | Meaning |
|---|---|
| `connected to the main copy` | The main copy answers. This does not say that everything is copied |
| `up to date for the first time since the start` | Both copies were compared, and the backup had every change at that moment. `not_copied` is the number of documents that it could not copy |
| `nothing can be copied at the moment` | `problem` says why. The backup keeps trying |
| `up to date again` | The end of such an interruption |
| `some documents could not be copied` | One line `not copied` follows for each of the first 10, with `collection`, `id` and `reason` |
| `there are no documents any more that could not be copied` | That is solved |
| `not up to date for more than an hour` | Repeated every hour. **Raise an alarm** |
| `stopping` | The last line, unless the program was killed. `not_copied` is a number, or `unknown` if both copies were not compared since the start |

To check from outside whether the server runs, open a connection to the port and close it. That leaves nothing in the log.

## Live backup

`opendivdb backup` keeps a copy of the database on another system. A change usually arrives there within a fraction of a second. It is not a history: what is deleted or overwritten on the main copy is soon deleted or overwritten in the backup too. The [README](../README.md#live-backup) describes what it does when documents or the whole database are missing on the main copy.

In this example, the main copy runs on `db.example` and the backup on `db2.example`. Create the key of the backup once, next to the other secrets:

```sh
openssl rand -hex 32 > secrets/backup_key
chmod 600 secrets/backup_key
```

Write this file, and use it on both systems without a difference. Then each can take the place of the other one:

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
2. Copy the program, `opendivdb.yml` and the folders `secrets` and `certificate` to `db2.example`, in a way that nobody can read along, such as `scp`. With the same certificate, the clients also trust the backup when it takes over. Do **not** copy the folder `data`.
3. Start `opendivdb backup --config opendivdb.yml` on `db2.example`. Port 7400 of `db.example` must be reachable from there, and nothing in between may decrypt the connection.
4. Wait for `up to date for the first time since the start` with `not_copied=0`.

Watch the backup, because one that has not worked for weeks looks like any other folder. Raise an alarm if the program has ended, and for the lines `not up to date for more than an hour` and `not copied`.

The backup cannot be read over the network. It is there to take over.

## Switching over to the backup

Do this when both systems still run, for example to move to another computer. In the right order, no confirmed change is lost.

**There must never be two main copies at the same time.** Programs would write to one or the other, and nothing can bring the two together again. That is why the program never switches over by itself.

As long as you have not used `promote`, you can go back at any time: start `serve` on the old main copy and `backup` on the other system again.

**1. Prepare.** Choose a quiet moment. While clients write without a pause, the backup can be behind, and `serve` waits only 4 seconds for it. If there are several backups, stop all except the one that takes over, because the main copy cannot say which one has everything. If one of the others was not stopped but lost its network, wait two minutes until the main copy has noticed that.

**2. Look at the log of the backup.** The latest line about its state must be one of these two, after the time:

```
level=INFO msg="up to date for the first time since the start" not_copied=0
level=INFO msg="up to date again" not_copied=0
```

If `nothing can be copied at the moment` or `not copied` comes later, solve that first. This is only a check before you begin. It can be old, and does not prove that the backup has the latest changes.

**3. Stop `serve` on the main copy** with one signal, and wait until it has ended, which takes up to 9 seconds. From here on, clients cannot save anything until step 7. A change that returns an error at this moment may have been saved or not.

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
| `not_copied` is above 0 | The lines `not copied` before it name the documents, or the first 100. They are missing in the backup or older there. A line without `id` is about a whole collection, for example because many of its documents are missing on the main copy; the [README](../README.md#when-documents-are-missing-on-the-main-copy) says what to do then. Go on if you can do without them. Otherwise, start both programs again, solve the `reason`, for example by saving the document again, and begin with step 1 |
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

**8. Lead the clients to this system.** Either let the name `db.example` point to it, then programs with the SDK find it by themselves when they connect again, or change the address in the programs and start them again.

**9. Start another backup.** The old system can do it: move its folder `data` away, and start `opendivdb backup` there with the same file. `db.example` must point to the present main copy. Keep the old folder until the backup is up to date.

### What the two last lines prove

- The line of `serve` says that a connected backup has stored every change that the main copy could give it. It does not count documents that could not be copied.
- The number in the line of `backup` closes that gap, but **only together with the good line of `serve` from the same switch-over**. Alone, `not_copied=0` can mean that the backup did not know about the latest changes.
- Together, they say that the backup equals the main copy. They do not say that the main copy was complete: if it lost files before, for example because somebody deleted a few of them, the backup has followed that like any deletion. Compare numbers that you know, such as the number of documents in important collections, before you delete the old folder.

## When the main copy is gone

If the computer or the drive of the main copy is broken, the backup can take over. Some of the last changes can be missing then, and no line of a log says which.

First decide whether you need it. If the main copy only stopped and its drive is fine, start `serve` there again: it usually has more than the backup. After a power failure, the very last changes can be missing there too.

1. Make sure that the old main copy is really off and cannot come back, for example after a restart or when the network works again. If you cannot reach it, that does not mean that nobody else can.
2. Look at the log of the backup. The time of the first `nothing can be copied at the moment` is about when the connection ended. If the main copy went silent, for example without power, the backup notices that up to 90 seconds later. Usually, only changes of the last moment are missing. It can be more
   - if clients wrote without a pause, because the backup can be behind then,
   - if there was no `up to date` line since the start or since an earlier interruption: the backup had not compared everything yet, and documents of any age can be missing,
   - if there are lines `not copied`: these documents are missing or older.
3. Stop `backup`. Its last line does not tell you whether anything is missing here, not even with `not_copied=0`.
4. Go on with `promote` and `serve`, as in steps 6 to 9 above.

Programs may have shown their users changes that are gone now. If the old drive can still be read, keep it: it has them. Never start `serve` on it for the clients, and never use it for a backup without emptying it first.

If `backup` has ended by itself with `the backup stopped to protect its documents`, the main copy is another database than before, or an older state of it. Nothing was changed in the backup. See [Errors](#errors).

## Containers

The repository has a `Dockerfile`. No image is published, so build it in the folder `opendiv-db`:

```sh
docker build -f cmd/opendivdb/Dockerfile --build-arg VERSION=1.0.0 -t opendivdb .
```

The image has only the program, no shell. It runs as user 1000 and keeps everything in `/data`.

This example runs the main copy and a backup on one computer to try out everything. In an empty folder, create the secrets and a folder for the settings:

```sh
mkdir secrets settings
for name in password encryption_key salt backup_key; do openssl rand -hex 32 > secrets/$name; done
```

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

Clients on this computer can connect to `localhost:7500` now, with `server.crt` as `CAFile`. To let others connect, use `--publish 7500:7500`, and put the name that they use into `server_names` before the first start.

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

`docker rm` keeps the volumes. The old database is still in the volume `opendivdb-1`. To remove everything of this example, **with all documents**:

```sh
docker rm --force opendivdb-2
docker volume rm opendivdb-1 opendivdb-2
docker network rm opendivdb
```

What to look out for:

- **Always use `--stop-timeout 15`**, or `stop_grace_period: 15s` in Compose. `serve` needs up to 9 seconds to stop. Docker usually waits for 10, but Docker Desktop kills a container after 3. The last changes can then be missing in the backup, and all you see is that the last line of the log is `stopping` and the exit code 137. Kubernetes waits for 30 seconds, which is enough.
- **Always give the volume a name.** Without `--volume NAME:/data`, Docker creates a volume with a random name. The next container does not find it and starts with an empty database, and `--rm` or `docker rm -v` deletes it together with the documents. While the container exists, this shows the name: `docker inspect --format '{{range .Mounts}}{{.Name}} {{end}}' CONTAINER`
- **Only one container may use a volume.** Two `serve` on one volume both start, and nothing notices it. In Kubernetes, use a StatefulSet with one replica.
- **`address` must be `":7500"`.** With `"localhost:7500"`, nobody outside the container can connect. Limit it with `--publish 127.0.0.1:7500:7500` instead.
- **Publish a fixed port.** One that Docker chooses can be another one after each start.
- **The user 1000 needs access.** On Linux, it must be able to read the mounted files. If only their owner can read them, as with the mode 600, use `sudo chown -R 1000:1000 secrets`. If you mount a folder at `/data` instead of a volume, it must belong to that user too. A volume that another program used before can belong to root; the error is `permission denied` then.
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

All numbers were measured on one computer, a Mac with an M1 processor and an SSD, with encrypted documents of about 150 bytes unless something else is said. Clients and server ran on it together, connected through TLS. Over a real network, add the time that a message needs there and back.

| | Package | SDK |
|---|---|---|
| Save a document | 0.16 ms | 0.28 ms |
| Save a document with `flush_writes` | 5 ms | 5 ms |
| Read a document that is in memory | under 0.001 ms | 0.08 ms |
| From the beginning of a write until a subscriber has the latest 50 messages, in a collection of 100 | 0.4 ms | 0.6 ms |
| The same in a collection of 1,000 | 2.6 ms | 2.9 ms |

These are the values while nothing else ran, and three runs differed by less than 5 %. While other programs kept the computer busy, everything took up to three times as long. While they used the drive a lot, everything that saves a document took 2 to 12 ms. `go test -run '^$' -bench . ./client` in the checkout measures this on your computer, except for `flush_writes`.

**Every query reads its whole collection**, also with a filter or a limit. The latest 50 of 1,000 documents took 2.3 ms, and of 10,000 documents 270 ms with the default settings. Most of that is reading files: with `cache_limit: 20000`, so that all of them stay in memory, it was 25 ms. So:

- Divide data into many collections, for example one for each conversation.
- Set `cache_limit` above the number of documents that are in use, if there is enough memory.

**Each change of a collection runs the query of each subscription to it again.** Subscribe once per conversation in each backend and pass the result on, not once for each chat user.

**Memory:** A result is held in memory completely, on both sides, and the server needs memory for the whole collection while a query runs. At most 8 queries run at the same time, and others wait. That also applies to the first result of a subscription. When many clients connect again after a restart, other queries wait behind these. The results after a change are not limited in this way. With 100 subscriptions to one collection of 5,000 documents of 1 KB, the server needed about 190 MB while all of them started, which took 4 seconds, and about 1 GB for 2 seconds each time one document changed.

**Backup:** It stores one document after the other, but the main copy can save several at once. With one client that wrote without a pause, the backup kept up. With 8 clients that wrote other documents without a pause for 30 seconds, about 67,000 were saved, and the backup needed 28 seconds more to catch up. With `flush_writes`, it was 3,800 documents in 20 seconds, and 16 seconds more. Both copies were on the same drive. More than 100,000 changes behind, the backup compares both copies instead.

**Sizes and names**

- A document can have 16 MiB (`max_document_size`). It is counted as it is sent, in JSON.
- Names of collections and documents must be valid UTF-8 and can have at most 1,024 bytes. Most disks allow fewer, often 255.
- If a collection has a document with 9,997 or more levels of objects and lists inside each other, it cannot be read with the SDK, only with the package.

**Security**

- There is one password for everything. There are no users and no permissions.
- Strangers can try to use up the connections. They cannot get at the documents or use much memory, but about 8 of them a second can make new clients wait for up to 10 seconds, and about 100 a second can lock new clients out (calculated, not measured). Clients that are connected do not notice it. So let a firewall allow only your own computers to reach the ports 7500 and 7400.

**Other limits**

- A certificate, a password or a setting that was changed is used after the next start.
- If the volume of the database is not connected when `serve` starts, and there is an empty folder in its place, that is an empty database for the program. It starts without an error. A backup notices it and stops without deleting anything. Let the program start only when the volume is there.
- Nothing stops a second program from using the same folder. Never let that happen.
- There is no transaction over several documents.

## Errors

### The program

If something is wrong at the start, the last line begins with `opendivdb:`, and the exit code is 1. Errors never show the values from your settings, because one of them could be a secret in the wrong place.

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
| `the folder in database.path cannot be used for a backup` | It is an ordinary database. Use an empty folder for the backup |
| `the folder in database.path is not the folder of a backup` | `promote` was used already, or `database.path` is wrong. Nothing was changed |
| `the backup stopped to protect its documents: the main copy is not the database that was copied before` | The main copy has another database, for example because its volume is missing. If that is a mistake, correct it there and start `backup` again. If the main copy is right, start `backup` with an empty folder. If the backup has the better documents, stop the main copy and use `promote` |
| `the backup stopped to protect its documents: the main copy was restored to an earlier state than the backup has` | The same three possibilities |

If `backup` runs and logs `nothing can be copied at the moment`, look at the end of `problem`:

| Text | What to do |
|---|---|
| `connection refused`, `no such host`, `i/o timeout` | The main copy does not run, has no `backup.listen`, or the address or a firewall is wrong |
| `the other side does not have the same key` | The files of `backup.key_file` differ |
| `no space left on device` | The drive is full. Look which one: the main copy needs to write a little too |

### The SDK

Compare with `errors.Is` and not with the text.

| Error | What to do |
|---|---|
| `client.ErrWrongPassword`: `wrong password` | Often the line break at the end of a password file, which the program must remove |
| `tls: failed to verify certificate`, with `certificate signed by unknown authority`, on a Mac also `certificate is not standards compliant` | `CAFile` is missing or not the certificate of this server |
| `x509: certificate is valid for localhost, not db.example` | The name in `Address` is not in the certificate. Add it to `server_names`, or use another name |
| `there is no certificate in server.crt` | The file is not in PEM format |
| `the address "localhost" is not a name and a port, such as db.example:7500` | The port is missing |
| `connection refused`, `no such host`, `i/o timeout` | The server does not run, the address is wrong, or a firewall is in between |
| `no connection to the server within 1m0s` | The server cannot be reached. The error has the reason of the last attempt |
| `opendivdb.ErrNotFound` | There is no document with this ID |
| `opendivdb.ErrChanged` | Somebody changed, created or deleted the document. Read it again and repeat |
| `opendivdb.ErrInvalidName` | See the [README](../README.md#usage) for the names that are allowed |
| `opendivdb.ErrInvalidFilter` | The text names the document that has another type in the field, or what is wrong with the query |
| `opendivdb.ErrUnreadable` | A file is damaged or not a document. The text names it. Bring it back from the backup, or remove it. The whole collection cannot be queried until then, but its other documents can be read one by one |
| `opendivdb.ErrUnavailable` | Only in the list that `Collections` returns: the folder of this collection cannot be read on the server, or is a link that leads nowhere |
| `permission denied` | The user who runs the server may not read or write the folder or the file that the text names |
| `client.ErrTooLarge` | Make the document smaller, or raise `max_document_size` |
| `client.ErrTooManySubscriptions` | Unsubscribe from what nobody looks at, or raise `max_subscriptions` |
| `client.ErrClosed` | `Close` was called |
| `opendivdb.ErrSubscriptionClosed` | `Unsubscribe` was called |
| `this is not an answer of an opendiv-db server`, `the server does not offer HTTP/2` | Something else is at the address, or in between |
| `no space left on device` | The drive of the server is full. The change was not saved |
