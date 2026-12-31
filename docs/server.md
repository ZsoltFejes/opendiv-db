# opendiv-db as a server

The program `opendivdb` offers a database to several programs over the network. Go programs use it with the package `client`, the SDK, which has the same methods as the package `opendivdb`. The connection is always encrypted. [Running the database](operations.md) describes what the database needs, containers, the log, and what to do when something went wrong.

- [First steps](#first-steps)
- [The SDK](#the-sdk)
- [Settings](#settings)
- [Certificates](#certificates)
- [Starting and stopping](#starting-and-stopping)
- [Deleting and restoring collections](#deleting-and-restoring-collections)
- [Offering the database of a Go program](#offering-the-database-of-a-go-program)
- [Speed and limits](#speed-and-limits)
- [Errors of the SDK](#errors-of-the-sdk)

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
| `All`, `Check`, `UnlistedFolders`, `RebuildList` | Not there. They need the files |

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

**A subscription** connects again by itself, after 1 second at first, and then after longer pauses of up to 10 seconds. `Next` waits meanwhile **and does not tell you**. After that, it returns the current result if it is another one than before. If you need to know whether the server can be reached, send another request, for example `database.Collections(ctx)`.

**If an error of `Next` is `opendivdb.ErrSubscriptionClosed`, the subscription is over**, and every later call returns the same. Compare with `errors.Is`, because the text starts with the reason. That happens

- if the password, the certificate or the query itself is refused. Write it to your log and tell somebody, because the program gets no more changes. After you have solved it, subscribe again;
- after `Unsubscribe` or `Close`.

After every other error, call `Next` again. The subscription goes on, and `Next` waits, so no pause is needed:

- The server answers but has refused the subscription for about a minute, for example because there are too many. Until it succeeds, the last result can be outdated.
- The query fails, for example with `ErrInvalidFilter` because somebody saved another type in the field. `Next` then waits for the next change.

If the context of `Next` has ended, it returns the error of the context. `show` in the example above treats all three cases.

The context of `Subscribe` is only for starting. The subscription lasts until `Unsubscribe` or `Close`, or until something is refused as described above. After `Unsubscribe`, it takes a moment until its place on the server is free.

### Moving from the package to the server

1. Stop the program that uses the folder of the database, for good: [only one program may use it](#settings).
2. Write the encryption key and the salt that the program used into the files of the settings, and set `database.path` to the folder. If the database is not encrypted, write `encrypted: false` below `database:` instead.
3. Make sure that the user who runs `opendivdb` may write to the folder and everything in it. If nobody else should read it, use `chmod -R go-rwx data`, and the same for folders that collections link to: files that exist already keep their permissions.
4. Start `serve`, and look for documents that you know before you change any program. **A wrong `database.path` is no error**: `serve` creates the folder and offers an empty database. These lines print what is there:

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

5. Replace `Open` by `Connect` in the program, and add a context to each call.

## Settings

All commands read the same file. Each command checks only what it needs, but an unknown key is always an error. Relative paths start at the folder of the settings file.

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
```

For the default of a number, leave out its line. 0 is an error.

| Key | Meaning |
|---|---|
| `address` | Where clients connect. `":7500"` is every address of this computer, `"localhost:7500"` only programs on it. Needed by all commands except `rebuild-list`. |
| `password_file` | File with the password, at least 16 characters and at most 1,024 bytes. Needed by all commands except `rebuild-list`. |
| `certificate`, `certificate_key` | Your own certificate and its key, see [Certificates](#certificates). |
| `self_signed_folder` | Folder for a certificate that `serve` creates. Used if the two above are missing. It must not be inside the folder of the database. |
| `server_names` | More names and IP addresses for that certificate. |
| `max_document_size` | Size of the largest document that clients can save, in bytes. Default: 16777216 (16 MiB). |
| `max_connections` | Default: 1000. One program with the SDK needs one connection for 100 requests and subscriptions at the same time. |
| `max_subscriptions` | For all clients together. Default: 1000. |
| `database.path` | Folder of the database. Needed by `serve` and `rebuild-list`. If it does not exist, `serve` creates an empty database there. Only one program can use it at a time. A second one ends with an error. |
| `database.encryption_key_file`, `database.salt_file` | Files with the encryption key, at least 26 characters, and the salt. |
| `database.encrypted` | Write `false` if the documents should not be encrypted. Otherwise, nothing starts without an encryption key, because a key cannot be added later. |
| `database.flush_writes` | `true`: saving waits until the document is on the drive, so that a power failure cannot undo it. Default: `false`, which is faster, but a power failure can undo the newest changes, usually those of about the last second. See [What survives what](durability.md). Recommended for a server, because several programs rely on it. |
| `database.memory_limit` | Memory for finding documents quickly, in MB. Default: 64. With less than all documents need, reading becomes slower. Queries, and starting after a crash, need more on top of it, see [Memory](operations.md#memory). |
| `database.keep_deleted` | How long a deleted collection can be restored: whole days, at least 1, or `never` to keep it for ever. Default: 90. Only the time counts in which the database runs. See [Deleting and restoring collections](#deleting-and-restoring-collections). |

### Secrets

The settings file never contains a secret. Each one comes from its own file or from an environment variable, but not from both:

| Secret | Setting | Variable |
|---|---|---|
| Password | `password_file` | `OPENDIVDB_PASSWORD` |
| Encryption key | `database.encryption_key_file` | `OPENDIVDB_ENCRYPTION_KEY` |
| Salt | `database.salt_file` | `OPENDIVDB_SALT` |

Create each with `openssl rand -hex 32`, and do not invent one. Whoever reaches the port for clients can try out as many passwords as they like. Only long random secrets help against that. One line break at the end of a file does not count, everything else does. A program that reads the same file must remove the line break too.

There is one password for everything, without users and permissions: whoever has it can read, change and delete everything. Give it to your backends and never to an app or a browser.

**To change it**, change the file, start `serve` again, and give it to the programs. Subscriptions of programs with the old one end. The encryption key and the salt can never be changed.

Only the user of the program can read the files that it creates, except `server.crt`, which is for everybody.

## Certificates

The server uses only TLS 1.3, and a client always checks the certificate. Neither can be switched off. The name in `client.Config.Address` must be in the certificate.

**Self-signed:** With `self_signed_folder`, the first start creates `server.crt` and `server.key` in it, valid for 10 years. The certificate is for `localhost`, `127.0.0.1`, `::1`, the name of the computer, if a certificate can have it (for example not with a space), and what `server_names` has. So write the name that clients use into `server_names` before the first start. Copy `server.crt` to the clients and name it in `CAFile`. It is not secret. `server.key` is, and only the system of the server has it.

If you add a name later, `serve` does not start until you delete both files. It creates others then, and every client needs the other `server.crt`.

**Your own certificate:** Set `certificate` and `certificate_key`. The file of the certificate also has the ones in between, if there are any, with that of the server first. If it comes from a public authority, leave `CAFile` empty. If it comes from your own authority, `CAFile` is the certificate of that authority. This creates an authority and a certificate for `db.example`:

```sh
openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -subj "/CN=Example authority" -addext "basicConstraints=critical,CA:TRUE" -keyout ca.key -out ca.crt
openssl req -newkey rsa:3072 -nodes -subj "/CN=db.example" -keyout server.key -out server.csr
printf "subjectAltName=DNS:db.example,DNS:localhost\nextendedKeyUsage=serverAuth\n" > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -extfile server.ext -out server.crt
chmod 600 ca.key server.key
```

The clients need `ca.crt`, the server needs `server.crt` and `server.key`. Keep `ca.key` away from the server: whoever has it can pretend to be any server.

A renewed certificate is used only after `serve` was started again. Subscriptions survive that. `CAFile` is read by `Connect`, so programs have to connect again if that file changes. It can contain several certificates, so you can give the clients the next one in advance.

## Starting and stopping

```
opendivdb serve         --config FILE    runs the database
opendivdb rebuild-list  --config FILE    writes a damaged or missing list of the collections again; the program that uses the database must be stopped
opendivdb version

opendivdb collections         --config FILE         lists the collections, also the deleted ones that can be restored
opendivdb delete-collection   --config FILE NAME    deletes a collection
opendivdb restore-collection  --config FILE NAME    brings a deleted collection back
```

The last three are described in [Deleting and restoring collections](#deleting-and-restoring-collections).

`serve` runs until it gets SIGTERM or SIGINT (Ctrl+C). It then accepts nothing more, ends the subscriptions, gives other requests up to 5 seconds, and closes the database. **Give it at least 10 seconds before you kill it.** A second signal ends the program at once. The exit code is 0 after one signal, and 1 after an error or a second signal. SIGHUP is no request to read the settings again: it ends the program at once, like a crash.

What the program writes meanwhile is described in [The log](operations.md#the-log).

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
- **Never delete the folder of a collection.** The database then takes it for lost.

The commands connect to the server like any program. With an address for all addresses of this computer, such as `":7500"` or `"0.0.0.0:7500"`, they connect to `localhost`, and otherwise to the one in `address`. The certificate must be valid for that. A [self-signed one](#certificates) always is for `localhost`.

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

**Memory:** A result is held in memory completely, on both sides, and the server needs memory for the whole collection while a query runs. [Memory](operations.md#memory) says what else needs it, with numbers.

**Sizes and names**

- A document can have 16 MiB (`max_document_size`). It is counted as it is sent, in JSON.
- Names of collections and IDs of documents must be valid UTF-8 and can have at most 1,024 bytes. For collections, most disks allow fewer, often 255.
- If a document has 9,997 levels of objects and lists inside each other, the SDK cannot subscribe to its collection, and with more it cannot query it either. The package can do both.

**Security**

- Whoever has the password can do everything, see [Secrets](#secrets).
- Strangers can try to use up the connections. They cannot get at the documents or use much memory, but a few of them a second can make new clients wait for up to 10 seconds, and about 100 a second can lock new clients out (calculated, not measured). Clients that are connected do not notice it. So let a firewall allow only your own computers to reach the port 7500. With containers, check that it works, see [Containers](operations.md#containers).

**Other limits**

- A certificate, a password or a setting that was changed is used after the next start.
- If the volume of the database is not connected when `serve` starts, and there is an empty folder in its place, it starts with an empty database and without an error. [Volumes](operations.md#volumes) says how to prevent that.
- There is no transaction over several documents.

## Errors of the SDK

Compare with `errors.Is` and not with the text. The errors of the program are in [Errors of the program](operations.md#errors-of-the-program).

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
| `opendivdb.ErrInvalidName` | See the [README](../README.md#names-and-ids) for the names that are allowed |
| `opendivdb.ErrInvalidFilter` | The text names the document that has another type in the field, or what is wrong with the query |
| `opendivdb.ErrUnreadable` | Documents are damaged. The text says which. **Do not delete the file**, see [Damaged documents](operations.md#damaged-documents). The collection cannot be queried as long as anything in it is damaged, but its other documents can be read one by one |
| `opendivdb.ErrCollectionDeleted` | Somebody deleted the collection. [Restore it](#deleting-and-restoring-collections), or correct the program |
| `opendivdb.ErrCollectionMissing` | The folder of the collection is gone on the server, although nobody deleted the collection. Bring it back, for example by connecting its volume. If it is lost, [delete the collection](#deleting-and-restoring-collections) |
| `opendivdb.ErrUnavailable` | The collection cannot be used on the server at the moment. The text says why, for example because its folder cannot be read, see [A collection cannot be used](operations.md#a-collection-cannot-be-used). Only if the drive could not flush a change, or the folder was away for a while, `serve` has to be started again. If the drive is full, do that [only when there is space](operations.md#the-drive-is-full). Until then, the collection can still be read. The change that returned the error [can count](durability.md#when-a-change-returned-an-error) |
| `permission denied` | The user who runs the server may not read or write the folder or the file that the text names. Usually, the error is `opendivdb.ErrUnavailable` too. The log does not name the file |
| `client.ErrTooLarge` | Make the document smaller, or raise `max_document_size` |
| `client.ErrTooManySubscriptions` | Unsubscribe from what nobody looks at, or raise `max_subscriptions` |
| `client.ErrClosed` | `Close` was called |
| `opendivdb.ErrSubscriptionClosed`: `subscription is closed` at the end | The subscription is over. The text before it is the reason, and the error is that reason too, for example `client.ErrWrongPassword`. Without one, `Unsubscribe` was called. See [When the connection breaks](#when-the-connection-breaks) |
| `this is not an answer of an opendiv-db server`, `the server does not offer HTTP/2` | Something else is at the address, or in between |
| `too many open files` | The server has reached its limit, see [Open files](operations.md#open-files) |
| `this server has no such path` | The server is older or newer than the SDK. Use the same version for both |
| `no space left on device` | The drive of the server is full. The change was not saved. Only if the error is also `opendivdb.ErrUnavailable`, it can have been saved. **Do not restart `serve` before there is space**, see [The drive is full](operations.md#the-drive-is-full) |
