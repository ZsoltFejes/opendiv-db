package replication

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const (
	// The next comparison starts after shortestInterval, or after intervalFactor times the work of the last one if that is
	// longer. So comparing takes at most about a twentieth of the time.
	shortestInterval = 10 * time.Minute
	intervalFactor   = 20
	// mostWanted is how many documents the backup asks for at once.
	mostWanted = 1000
	// fewMissing is how many documents of a collection may be missing on the main copy without a look at the proportion.
	fewMissing = 9
)

// shortFingerprint is the beginning of a fingerprint, because the backup holds one for each of its documents in memory. It is
// empty for a document that cannot be read.
type shortFingerprint [sha256.Size / 2]byte

// comparison makes the backup equal to the main copy, whatever happened to both of them before. It goes in small steps, and
// changes are copied in between.
//
// First it reads which documents the backup has. Then it goes through the lists of the main copy and fetches what is missing or
// different. In the end it settles what to do with the documents that were in no list.
type comparison struct {
	follower *follower
	// worked is how long all steps took together, without the time in between and without interruptions.
	worked time.Duration
	// next does the next step. After an error, the same step can be done again. It is nil when the comparison is complete.
	next func(ctx context.Context) error

	// skipped are the collections that cannot be compared. Nothing is removed from them.
	skipped map[string]bool
	// gone are the collections that the main copy did not have when it was asked for a document. They can be there again since, for example
	// when their volume was mounted, so what is missing in them is always a loss.
	gone map[string]bool
	// damaged are the collections of the backup with damage. Nobody knows all of their documents, so it is never certain that nothing is
	// missing on the main copy.
	damaged map[string]bool
	// uncounted are those where a whole part is damaged. The backup knows only some of their documents, so a loss of any size can look
	// small.
	uncounted map[string]bool

	// unread are the collections of the backup that were not read completely. The first was read up to readThrough.
	unread      []string
	readThrough opendivdb.Place
	// own has the documents of the backup, by collection and ID, that were not found on the main copy so far. It does not have those that
	// are lost in a damaged part of a collection, because nobody knows them. If the main copy has them, they are fetched.
	own map[string]map[string]shortFingerprint
	// counts are the numbers of documents that the backup had in each collection. Those that changes added meanwhile do not
	// count, so that they cannot hide the loss of others.
	counts map[string]int

	// unlisted are the collections of the main copy that were not listed completely. The first was listed up to listedThrough.
	unlisted      []string
	listedThrough opendivdb.Place
	// wanted are the documents to fetch before the next part of the list.
	wanted []wantedDocument

	// unsettled are the collections with documents that were in no list, and missing are those of the first collection that the
	// main copy does not have.
	unsettled []string
	missing   []string
}

func newComparison(follower *follower) *comparison {
	created := &comparison{
		follower:  follower,
		own:       make(map[string]map[string]shortFingerprint),
		counts:    make(map[string]int),
		skipped:   make(map[string]bool),
		gone:      make(map[string]bool),
		damaged:   make(map[string]bool),
		uncounted: make(map[string]bool),
	}
	created.next = created.findOwnCollections
	follower.board.startRound()
	return created
}

func (c *comparison) findOwnCollections(context.Context) error {
	collections, err := c.follower.Database().Collections()
	if err != nil {
		return err
	}
	c.unread = nil
	for _, collection := range collections {
		if collection.Err != nil {
			c.skip(collection.Name, fmt.Errorf("in the backup: %w", collection.Err))
			continue
		}
		c.unread = append(c.unread, collection.Name)
		c.own[collection.Name] = make(map[string]shortFingerprint)
	}
	c.next = c.readOwnDocuments
	return nil
}

func (c *comparison) readOwnDocuments(context.Context) error {
	var started time.Time
	for ; len(c.unread) > 0; c.unread, c.readThrough = c.unread[1:], (opendivdb.Place{}) {
		collection := c.unread[0]
		if c.skipped[collection] {
			continue // A change that arrived since the last step showed that it cannot be used.
		}
		for document, err := range c.follower.Database().Collection(collection).AllAfter(c.readThrough) {
			damage, isDamage := errors.AsType[*opendivdb.DamageError](err)
			if errors.Is(err, opendivdb.ErrClosed) {
				return err
			}
			if err != nil && !isDamage {
				c.skip(collection, fmt.Errorf("in the backup: %w", err))
				break
			}
			c.damaged[collection] = c.damaged[collection] || isDamage
			if isDamage && damage.ID == "" {
				c.uncounted[collection] = true
				c.follower.reportOwnDamage(damage)
				continue
			}
			// The time starts with the first document, because finding those of a large collection can take longer.
			if started.IsZero() {
				started = time.Now()
			} else if time.Since(started) > c.follower.readTime {
				return nil
			}
			id, short := document.ID, shortFingerprint{}
			if isDamage {
				id = damage.ID
			} else {
				short = shorten(fingerprint(document))
			}
			if _, known := c.own[collection][id]; !known {
				c.counts[collection]++
			}
			c.own[collection][id] = short
			c.readThrough = opendivdb.PlaceOf(id)
		}
	}
	c.next = c.findCollections
	return nil
}

func shorten(long [sha256.Size]byte) shortFingerprint {
	return shortFingerprint(long[:len(shortFingerprint{})])
}

func (c *comparison) findCollections(ctx context.Context) error {
	answer, err := c.follower.client.collections(ctx)
	if err != nil {
		return err
	}
	c.unlisted = answer.Names
	c.next = c.listOrFetch
	return nil
}

// skip leaves the documents of a collection as they are and reports why.
func (c *comparison) skip(collection string, reason error) {
	delete(c.own, collection)
	c.skipped[collection] = true
	c.follower.board.reportNotCopied(aboutCollection(collection), reason)
}

func (c *comparison) listOrFetch(ctx context.Context) error {
	switch {
	case len(c.wanted) > 0:
		return c.fetch(ctx)
	case len(c.unlisted) > 0:
		return c.list(ctx)
	}
	for collection, documents := range c.own {
		if len(documents) > 0 {
			c.unsettled = append(c.unsettled, collection)
		}
	}
	slices.Sort(c.unsettled)
	c.next = c.settle
	return nil
}

func (c *comparison) list(ctx context.Context) error {
	collection := c.unlisted[0]
	if c.skipped[collection] {
		c.finishList()
		return nil
	}
	answer, err := c.follower.client.list(ctx, collection, c.listedThrough)
	if err != nil {
		return err
	}
	if answer.Problem != "" {
		c.skip(collection, errors.New(answer.Problem))
		c.finishList()
		return nil
	}
	// The documents in question stay among the own ones, so settle asks for them. Some can have been deleted since.
	for _, damage := range answer.Damage {
		c.follower.reportDamage(opendivdb.DocumentName{Collection: collection, ID: damage.ID}, damage)
	}
	own := c.own[collection]
	for _, entry := range answer.Entries {
		if found, ok := own[entry.ID]; ok && found == shorten(entry.Fingerprint) {
			delete(own, entry.ID)
			continue
		}
		c.wanted = append(c.wanted, wantedDocument{Collection: collection, ID: entry.ID})
	}
	c.listedThrough = answer.Through
	if answer.End {
		c.finishList()
	}
	return nil
}

func (c *comparison) finishList() {
	c.unlisted, c.listedThrough = c.unlisted[1:], opendivdb.Place{}
}

func (c *comparison) fetch(ctx context.Context) error {
	answer, err := c.follower.client.fetch(ctx, c.wanted[:min(len(c.wanted), mostWanted)])
	if err != nil {
		return err
	}
	count := len(answer.Items)
	// What disappeared since the list was made may be a loss, so removeMissing decides about it.
	present := slices.DeleteFunc(answer.Items, c.isMissing)
	if err := c.follower.apply(ctx, present, answer.Position); err != nil {
		return err
	}
	c.wanted = c.wanted[count:]
	return nil
}

// settle finds out which documents of a collection the main copy does not have, among those that were in no list.
func (c *comparison) settle(ctx context.Context) error {
	if len(c.unsettled) == 0 {
		return c.finish()
	}
	missing, err := c.findMissing(ctx, c.unsettled[0])
	if err != nil {
		return err
	}
	c.missing, c.next = missing, c.removeMissing
	return nil
}

// findMissing returns the IDs of the documents that the main copy does not have. If it has some of them after all, they are
// copied, and if it cannot read them, the backup keeps its own.
func (c *comparison) findMissing(ctx context.Context, collection string) ([]string, error) {
	var asked []wantedDocument
	for _, id := range slices.Sorted(maps.Keys(c.own[collection])) {
		asked = append(asked, wantedDocument{Collection: collection, ID: id})
	}
	var missing []string
	for len(asked) > 0 {
		answer, err := c.follower.client.fetch(ctx, asked[:min(len(asked), mostWanted)])
		if err != nil {
			return nil, err
		}
		asked = asked[len(answer.Items):]
		var others []item
		for _, item := range answer.Items {
			if c.isMissing(item) {
				missing = append(missing, item.ID)
			} else {
				others = append(others, item)
			}
		}
		if err := c.follower.apply(ctx, others, answer.Position); err != nil {
			return nil, err
		}
	}
	return missing, nil
}

// isMissing reports whether the main copy does not have a document, and remembers if it does not have the whole collection.
func (c *comparison) isMissing(item item) bool {
	if item.State == withoutCollection {
		c.gone[item.Collection] = true
	}
	return item.State == deleted || item.State == withoutCollection
}

// removeMissing removes what settle found, unless it looks like a loss. It waits until all changes were copied, because documents
// that were deleted through the library are no loss, and others can have been created again.
func (c *comparison) removeMissing(ctx context.Context) error {
	if c.follower.behind {
		return nil
	}
	collection := c.unsettled[0]
	c.missing = slices.DeleteFunc(c.missing, func(id string) bool {
		_, found := c.own[collection][id]
		return !found
	})
	loss, err := c.findLoss(ctx, collection)
	if err != nil {
		return err
	}
	if loss != "" {
		if err := c.follower.replica.Keep(collection); err != nil {
			return err
		}
		c.skip(collection, errors.New(loss+". "+keptText))
	} else {
		for _, id := range c.missing {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.follower.remove(opendivdb.DocumentName{Collection: collection, ID: id}); err != nil {
				return err
			}
		}
	}
	c.unsettled, c.next = c.unsettled[1:], c.settle
	return nil
}

// findLoss describes what is missing if that is more likely a mistake than deleted on purpose. Once documents of a collection
// were kept, it goes on until the owner decides, because new documents can make the loss look small.
func (c *comparison) findLoss(ctx context.Context, collection string) (string, error) {
	missing, count := len(c.missing), c.counts[collection]
	if missing == 0 {
		return "", nil
	}
	// The folder can have disappeared since the comparison started.
	answer, err := c.follower.client.collections(ctx)
	if err != nil {
		return "", err
	}
	switch {
	case c.gone[collection] || !slices.Contains(answer.Names, collection):
		return fmt.Sprintf("the folder of the collection is gone on the main copy, with %d of %d documents", missing, count), nil
	case c.uncounted[collection]:
		return fmt.Sprintf("%d of the %d documents that the backup can read are missing on the main copy, and a part of the collection is "+
			"damaged in the backup", missing, count), nil
	case missing > fewMissing && 2*missing > count, slices.Contains(c.follower.replica.Kept(), collection):
		return fmt.Sprintf("%d of %d documents are missing on the main copy", missing, count), nil
	}
	return "", nil
}

// keptText tells the owner what to do.
const keptText = "The backup keeps them. If they were lost, stop both programs, move the folder of the collection out of the main " +
	"copy if it is still there, and put a copy of the folder from the backup in its place. Both need the same encryption key for " +
	"that. If they were deleted on purpose, stop the backup and move the folder of the collection out of it"

// finish forgets that documents were kept in collections where nothing is missing any more: either the main copy has them again,
// or the owner removed them here. Collections that could not be compared completely stay as they are.
func (c *comparison) finish() error {
	if _, err := c.follower.skipRefusing(); err != nil {
		return err
	}
	for _, collection := range c.follower.replica.Kept() {
		if c.skipped[collection] || c.damaged[collection] || c.counts[collection] > 0 && len(c.own[collection]) > 0 {
			continue
		}
		if err := c.follower.replica.Release(collection); err != nil {
			return err
		}
	}
	c.follower.board.endRound()
	c.next = nil
	return nil
}

// stored is told about each document that the backup stored.
func (c *comparison) stored(document opendivdb.Document) {
	if c.skipped[document.Collection] {
		return
	}
	own := c.own[document.Collection]
	if len(c.unread) == 0 {
		delete(own, document.ID)
		return
	}
	// It is remembered, because it can still come up when the documents of the backup are read.
	if own == nil {
		own = make(map[string]shortFingerprint)
		c.own[document.Collection] = own
	}
	own[document.ID] = shorten(fingerprint(document))
}

// removed is told about each document that the backup removed.
func (c *comparison) removed(name opendivdb.DocumentName) {
	delete(c.own[name.Collection], name.ID)
}
