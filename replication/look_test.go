package replication

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// A collection is not tried again at once after somebody asked for it. That must not make WaitForBackup say that the backup has everything.
func TestVolumeArrivesJustAfterSomebodyAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 5)
		write(t, both.database, "Fruits", "news", 1)
		place, away := both.moveVolume(t, "Fruits", false)
		both.start(t)
		time.Sleep(3*lookInterval + lookInterval/2) // The backup has compared everything, and the main copy does not look for some seconds.
		synctest.Wait()
		if both.backup.Status().UpToDate.IsZero() {
			t.Fatal("the backup has not compared everything yet")
		}
		if _, err := both.database.Collection("Fruits").Document("news"); err == nil {
			t.Fatal("the document is there without its volume")
		}
		both.bringVolumeBack(t, place, away)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Errorf("WaitForBackup returned %v", err)
		}
		if _, isThere := contentsOf(t, both.backup.Database())["Fruits/news"]; !isThere {
			t.Error("WaitForBackup returned nil before the backup had the documents that arrived")
		}
	})
}
