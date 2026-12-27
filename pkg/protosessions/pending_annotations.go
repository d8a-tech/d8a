package protosessions

import (
	"time"

	"github.com/d8a-tech/d8a/pkg/hits"
)

const (
	// pendingAnnotationWait is how long after it was received an annotation waits for its
	// proto-session to open. It covers receivers that flush independently, so that an annotation is
	// processed before the ordinary hit it was sent after.
	pendingAnnotationWait = 30 * time.Second
	// pendingAnnotationsMaxCount and pendingAnnotationsMaxBytes bound the memory of all waiting
	// annotations together. Beyond them, annotations that find no proto-session are dropped.
	pendingAnnotationsMaxCount = 1024
	pendingAnnotationsMaxBytes = 16 * 1024 * 1024
)

// annotationEntry is an annotation on its way to a proto-session, waiting or not.
type annotationEntry struct {
	hit *hits.Hit
	// clientID is the hit's AuthoritativeClientID as received. Looking up the owner overwrites it
	// in the hit, and a later lookup must not start from an earlier answer.
	clientID   hits.ClientID
	receivedAt time.Time
	size       int
	// lookupFailed is set when the last lookup of a waiting annotation failed: its proto-session
	// may have opened meanwhile, so it is sent to storage with the next batch, whatever that opens.
	lookupFailed bool
}

func newAnnotationEntry(hit *hits.Hit) *annotationEntry {
	return &annotationEntry{
		hit:        hit,
		clientID:   hit.AuthoritativeClientID,
		receivedAt: hit.MustParsedRequest().ServerReceivedTime,
	}
}

func (e *annotationEntry) expired(now time.Time) bool {
	return now.After(e.receivedAt.Add(pendingAnnotationWait))
}

// pendingAnnotations holds, in memory only, annotations that found no proto-session yet, by hit ID.
// A restart loses them: annotations only enrich sessions. It isn't safe for concurrent use; the
// orchestrator processes batches one at a time.
//
// A proto-session that was closed and cleaned up can't be told from one that never existed. An
// annotation that arrives after that waits too, and joins the client's next session if that opens
// in time.
type pendingAnnotations struct {
	entries map[string]*annotationEntry
	bytes   int
}

func newPendingAnnotations() *pendingAnnotations {
	return &pendingAnnotations{entries: make(map[string]*annotationEntry)}
}

func (p *pendingAnnotations) has(entry *annotationEntry) bool {
	_, ok := p.entries[entry.hit.ID]
	return ok
}

// add makes an annotation wait, and tells if it does. One that already waits stays as it is.
func (p *pendingAnnotations) add(entry *annotationEntry, now time.Time) bool {
	if p.has(entry) {
		return true
	}
	if !ValidAnnotationID(entry.hit.ID) || entry.expired(now) {
		return false
	}
	entry.size = int(entry.hit.Size())
	if len(p.entries) >= pendingAnnotationsMaxCount || p.bytes+entry.size > pendingAnnotationsMaxBytes {
		return false
	}
	p.entries[entry.hit.ID] = entry
	p.bytes += entry.size
	return true
}

func (p *pendingAnnotations) remove(entry *annotationEntry) {
	if waiting, ok := p.entries[entry.hit.ID]; ok {
		p.bytes -= waiting.size
		delete(p.entries, entry.hit.ID)
	}
}

// expire removes the annotations that waited too long and returns their number.
func (p *pendingAnnotations) expire(now time.Time) int64 {
	expired := int64(0)
	for _, entry := range p.entries {
		if entry.expired(now) {
			p.remove(entry)
			expired++
		}
	}
	return expired
}
