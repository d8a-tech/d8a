package protosessions_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/d8a-tech/d8a/pkg/bolt"
	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/pings"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/d8a-tech/d8a/pkg/receiver"
	"github.com/d8a-tech/d8a/pkg/storage"
	"github.com/d8a-tech/d8a/pkg/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bbolt "go.etcd.io/bbolt"
)

var baseTime = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

// pipeline is the worker side of the tracker as wired in production: the orchestrator over the
// deduplicating Bolt backend, default identifier isolation, 30 s session timeout and session
// stamp joins. The closer records what it receives; closeHook can block it or fail the close.
type pipeline struct {
	t          *testing.T
	db         *bbolt.DB
	backend    protosessions.BatchedIOBackend
	handler    func(map[string]string, *hits.HitProcessingTask) *worker.Error
	mu         sync.Mutex
	closed     [][]*hits.Hit
	closeCalls [][][]*hits.Hit
	closeHook  func(batch [][]*hits.Hit) error
	requeued   []*hits.Hit

	orchestrator *protosessions.Orchestrator
	stop         func()
	stopOnce     sync.Once
}

func newPipeline(t *testing.T, settingsOpts ...properties.TestSettingsOption) *pipeline {
	return newPipelineWith(t, nil, settingsOpts...)
}

// newPipelineWith also takes orchestrator options. Requeued hits are kept for requeue().
func newPipelineWith(
	t *testing.T,
	orchestratorOpts []protosessions.OrchestratorOptionsFunc,
	settingsOpts ...properties.TestSettingsOption,
) *pipeline {
	keep := func(backend protosessions.BatchedIOBackend) protosessions.BatchedIOBackend { return backend }
	return newPipelineOver(t, keep, properties.NewTestSettingRegistry(settingsOpts...), orchestratorOpts...)
}

// newPipelineOver also takes the property settings and a wrapper for the Bolt backend.
func newPipelineOver(
	t *testing.T,
	wrap func(protosessions.BatchedIOBackend) protosessions.BatchedIOBackend,
	registry properties.SettingsRegistry,
	orchestratorOpts ...protosessions.OrchestratorOptionsFunc,
) *pipeline {
	ctx, cancel := context.WithCancel(context.Background())
	db, err := bbolt.Open(filepath.Join(t.TempDir(), "bolt.db"), 0o600, nil)
	require.NoError(t, err)
	boltBackend, err := bolt.NewBatchedProtosessionsIOBackend(db, encoding.CBOREncoder, encoding.CBORDecoder)
	require.NoError(t, err)

	backend := protosessions.NewDeduplicatingBatchedIOBackend(wrap(boltBackend))
	p := &pipeline{t: t, db: db, backend: backend}
	closer := protosessions.NewTestCloser(protosessions.WithCloseHandler(func(batch [][]*hits.Hit) error {
		p.mu.Lock()
		p.closeCalls = append(p.closeCalls, batch)
		p.mu.Unlock()
		if p.closeHook != nil {
			if err := p.closeHook(batch); err != nil {
				return err
			}
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.closed = append(p.closed, batch...)
		return nil
	}))
	p.orchestrator = protosessions.NewOrchestrator(
		ctx,
		backend,
		protosessions.NewGenericKVTimingWheelBackend("protosessions", storage.NewInMemoryKV()),
		closer,
		receiver.NewTestStorage(func(requeued []*hits.Hit) error {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.requeued = append(p.requeued, requeued...)
			return nil
		}),
		registry,
		orchestratorOpts...,
	)
	p.handler = protosessions.NewHandler(p.orchestrator)
	p.stop = func() {
		// Cancellation is only a signal: wait for the workers that use Bolt before closing it.
		cancel()
		p.orchestrator.Wait()
		require.NoError(t, db.Close())
	}
	t.Cleanup(func() { p.stopOnce.Do(p.stop) })
	return p
}

func (p *pipeline) send(batch ...*hits.Hit) {
	require.Nil(p.t, p.handler(map[string]string{}, &hits.HitProcessingTask{Hits: batch}))
}

// ping advances the worker's time, as the receiver's pings do.
func (p *pipeline) ping(seconds int) {
	require.Nil(p.t, p.handler(map[string]string{
		pings.IsPingMetadataKey:        pings.IsPingMetadataValue,
		pings.PingTimestampMetadataKey: baseTime.Add(time.Duration(seconds) * time.Second).Format(time.RFC3339),
	}, &hits.HitProcessingTask{Hits: []*hits.Hit{}}))
}

// closeUpTo advances the worker's time and waits until n proto-sessions were closed.
func (p *pipeline) closeUpTo(seconds, n int) [][]*hits.Hit {
	p.ping(seconds)
	require.Eventually(p.t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.closed) >= n
	}, 10*time.Second, 5*time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][]*hits.Hit(nil), p.closed...)
}

func (p *pipeline) countKeys(bucket string) int {
	count := 0
	require.NoError(p.t, p.db.View(func(tx *bbolt.Tx) error {
		if b := tx.Bucket([]byte(bucket)); b != nil {
			return b.ForEach(func(_, _ []byte) error { count++; return nil })
		}
		return nil
	}))
	return count
}

func hitAt(clientID, id string, seconds int) *hits.Hit {
	h := hits.New()
	h.ID = id
	h.ClientID = hits.ClientID(clientID)
	h.AuthoritativeClientID = hits.ClientID(clientID)
	h.PropertyID = "test-property"
	h.Request.QueryParams.Set("fss", "stamp-"+clientID)
	h.Request.ServerReceivedTime = baseTime.Add(time.Duration(seconds) * time.Second)
	return h
}

func annotationAt(clientID, id string, seconds int) *hits.Hit {
	h := hitAt(clientID, id, seconds)
	h.Annotation = true
	return h
}

// summary describes closed proto-sessions as sorted "ordinary IDs | annotation IDs" lines.
func summary(closed [][]*hits.Hit) []string {
	lines := make([]string, 0, len(closed))
	for _, session := range closed {
		var ordinary, annotations []string
		for _, h := range session {
			if h.Annotation {
				annotations = append(annotations, h.ID)
			} else {
				ordinary = append(ordinary, h.ID)
			}
		}
		sort.Strings(ordinary)
		sort.Strings(annotations)
		lines = append(lines, joinIDs(ordinary)+" | "+joinIDs(annotations))
	}
	sort.Strings(lines)
	return lines
}

func joinIDs(ids []string) string {
	return strings.Join(ids, ",")
}

// ordinaryOnly keeps the ordinary part of summary lines.
func ordinaryOnly(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i], _, _ = strings.Cut(line, " | ")
	}
	return out
}

func TestAnnotationsLeaveOrdinarySessionsUnchanged(t *testing.T) {
	// given: the same ordinary hits, alone and interleaved with annotations (one of them for a
	// client with no ordinary activity)
	ordinary := func() []*hits.Hit {
		return []*hits.Hit{hitAt("a", "a1", 0), hitAt("b", "b1", 2), hitAt("a", "a2", 5)}
	}
	alone := newPipeline(t)
	annotated := newPipeline(t)

	// when
	alone.send(ordinary()...)
	annotated.send(append(ordinary(),
		annotationAt("a", "a-note", 3), annotationAt("b", "b-note", 4), annotationAt("c", "c-note", 6))...)
	withoutAnnotations := summary(alone.closeUpTo(200, 2))
	withAnnotations := summary(annotated.closeUpTo(200, 2))

	// then
	assert.Equal(t, []string{"a1,a2 | ", "b1 | "}, withoutAnnotations)
	assert.Equal(t, ordinaryOnly(withoutAnnotations), ordinaryOnly(withAnnotations))
	assert.Equal(t, []string{"a1,a2 | a-note", "b1 | b-note"}, withAnnotations)
}

func TestAnAnnotationDoesNotBridgeTheInactivityTimeout(t *testing.T) {
	// given: ordinary hits at 0 s and 35 s with a 30 s timeout; an annotation at 20 s, one at
	// 31 s (after the first session's deadline, before it is closed)
	run := func(withAnnotations bool) []string {
		p := newPipeline(t)
		p.send(hitAt("a", "first", 0))
		if withAnnotations {
			p.send(annotationAt("a", "in-session", 20))
			p.send(annotationAt("a", "after-deadline", 31))
		}
		p.closeUpTo(33, 1)
		p.send(hitAt("a", "second", 35))
		return summary(p.closeUpTo(200, 2))
	}

	// when
	without := run(false)
	with := run(true)

	// then: two sessions either way; only the in-session annotation is attached
	assert.Equal(t, []string{"first | ", "second | "}, without)
	assert.Equal(t, []string{"first | in-session", "second | "}, with)
}

func TestAnnotationsWithoutAnOpenSessionLeaveNothingBehind(t *testing.T) {
	// given
	p := newPipeline(t)
	identifiersBefore := p.countKeys("identifiers")

	// when: annotation-only traffic, then an ordinary session for another client
	p.send(annotationAt("ghost", "ghost-note", 0))
	p.send(hitAt("a", "a1", 1))
	closed := p.closeUpTo(200, 1)

	// then
	assert.Equal(t, []string{"a1 | "}, summary(closed))
	// Cleanup runs right after the close; wait for it rather than racing it.
	require.Eventually(t, func() bool {
		return p.countKeys("annotations.v2") == 0 && p.countKeys("identifiers") == identifiersBefore
	}, 5*time.Second, 5*time.Millisecond, "annotation state and identifiers are gone after the close")
}

func TestAnAnnotationNeverRegistersIdentifiersOrCausesEviction(t *testing.T) {
	// given: a session for client a; an annotation from client b sharing a's session stamp would
	// have been evicted into a's session had it been an ordinary hit
	p := newPipeline(t)
	p.send(hitAt("a", "a1", 0))
	idsBefore := p.countKeys("identifiers")
	note := annotationAt("b", "b-note", 1)
	note.Request.QueryParams.Set("fss", "stamp-a")
	stranger := annotationAt("z", "z-note", 2)
	stranger.Request.QueryParams.Set("fss", "stamp-unknown")

	// when
	p.send(note, stranger)

	// then: the shared stamp resolves read-only to a's session; nothing new is registered
	assert.Equal(t, idsBefore, p.countKeys("identifiers"))
	assert.Equal(t, []string{"a1 | b-note"}, summary(p.closeUpTo(200, 1)))
}

func TestAnAnnotationDoesNotCrossProperties(t *testing.T) {
	// given: the same client ID on another property
	p := newPipeline(t)
	p.send(hitAt("a", "a1", 0))
	other := annotationAt("a", "other-property-note", 1)
	other.PropertyID = "other-property"

	// when
	p.send(other)

	// then
	assert.Equal(t, []string{"a1 | "}, summary(p.closeUpTo(200, 1)))
}

func TestALateAnnotationDuringCloseIsNotIncluded(t *testing.T) {
	// given: the closer blocks while closing a's session
	p := newPipeline(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	p.closeHook = func([][]*hits.Hit) error {
		once.Do(func() {
			close(entered)
			<-release
		})
		return nil
	}
	p.send(hitAt("a", "a1", 0), annotationAt("a", "early-note", 1))
	p.ping(200)
	<-entered

	// when: an annotation for the session arrives during the close
	p.send(annotationAt("a", "late-note", 2))
	close(release)

	// then: the close has exactly the closing snapshot, once; nothing is stranded
	closed := p.closeUpTo(200, 1)
	assert.Equal(t, []string{"a1 | early-note"}, summary(closed))
	require.Eventually(t, func() bool { return p.countKeys("annotations.v2") == 0 }, 5*time.Second, 5*time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	assert.Len(t, p.closeCalls, 1)
}

func TestARetriedCloseReusesTheClosingSnapshot(t *testing.T) {
	// given: the first close fails after an eligible annotation was attached behind the snapshot
	p := newPipeline(t)
	var late []bool
	var once sync.Once
	p.closeHook = func(batch [][]*hits.Hit) error {
		failed := false
		once.Do(func() {
			responses, _, _ := p.backend.HandleBatch(context.Background(), []*protosessions.AppendHitsToProtoSessionRequest{{
				ProtoSessionID: protosessions.GetIsolatedClientID(batch[0][0]),
				Annotations: []*protosessions.AnnotationToAttach{
					{Hit: annotationAt("a", "late-note", 2), RequireOpenAfterBucket: 0},
				},
			}}, nil, nil)
			late = responses[0].Attached
			failed = true
		})
		if failed {
			return errors.New("transient close failure")
		}
		return nil
	}
	p.send(hitAt("a", "a1", 0), annotationAt("a", "early-note", 1))

	// when
	closed := p.closeUpTo(200, 1)

	// then: the retry closes the same batch, without re-reading annotations; nothing is left
	assert.Equal(t, []bool{true}, late, "the late annotation was stored")
	assert.Equal(t, []string{"a1 | early-note"}, summary(closed))
	require.Eventually(t, func() bool { return p.countKeys("annotations.v2") == 0 }, 5*time.Second, 5*time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.closeCalls, 2)
	assert.Equal(t, summary(p.closeCalls[0]), summary(p.closeCalls[1]))
}

func TestCancellingWaitsForTheBucketBeingClosed(t *testing.T) {
	// given: the closer is blocked while closing a session
	p := newPipeline(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	p.closeHook = func([][]*hits.Hit) error {
		once.Do(func() {
			close(entered)
			<-release
		})
		return nil
	}
	p.send(hitAt("a", "a1", 0))
	p.ping(200)
	<-entered

	// when: shutdown starts while the close is in progress
	stopped := make(chan struct{})
	go func() {
		p.stopOnce.Do(p.stop)
		close(stopped)
	}()

	// then: shutdown (and closing Bolt) waits for the close to finish
	select {
	case <-stopped:
		t.Fatal("shutdown finished while a bucket was still being closed")
	default:
	}
	close(release)
	<-stopped
	assert.Equal(t, []string{"a1 | "}, summary(p.closed))
}

// corrupt overwrites a stored annotation with bytes that don't decode.
func (p *pipeline) corrupt(annotationID string) {
	found := false
	require.NoError(p.t, p.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("annotations.v2")).ForEach(func(key, _ []byte) error {
			stored := tx.Bucket([]byte("annotations.v2")).Bucket(key)
			if stored == nil || stored.Get([]byte(annotationID)) == nil {
				return nil
			}
			found = true
			return stored.Put([]byte(annotationID), []byte{0xff, 0x00, 0x13})
		})
	}))
	require.True(p.t, found, annotationID)
}

func TestAnUnreadableAnnotationDoesNotCostAnOrdinarySession(t *testing.T) {
	// given: two sessions closing in successive buckets, each with an annotation; only the
	// first session's annotation is unreadable
	p := newPipeline(t)
	p.send(hitAt("a", "a1", 0), annotationAt("a", "a-note", 1))
	p.send(hitAt("b", "b1", 5), annotationAt("b", "b-note", 6))
	p.corrupt("a-note")

	// when
	closed := p.closeUpTo(200, 2)

	// then: both sessions close; the first without its unreadable annotation
	assert.Equal(t, []string{"a1 | ", "b1 | b-note"}, summary(closed))
	require.Eventually(t, func() bool { return p.countKeys("annotations.v2") == 0 }, 5*time.Second, 5*time.Millisecond)
}

// requeuedIDs lists the IDs of the hits requeued so far, sorted.
func (p *pipeline) requeuedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, 0, len(p.requeued))
	for _, h := range p.requeued {
		ids = append(ids, h.ID)
	}
	sort.Strings(ids)
	return ids
}

// requeue sends the requeued hits back through the worker, as the receiver queue would.
func (p *pipeline) requeue() {
	p.mu.Lock()
	requeued := p.requeued
	p.requeued = nil
	p.mu.Unlock()
	if len(requeued) > 0 {
		p.send(requeued...)
	}
}

// hitIn is an ordinary hit of a property, with an explicit session stamp.
func hitIn(property, clientID, stamp, id string, seconds int) *hits.Hit {
	h := hitAt(clientID, id, seconds)
	h.PropertyID = property
	h.Request.QueryParams.Set("fss", stamp)
	return h
}

func annotationIn(property, clientID, stamp, id string, seconds int) *hits.Hit {
	h := hitIn(property, clientID, stamp, id, seconds)
	h.Annotation = true
	return h
}

func wholeSessionEviction() []protosessions.OrchestratorOptionsFunc {
	return []protosessions.OrchestratorOptionsFunc{
		protosessions.WithEvictionStrategy(protosessions.EvictWholeProtosessionStrategy),
	}
}

func TestAnAnnotationAcceptedInTheEvictionBatchSurvivesRequeueAndClose(t *testing.T) {
	var requeued []string
	run := func(withAnnotations bool) (*pipeline, []string) {
		p := newPipelineWith(t, wholeSessionEviction())
		// given: a's session with an annotation, owning stamp s
		first := []*hits.Hit{hitIn("p1", "a", "s", "a1", 0)}
		if withAnnotations {
			first = append(first, annotationIn("p1", "a", "s", "a-note1", 1))
		}
		p.send(first...)

		// when: b's hit with stamp s evicts a's session, in a batch with a new annotation for a
		second := []*hits.Hit{hitIn("p1", "b", "s", "b1", 5)}
		if withAnnotations {
			second = append(second, annotationIn("p1", "a", "s", "a-note2", 6))
		}
		p.send(second...)
		requeued = p.requeuedIDs()
		p.requeue()
		return p, summary(p.closeUpTo(200, 1))
	}
	without, ordinary := run(false)
	p, closed := run(true)

	// then: the evicted session was fetched with both annotations, including the one attached in
	// the eviction batch, and requeued with b's hit
	assert.Equal(t, []string{"a-note1", "a-note2", "a1", "b1"}, requeued)

	// then: one session with both ordinary hits and both annotations, each once; the ordinary
	// rows are those of the run without annotations; nothing is left in storage
	assert.Equal(t, []string{"a1,b1 | "}, ordinary)
	assert.Equal(t, []string{"a1,b1 | a-note1,a-note2"}, closed)
	for _, pl := range []*pipeline{without, p} {
		require.Eventually(t, func() bool {
			return pl.countKeys("annotations.v2") == 0 && pl.countKeys("protosessions") == 0
		}, 5*time.Second, 5*time.Millisecond)
	}
}

func TestAConflictInOnePropertyDoesNotRewriteTheSameClientInAnother(t *testing.T) {
	strategies := map[string][]protosessions.OrchestratorOptionsFunc{
		"rewrite in place": nil,
		"whole session":    wholeSessionEviction(),
	}
	for name, opts := range strategies {
		t.Run(name, func(t *testing.T) {
			// given: in p1, a owns stamp s; in p2 nobody owns b's stamp
			p := newPipelineWith(t, opts)
			p.send(hitIn("p1", "a", "s", "a1", 0), annotationIn("p1", "a", "s", "a-note", 1))

			// when: b sends in both properties in one batch, with stamp s
			p.send(hitIn("p1", "b", "s", "b1-p1", 5), hitIn("p2", "b", "s", "b1-p2", 5))
			p.requeue()
			closed := p.closeUpTo(200, 2)

			// then: p1's b joins a's session; p2's b keeps its own session, not rewritten
			assert.Equal(t, []string{"a1,b1-p1 | a-note", "b1-p2 | "}, summary(closed))
			for _, session := range closed {
				for _, h := range session {
					if h.ID == "b1-p2" {
						assert.Equal(t, hits.ClientID("b"), h.AuthoritativeClientID)
					}
				}
			}
		})
	}
}

func TestTheSameIncomingClientIsEvictedToEachPropertysOwner(t *testing.T) {
	// given: in p1, a owns stamp s; in p2, c owns stamp s
	p := newPipelineWith(t, wholeSessionEviction())
	p.send(
		hitIn("p1", "a", "s", "a1", 0), annotationIn("p1", "a", "s", "a-note", 1),
		hitIn("p2", "c", "s", "c1", 0), annotationIn("p2", "c", "s", "c-note", 1),
	)

	// when: b sends with stamp s in both properties, in one batch
	p.send(hitIn("p1", "b", "s", "b1-p1", 5), hitIn("p2", "b", "s", "b1-p2", 5))
	requeued := p.requeuedIDs()
	p.requeue()
	closed := p.closeUpTo(200, 2)

	// then: both owners' sessions were fetched and requeued; each property's b joins its own
	// owner's session, with that session's annotation
	assert.Equal(t, []string{"a-note", "a1", "b1-p1", "b1-p2", "c-note", "c1"}, requeued)
	assert.Equal(t, []string{"a1,b1-p1 | a-note", "b1-p2,c1 | c-note"}, summary(closed))
	require.Eventually(t, func() bool { return p.countKeys("annotations.v2") == 0 }, 5*time.Second, 5*time.Millisecond)
}

func TestTheSameOwnerInTwoPropertiesIsEvictedIndependently(t *testing.T) {
	// given: client a owns stamp s in both properties, each session with an annotation
	p := newPipelineWith(t, wholeSessionEviction())
	p.send(
		hitIn("p1", "a", "s", "a1-p1", 0), annotationIn("p1", "a", "s", "note-p1", 1),
		hitIn("p2", "a", "s", "a1-p2", 0), annotationIn("p2", "a", "s", "note-p2", 1),
	)

	// when: b's hits with stamp s evict both, in one batch
	p.send(hitIn("p1", "b", "s", "b1-p1", 5), hitIn("p2", "b", "s", "b1-p2", 5))
	requeued := p.requeuedIDs()
	p.requeue()
	closed := p.closeUpTo(200, 2)

	// then: both isolated sessions were fetched and requeued; two sessions close, each with its
	// own hits and annotation
	assert.Equal(t, []string{"a1-p1", "a1-p2", "b1-p1", "b1-p2", "note-p1", "note-p2"}, requeued)
	assert.Equal(t, []string{"a1-p1,b1-p1 | note-p1", "a1-p2,b1-p2 | note-p2"}, summary(closed))
	require.Eventually(t, func() bool {
		return p.countKeys("annotations.v2") == 0 && p.countKeys("protosessions") == 0
	}, 5*time.Second, 5*time.Millisecond)
}

func TestALongMultiPageSessionKeepsEveryAnnotation(t *testing.T) {
	// given: 26 page loads, 10 s apart, each with one page view and three annotations (bot
	// environment, bot behaviour and web vitals): 78 annotations, above the 64 of a session
	// without ordinary activity
	p := newPipeline(t)
	wantAnnotations := make([]string, 0, 26*3)
	for page := range 26 {
		at := page * 10
		p.send(hitAt("a", fmt.Sprintf("view-%02d", page), at))
		for _, kind := range []string{"env", "behaviour", "vitals"} {
			id := fmt.Sprintf("%s-%02d", kind, page)
			p.send(annotationAt("a", id, at+1))
			wantAnnotations = append(wantAnnotations, id)
		}
	}

	// when
	closed := p.closeUpTo(1000, 1)

	// then
	require.Len(t, closed, 1)
	var got []string
	for _, h := range closed[0] {
		if h.Annotation {
			got = append(got, h.ID)
		}
	}
	assert.ElementsMatch(t, wantAnnotations, got)
}
