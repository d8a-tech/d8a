package bolt

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

const sessionID = hits.ClientID("session-1")

type annotationFixture struct {
	t       *testing.T
	path    string
	db      *bolt.DB
	backend *boltBatchedIOBackend
	encoder encoding.EncoderFunc
	decoder encoding.DecoderFunc
}

func newAnnotationFixture(t *testing.T) *annotationFixture {
	return newAnnotationFixtureWith(t, encoding.CBOREncoder, encoding.CBORDecoder)
}

func newAnnotationFixtureWith(
	t *testing.T,
	encoder encoding.EncoderFunc,
	decoder encoding.DecoderFunc,
) *annotationFixture {
	f := &annotationFixture{t: t, path: filepath.Join(t.TempDir(), "bolt.db"), encoder: encoder, decoder: decoder}
	f.open()
	t.Cleanup(func() { _ = f.db.Close() })
	return f
}

func (f *annotationFixture) open() {
	db, err := bolt.Open(f.path, 0o600, nil)
	require.NoError(f.t, err)
	backend, err := NewBatchedProtosessionsIOBackend(db, f.encoder, f.decoder)
	require.NoError(f.t, err)
	boltBackend, ok := backend.(*boltBatchedIOBackend)
	require.True(f.t, ok)
	f.db, f.backend = db, boltBackend
}

func (f *annotationFixture) reopen() {
	require.NoError(f.t, f.db.Close())
	f.open()
}

// openSession stores one ordinary hit for the session, closing in the given bucket.
func (f *annotationFixture) openSession(id hits.ClientID, closingBucket int64) {
	hit := hits.New()
	hit.ID = "ordinary-" + string(id)
	_, _, marks := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			protosessions.NewAppendHitsToProtoSessionRequest(id, []*hits.Hit{hit}),
		},
		nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(id, closingBucket),
		},
	)
	require.NoError(f.t, marks[0].Err)
}

func (f *annotationFixture) attach(
	id hits.ClientID,
	nowBucket int64,
	eventBuckets []int64,
	annotations ...*hits.Hit,
) []bool {
	toAttach := make([]*protosessions.AnnotationToAttach, len(annotations))
	for i, annotation := range annotations {
		toAttach[i] = &protosessions.AnnotationToAttach{
			Hit: annotation, RequireOpenAfterBucket: max(nowBucket, eventBuckets[i]),
		}
	}
	responses, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{{ProtoSessionID: id, Annotations: toAttach}}, nil, nil)
	require.NoError(f.t, responses[0].Err)
	return responses[0].Attached
}

// snapshot reads a closing bucket, as the orchestrator does before closing it.
func (f *annotationFixture) snapshot(bucket int64) *protosessions.GetAllProtosessionsForBucketResponse {
	responses := f.backend.GetAllProtosessionsForBucket(context.Background(),
		[]*protosessions.GetAllProtosessionsForBucketRequest{protosessions.NewGetAllProtosessionsForBucketRequest(bucket)})
	require.NoError(f.t, responses[0].Err)
	return responses[0]
}

// snapshotAnnotations returns the session's annotations in a snapshot of its closing bucket.
func (f *annotationFixture) snapshotAnnotations(id hits.ClientID) []*hits.Hit {
	f.backend.sessionToBucketMu.RLock()
	bucket, ok := f.backend.lastBucketsForSessionIDCache[id]
	f.backend.sessionToBucketMu.RUnlock()
	if !ok {
		return nil
	}
	return f.snapshot(bucket).Annotations[id]
}

func (f *annotationFixture) cleanup(id hits.ClientID) {
	removed, _, _ := f.backend.Cleanup(context.Background(),
		[]*protosessions.RemoveProtoSessionHitsRequest{protosessions.NewRemoveProtoSessionHitsRequest(id)}, nil, nil)
	require.NoError(f.t, removed[0].Err)
}

// writes counts the pages written by committed write transactions.
func (f *annotationFixture) writes() int64 {
	stats := f.db.Stats()
	return stats.TxStats.GetWrite()
}

func (f *annotationFixture) countKeys(bucket string) int {
	count := 0
	require.NoError(f.t, f.db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket([]byte(bucket)); b != nil {
			count = b.Stats().KeyN
		}
		return nil
	}))
	return count
}

func annotation(id string) *hits.Hit {
	hit := hits.New()
	hit.ID = id
	hit.Annotation = true
	return hit
}

func ids(hitList []*hits.Hit) []string {
	out := make([]string, 0, len(hitList))
	for _, hit := range hitList {
		out = append(out, hit.ID)
	}
	return out
}

func TestAttachingAnnotationsToOpenSession(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)

	// when
	attached := f.attach(sessionID, 5, []int64{6, 7}, annotation("a1"), annotation("a2"))

	// then
	assert.Equal(t, []bool{true, true}, attached)
	assert.ElementsMatch(t, []string{"a1", "a2"}, ids(f.snapshotAnnotations(sessionID)))
}

func TestAttachingAnnotationsRefusesSessionsThatAreNotOpen(t *testing.T) {
	testCases := []struct {
		name      string
		prepare   func(f *annotationFixture)
		session   hits.ClientID
		nowBucket int64
		missing   bool
	}{
		{
			name:      "no such session",
			prepare:   func(*annotationFixture) {},
			session:   "missing",
			nowBucket: 5,
			missing:   true,
		},
		{
			name:      "logically expired but not cleaned up",
			prepare:   func(f *annotationFixture) { f.openSession(sessionID, 10) },
			session:   sessionID,
			nowBucket: 10,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			f := newAnnotationFixture(t)
			tc.prepare(f)

			// when
			responses, _, _ := f.backend.HandleBatch(context.Background(),
				[]*protosessions.AppendHitsToProtoSessionRequest{{
					ProtoSessionID: tc.session,
					Annotations: []*protosessions.AnnotationToAttach{
						{Hit: annotation("a1"), RequireOpenAfterBucket: tc.nowBucket},
					},
				}}, nil, nil)

			// then: only a session that does not exist may still open
			require.NoError(t, responses[0].Err)
			assert.Equal(t, []bool{false}, responses[0].Attached)
			assert.Equal(t, tc.missing, responses[0].ProtoSessionMissing)
			assert.Empty(t, f.snapshotAnnotations(tc.session))
		})
	}
}

func TestAttachingAnnotationsRefusesAnnotationsAfterTheSessionDeadline(t *testing.T) {
	// given: the session closes in bucket 10; one annotation happened in bucket 10
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)

	// when
	attached := f.attach(sessionID, 5, []int64{9, 10}, annotation("in-time"), annotation("late"))

	// then
	assert.Equal(t, []bool{true, false}, attached)
	assert.Equal(t, []string{"in-time"}, ids(f.snapshotAnnotations(sessionID)))
}

func TestAttachingAnnotationsDoesNotMoveTheSessionDeadline(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)

	// when
	f.attach(sessionID, 5, []int64{9}, annotation("a1"))

	// then
	responses := f.backend.GetAllProtosessionsForBucket(context.Background(),
		[]*protosessions.GetAllProtosessionsForBucketRequest{protosessions.NewGetAllProtosessionsForBucketRequest(10)})
	require.NoError(t, responses[0].Err)
	require.Len(t, responses[0].ProtoSessions, 1)
	assert.Equal(t, []string{"ordinary-session-1"}, ids(responses[0].ProtoSessions[0]))
}

func TestAttachingAnnotationsIsIdempotentAndBounded(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	first := annotation("a0")
	f.attach(sessionID, 5, []int64{6}, first)

	// when: the same annotation again (a retried task), then more than the limit
	again := f.attach(sessionID, 5, []int64{6}, first)
	many := make([]*hits.Hit, protosessions.AnnotationCountFloor)
	buckets := make([]int64, len(many))
	for i := range many {
		many[i] = annotation(fmt.Sprintf("b%d", i))
		buckets[i] = 6
	}
	attached := f.attach(sessionID, 5, buckets, many...)

	// then
	assert.Equal(t, []bool{true}, again)
	accepted := 0
	for _, ok := range attached {
		if ok {
			accepted++
		}
	}
	assert.Equal(t, protosessions.AnnotationCountFloor-1, accepted)
	assert.Len(t, f.snapshotAnnotations(sessionID), protosessions.AnnotationCountFloor)
}

func TestAttachingAnnotationsRespectsTheByteLimit(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	big := annotation("big")
	big.EventName = strings.Repeat("x", protosessions.AnnotationByteFloor)

	// when
	attached := f.attach(sessionID, 5, []int64{6, 6}, big, annotation("small"))

	// then
	assert.Equal(t, []bool{false, true}, attached)
}

func TestTheSnapshotIncludesAnnotationsAttachedBeforeIt(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.attach(sessionID, 5, []int64{6}, annotation("a1"))

	// when
	snapshot := f.snapshot(10)

	// then: ordinary hits unchanged, annotations alongside
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Equal(t, []string{"ordinary-session-1"}, ids(snapshot.ProtoSessions[0]))
	assert.Equal(t, []string{"a1"}, ids(snapshot.Annotations[sessionID]))
}

func TestAnAnnotationAttachedAfterTheSnapshotIsNotInItAndIsCleanedUp(t *testing.T) {
	// given: the closing snapshot is taken first
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	snapshot := f.snapshot(10)

	// when: an otherwise eligible attachment finishes afterwards, then the session is closed
	attached := f.attach(sessionID, 5, []int64{6}, annotation("late"))
	f.cleanup(sessionID)

	// then: stored, but not part of the snapshot the close uses; nothing is left behind
	assert.Equal(t, []bool{true}, attached)
	assert.Empty(t, snapshot.Annotations)
	assert.Equal(t, 0, f.countKeys(annotationsBucket))
}

func TestReadingTheSnapshotWritesNothing(t *testing.T) {
	testCases := []struct {
		name        string
		annotations []*hits.Hit
	}{
		{name: "with annotations", annotations: []*hits.Hit{annotation("a1")}},
		{name: "without annotations"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			f := newAnnotationFixture(t)
			f.openSession(sessionID, 10)
			if len(tc.annotations) > 0 {
				f.attach(sessionID, 5, []int64{6}, tc.annotations...)
			}
			writes := f.writes()

			// when
			snapshot := f.snapshot(10)

			// then
			assert.Len(t, snapshot.Annotations[sessionID], len(tc.annotations))
			assert.Equal(t, writes, f.writes(), "no write transaction")
		})
	}
}

func TestReopeningDropsOldCloseClaimsAndKeepsAnnotations(t *testing.T) {
	// given: a session with a valid annotation and a close claim, as written before claims were removed
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.attach(sessionID, 5, []int64{6}, annotation("a1"))
	require.NoError(t, f.db.Update(func(tx *bolt.Tx) error {
		claims, err := tx.CreateBucketIfNotExists([]byte(closeClaimsBucket))
		if err != nil {
			return err
		}
		return claims.Put([]byte(sessionID), []byte{1})
	}))

	// when
	f.reopen()

	// then: the claim is gone, the annotation is in the closing snapshot, and the session closes
	require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
		assert.Nil(t, tx.Bucket([]byte(closeClaimsBucket)))
		return nil
	}))
	snapshot := f.snapshot(10)
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Equal(t, []string{"a1"}, ids(snapshot.Annotations[sessionID]))
	f.cleanup(sessionID)
	assert.Equal(t, 0, f.countKeys(annotationsBucket))
}

func TestRemovingASessionRemovesItsAnnotations(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.attach(sessionID, 5, []int64{6}, annotation("a1"))

	// when
	f.cleanup(sessionID)
	f.openSession(sessionID, 20)

	// then: the reopened session starts without annotations
	assert.Equal(t, []bool{true}, f.attach(sessionID, 15, []int64{16}, annotation("a2")))
	assert.Equal(t, []string{"a2"}, ids(f.snapshotAnnotations(sessionID)))
}

func TestAReadOnlyIdentifierRequestReportsTheOwnerAndRegistersNothing(t *testing.T) {
	// given: stamp-1 registered by "owner"; stamp-2 unregistered
	f := newAnnotationFixture(t)
	client := func(id hits.ClientID) *hits.Hit {
		h := hits.New()
		h.AuthoritativeClientID = id
		return h
	}
	stamp := func(*hits.Hit) string { return "stamp-1" }
	other := func(*hits.Hit) string { return "stamp-2" }
	f.backend.GetIdentifierConflicts(context.Background(), []*protosessions.IdentifierConflictRequest{
		protosessions.NewIdentifierConflictRequest(client("owner"), "session_stamp", stamp),
	})
	readOnly := func(id hits.ClientID, extract func(*hits.Hit) string) *protosessions.IdentifierConflictRequest {
		request := protosessions.NewIdentifierConflictRequest(client(id), "session_stamp", extract)
		request.ReadOnly = true
		return request
	}

	// when
	responses := f.backend.GetIdentifierConflicts(context.Background(), []*protosessions.IdentifierConflictRequest{
		readOnly("visitor", other), readOnly("owner", stamp), readOnly("visitor", stamp),
	})

	// then: unregistered, owned by the requester, owned by another client
	assert.Equal(t, hits.ClientID(""), responses[0].Owner)
	assert.False(t, responses[0].HasConflict)
	assert.Equal(t, hits.ClientID("owner"), responses[1].Owner)
	assert.False(t, responses[1].HasConflict)
	assert.True(t, responses[2].HasConflict)
	assert.Equal(t, hits.ClientID("owner"), responses[2].Owner)
	assert.Equal(t, hits.ClientID("owner"), responses[2].ConflictsWith)
	// Had the read registered stamp-2 for the visitor, another client would now conflict.
	conflicts := f.backend.GetIdentifierConflicts(context.Background(), []*protosessions.IdentifierConflictRequest{
		protosessions.NewIdentifierConflictRequest(client("third"), "session_stamp", other),
	})
	assert.False(t, conflicts[0].HasConflict, "the read must not have registered stamp-2")
	assert.Equal(t, hits.ClientID("third"), conflicts[0].Owner, "a registering request reports itself as owner")
}

// populated is an annotation as the receiver produces it: body, parsed params and metadata.
func populated(id, payload string) *hits.Hit {
	hit := annotation(id)
	hit.EventName = "bot_behaviour"
	hit.PropertyID = "property-1"
	hit.Request.Body = []byte("v=2&en=bot_behaviour&_bsb=" + payload)
	params := map[string]string{
		"v": "2", "en": "bot_behaviour", "_bss": "3", "_bsr": "hide", "_bsb": payload, "_p": "1",
	}
	for k, v := range params {
		hit.Request.QueryParams.Set(k, v)
	}
	hit.Request.Headers.Set("User-Agent", "Mozilla/5.0")
	hit.Metadata["protocol"] = "d8a"
	hit.Metadata["isolated_client_id"] = string(sessionID)
	return hit
}

func TestAttachingAnnotationsDeduplicatesRetriesWhateverTheEncoder(t *testing.T) {
	type codec struct {
		encoder encoding.EncoderFunc
		decoder encoding.DecoderFunc
	}
	codecs := map[string]codec{
		"cbor":      {encoding.CBOREncoder, encoding.CBORDecoder},
		"gzip json": {encoding.GzipJSONEncoder, encoding.GzipJSONDecoder},
	}
	for name, c := range codecs {
		t.Run(name, func(t *testing.T) {
			// given
			f := newAnnotationFixtureWith(t, c.encoder, c.decoder)
			f.openSession(sessionID, 10)
			hit := populated("retried", `{"tells":["dom-foreign"],"t":1}`)

			// when: the same hit, as a retried task delivers it, 40 times
			for i := 0; i < 40; i++ {
				assert.Equal(t, []bool{true}, f.attach(sessionID, 5, []int64{6}, hit))
			}

			// then
			assert.Equal(t, []string{"retried"}, ids(f.snapshotAnnotations(sessionID)))
		})
	}
}

func TestAttachingAnnotationsStoresPayloadsLargerThanABoltKey(t *testing.T) {
	// given: an annotation whose encoded form exceeds Bolt's key limit but fits the budget
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	snapshot := `{"pad":"` + strings.Repeat("x", 28000) + `"}`
	hit := populated("large", snapshot)
	encoded, err := f.backend.encodeHits([]*hits.Hit{hit})
	require.NoError(t, err)
	require.Greater(t, len(encoded[0].data), bolt.MaxKeySize)
	require.Less(t, len(encoded[0].data), protosessions.AnnotationByteFloor)

	// when
	attached := f.attach(sessionID, 5, []int64{6}, hit)

	// then
	assert.Equal(t, []bool{true}, attached)
	stored := f.snapshotAnnotations(sessionID)
	require.Len(t, stored, 1)
	assert.Equal(t, snapshot, stored[0].Request.QueryParams.Get("_bsb"))
}

func TestAttachingAnnotationsDropsHitsWithoutAUsableID(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)

	// when
	attached := f.attach(sessionID, 5, []int64{6, 6, 6},
		annotation(""), annotation(strings.Repeat("i", protosessions.MaxAnnotationIDBytes+1)), annotation("ok"))

	// then
	assert.Equal(t, []bool{false, false, true}, attached)
	assert.Equal(t, []string{"ok"}, ids(f.snapshotAnnotations(sessionID)))
}

func TestReopeningDropsLegacyAnnotationStateAndKeepsSessions(t *testing.T) {
	// given: an open ordinary session and annotation state in the legacy format
	// (encoded hit as the key), as written before annotations were keyed by ID
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	legacy, err := f.backend.encodeHits([]*hits.Hit{annotation("legacy-note")})
	require.NoError(t, err)
	require.NoError(t, f.db.Update(func(tx *bolt.Tx) error {
		top, err := tx.CreateBucketIfNotExists([]byte(legacyAnnotationsBucket))
		if err != nil {
			return err
		}
		nested, err := top.CreateBucketIfNotExists([]byte("sessions.annotations." + string(sessionID)))
		if err != nil {
			return err
		}
		return nested.Put(legacy[0].data, []byte{1})
	}))

	// when
	f.reopen()

	// then: the legacy state is gone, and the session closes normally
	require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
		assert.Nil(t, tx.Bucket([]byte(legacyAnnotationsBucket)))
		return nil
	}))
	assert.Empty(t, f.snapshotAnnotations(sessionID))
	sessions := f.backend.GetAllProtosessionsForBucket(context.Background(),
		[]*protosessions.GetAllProtosessionsForBucketRequest{protosessions.NewGetAllProtosessionsForBucketRequest(10)})
	require.NoError(t, sessions[0].Err)
	require.Len(t, sessions[0].ProtoSessions, 1)
	assert.Equal(t, []string{"ordinary-session-1"}, ids(sessions[0].ProtoSessions[0]))
	removed, _, _ := f.backend.Cleanup(context.Background(),
		[]*protosessions.RemoveProtoSessionHitsRequest{protosessions.NewRemoveProtoSessionHitsRequest(sessionID)}, nil, nil)
	require.NoError(t, removed[0].Err)
}

func TestAnUnreadableAnnotationIsOmittedAndTheSessionStillCloses(t *testing.T) {
	// given: a session with two annotations, one of them unreadable
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.attach(sessionID, 5, []int64{6, 6}, annotation("a1"), annotation("a2"))
	require.NoError(t, f.db.Update(func(tx *bolt.Tx) error {
		stored := tx.Bucket([]byte(annotationsBucket)).Bucket(f.backend.annotationsKey(sessionID))
		require.NotNil(t, stored.Get([]byte("a1")))
		return stored.Put([]byte("a1"), []byte{0xff, 0x00, 0x13})
	}))

	// when
	snapshot := f.snapshot(10)

	// then: no error, the ordinary hit is there, only the readable annotation is returned, and
	// the unreadable one is deleted with the session
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Equal(t, []string{"ordinary-" + string(sessionID)}, ids(snapshot.ProtoSessions[0]))
	assert.Equal(t, []string{"a2"}, ids(snapshot.Annotations[sessionID]))
	f.cleanup(sessionID)
	assert.Equal(t, 0, f.countKeys(annotationsBucket))
}

func identifierRequest(id hits.ClientID, readOnly bool) *protosessions.IdentifierConflictRequest {
	h := hits.New()
	h.AuthoritativeClientID = id
	request := protosessions.NewIdentifierConflictRequest(h, "session_stamp", func(*hits.Hit) string { return "stamp-1" })
	request.ReadOnly = readOnly
	return request
}

func TestReadOnlyAndRegisteringRequestsAreNotMergedByDeduplication(t *testing.T) {
	// given: an unregistered identifier, behind the deduplicating wrapper
	f := newAnnotationFixture(t)
	backend := protosessions.NewDeduplicatingBatchedIOBackend(f.backend)

	// when: read, register and read again for the same client, in one call
	responses := backend.GetIdentifierConflicts(context.Background(), []*protosessions.IdentifierConflictRequest{
		identifierRequest("a", true), identifierRequest("a", false), identifierRequest("a", true),
	})

	// then: each in order - no owner yet, then registered, then the registered owner
	require.Len(t, responses, 3)
	assert.Equal(t, []hits.ClientID{"", "a", "a"},
		[]hits.ClientID{responses[0].Owner, responses[1].Owner, responses[2].Owner})
}

func TestTwoReadOnlyRequestsAreDeduplicatedAndRegisterNothing(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	backend := protosessions.NewDeduplicatingBatchedIOBackend(f.backend)

	// when
	responses := backend.GetIdentifierConflicts(context.Background(), []*protosessions.IdentifierConflictRequest{
		identifierRequest("a", true), identifierRequest("a", true),
	})

	// then
	assert.Equal(t, hits.ClientID(""), responses[0].Owner)
	assert.Equal(t, hits.ClientID(""), responses[1].Owner)
	assert.Equal(t, 0, f.countKeys(identifiersBucket))
}

func TestEachAnnotationKeepsItsOwnDeadlineThroughDeduplication(t *testing.T) {
	// given: a session closing in bucket 10, behind the deduplicating wrapper
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	backend := protosessions.NewDeduplicatingBatchedIOBackend(f.backend)
	request := func(id string, openAfter int64) *protosessions.AppendHitsToProtoSessionRequest {
		return &protosessions.AppendHitsToProtoSessionRequest{
			ProtoSessionID: sessionID,
			Annotations:    []*protosessions.AnnotationToAttach{{Hit: annotation(id), RequireOpenAfterBucket: openAfter}},
		}
	}

	// when: two requests for the same session, merged by the wrapper
	responses, _, _ := backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{request("in-time", 5), request("too-late", 12)}, nil, nil)

	// then
	require.NoError(t, responses[0].Err)
	assert.Equal(t, []bool{true}, responses[0].Attached)
	assert.Equal(t, []bool{false}, responses[1].Attached)
	assert.Equal(t, []string{"in-time"}, ids(f.snapshot(10).Annotations[sessionID]))
}

func TestAnAnnotationAttachesToASessionOpenedInTheSameBatch(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	pageView := hits.New()
	pageView.ID = "page-view"

	// when: the page view opens the session, the annotation attaches, in one transaction
	responses, _, marks := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			protosessions.NewAppendHitsToProtoSessionRequest(sessionID, []*hits.Hit{pageView}),
			{ProtoSessionID: sessionID, Annotations: []*protosessions.AnnotationToAttach{
				{Hit: annotation("note"), RequireOpenAfterBucket: 5},
			}},
		},
		nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(sessionID, 10),
		},
	)

	// then
	require.NoError(t, marks[0].Err)
	assert.Equal(t, []bool{true}, responses[1].Attached)
	snapshot := f.snapshot(10)
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Equal(t, []string{"page-view"}, ids(snapshot.ProtoSessions[0]))
	assert.Equal(t, []string{"note"}, ids(snapshot.Annotations[sessionID]))
}

func TestAnAnnotationForAnUnknownSessionCreatesNothing(t *testing.T) {
	// given
	f := newAnnotationFixture(t)

	// when
	responses, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{{ProtoSessionID: sessionID,
			Annotations: []*protosessions.AnnotationToAttach{{Hit: annotation("note"), RequireOpenAfterBucket: 5}},
		}}, nil, nil)

	// then
	require.NoError(t, responses[0].Err)
	assert.Equal(t, []bool{false}, responses[0].Attached)
	assert.Equal(t, 0, f.countKeys(protoSessionsBucket))
	assert.Equal(t, 0, f.countKeys(sessionToBucketMapBucket))
	assert.Equal(t, 0, f.countKeys(annotationsBucket))
}

func TestARolledBackBatchReportsNoAttachedAnnotation(t *testing.T) {
	// given: an open session, and a transaction that fails after the annotation was written
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	failure := fmt.Errorf("commit refused")
	var stored []byte
	f.backend.beforeCommit = func(tx *bolt.Tx) error {
		if b := tx.Bucket([]byte(annotationsBucket)).Bucket(f.backend.annotationsKey(sessionID)); b != nil {
			stored = append([]byte(nil), b.Get([]byte("note"))...)
		}
		return failure
	}

	const fresh = hits.ClientID("fresh-session")
	pageView := hits.New()
	pageView.ID = "fresh-page-view"

	// when: the batch also opens a fresh session and marks it closing in bucket 20
	responses, _, marks := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			{ProtoSessionID: sessionID, Annotations: []*protosessions.AnnotationToAttach{
				{Hit: annotation("note"), RequireOpenAfterBucket: 5},
			}},
			protosessions.NewAppendHitsToProtoSessionRequest(fresh, []*hits.Hit{pageView}),
		},
		nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(fresh, 20),
		},
	)
	f.backend.beforeCommit = nil

	// then: the attach ran in the transaction, but the caller gets the error and no success, and
	// nothing was stored
	require.NotEmpty(t, stored, "the annotation was written before the rollback")
	require.ErrorIs(t, responses[0].Err, failure)
	assert.Equal(t, []bool{false}, responses[0].Attached)
	assert.Empty(t, f.snapshot(10).Annotations[sessionID])
	// and the mark reports the rollback; neither it nor the fresh session was persisted
	require.ErrorIs(t, responses[1].Err, failure)
	require.ErrorIs(t, marks[0].Err, failure)
	require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
		assert.Nil(t, tx.Bucket([]byte(sessionToBucketMapBucket)).Get([]byte(fresh)))
		assert.Nil(t, tx.Bucket([]byte(timingWheelBucketsBucket)).Bucket(f.backend.bucketKey(20)))
		assert.Nil(t, tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey(fresh)))
		return nil
	}))
}
