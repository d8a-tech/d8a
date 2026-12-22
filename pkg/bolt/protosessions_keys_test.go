package bolt

import (
	"bytes"
	"errors"
	"io"

	"context"
	"github.com/d8a-tech/d8a/pkg/encoding"
	"strings"
	"testing"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

func (f *annotationFixture) appendHits(id hits.ClientID, hs ...*hits.Hit) error {
	appended, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{protosessions.NewAppendHitsToProtoSessionRequest(id, hs)},
		nil, nil)
	return appended[0].Err
}

func (f *annotationFixture) getHits(id hits.ClientID) []*hits.Hit {
	_, got, _ := f.backend.HandleBatch(context.Background(), nil,
		[]*protosessions.GetProtoSessionHitsRequest{protosessions.NewGetProtoSessionHitsRequest(id)}, nil)
	require.NoError(f.t, got[0].Err)
	return got[0].Hits
}

func (f *annotationFixture) storedCount(id hits.ClientID) (keys int, sequence uint64) {
	require.NoError(f.t, f.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey(id))
		require.NotNil(f.t, bucket)
		keys, sequence = int(countKeys(bucket)), bucket.Sequence()
		return nil
	}))
	return keys, sequence
}

func hitWithID(id string) *hits.Hit {
	hit := hits.New()
	hit.ID = id
	return hit
}

func TestAppendingTheSameHitTwiceStoresItOnce(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	hit := hitWithID("hit-1")

	// when: the hit is appended, changed (re-encoded differently) and appended again
	require.NoError(t, f.appendHits("c1", hit))
	hit.EventName = "changed"
	require.NoError(t, f.appendHits("c1", hit, hitWithID("hit-2")))

	// then
	keys, seq := f.storedCount("c1")
	assert.Equal(t, 2, keys)
	assert.Equal(t, uint64(2), seq)
	assert.Len(t, f.getHits("c1"), 2)
}

func TestHitKeyIsItsID(t *testing.T) {
	// given
	f := newAnnotationFixture(t)

	// when
	require.NoError(t, f.appendHits("c1", hitWithID("the-id")))

	// then
	require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey("c1"))
		assert.NotNil(t, bucket.Get([]byte("the-id")))
		return nil
	}))
}

func (f *annotationFixture) putOldFormat(id hits.ClientID, hs ...*hits.Hit) {
	encoded, err := f.backend.encodeHits(hs)
	require.NoError(f.t, err)
	require.NoError(f.t, f.db.Update(func(tx *bolt.Tx) error {
		bucket, err := tx.Bucket([]byte(protoSessionsBucket)).CreateBucketIfNotExists(f.backend.protoSessionKey(id))
		require.NoError(f.t, err)
		for _, e := range encoded {
			require.NoError(f.t, bucket.Put(e.data, []byte{1}))
		}
		return nil
	}))
}

func TestOldFormatHitsAreReadAndNotStoredAgain(t *testing.T) {
	// given: an old-format bucket (key = encoding, value {1}, no sequence)
	f := newAnnotationFixture(t)
	old := hitWithID("old-1")
	f.putOldFormat("c1", old, hitWithID("old-2"))

	// when: the same hit is appended again, with a new one
	require.NoError(t, f.appendHits("c1", old, hitWithID("new-1")))

	// then: mixed bucket, every hit exactly once
	keys, seq := f.storedCount("c1")
	assert.Equal(t, 3, keys)
	assert.Equal(t, uint64(3), seq)
	ids := map[string]bool{}
	for _, h := range f.getHits("c1") {
		ids[h.ID] = true
	}
	assert.Equal(t, map[string]bool{"old-1": true, "old-2": true, "new-1": true}, ids)
}

func TestOldFormatProtoSessionIsReadInTheSnapshot(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	f.putOldFormat("c1", hitWithID("old-1"), hitWithID("old-2"))
	_, _, marks := f.backend.HandleBatch(context.Background(), nil, nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest("c1", 3),
		})
	require.NoError(t, marks[0].Err)

	// when
	snapshot := f.snapshot(3)

	// then
	require.NoError(t, snapshot.Err)
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Len(t, snapshot.ProtoSessions[0], 2)
}

func TestKeyPartsOver256BytesAreHashedAndShorterOnesUnchanged(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	exact := strings.Repeat("a", 256)
	long := strings.Repeat("a", 257)

	// then
	assert.Equal(t, "sessions.hits.short", string(f.backend.protoSessionKey("short")))
	assert.Equal(t, "sessions.hits."+exact, string(f.backend.protoSessionKey(hits.ClientID(exact))))
	assert.Len(t, f.backend.protoSessionKey(hits.ClientID(long)), len("sessions.hits.")+64)
	assert.Len(t, f.backend.annotationsKey(hits.ClientID(long)), len("sessions.annotations.")+64)
	hit := hits.New()
	hit.ClientID = hits.ClientID(long)
	key := f.backend.identifierKey("client", func(h *hits.Hit) string { return string(h.ClientID) }, hit)
	assert.Len(t, key, len("ids.client.")+64)
	shortKey := f.backend.identifierKey("client", func(*hits.Hit) string { return "short" }, hit)
	assert.Equal(t, "ids.client.short", string(shortKey))
}

func TestProtoSessionWithLongIDIsMarkedAndClosedWithoutRestart(t *testing.T) {
	// given
	f := newAnnotationFixture(t)
	long := hits.ClientID(strings.Repeat("x", 40000))
	hit := hitWithID("long-1")
	hit.AuthoritativeClientID = long
	require.NoError(t, f.appendHits(long, hit))

	// when
	_, _, marks := f.backend.HandleBatch(context.Background(), nil, nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(long, 4),
		})
	require.NoError(t, marks[0].Err)
	snapshot := f.snapshot(4)

	// then: found through the cache, no restart
	require.NoError(t, snapshot.Err)
	require.Len(t, snapshot.ProtoSessions, 1)
	assert.Len(t, snapshot.ProtoSessions[0], 1)

	// and the cache is reloaded the same way after a restart
	f.reopen()
	assert.Len(t, f.snapshot(4).ProtoSessions, 1)

	// and cleanup removes it
	f.cleanup(long)
	assert.Empty(t, f.snapshot(4).ProtoSessions)
	assert.Empty(t, f.backend.lastBucketsForSessionIDCache)
}

func TestMaxSizeHitWithLongIdentifiersRoundTrips(t *testing.T) {
	// given: a hit of about 64 KiB with long identifiers
	f := newAnnotationFixture(t)
	long := hits.ClientID(strings.Repeat("c", 5000))
	hit := hitWithID("big")
	hit.AuthoritativeClientID = long
	hit.EventName = strings.Repeat("e", 64*1024)

	// when
	require.NoError(t, f.appendHits(long, hit))

	// then
	got := f.getHits(long)
	require.Len(t, got, 1)
	assert.Equal(t, hit.EventName, got[0].EventName)
}

func TestFailedPutLeavesTheCountEqualToHitsWritten(t *testing.T) {
	// given: a valid hit followed by one whose ID Bolt rejects as a key
	f := newAnnotationFixture(t)
	good := hitWithID("good")
	bad := hitWithID(strings.Repeat("b", bolt.MaxKeySize+1))

	// when
	err := f.appendHits("c1", good, bad)

	// then
	require.Error(t, err)
	keys, seq := f.storedCount("c1")
	assert.Equal(t, 1, keys)
	assert.Equal(t, uint64(1), seq)
}

func TestAnnotationsOfALongProtoSessionIDComeBackUnderItsIsolatedClientID(t *testing.T) {
	// given: a closing proto-session with a long ID, one hit and one attached annotation
	f := newAnnotationFixture(t)
	long := hits.ClientID(strings.Repeat("x", 1000))
	hit := hitWithID("long-1")
	hit.AuthoritativeClientID = long
	require.NoError(t, f.appendHits(long, hit))
	_, _, marks := f.backend.HandleBatch(context.Background(), nil, nil,
		[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
			protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(long, 10),
		})
	require.NoError(t, marks[0].Err)
	assert.Equal(t, []bool{true}, f.attach(long, 5, []int64{6}, annotation("note")))

	// when
	snapshot := f.snapshot(10)

	// then
	realID := protosessions.GetIsolatedClientID(snapshot.ProtoSessions[0][0])
	assert.Equal(t, long, realID)
	require.Len(t, snapshot.Annotations[realID], 1)
	assert.Equal(t, "note", snapshot.Annotations[realID][0].ID)
	assert.NotContains(t, snapshot.Annotations, boundedID(long))
}

func TestAHitThatFailsToEncodeIsDroppedAndTheOthersAreStored(t *testing.T) {
	// given: an encoder that fails for one hit
	enc := func(w io.Writer, v any) (int, error) {
		if hit, ok := v.(*hits.Hit); ok && hit.ID == "bad" {
			return 0, errors.New("cannot encode")
		}
		return encoding.CBOREncoder(w, v)
	}
	f := newAnnotationFixtureWith(t, enc, encoding.CBORDecoder)
	bad := hitWithID("bad")

	// when
	appended, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			protosessions.NewAppendHitsToProtoSessionRequest("c1", []*hits.Hit{hitWithID("ok"), bad}),
			protosessions.NewAppendHitsToProtoSessionRequest("c2", []*hits.Hit{bad}),
		}, nil, nil)

	// then
	require.NoError(t, appended[0].Err)
	assert.Equal(t, []*hits.Hit{bad}, appended[0].DroppedHits)
	require.NoError(t, appended[1].Err)
	assert.Equal(t, []*hits.Hit{bad}, appended[1].DroppedHits)
	assert.Len(t, f.getHits("c1"), 1)
	require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
		assert.Nil(t, tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey("c2")))
		return nil
	}))
}

func TestAnUndecodableStoredEntryIsSkipped(t *testing.T) {
	// given: a stored entry the decoder rejects
	dec := func(r io.Reader, v any) error {
		data, _ := io.ReadAll(r)
		if bytes.Contains(data, []byte("poison")) {
			return errors.New("cannot decode")
		}
		return encoding.CBORDecoder(bytes.NewReader(data), v)
	}
	f := newAnnotationFixtureWith(t, encoding.CBOREncoder, dec)
	poisoned := hitWithID("p")
	poisoned.EventName = "poison"
	require.NoError(t, f.appendHits("c1", hitWithID("ok"), poisoned))

	// when
	got := f.getHits("c1")

	// then
	require.Len(t, got, 1)
	assert.Equal(t, "ok", got[0].ID)
}
