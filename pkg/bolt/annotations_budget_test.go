package bolt

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

// addOrdinaryHits appends n more ordinary hits, with distinct IDs, to an open session.
func (f *annotationFixture) addOrdinaryHits(id hits.ClientID, n int) {
	batch := make([]*hits.Hit, n)
	for i := range batch {
		batch[i] = hits.New()
		batch[i].ID = fmt.Sprintf("ordinary-%s-%d", id, i)
	}
	responses, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			protosessions.NewAppendHitsToProtoSessionRequest(id, batch),
		}, nil, nil)
	require.NoError(f.t, responses[0].Err)
}

func annotations(prefix string, n int) []*hits.Hit {
	out := make([]*hits.Hit, n)
	for i := range out {
		out[i] = annotation(fmt.Sprintf("%s%d", prefix, i))
	}
	return out
}

func sameBucket(n int, bucket int64) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = bucket
	}
	return out
}

func countAccepted(attached []bool) int {
	accepted := 0
	for _, ok := range attached {
		if ok {
			accepted++
		}
	}
	return accepted
}

func TestTheAnnotationBudgetGrowsWithOrdinaryHits(t *testing.T) {
	cases := []struct {
		name         string
		ordinaryHits int
		offered      int
		wantAccepted int
	}{
		{name: "annotations only keep the floor", ordinaryHits: 1, offered: 100, wantAccepted: 64},
		{name: "16 ordinary hits still give the floor", ordinaryHits: 16, offered: 100, wantAccepted: 64},
		{name: "30 ordinary hits give 4 annotations each", ordinaryHits: 30, offered: 121, wantAccepted: 120},
		{name: "a long session stops at the count ceiling", ordinaryHits: 300, offered: 1100, wantAccepted: 1024},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// given: an open session with the given number of ordinary hits
			f := newAnnotationFixture(t)
			f.openSession(sessionID, 10)
			if tc.ordinaryHits > 1 {
				f.addOrdinaryHits(sessionID, tc.ordinaryHits-1)
			}

			// when
			attached := f.attach(sessionID, 5, sameBucket(tc.offered, 6), annotations("a", tc.offered)...)

			// then: the first ones are kept, up to the budget
			assert.Equal(t, tc.wantAccepted, countAccepted(attached))
			assert.Equal(t, tc.wantAccepted, countAccepted(attached[:tc.wantAccepted]), "the first ones are kept")
			assert.Len(t, f.snapshotAnnotations(sessionID), tc.wantAccepted)
		})
	}
}

func TestOrdinaryHitsInTheSameBatchRaiseTheAnnotationBudget(t *testing.T) {
	// given: an open session with one ordinary hit
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	more := make([]*hits.Hit, 29)
	for i := range more {
		more[i] = hits.New()
		more[i].ID = fmt.Sprintf("same-batch-%d", i)
	}
	offered := annotations("a", 121)
	toAttach := make([]*protosessions.AnnotationToAttach, len(offered))
	for i, a := range offered {
		toAttach[i] = &protosessions.AnnotationToAttach{Hit: a, RequireOpenAfterBucket: 6}
	}

	// when: 29 more ordinary hits and 121 annotations arrive in one batch
	responses, _, _ := f.backend.HandleBatch(context.Background(),
		[]*protosessions.AppendHitsToProtoSessionRequest{
			{ProtoSessionID: sessionID, Hits: more, Annotations: toAttach},
		}, nil, nil)

	// then: the budget of 30 ordinary hits applies
	require.NoError(t, responses[0].Err)
	assert.Equal(t, 120, countAccepted(responses[0].Attached))
}

func TestRepeatedOrdinaryHitsDoNotRaiseTheAnnotationBudget(t *testing.T) {
	// given: the same ordinary hit delivered 40 times, as retried tasks do
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	retried := hits.New()
	retried.ID = "retried"
	for range 40 {
		responses, _, _ := f.backend.HandleBatch(context.Background(),
			[]*protosessions.AppendHitsToProtoSessionRequest{
				protosessions.NewAppendHitsToProtoSessionRequest(sessionID, []*hits.Hit{retried}),
			}, nil, nil)
		require.NoError(t, responses[0].Err)
	}

	// when
	attached := f.attach(sessionID, 5, sameBucket(100, 6), annotations("a", 100)...)

	// then
	assert.Equal(t, 64, countAccepted(attached))
}

func TestTheAnnotationByteBudgetGrowsWithOrdinaryHitsUpToItsCeiling(t *testing.T) {
	cases := []struct {
		name         string
		ordinaryHits int
		wantBytes    int
	}{
		{name: "annotations only keep 512 KiB", ordinaryHits: 1, wantBytes: 512 * 1024},
		{name: "30 ordinary hits give 960 KiB", ordinaryHits: 30, wantBytes: 30 * 4 * 8 * 1024},
		{name: "a long session stops at 4 MiB", ordinaryHits: 1000, wantBytes: 4 * 1024 * 1024},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// given: an open session, and annotations of about 20 KiB each
			f := newAnnotationFixture(t)
			f.openSession(sessionID, 10)
			if tc.ordinaryHits > 1 {
				f.addOrdinaryHits(sessionID, tc.ordinaryHits-1)
			}
			offered := make([]*hits.Hit, 400)
			for i := range offered {
				offered[i] = annotation(fmt.Sprintf("big%d", i))
				offered[i].EventName = strings.Repeat("x", 20*1024)
			}
			encoded, err := f.backend.encodeHits(offered[:1])
			require.NoError(t, err)
			size := len(encoded[0].data)

			// when
			attached := f.attach(sessionID, 5, sameBucket(len(offered), 6), offered...)

			// then: as many as fit the byte budget
			assert.Equal(t, tc.wantBytes/size, countAccepted(attached))
		})
	}
}

func TestASessionStoredBeforeHitsWereCountedGetsItsBudget(t *testing.T) {
	// given: a session whose 30 ordinary hits were stored without a count, as before the upgrade
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.addOrdinaryHits(sessionID, 29)
	require.NoError(t, f.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey(sessionID)).SetSequence(0)
	}))

	// when
	attached := f.attach(sessionID, 5, sameBucket(121, 6), annotations("a", 121)...)

	// then: its hits are counted
	assert.Equal(t, 120, countAccepted(attached))
}

func TestTheOrdinaryHitCountIsKeptAcrossAppendsAndRemovedWithTheSession(t *testing.T) {
	// given: a session counted from before the upgrade, then more hits, some of them again
	f := newAnnotationFixture(t)
	f.openSession(sessionID, 10)
	f.addOrdinaryHits(sessionID, 9)
	sequence := func() (seq uint64, exists bool) {
		require.NoError(t, f.db.View(func(tx *bolt.Tx) error {
			if b := tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey(sessionID)); b != nil {
				seq, exists = b.Sequence(), true
			}
			return nil
		}))
		return seq, exists
	}
	require.NoError(t, f.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(protoSessionsBucket)).Bucket(f.backend.protoSessionKey(sessionID)).SetSequence(0)
	}))
	extra := hits.New()
	extra.ID = "extra"

	// when
	for range 3 {
		responses, _, _ := f.backend.HandleBatch(context.Background(),
			[]*protosessions.AppendHitsToProtoSessionRequest{
				protosessions.NewAppendHitsToProtoSessionRequest(sessionID, []*hits.Hit{extra}),
			}, nil, nil)
		require.NoError(t, responses[0].Err)
	}
	counted, _ := sequence()
	f.cleanup(sessionID)
	_, existsAfterCleanup := sequence()

	// then
	assert.Equal(t, uint64(11), counted)
	assert.False(t, existsAfterCleanup)
}
