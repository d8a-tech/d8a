package bolt

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	bolt "go.etcd.io/bbolt"
)

// BenchmarkAttach measures attaching one annotation (a retry of an attached one, so the session
// does not grow) to sessions of a given size: the budget check reads the session's state.
func BenchmarkAttach(b *testing.B) {
	sizes := []struct{ ordinaryHits, annotations int }{
		{0, 0}, {50, 64}, {300, 1024}, {1000, 1024},
	}
	for _, size := range sizes {
		b.Run(fmt.Sprintf("hits=%d/annotations=%d", size.ordinaryHits, size.annotations), func(b *testing.B) {
			db, err := bolt.Open(filepath.Join(b.TempDir(), "bolt.db"), 0o600, &bolt.Options{NoSync: true})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			backend, err := NewBatchedProtosessionsIOBackend(db, encoding.CBOREncoder, encoding.CBORDecoder)
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			ordinary := make([]*hits.Hit, max(size.ordinaryHits, 1))
			for i := range ordinary {
				ordinary[i] = hits.New()
				ordinary[i].ID = fmt.Sprintf("o%d", i)
			}
			backend.HandleBatch(ctx,
				[]*protosessions.AppendHitsToProtoSessionRequest{
					protosessions.NewAppendHitsToProtoSessionRequest(sessionID, ordinary),
				}, nil,
				[]*protosessions.MarkProtoSessionClosingForGivenBucketRequest{
					protosessions.NewMarkProtoSessionClosingForGivenBucketRequest(sessionID, 10),
				})
			toAttach := make([]*protosessions.AnnotationToAttach, max(size.annotations, 1))
			for i := range toAttach {
				toAttach[i] = &protosessions.AnnotationToAttach{Hit: annotation(fmt.Sprintf("a%d", i)), RequireOpenAfterBucket: 6}
			}
			backend.HandleBatch(ctx,
				[]*protosessions.AppendHitsToProtoSessionRequest{{ProtoSessionID: sessionID, Annotations: toAttach}}, nil, nil)
			retry := []*protosessions.AppendHitsToProtoSessionRequest{
				{ProtoSessionID: sessionID, Annotations: toAttach[:1]},
			}
			b.ResetTimer()
			for b.Loop() {
				responses, _, _ := backend.HandleBatch(ctx, retry, nil, nil)
				if responses[0].Err != nil || !responses[0].Attached[0] {
					b.Fatal("not attached")
				}
			}
		})
	}
}
