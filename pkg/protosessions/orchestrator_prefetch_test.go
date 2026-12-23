package protosessions

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/receiver"
	"github.com/d8a-tech/d8a/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOrchestrator_ProcessBucket_ClosesTheSessionsOfTheBucketItRemoves processes consecutive
// buckets, each with one session named after it. A bucket's metadata is removed once it was
// processed, so closing another bucket's sessions instead would leave its own open forever.
func TestOrchestrator_ProcessBucket_ClosesTheSessionsOfTheBucketItRemoves(t *testing.T) {
	testCases := []struct {
		name        string
		buckets     int64
		failClose   int64 // the bucket whose first close fails
		failFetch   int64 // the bucket whose first fetch fails
		failCleanup int64 // the bucket whose first cleanup fails
	}{
		{name: "quick catch-up", buckets: 20_000},
		{name: "a failed close is retried", buckets: 20, failClose: 5},
		{name: "a failed fetch is retried", buckets: 20, failFetch: 5},
		{name: "a failed cleanup is retried", buckets: 20, failCleanup: 5},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			ctx, cancel := context.WithCancel(context.Background())
			var fetchFailed atomic.Bool
			closeFailed, cleanupFailed := false, false
			var closed []string
			backend := NewTestBatchedIOBackend(
				WithGetAllProtosessionsForBucketHandler(
					func(r *GetAllProtosessionsForBucketRequest) *GetAllProtosessionsForBucketResponse {
						if r.BucketID == tc.failFetch && fetchFailed.CompareAndSwap(false, true) {
							return NewGetAllProtosessionsForBucketResponse(nil, errors.New("fetch failed"))
						}
						hit := makeTimedHit(strconv.FormatInt(r.BucketID, 10), 0)
						return NewGetAllProtosessionsForBucketResponse([][]*hits.Hit{{hit}}, nil)
					}),
				WithRemoveBucketMetadataHandler(func(r *RemoveBucketMetadataRequest) *RemoveBucketMetadataResponse {
					if r.BucketID == tc.failCleanup && !cleanupFailed {
						cleanupFailed = true
						return NewRemoveBucketMetadataResponse(errors.New("cleanup failed"))
					}
					return NewRemoveBucketMetadataResponse(nil)
				}),
			)
			closer := NewTestCloser(WithCloseHandler(func(sessions [][]*hits.Hit) error {
				id := string(sessions[0][0].ClientID)
				if id == strconv.FormatInt(tc.failClose, 10) && !closeFailed {
					closeFailed = true
					return errors.New("close failed")
				}
				closed = append(closed, id)
				return nil
			}))
			orchestrator := NewOrchestrator(
				ctx, backend, NewGenericKVTimingWheelBackend("protosessions", storage.NewInMemoryKV()),
				closer, receiver.NewTestStorage(nil), properties.NewTestSettingRegistry(),
			)
			t.Cleanup(func() {
				cancel()
				orchestrator.Wait()
			})

			for bucket := int64(1); bucket <= tc.buckets; bucket++ {
				closed = nil

				// when: like the timing wheel, which passes the next bucket and retries a failed one
				err := orchestrator.processBucket(ctx, bucket+1)
				if err != nil {
					err = orchestrator.processBucket(ctx, bucket+1)
				}

				// then
				require.NoError(t, err)
				require.NotEmpty(t, closed)
				for _, id := range closed {
					require.Equal(t, strconv.FormatInt(bucket, 10), id, "closed another bucket's session")
				}
			}
			assert.Equal(t, tc.failClose != 0, closeFailed)
			assert.Equal(t, tc.failFetch != 0, fetchFailed.Load())
			assert.Equal(t, tc.failCleanup != 0, cleanupFailed)
		})
	}
}
