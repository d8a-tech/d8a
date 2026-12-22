package protosessions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/receiver"
	"github.com/d8a-tech/d8a/pkg/storage"
	"github.com/d8a-tech/d8a/pkg/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingBackend counts HandleBatch calls.
type countingBackend struct {
	BatchedIOBackend
	handleBatchCalls int
}

func (c *countingBackend) HandleBatch(
	ctx context.Context,
	appendRequests []*AppendHitsToProtoSessionRequest,
	getRequests []*GetProtoSessionHitsRequest,
	markRequests []*MarkProtoSessionClosingForGivenBucketRequest,
) (
	[]*AppendHitsToProtoSessionResponse,
	[]*GetProtoSessionHitsResponse,
	[]*MarkProtoSessionClosingForGivenBucketResponse,
) {
	c.handleBatchCalls++
	return c.BatchedIOBackend.HandleBatch(ctx, appendRequests, getRequests, markRequests)
}

func TestAFailedIdentifierLookupRetriesBeforeSavingAnything(t *testing.T) {
	// given: the identifier lookup fails
	lookupErr := errors.New("lookup failed")
	appends, marks := 0, 0
	backend := &countingBackend{BatchedIOBackend: NewTestBatchedIOBackend(
		WithIdentifierConflictHandler(func(*IdentifierConflictRequest) *IdentifierConflictResponse {
			return &IdentifierConflictResponse{Err: lookupErr}
		}),
		WithAppendHitsHandler(func(*AppendHitsToProtoSessionRequest) *AppendHitsToProtoSessionResponse {
			appends++
			return &AppendHitsToProtoSessionResponse{}
		}),
		WithMarkProtoSessionClosingHandler(
			func(*MarkProtoSessionClosingForGivenBucketRequest) *MarkProtoSessionClosingForGivenBucketResponse {
				marks++
				return &MarkProtoSessionClosingForGivenBucketResponse{}
			},
		),
	)}
	ctx, cancel := context.WithCancel(context.Background())
	orchestrator := NewOrchestrator(
		ctx,
		backend,
		NewGenericKVTimingWheelBackend("protosessions", storage.NewInMemoryKV()),
		NewTestCloser(),
		receiver.NewTestStorage(func([]*hits.Hit) error { return nil }),
		properties.NewTestSettingRegistry(), // joins by session stamp, so a lookup happens
	)
	t.Cleanup(func() {
		cancel()
		orchestrator.Wait()
	})
	handler := NewHandler(orchestrator)
	hit := hits.New()
	hit.ID = "h1"
	hit.ClientID, hit.AuthoritativeClientID = "a", "a"
	hit.PropertyID = "p1"
	hit.Request.ServerReceivedTime = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

	// when
	werr := handler(map[string]string{}, &hits.HitProcessingTask{Hits: []*hits.Hit{hit}})

	// then: a retryable error with the lookup error as its cause; nothing saved or scheduled
	require.NotNil(t, werr)
	assert.Equal(t, worker.ErrTypeRetryable, werr.Type)
	assert.ErrorIs(t, werr.Err, lookupErr)
	assert.Equal(t, 0, backend.handleBatchCalls)
	assert.Equal(t, 0, appends)
	assert.Equal(t, 0, marks)
}

func newDroppedHitsHandler(
	t *testing.T,
	appendResp func(*AppendHitsToProtoSessionRequest) *AppendHitsToProtoSessionResponse,
	removed *[]string,
) (handler func(map[string]string, *hits.HitProcessingTask) *worker.Error) {
	backend := NewTestBatchedIOBackend(
		WithAppendHitsHandler(appendResp),
		WithRemoveAllHitRelatedMetadataHandler(
			func(r *RemoveAllHitRelatedMetadataRequest) *RemoveAllHitRelatedMetadataResponse {
				*removed = append(*removed, r.Hit.ID)
				return &RemoveAllHitRelatedMetadataResponse{}
			}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	orchestrator := NewOrchestrator(
		ctx, backend,
		NewGenericKVTimingWheelBackend("protosessions", storage.NewInMemoryKV()),
		NewTestCloser(),
		receiver.NewTestStorage(func([]*hits.Hit) error { return nil }),
		properties.NewTestSettingRegistry(),
	)
	t.Cleanup(func() {
		cancel()
		orchestrator.Wait()
	})
	return NewHandler(orchestrator)
}

func droppedTestHit(id, client string) *hits.Hit {
	hit := hits.New()
	hit.ID = id
	hit.ClientID, hit.AuthoritativeClientID = hits.ClientID(client), hits.ClientID(client)
	hit.PropertyID = "p1"
	hit.Request.ServerReceivedTime = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	return hit
}

func TestHitsTheBackendDroppedSucceedAndTheirMetadataIsRemoved(t *testing.T) {
	// given: the backend drops the hit "bad" (also the only hit of its proto-session)
	var removed []string
	handler := newDroppedHitsHandler(t, func(r *AppendHitsToProtoSessionRequest) *AppendHitsToProtoSessionResponse {
		resp := &AppendHitsToProtoSessionResponse{}
		for _, h := range r.Hits {
			if h.ID == "bad" || h.ID == "bad2" {
				resp.DroppedHits = append(resp.DroppedHits, h)
			}
		}
		return resp
	}, &removed)

	// when
	werr := handler(map[string]string{}, &hits.HitProcessingTask{Hits: []*hits.Hit{
		droppedTestHit("ok", "a"), droppedTestHit("bad", "a"), droppedTestHit("bad2", "b"),
	}})

	// then
	assert.Nil(t, werr)
	assert.ElementsMatch(t, []string{"bad", "bad2"}, removed)
}

func TestOtherAppendErrorsStillRetryWhenAHitWasDropped(t *testing.T) {
	// given
	var removed []string
	appendErr := errors.New("disk full")
	handler := newDroppedHitsHandler(t, func(r *AppendHitsToProtoSessionRequest) *AppendHitsToProtoSessionResponse {
		return &AppendHitsToProtoSessionResponse{Err: appendErr, DroppedHits: r.Hits[:1]}
	}, &removed)

	// when
	werr := handler(map[string]string{}, &hits.HitProcessingTask{Hits: []*hits.Hit{droppedTestHit("h", "a")}})

	// then
	require.NotNil(t, werr)
	assert.Equal(t, worker.ErrTypeRetryable, werr.Type)
	assert.ErrorIs(t, werr.Err, appendErr)
}
