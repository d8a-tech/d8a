package protosessions

import (
	"context"
	"fmt"

	"github.com/d8a-tech/d8a/pkg/hits"
)

type deduplicatingBatchedIOBackend struct {
	underlying BatchedIOBackend
}

// NewDeduplicatingBatchedIOBackend wraps a BatchedIOBackend and deduplicates requests.
func NewDeduplicatingBatchedIOBackend(underlying BatchedIOBackend) BatchedIOBackend {
	return &deduplicatingBatchedIOBackend{underlying: underlying}
}

// GetIdentifierConflicts deduplicates identical requests (same identifier, client and ReadOnly).
// A call that mixes read-only and registering requests is passed through unchanged: in
// read(A), register(A), read(A) the two reads have different answers.
func (d *deduplicatingBatchedIOBackend) GetIdentifierConflicts(
	ctx context.Context,
	requests []*IdentifierConflictRequest,
) []*IdentifierConflictResponse {
	if len(requests) == 0 {
		return nil
	}
	if mixesReadOnly(requests) {
		return d.underlying.GetIdentifierConflicts(ctx, requests)
	}

	seen := make(map[string]int) // key -> index in deduplicated slice
	var deduplicated []*IdentifierConflictRequest
	originalToDedup := make([]int, len(requests))

	for i, req := range requests {
		key := fmt.Sprintf(
			"%s:%s:%s:%t",
			req.IdentifierType,
			req.ExtractIdentifier(req.Hit),
			req.Hit.AuthoritativeClientID,
			req.ReadOnly,
		)
		if idx, exists := seen[key]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(deduplicated)
			seen[key] = idx
			originalToDedup[i] = idx
			deduplicated = append(deduplicated, req)
		}
	}

	dedupResponses := d.underlying.GetIdentifierConflicts(ctx, deduplicated)

	responses := make([]*IdentifierConflictResponse, len(requests))
	for i := range requests {
		responses[i] = dedupResponses[originalToDedup[i]]
	}
	return responses
}

func mixesReadOnly(requests []*IdentifierConflictRequest) bool {
	for _, req := range requests[1:] {
		if req.ReadOnly != requests[0].ReadOnly {
			return true
		}
	}
	return false
}

type markKey struct {
	ProtoSessionID hits.ClientID
	BucketID       int64
}

// appendPosition locates an original append request in its deduplicated request: the index and
// the range of its annotations, so each keeps its own RequireOpenAfterBucket and Attached result.
type appendPosition struct {
	index           int
	annotationStart int
	annotationCount int
}

func deduplicateAppendRequests(
	requests []*AppendHitsToProtoSessionRequest,
) (dedup []*AppendHitsToProtoSessionRequest, positions []appendPosition) {
	seen := make(map[hits.ClientID]int)
	positions = make([]appendPosition, len(requests))

	for i, req := range requests {
		idx, exists := seen[req.ProtoSessionID]
		if !exists {
			idx = len(dedup)
			seen[req.ProtoSessionID] = idx
			dedup = append(dedup, &AppendHitsToProtoSessionRequest{ProtoSessionID: req.ProtoSessionID})
		}
		merged := dedup[idx]
		positions[i] = appendPosition{
			index:           idx,
			annotationStart: len(merged.Annotations),
			annotationCount: len(req.Annotations),
		}
		merged.Hits = append(merged.Hits, req.Hits...)
		merged.Annotations = append(merged.Annotations, req.Annotations...)
	}
	return dedup, positions
}

// appendResponseFor maps a deduplicated append response back to an original request.
func appendResponseFor(
	response *AppendHitsToProtoSessionResponse,
	position appendPosition,
) *AppendHitsToProtoSessionResponse {
	attached := make([]bool, position.annotationCount)
	if response.Attached != nil {
		copy(attached, response.Attached[position.annotationStart:position.annotationStart+position.annotationCount])
	}
	return &AppendHitsToProtoSessionResponse{
		Err: response.Err, Attached: attached, ProtoSessionMissing: response.ProtoSessionMissing,
	}
}

func deduplicateGetRequests(
	requests []*GetProtoSessionHitsRequest,
) (dedup []*GetProtoSessionHitsRequest, originalToDedup []int) {
	seen := make(map[hits.ClientID]int)
	originalToDedup = make([]int, len(requests))

	for i, req := range requests {
		if idx, exists := seen[req.ProtoSessionID]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(dedup)
			seen[req.ProtoSessionID] = idx
			originalToDedup[i] = idx
			dedup = append(dedup, req)
		}
	}
	return dedup, originalToDedup
}

func deduplicateMarkRequests(
	requests []*MarkProtoSessionClosingForGivenBucketRequest,
) (dedup []*MarkProtoSessionClosingForGivenBucketRequest, originalToDedup []int) {
	seen := make(map[markKey]int)
	originalToDedup = make([]int, len(requests))

	for i, req := range requests {
		key := markKey{ProtoSessionID: req.ProtoSessionID, BucketID: req.BucketID}
		if idx, exists := seen[key]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(dedup)
			seen[key] = idx
			originalToDedup[i] = idx
			dedup = append(dedup, req)
		}
	}
	return dedup, originalToDedup
}

func (d *deduplicatingBatchedIOBackend) HandleBatch(
	ctx context.Context,
	appendHitsRequests []*AppendHitsToProtoSessionRequest,
	getProtoSessionHitsRequests []*GetProtoSessionHitsRequest,
	markProtoSessionClosingForGivenBucketRequests []*MarkProtoSessionClosingForGivenBucketRequest,
) (
	[]*AppendHitsToProtoSessionResponse,
	[]*GetProtoSessionHitsResponse,
	[]*MarkProtoSessionClosingForGivenBucketResponse,
) {
	appendDedup, appendPositions := deduplicateAppendRequests(appendHitsRequests)
	getDedup, getOriginalToDedup := deduplicateGetRequests(getProtoSessionHitsRequests)
	markDedup, markOriginalToDedup := deduplicateMarkRequests(markProtoSessionClosingForGivenBucketRequests)

	appendDedupResp, getDedupResp, markDedupResp := d.underlying.HandleBatch(
		ctx, appendDedup, getDedup, markDedup,
	)

	appendResponses := make([]*AppendHitsToProtoSessionResponse, len(appendHitsRequests))
	for i := range appendHitsRequests {
		appendResponses[i] = appendResponseFor(appendDedupResp[appendPositions[i].index], appendPositions[i])
	}

	getResponses := make([]*GetProtoSessionHitsResponse, len(getProtoSessionHitsRequests))
	for i := range getProtoSessionHitsRequests {
		getResponses[i] = getDedupResp[getOriginalToDedup[i]]
	}

	markReqs := markProtoSessionClosingForGivenBucketRequests
	markResponses := make([]*MarkProtoSessionClosingForGivenBucketResponse, len(markReqs))
	for i := range markReqs {
		markResponses[i] = markDedupResp[markOriginalToDedup[i]]
	}

	return appendResponses, getResponses, markResponses
}

func (d *deduplicatingBatchedIOBackend) GetAllProtosessionsForBucket(
	ctx context.Context,
	requests []*GetAllProtosessionsForBucketRequest,
) []*GetAllProtosessionsForBucketResponse {
	if len(requests) == 0 {
		return nil
	}

	seen := make(map[int64]int)
	var deduplicated []*GetAllProtosessionsForBucketRequest
	originalToDedup := make([]int, len(requests))

	for i, req := range requests {
		if idx, exists := seen[req.BucketID]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(deduplicated)
			seen[req.BucketID] = idx
			originalToDedup[i] = idx
			deduplicated = append(deduplicated, req)
		}
	}

	dedupResponses := d.underlying.GetAllProtosessionsForBucket(ctx, deduplicated)

	responses := make([]*GetAllProtosessionsForBucketResponse, len(requests))
	for i := range requests {
		responses[i] = dedupResponses[originalToDedup[i]]
	}
	return responses
}

func deduplicateHitsRequests(
	requests []*RemoveProtoSessionHitsRequest,
) (dedup []*RemoveProtoSessionHitsRequest, originalToDedup []int) {
	seen := make(map[hits.ClientID]int)
	originalToDedup = make([]int, len(requests))

	for i, req := range requests {
		if idx, exists := seen[req.ProtoSessionID]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(dedup)
			seen[req.ProtoSessionID] = idx
			originalToDedup[i] = idx
			dedup = append(dedup, req)
		}
	}
	return dedup, originalToDedup
}

func deduplicateMetadataRequests(
	requests []*RemoveAllHitRelatedMetadataRequest,
) (dedup []*RemoveAllHitRelatedMetadataRequest, originalToDedup []int) {
	seen := make(map[string]int)
	originalToDedup = make([]int, len(requests))

	for i, req := range requests {
		key := fmt.Sprintf("%s:%s", req.IdentifierType, req.ExtractIdentifier(req.Hit))
		if idx, exists := seen[key]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(dedup)
			seen[key] = idx
			originalToDedup[i] = idx
			dedup = append(dedup, req)
		}
	}
	return dedup, originalToDedup
}

func deduplicateBucketRequests(
	requests []*RemoveBucketMetadataRequest,
) (dedup []*RemoveBucketMetadataRequest, originalToDedup []int) {
	seen := make(map[int64]int)
	originalToDedup = make([]int, len(requests))

	for i, req := range requests {
		if idx, exists := seen[req.BucketID]; exists {
			originalToDedup[i] = idx
		} else {
			idx := len(dedup)
			seen[req.BucketID] = idx
			originalToDedup[i] = idx
			dedup = append(dedup, req)
		}
	}
	return dedup, originalToDedup
}

func (d *deduplicatingBatchedIOBackend) Cleanup(
	ctx context.Context,
	hitsRequests []*RemoveProtoSessionHitsRequest,
	metadataRequests []*RemoveAllHitRelatedMetadataRequest,
	bucketMetadataRequests []*RemoveBucketMetadataRequest,
) (
	[]*RemoveProtoSessionHitsResponse,
	[]*RemoveAllHitRelatedMetadataResponse,
	[]*RemoveBucketMetadataResponse,
) {
	hitsDedup, hitsOriginalToDedup := deduplicateHitsRequests(hitsRequests)
	metadataDedup, metadataOriginalToDedup := deduplicateMetadataRequests(metadataRequests)
	bucketDedup, bucketOriginalToDedup := deduplicateBucketRequests(bucketMetadataRequests)

	hitsDedupResp, metadataDedupResp, bucketDedupResp := d.underlying.Cleanup(
		ctx, hitsDedup, metadataDedup, bucketDedup,
	)

	hitsResponses := make([]*RemoveProtoSessionHitsResponse, len(hitsRequests))
	for i := range hitsRequests {
		hitsResponses[i] = hitsDedupResp[hitsOriginalToDedup[i]]
	}

	metadataResponses := make([]*RemoveAllHitRelatedMetadataResponse, len(metadataRequests))
	for i := range metadataRequests {
		metadataResponses[i] = metadataDedupResp[metadataOriginalToDedup[i]]
	}

	bucketResponses := make([]*RemoveBucketMetadataResponse, len(bucketMetadataRequests))
	for i := range bucketMetadataRequests {
		bucketResponses[i] = bucketDedupResp[bucketOriginalToDedup[i]]
	}

	return hitsResponses, metadataResponses, bucketResponses
}

func (d *deduplicatingBatchedIOBackend) Stop(ctx context.Context) error {
	return d.underlying.Stop(ctx)
}
