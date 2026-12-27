package protosessions

import (
	"context"

	"github.com/d8a-tech/d8a/pkg/hits"
)

// BatchedIOBackend provides batched I/O operations for proto-sessions
type BatchedIOBackend interface {
	GetIdentifierConflicts(
		ctx context.Context,
		requests []*IdentifierConflictRequest,
	) []*IdentifierConflictResponse
	HandleBatch(
		ctx context.Context,
		appendHitsRequests []*AppendHitsToProtoSessionRequest,
		getProtoSessionHitsRequests []*GetProtoSessionHitsRequest,
		markProtoSessionClosingForGivenBucketRequests []*MarkProtoSessionClosingForGivenBucketRequest,
	) (
		[]*AppendHitsToProtoSessionResponse,
		[]*GetProtoSessionHitsResponse,
		[]*MarkProtoSessionClosingForGivenBucketResponse,
	)
	GetAllProtosessionsForBucket(
		ctx context.Context,
		requests []*GetAllProtosessionsForBucketRequest,
	) []*GetAllProtosessionsForBucketResponse
	Cleanup(
		ctx context.Context,
		hitsRequests []*RemoveProtoSessionHitsRequest,
		metadataRequests []*RemoveAllHitRelatedMetadataRequest,
		bucketMetadataRequests []*RemoveBucketMetadataRequest,
	) (
		[]*RemoveProtoSessionHitsResponse,
		[]*RemoveAllHitRelatedMetadataResponse,
		[]*RemoveBucketMetadataResponse,
	)
	// Stops the backend, terminates all the gorutines, frees all the resources
	Stop(context.Context) error
}

// IdentifierConflictRequest represents a request to check for identifier conflicts. A registering
// request (the default) registers an unregistered identifier for Hit.AuthoritativeClientID; a
// ReadOnly one only reads the owner. Requests are processed in order, so a call may mix both (the
// orchestrator issues separate calls).
type IdentifierConflictRequest struct {
	Hit               *hits.Hit
	IdentifierType    string
	ExtractIdentifier func(*hits.Hit) string
	ReadOnly          bool
}

// NewIdentifierConflictRequest creates a new identifier conflict request
func NewIdentifierConflictRequest(
	hit *hits.Hit,
	identifierType string,
	extractIdentifier func(*hits.Hit) string,
) *IdentifierConflictRequest {
	return &IdentifierConflictRequest{
		Hit:               hit,
		IdentifierType:    identifierType,
		ExtractIdentifier: extractIdentifier,
	}
}

// IdentifierConflictResponse represents the result of identifier conflict check.
//
// Owner is the registered owner after the request: empty when the identifier is unregistered,
// otherwise the owner, including when it is the requesting client (a registering request on an
// unregistered identifier makes it the requester). HasConflict is true, and ConflictsWith names the
// owner, only when the owner is another client.
type IdentifierConflictResponse struct {
	Err           error
	HasConflict   bool
	ConflictsWith hits.ClientID
	Owner         hits.ClientID
	Request       *IdentifierConflictRequest
}

// NewIdentifierConflictResponse creates a new identifier conflict response
func NewIdentifierConflictResponse(
	request *IdentifierConflictRequest,
	err error,
	hasConflict bool,
	conflictsWith hits.ClientID,
) *IdentifierConflictResponse {
	return &IdentifierConflictResponse{
		Request:       request,
		Err:           err,
		HasConflict:   hasConflict,
		ConflictsWith: conflictsWith,
	}
}

// Per-proto-session annotation budget. Annotations wait in storage until their proto-session
// closes and are then all read at once, so they are bounded. They never displace ordinary hits.
const (
	// AnnotationCountFloor is the count budget of every open proto-session.
	AnnotationCountFloor = 64
	// AnnotationCountCeiling is the count budget that no proto-session exceeds.
	AnnotationCountCeiling = 1024
	// AnnotationsPerOrdinaryHit is how much count budget each ordinary hit adds above the floor.
	AnnotationsPerOrdinaryHit = 4
	// AnnotationByteFloor is the byte budget of every open proto-session.
	AnnotationByteFloor = 512 * 1024
	// AnnotationByteCeiling is the byte budget that no proto-session exceeds.
	AnnotationByteCeiling = 4 * 1024 * 1024
	// annotationBytesPerSlot is the byte budget of one count slot: the floors' ratio.
	annotationBytesPerSlot = AnnotationByteFloor / AnnotationCountFloor

	// MaxAnnotationIDBytes is the longest hit ID an annotation can have (see ValidAnnotationID).
	MaxAnnotationIDBytes = 128
)

// ValidAnnotationID tells if an annotation with this hit ID can be attached. IDs are storage keys,
// so they can't be empty or oversized.
func ValidAnnotationID(id string) bool {
	return id != "" && len(id) <= MaxAnnotationIDBytes
}

// AnnotationLimits returns how many annotations, and how many encoded bytes of them, a
// proto-session with the given number of distinct ordinary hits may hold. The budget grows with
// ordinary hits: they are counted as events, go through traffic filters and limits, and so can't
// be added unseen, while annotations alone never get past the floors. The ceilings bound what one
// close reads, however long the proto-session.
func AnnotationLimits(ordinaryHits uint64) (count, bytes int) {
	slots := AnnotationCountCeiling
	if ordinaryHits < AnnotationCountCeiling/AnnotationsPerOrdinaryHit {
		slots = max(AnnotationCountFloor, int(ordinaryHits)*AnnotationsPerOrdinaryHit)
	}
	bytes = min(slots*annotationBytesPerSlot, AnnotationByteCeiling)
	return slots, bytes
}

// AnnotationToAttach is an annotation hit (hits.Hit.Annotation) to attach to a proto-session if
// it is still open: the proto-session exists and its closing bucket is after
// RequireOpenAfterBucket (the later of the timing wheel's current bucket and the annotation's
// own event bucket), within the proto-session's annotation budget (AnnotationLimits). Attaching
// never creates the proto-session, moves its closing bucket or registers identifiers. When there
// is no proto-session (AppendHitsToProtoSessionResponse.ProtoSessionMissing), the orchestrator
// tries again for a moment, as ordinary hits open proto-sessions.
//
// The closer gets the annotations in the closing bucket snapshot
// (GetAllProtosessionsForBucketResponse.Annotations); one attached after that snapshot is not
// included, also when the close is retried (the retry reuses the snapshot), and is removed with
// the proto-session.
type AnnotationToAttach struct {
	Hit                    *hits.Hit
	RequireOpenAfterBucket int64
}

// AppendHitsToProtoSessionRequest represents a request to append hits to a proto-session, and to
// attach annotations to it if it is open. Hits create the proto-session; Annotations never do.
type AppendHitsToProtoSessionRequest struct {
	ProtoSessionID hits.ClientID
	Hits           []*hits.Hit
	Annotations    []*AnnotationToAttach
}

// NewAppendHitsToProtoSessionRequest creates a new append hits request
func NewAppendHitsToProtoSessionRequest(
	protoSessionID hits.ClientID,
	hits []*hits.Hit,
) *AppendHitsToProtoSessionRequest {
	return &AppendHitsToProtoSessionRequest{
		ProtoSessionID: protoSessionID,
		Hits:           hits,
	}
}

// AppendHitsToProtoSessionResponse represents the result of appending hits. Attached reports, per
// request annotation, whether it was attached; it is set only after the write was committed.
type AppendHitsToProtoSessionResponse struct {
	Err      error
	Attached []bool
	// ProtoSessionMissing tells that no annotation was attached because the proto-session doesn't
	// exist, so they could be attached if it opens later. After any other refusal they can't.
	ProtoSessionMissing bool
	// DroppedHits are the request's hits that can never be stored (they fail to encode). They are
	// not an error: the other hits were stored.
	DroppedHits []*hits.Hit
}

// NewAppendHitsToProtoSessionResponse creates a new append hits response
func NewAppendHitsToProtoSessionResponse(err error) *AppendHitsToProtoSessionResponse {
	return &AppendHitsToProtoSessionResponse{Err: err}
}

// GetProtoSessionHitsRequest represents a request to get hits for a proto-session
type GetProtoSessionHitsRequest struct {
	ProtoSessionID hits.ClientID
}

// NewGetProtoSessionHitsRequest creates a new get proto-session hits request
func NewGetProtoSessionHitsRequest(protoSessionID hits.ClientID) *GetProtoSessionHitsRequest {
	return &GetProtoSessionHitsRequest{ProtoSessionID: protoSessionID}
}

// GetProtoSessionHitsResponse represents the result of getting proto-session hits, including its
// attached annotations (hits.Hit.Annotation set), so that evicting a proto-session carries them.
type GetProtoSessionHitsResponse struct {
	Hits []*hits.Hit
	Err  error
}

// NewGetProtoSessionHitsResponse creates a new get proto-session hits response
func NewGetProtoSessionHitsResponse(hits []*hits.Hit, err error) *GetProtoSessionHitsResponse {
	return &GetProtoSessionHitsResponse{Hits: hits, Err: err}
}

// RemoveProtoSessionHitsRequest represents a request to remove proto-session hits
type RemoveProtoSessionHitsRequest struct {
	ProtoSessionID hits.ClientID
}

// NewRemoveProtoSessionHitsRequest creates a new remove proto-session hits request
func NewRemoveProtoSessionHitsRequest(protoSessionID hits.ClientID) *RemoveProtoSessionHitsRequest {
	return &RemoveProtoSessionHitsRequest{ProtoSessionID: protoSessionID}
}

// RemoveProtoSessionHitsResponse represents the result of removing proto-session hits
type RemoveProtoSessionHitsResponse struct {
	Err error
}

// NewRemoveProtoSessionHitsResponse creates a new remove proto-session hits response
func NewRemoveProtoSessionHitsResponse(err error) *RemoveProtoSessionHitsResponse {
	return &RemoveProtoSessionHitsResponse{Err: err}
}

// RemoveAllHitRelatedMetadataRequest represents a request to remove all hit-related metadata
type RemoveAllHitRelatedMetadataRequest struct {
	IdentifierType    string
	ExtractIdentifier func(*hits.Hit) string
	Hit               *hits.Hit
}

// NewRemoveAllHitRelatedMetadataRequest creates a new remove hit-related metadata request
func NewRemoveAllHitRelatedMetadataRequest(
	hit *hits.Hit,
	identifierType string,
	extractIdentifier func(*hits.Hit) string,
) *RemoveAllHitRelatedMetadataRequest {
	return &RemoveAllHitRelatedMetadataRequest{
		Hit:               hit,
		IdentifierType:    identifierType,
		ExtractIdentifier: extractIdentifier,
	}
}

// RemoveAllHitRelatedMetadataResponse represents the result of removing all hit-related metadata
type RemoveAllHitRelatedMetadataResponse struct {
	Err error
}

// NewRemoveAllHitRelatedMetadataResponse creates a new remove hit-related metadata response
func NewRemoveAllHitRelatedMetadataResponse(err error) *RemoveAllHitRelatedMetadataResponse {
	return &RemoveAllHitRelatedMetadataResponse{Err: err}
}

// RemoveBucketMetadataRequest represents a request to remove bucket metadata
type RemoveBucketMetadataRequest struct {
	BucketID int64
}

// NewRemoveBucketMetadataRequest creates a new remove bucket metadata request
func NewRemoveBucketMetadataRequest(bucketID int64) *RemoveBucketMetadataRequest {
	return &RemoveBucketMetadataRequest{BucketID: bucketID}
}

// RemoveBucketMetadataResponse represents the result of removing bucket metadata
type RemoveBucketMetadataResponse struct {
	Err error
}

// NewRemoveBucketMetadataResponse creates a new remove bucket metadata response
func NewRemoveBucketMetadataResponse(err error) *RemoveBucketMetadataResponse {
	return &RemoveBucketMetadataResponse{Err: err}
}

// MarkProtoSessionClosingForGivenBucketRequest marks a proto-session for closing in a bucket
type MarkProtoSessionClosingForGivenBucketRequest struct {
	ProtoSessionID hits.ClientID
	BucketID       int64
}

// NewMarkProtoSessionClosingForGivenBucketRequest creates a new mark closing request
func NewMarkProtoSessionClosingForGivenBucketRequest(
	protoSessionID hits.ClientID,
	bucketID int64,
) *MarkProtoSessionClosingForGivenBucketRequest {
	return &MarkProtoSessionClosingForGivenBucketRequest{
		ProtoSessionID: protoSessionID,
		BucketID:       bucketID,
	}
}

// MarkProtoSessionClosingForGivenBucketResponse represents the result of marking closing
type MarkProtoSessionClosingForGivenBucketResponse struct {
	Err error
}

// NewMarkProtoSessionClosingForGivenBucketResponse creates a new mark closing response
func NewMarkProtoSessionClosingForGivenBucketResponse(err error) *MarkProtoSessionClosingForGivenBucketResponse {
	return &MarkProtoSessionClosingForGivenBucketResponse{Err: err}
}

// GetAllProtosessionsForBucketRequest represents a request to get all proto-sessions for a bucket
type GetAllProtosessionsForBucketRequest struct {
	BucketID int64
}

// NewGetAllProtosessionsForBucketRequest creates a new get all protosessions for bucket request
func NewGetAllProtosessionsForBucketRequest(bucketID int64) *GetAllProtosessionsForBucketRequest {
	return &GetAllProtosessionsForBucketRequest{BucketID: bucketID}
}

// GetAllProtosessionsForBucketResponse represents all proto-sessions for a bucket
type GetAllProtosessionsForBucketResponse struct {
	ProtoSessions [][]*hits.Hit
	// Annotations per isolated proto-session ID, read in the same snapshot as ProtoSessions. They
	// are what the closing sessions get: an annotation attached after the snapshot is not included.
	Annotations map[hits.ClientID][]*hits.Hit
	Err         error
}

// NewGetAllProtosessionsForBucketResponse creates a new get all protosessions for bucket response
func NewGetAllProtosessionsForBucketResponse(
	protoSessions [][]*hits.Hit,
	err error,
) *GetAllProtosessionsForBucketResponse {
	return &GetAllProtosessionsForBucketResponse{
		ProtoSessions: protoSessions,
		Err:           err,
	}
}
