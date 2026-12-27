package bolt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"

	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"
)

const (
	identifiersBucket        = "identifiers"
	protoSessionsBucket      = "protosessions"
	timingWheelBucketsBucket = "buckets"
	sessionToBucketMapBucket = "sessionToBucket"
)

// maxKeyValueBytes is the longest request-derived value kept as is in a Bolt key; longer ones are
// replaced by their sha256 hex digest.
const maxKeyValueBytes = 256

// boundedKeyPart returns the value itself when it is at most maxKeyValueBytes long, otherwise its
// sha256 hex digest (64 bytes, so applying it twice changes nothing).
func boundedKeyPart(value string) string {
	if len(value) <= maxKeyValueBytes {
		return value
	}
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// boundedID is boundedKeyPart for proto-session IDs, used also for the in-memory caches.
func boundedID(id hits.ClientID) hits.ClientID {
	return hits.ClientID(boundedKeyPart(string(id)))
}

type boltBatchedIOBackend struct {
	db      *bolt.DB
	encoder encoding.EncoderFunc
	decoder encoding.DecoderFunc

	sessionToBucketMu            sync.RWMutex
	lastBucketsForSessionIDCache map[hits.ClientID]int64

	// beforeCommit, when set (tests only), runs at the end of HandleBatch's transaction; an
	// error rolls the transaction back.
	beforeCommit func(*bolt.Tx) error
}

// NewBatchedProtosessionsIOBackend creates a BatchedIOBackend using BoltDB with single-transaction batching
func NewBatchedProtosessionsIOBackend(
	db *bolt.DB,
	encoder encoding.EncoderFunc,
	decoder encoding.DecoderFunc,
) (protosessions.BatchedIOBackend, error) {
	sessionToBucketMap := make(map[hits.ClientID]int64)

	// Ensure buckets exist and load session-to-bucket map
	err := db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists([]byte(identifiersBucket)); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists([]byte(protoSessionsBucket)); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists([]byte(timingWheelBucketsBucket)); err != nil {
			return err
		}
		mapBucket, err := tx.CreateBucketIfNotExists([]byte(sessionToBucketMapBucket))
		if err != nil {
			return err
		}
		if err := ensureAnnotationBuckets(tx); err != nil {
			return err
		}
		// Load existing session-to-bucket mappings into memory
		return mapBucket.ForEach(func(k, v []byte) error {
			//nolint:gosec // bucket IDs are always positive
			sessionToBucketMap[boundedID(hits.ClientID(k))] = int64(binary.BigEndian.Uint64(v))
			return nil
		})
	})
	if err != nil {
		return nil, err
	}

	return &boltBatchedIOBackend{
		db:                           db,
		encoder:                      encoder,
		decoder:                      decoder,
		lastBucketsForSessionIDCache: sessionToBucketMap,
	}, nil
}

func (b *boltBatchedIOBackend) identifierKey(
	identifierType string,
	extractor func(*hits.Hit) string,
	hit *hits.Hit,
) []byte {
	return []byte(fmt.Sprintf("ids.%s.%s", identifierType, boundedKeyPart(extractor(hit))))
}

func (b *boltBatchedIOBackend) protoSessionKey(clientID hits.ClientID) []byte {
	return []byte(fmt.Sprintf("sessions.hits.%s", boundedKeyPart(string(clientID))))
}

func (b *boltBatchedIOBackend) bucketKey(bucketID int64) []byte {
	return []byte(fmt.Sprintf("sessions.buckets.%d", bucketID))
}

// GetIdentifierConflicts processes all requests in order, in a single transaction. A read-only
// call uses a read transaction.
func (b *boltBatchedIOBackend) GetIdentifierConflicts(
	_ context.Context,
	requests []*protosessions.IdentifierConflictRequest,
) []*protosessions.IdentifierConflictResponse {
	results := make([]*protosessions.IdentifierConflictResponse, len(requests))
	readOnly := true
	for _, request := range requests {
		readOnly = readOnly && request.ReadOnly
	}
	run := b.db.Update
	if readOnly {
		run = b.db.View
	}

	err := run(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(identifiersBucket))
		for i, request := range requests {
			results[i] = b.checkIdentifier(bucket, request)
		}
		return nil
	})

	if err != nil {
		// If transaction failed, mark all as errors
		for i, request := range requests {
			if results[i] == nil || results[i].Err == nil {
				results[i] = protosessions.NewIdentifierConflictResponse(request, err, false, "")
			}
		}
	}

	return results
}

// checkIdentifier reports the identifier's owner, registering the requester when it is
// unregistered and the request isn't read-only.
func (b *boltBatchedIOBackend) checkIdentifier(
	bucket *bolt.Bucket,
	request *protosessions.IdentifierConflictRequest,
) *protosessions.IdentifierConflictResponse {
	key := b.identifierKey(request.IdentifierType, request.ExtractIdentifier, request.Hit)
	requester := request.Hit.AuthoritativeClientID
	existing := bucket.Get(key)
	if existing == nil {
		if request.ReadOnly {
			return protosessions.NewIdentifierConflictResponse(request, nil, false, "")
		}
		if err := bucket.Put(key, []byte(requester)); err != nil {
			return protosessions.NewIdentifierConflictResponse(request, err, false, "")
		}
		response := protosessions.NewIdentifierConflictResponse(request, nil, false, "")
		response.Owner = requester
		return response
	}
	owner := hits.ClientID(existing)
	var response *protosessions.IdentifierConflictResponse
	if owner == requester {
		response = protosessions.NewIdentifierConflictResponse(request, nil, false, "")
	} else {
		response = protosessions.NewIdentifierConflictResponse(request, nil, true, owner)
	}
	response.Owner = owner
	return response
}

// HandleBatch processes append, mark, attach and get operations in a single transaction, in that
// order: ordinary hits are appended and closing buckets marked first, so an annotation attaches
// to a proto-session opened in the same batch; gets run last, so evicting a proto-session carries
// annotations attached in this batch. Attached results are published only after the commit.
func (b *boltBatchedIOBackend) HandleBatch(
	_ context.Context,
	appendHitsRequests []*protosessions.AppendHitsToProtoSessionRequest,
	getProtoSessionHitsRequests []*protosessions.GetProtoSessionHitsRequest,
	markProtoSessionClosingForGivenBucketRequests []*protosessions.MarkProtoSessionClosingForGivenBucketRequest,
) (
	[]*protosessions.AppendHitsToProtoSessionResponse,
	[]*protosessions.GetProtoSessionHitsResponse,
	[]*protosessions.MarkProtoSessionClosingForGivenBucketResponse,
) {
	appendResponses := make([]*protosessions.AppendHitsToProtoSessionResponse, len(appendHitsRequests))
	getResponses := make([]*protosessions.GetProtoSessionHitsResponse, len(getProtoSessionHitsRequests))
	markReqs := markProtoSessionClosingForGivenBucketRequests
	markResponses := make([]*protosessions.MarkProtoSessionClosingForGivenBucketResponse, len(markReqs))
	encoded := b.preEncodeAppendRequests(appendHitsRequests, appendResponses)
	appended := newAppendOutcomes(len(appendHitsRequests))
	gets := newGetPayloads(len(getProtoSessionHitsRequests))
	mapUpdates := make(map[hits.ClientID]int64)

	err := b.db.Update(func(tx *bolt.Tx) error {
		sessionsBucket := tx.Bucket([]byte(protoSessionsBucket))
		bucketsBucket := tx.Bucket([]byte(timingWheelBucketsBucket))
		mapBucket := tx.Bucket([]byte(sessionToBucketMapBucket))
		annotationsRoot, err := tx.CreateBucketIfNotExists([]byte(annotationsBucket))
		if err != nil {
			return err
		}

		b.processAppendRequests(sessionsBucket, appendHitsRequests, encoded, appendResponses, appended)
		b.processMarkRequests(bucketsBucket, mapBucket, markReqs, markResponses, mapUpdates)
		b.processAttachRequests(
			sessionsBucket, mapBucket, annotationsRoot, appendHitsRequests, encoded, appendResponses, appended,
		)
		b.processGetRequests(sessionsBucket, annotationsRoot, getProtoSessionHitsRequests, getResponses, gets)

		if b.beforeCommit != nil {
			return b.beforeCommit(tx)
		}
		return nil
	})

	b.publishAppendResponses(appendHitsRequests, appendResponses, encoded, appended, err)
	if err != nil {
		fillNilGetResponses(getResponses, err)
		failMarkResponses(markResponses, err)
	} else {
		b.decodeGetResponses(getProtoSessionHitsRequests, gets, getResponses)

		// Apply map updates after successful transaction
		b.sessionToBucketMu.Lock()
		for sessionID, bucketID := range mapUpdates {
			b.lastBucketsForSessionIDCache[sessionID] = bucketID
		}
		b.sessionToBucketMu.Unlock()
	}

	return appendResponses, getResponses, markResponses
}

// encodedAppend holds an append request's encoded hits and annotations.
type encodedAppend struct {
	hits        []encodedHit
	annotations [][]byte
	dropped     []*hits.Hit // hits that failed to encode, so can never be stored
}

// encodedHit is a hit's ID (its key in a proto-session bucket) with its encoding.
type encodedHit struct {
	id   []byte
	data []byte
}

// appendOutcomes collects, inside the transaction, each append request's error and attached
// annotations; they are published only after the commit.
type appendOutcomes struct {
	errs     []error
	attached [][]bool
	missing  []bool // the annotations' proto-session doesn't exist
}

func newAppendOutcomes(n int) *appendOutcomes {
	return &appendOutcomes{errs: make([]error, n), attached: make([][]bool, n), missing: make([]bool, n)}
}

// getPayloads collects, inside the transaction, each get request's encoded hits and annotations.
type getPayloads struct {
	hits        [][][]byte
	annotations [][][]byte
}

func newGetPayloads(n int) *getPayloads {
	return &getPayloads{hits: make([][][]byte, n), annotations: make([][][]byte, n)}
}

// preEncodeAppendRequests encodes hits and annotations before the transaction; a request that
// fails to encode gets its response right away.
func (b *boltBatchedIOBackend) preEncodeAppendRequests(
	requests []*protosessions.AppendHitsToProtoSessionRequest,
	responses []*protosessions.AppendHitsToProtoSessionResponse,
) []encodedAppend {
	encoded := make([]encodedAppend, len(requests))
	for i, request := range requests {
		encodedHits, dropped := b.encodeHitsDroppingFailures(request.Hits)
		var err error
		{
			annotationHits := make([]*hits.Hit, len(request.Annotations))
			for j, annotation := range request.Annotations {
				annotationHits[j] = annotation.Hit
			}
			var encodedAnnotations []encodedHit
			encodedAnnotations, err = b.encodeHits(annotationHits)
			for _, annotation := range encodedAnnotations {
				encoded[i].annotations = append(encoded[i].annotations, annotation.data)
			}
		}
		if err != nil {
			responses[i] = &protosessions.AppendHitsToProtoSessionResponse{
				Err: err, Attached: make([]bool, len(request.Annotations)),
			}
			continue
		}
		encoded[i].hits = encodedHits
		encoded[i].dropped = dropped
	}
	return encoded
}

// processAppendRequests appends ordinary hits. A request without hits creates nothing.
func (b *boltBatchedIOBackend) processAppendRequests(
	sessionsBucket *bolt.Bucket,
	requests []*protosessions.AppendHitsToProtoSessionRequest,
	encoded []encodedAppend,
	responses []*protosessions.AppendHitsToProtoSessionResponse,
	outcomes *appendOutcomes,
) {
	for i, request := range requests {
		if responses[i] != nil || len(encoded[i].hits) == 0 {
			continue
		}
		keyBucket, err := sessionsBucket.CreateBucketIfNotExists(b.protoSessionKey(request.ProtoSessionID))
		if err != nil {
			outcomes.errs[i] = err
			continue
		}
		outcomes.errs[i] = b.appendEncodedHitsToBucket(keyBucket, encoded[i].hits)
	}
}

// publishAppendResponses sets the append responses after the transaction. When it failed or was
// rolled back, every request that was in it gets the error and no attached annotation.
func (b *boltBatchedIOBackend) publishAppendResponses(
	requests []*protosessions.AppendHitsToProtoSessionRequest,
	responses []*protosessions.AppendHitsToProtoSessionResponse,
	encoded []encodedAppend,
	outcomes *appendOutcomes,
	txErr error,
) {
	for i, request := range requests {
		if responses[i] != nil {
			continue // failed before the transaction
		}
		if txErr != nil {
			responses[i] = &protosessions.AppendHitsToProtoSessionResponse{
				Err: txErr, Attached: make([]bool, len(request.Annotations)), DroppedHits: encoded[i].dropped,
			}
			continue
		}
		attached := outcomes.attached[i]
		if attached == nil {
			attached = make([]bool, len(request.Annotations))
		}
		responses[i] = &protosessions.AppendHitsToProtoSessionResponse{
			Err: outcomes.errs[i], Attached: attached, ProtoSessionMissing: outcomes.missing[i],
			DroppedHits: encoded[i].dropped,
		}
	}
}

// encodeHitsDroppingFailures encodes hits; one that fails to encode never will, so it is returned
// as dropped (and logged) instead of failing its request.
func (b *boltBatchedIOBackend) encodeHitsDroppingFailures(hitsToEncode []*hits.Hit) (
	encodedHits []encodedHit, dropped []*hits.Hit,
) {
	encodedHits = make([]encodedHit, 0, len(hitsToEncode))
	for _, hit := range hitsToEncode {
		one, err := b.encodeHits([]*hits.Hit{hit})
		if err != nil {
			logrus.Errorf("dropping hit %s: it cannot be encoded: %v", hit.ID, err)
			dropped = append(dropped, hit)
			continue
		}
		encodedHits = append(encodedHits, one...)
	}
	return encodedHits, dropped
}

func (b *boltBatchedIOBackend) encodeHits(hitsToEncode []*hits.Hit) ([]encodedHit, error) {
	encodedHits := make([]encodedHit, 0, len(hitsToEncode))
	for _, hit := range hitsToEncode {
		buf := bytes.NewBuffer(nil)
		if _, encErr := b.encoder(buf, hit); encErr != nil {
			return nil, encErr
		}
		data := make([]byte, buf.Len())
		copy(data, buf.Bytes())
		encodedHits = append(encodedHits, encodedHit{id: []byte(hitKey(hit.ID, data)), data: data})
	}

	return encodedHits, nil
}

// appendEncodedHitsToBucket stores a proto-session's hits under their ID with the encoding as
// the value, and keeps the count of distinct ones in the bucket's sequence (see ordinaryHitCount).
// A hit already stored, in this or the old format (key = encoding, value {1}), is not stored again.
// The sequence covers what was written even when a later Put fails.
func (b *boltBatchedIOBackend) appendEncodedHitsToBucket(bucket *bolt.Bucket, encodedHits []encodedHit) error {
	count := ordinaryHitCount(bucket)
	var added uint64
	var putErr error
	for _, hit := range encodedHits {
		if bucket.Get(hit.id) != nil {
			continue // the same hit again, e.g. from a retried task
		}
		if len(hit.data) <= bolt.MaxKeySize && bucket.Get(hit.data) != nil {
			continue // stored in the old format
		}
		if putErr = bucket.Put(hit.id, hit.data); putErr != nil {
			break
		}
		added++
	}
	if added > 0 {
		if err := bucket.SetSequence(count + added); err != nil && putErr == nil {
			putErr = err
		}
	}
	return putErr
}

// ordinaryHitCount returns how many distinct ordinary hits a proto-session's bucket holds. The
// count is kept in the bucket's sequence, so reading it does not walk the hits; a bucket written
// before the count was kept has sequence 0 and is counted once, on its next append.
func ordinaryHitCount(bucket *bolt.Bucket) uint64 {
	if bucket == nil {
		return 0
	}
	if count := bucket.Sequence(); count > 0 {
		return count
	}
	return countKeys(bucket)
}

// processGetRequests copies a proto-session's hits and attached annotations.
func (b *boltBatchedIOBackend) processGetRequests(
	sessionsBucket, annotationsRoot *bolt.Bucket,
	requests []*protosessions.GetProtoSessionHitsRequest,
	responses []*protosessions.GetProtoSessionHitsResponse,
	payloads *getPayloads,
) {
	for i, request := range requests {
		annotations := make(map[hits.ClientID][][]byte)
		if err := b.copyAnnotations(annotationsRoot, request.ProtoSessionID, annotations); err != nil {
			responses[i] = protosessions.NewGetProtoSessionHitsResponse(nil, err)
			continue
		}
		payloads.annotations[i] = annotations[request.ProtoSessionID]
		keyBucket := sessionsBucket.Bucket(b.protoSessionKey(request.ProtoSessionID))
		if keyBucket == nil {
			continue
		}
		allHits, err := b.copyEncodedHitsFromBucket(keyBucket)
		if err != nil {
			responses[i] = protosessions.NewGetProtoSessionHitsResponse(nil, err)
			continue
		}
		payloads.hits[i] = allHits
	}
}

// copyEncodedHitsFromBucket copies the encoded hits of a proto-session bucket. Old-format entries
// have the encoding as the key and the value {1}; new ones have the encoding as the value (no
// encoded hit is one byte long).
func (b *boltBatchedIOBackend) copyEncodedHitsFromBucket(bucket *bolt.Bucket) ([][]byte, error) {
	var allHits [][]byte
	err := bucket.ForEach(func(k, v []byte) error {
		source := v
		if len(v) == 1 && v[0] == 1 {
			source = k
		}
		copiedHit := make([]byte, len(source))
		copy(copiedHit, source)
		allHits = append(allHits, copiedHit)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return allHits, nil
}

// decodeHits decodes stored hits; an entry that cannot be decoded never will, so it is skipped
// with an error log and the rest are returned.
func (b *boltBatchedIOBackend) decodeHits(encodedHits [][]byte) ([]*hits.Hit, error) {
	decodedHits := make([]*hits.Hit, 0, len(encodedHits))
	for _, encodedHit := range encodedHits {
		var decodedHit *hits.Hit
		if decErr := b.decoder(bytes.NewBuffer(encodedHit), &decodedHit); decErr != nil || decodedHit == nil {
			logrus.Errorf("skipping a stored hit that cannot be decoded (%d bytes): %v", len(encodedHit), decErr)
			continue
		}
		decodedHits = append(decodedHits, decodedHit)
	}

	return decodedHits, nil
}

// decodeGetResponses decodes the copied hits (an undecodable ordinary hit fails the response)
// and annotations (an undecodable one is omitted, see decodeAnnotationValues).
func (b *boltBatchedIOBackend) decodeGetResponses(
	requests []*protosessions.GetProtoSessionHitsRequest,
	payloads *getPayloads,
	responses []*protosessions.GetProtoSessionHitsResponse,
) {
	for i, request := range requests {
		if responses[i] != nil {
			continue
		}
		hitsForResponse, err := b.decodeHits(payloads.hits[i])
		if err != nil {
			responses[i] = protosessions.NewGetProtoSessionHitsResponse(nil, err)
			continue
		}
		hitsForResponse = append(hitsForResponse,
			b.decodeAnnotationValues(request.ProtoSessionID, payloads.annotations[i])...)
		responses[i] = protosessions.NewGetProtoSessionHitsResponse(hitsForResponse, nil)
	}
}

func (b *boltBatchedIOBackend) processMarkRequests(
	bucketsBucket *bolt.Bucket,
	mapBucket *bolt.Bucket,
	requests []*protosessions.MarkProtoSessionClosingForGivenBucketRequest,
	responses []*protosessions.MarkProtoSessionClosingForGivenBucketResponse,
	mapUpdates map[hits.ClientID]int64,
) {
	for i, request := range requests {
		key := b.bucketKey(request.BucketID)
		keyBucket, err := bucketsBucket.CreateBucketIfNotExists(key)
		if err != nil {
			responses[i] = protosessions.NewMarkProtoSessionClosingForGivenBucketResponse(err)
			continue
		}
		if err := keyBucket.Put([]byte(boundedID(request.ProtoSessionID)), []byte{1}); err != nil {
			responses[i] = protosessions.NewMarkProtoSessionClosingForGivenBucketResponse(err)
			continue
		}
		// Persist session-to-bucket mapping
		bucketIDBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(bucketIDBytes, uint64(request.BucketID)) //nolint:gosec // bucket IDs are always positive
		if err := mapBucket.Put([]byte(boundedID(request.ProtoSessionID)), bucketIDBytes); err != nil {
			responses[i] = protosessions.NewMarkProtoSessionClosingForGivenBucketResponse(err)
			continue
		}
		// Collect for in-memory map update (applied after transaction commits)
		mapUpdates[boundedID(request.ProtoSessionID)] = request.BucketID
		responses[i] = protosessions.NewMarkProtoSessionClosingForGivenBucketResponse(nil)
	}
}

func fillNilGetResponses(responses []*protosessions.GetProtoSessionHitsResponse, err error) {
	for i := range responses {
		if responses[i] == nil {
			responses[i] = protosessions.NewGetProtoSessionHitsResponse(nil, err)
		}
	}
}

// failMarkResponses reports a failed or rolled-back transaction on every mark that didn't already
// fail on its own: marks are filled inside the transaction, so a successful one didn't commit.
func failMarkResponses(responses []*protosessions.MarkProtoSessionClosingForGivenBucketResponse, err error) {
	for i := range responses {
		if responses[i] == nil || responses[i].Err == nil {
			responses[i] = protosessions.NewMarkProtoSessionClosingForGivenBucketResponse(err)
		}
	}
}

// GetAllProtosessionsForBucket retrieves all proto-sessions for buckets in a single read transaction.
// Only returns sessions whose latest bucket (from the in-memory map) matches the requested bucket.
func (b *boltBatchedIOBackend) GetAllProtosessionsForBucket(
	_ context.Context,
	requests []*protosessions.GetAllProtosessionsForBucketRequest,
) []*protosessions.GetAllProtosessionsForBucketResponse {
	responses := make([]*protosessions.GetAllProtosessionsForBucketResponse, len(requests))
	encodedResponses := make([][][][]byte, len(requests))
	sessionIDs := make([][]hits.ClientID, len(requests))
	encodedAnnotations := make([]map[hits.ClientID][][]byte, len(requests))
	// Take a snapshot of the map under read lock
	b.sessionToBucketMu.RLock()
	cacheSnapshot := make(map[hits.ClientID]int64, len(b.lastBucketsForSessionIDCache))
	for k, v := range b.lastBucketsForSessionIDCache {
		cacheSnapshot[k] = v
	}
	b.sessionToBucketMu.RUnlock()
	err := b.db.View(func(tx *bolt.Tx) error {
		bucketsBucket := tx.Bucket([]byte(timingWheelBucketsBucket))
		sessionsBucket := tx.Bucket([]byte(protoSessionsBucket))
		annotationsRoot := tx.Bucket([]byte(annotationsBucket))
		for i, request := range requests {
			bucketKey := b.bucketKey(request.BucketID)
			keyBucket := bucketsBucket.Bucket(bucketKey)
			if keyBucket == nil {
				responses[i] = protosessions.NewGetAllProtosessionsForBucketResponse([][]*hits.Hit{}, nil)
				continue
			}
			var protoSessions [][][]byte
			var ids []hits.ClientID
			encodedAnnotations[i] = make(map[hits.ClientID][][]byte)
			err := keyBucket.ForEach(func(clientID, _ []byte) error {
				sessionID := hits.ClientID(clientID)
				// Filter: only process if this bucket is the session's latest bucket
				if latestBucket, ok := cacheSnapshot[sessionID]; !ok || latestBucket != request.BucketID {
					return nil
				}
				sessionKey := b.protoSessionKey(sessionID)
				sessionBucket := sessionsBucket.Bucket(sessionKey)
				if sessionBucket == nil {
					protoSessions = append(protoSessions, [][]byte{})
					ids = append(ids, sessionID)
					return nil
				}
				sessionHits, err := b.copyEncodedHitsFromBucket(sessionBucket)
				if err != nil {
					return err
				}
				protoSessions = append(protoSessions, sessionHits)
				ids = append(ids, sessionID)
				// The session's annotations, from the same snapshot: the cutoff for its enrichment.
				return b.copyAnnotations(annotationsRoot, sessionID, encodedAnnotations[i])
			})
			if err != nil {
				responses[i] = protosessions.NewGetAllProtosessionsForBucketResponse(nil, err)
				continue
			}

			encodedResponses[i] = protoSessions
			sessionIDs[i] = ids
		}
		return nil
	})
	if err != nil {
		for i := range requests {
			if responses[i] == nil {
				responses[i] = protosessions.NewGetAllProtosessionsForBucketResponse(nil, err)
			}
		}
		return responses
	}

	b.decodeBucketResponses(responses, encodedResponses, sessionIDs, encodedAnnotations)

	return responses
}

// decodeBucketResponses fills the responses not yet set from the encoded read results.
func (b *boltBatchedIOBackend) decodeBucketResponses(
	responses []*protosessions.GetAllProtosessionsForBucketResponse,
	encodedResponses [][][][]byte,
	sessionIDs [][]hits.ClientID,
	encodedAnnotations []map[hits.ClientID][][]byte,
) {
	for i := range responses {
		if responses[i] != nil {
			continue
		}

		decodedProtoSessions := make([][]*hits.Hit, 0, len(encodedResponses[i]))
		for j, encodedSession := range encodedResponses[i] {
			decodedSession, decErr := b.decodeHits(encodedSession)
			if decErr != nil {
				responses[i] = protosessions.NewGetAllProtosessionsForBucketResponse(nil, decErr)
				break
			}

			decodedProtoSessions = append(decodedProtoSessions, decodedSession)
			encodedAnnotations[i] = rekeyAnnotations(encodedAnnotations[i], sessionIDs[i][j], decodedSession)
		}

		if responses[i] == nil {
			responses[i] = protosessions.NewGetAllProtosessionsForBucketResponse(decodedProtoSessions, nil)
			responses[i].Annotations = b.decodeAnnotations(encodedAnnotations[i])
		}
	}
}

func (b *boltBatchedIOBackend) removeProtoSessionHits(
	tx *bolt.Tx,
	sessionsBucket *bolt.Bucket,
	mapBucket *bolt.Bucket,
	requests []*protosessions.RemoveProtoSessionHitsRequest,
	responses []*protosessions.RemoveProtoSessionHitsResponse,
	mapDeletions []hits.ClientID,
) []hits.ClientID {
	for i, request := range requests {
		key := b.protoSessionKey(request.ProtoSessionID)
		if sessionsBucket.Bucket(key) != nil {
			if err := sessionsBucket.DeleteBucket(key); err != nil {
				responses[i] = protosessions.NewRemoveProtoSessionHitsResponse(err)
				continue
			}
		}
		// Remove from persisted session-to-bucket map
		if err := mapBucket.Delete([]byte(boundedID(request.ProtoSessionID))); err != nil {
			responses[i] = protosessions.NewRemoveProtoSessionHitsResponse(err)
			continue
		}
		// Annotations and the close claim go with the proto-session.
		if err := b.removeAnnotationState(tx, request.ProtoSessionID); err != nil {
			responses[i] = protosessions.NewRemoveProtoSessionHitsResponse(err)
			continue
		}
		mapDeletions = append(mapDeletions, boundedID(request.ProtoSessionID))
		responses[i] = protosessions.NewRemoveProtoSessionHitsResponse(nil)
	}
	return mapDeletions
}

func (b *boltBatchedIOBackend) removeIdentifierMetadata(
	identifiersBucket *bolt.Bucket,
	requests []*protosessions.RemoveAllHitRelatedMetadataRequest,
	responses []*protosessions.RemoveAllHitRelatedMetadataResponse,
) {
	for i, request := range requests {
		key := b.identifierKey(request.IdentifierType, request.ExtractIdentifier, request.Hit)
		if err := identifiersBucket.Delete(key); err != nil {
			responses[i] = protosessions.NewRemoveAllHitRelatedMetadataResponse(err)
			continue
		}
		responses[i] = protosessions.NewRemoveAllHitRelatedMetadataResponse(nil)
	}
}

func (b *boltBatchedIOBackend) removeBucketMetadata(
	bucketsBucket *bolt.Bucket,
	requests []*protosessions.RemoveBucketMetadataRequest,
	responses []*protosessions.RemoveBucketMetadataResponse,
) {
	for i, request := range requests {
		key := b.bucketKey(request.BucketID)
		if bucketsBucket.Bucket(key) != nil {
			if err := bucketsBucket.DeleteBucket(key); err != nil {
				responses[i] = protosessions.NewRemoveBucketMetadataResponse(err)
				continue
			}
		}
		responses[i] = protosessions.NewRemoveBucketMetadataResponse(nil)
	}
}

// Cleanup removes hits, metadata, and bucket data in a single transaction
func (b *boltBatchedIOBackend) Cleanup(
	_ context.Context,
	hitsRequests []*protosessions.RemoveProtoSessionHitsRequest,
	metadataRequests []*protosessions.RemoveAllHitRelatedMetadataRequest,
	bucketMetadataRequests []*protosessions.RemoveBucketMetadataRequest,
) (
	[]*protosessions.RemoveProtoSessionHitsResponse,
	[]*protosessions.RemoveAllHitRelatedMetadataResponse,
	[]*protosessions.RemoveBucketMetadataResponse,
) {
	hitsResponses := make([]*protosessions.RemoveProtoSessionHitsResponse, len(hitsRequests))
	metadataResponses := make([]*protosessions.RemoveAllHitRelatedMetadataResponse, len(metadataRequests))
	bucketResponses := make([]*protosessions.RemoveBucketMetadataResponse, len(bucketMetadataRequests))
	var mapDeletions []hits.ClientID

	err := b.db.Update(func(tx *bolt.Tx) error {
		sessionsBucket := tx.Bucket([]byte(protoSessionsBucket))
		identifiersBucket := tx.Bucket([]byte(identifiersBucket))
		bucketsBucket := tx.Bucket([]byte(timingWheelBucketsBucket))
		mapBucket := tx.Bucket([]byte(sessionToBucketMapBucket))

		mapDeletions = b.removeProtoSessionHits(tx, sessionsBucket, mapBucket, hitsRequests, hitsResponses, mapDeletions)
		b.removeIdentifierMetadata(identifiersBucket, metadataRequests, metadataResponses)
		b.removeBucketMetadata(bucketsBucket, bucketMetadataRequests, bucketResponses)

		return nil
	})

	if err != nil {
		fillNilHitsResponses(hitsResponses, err)
		fillNilMetadataResponses(metadataResponses, err)
		fillNilBucketResponses(bucketResponses, err)
	} else {
		// Apply map deletions after successful transaction
		b.sessionToBucketMu.Lock()
		for _, sessionID := range mapDeletions {
			delete(b.lastBucketsForSessionIDCache, sessionID)
		}
		b.sessionToBucketMu.Unlock()
	}

	return hitsResponses, metadataResponses, bucketResponses
}

func fillNilHitsResponses(responses []*protosessions.RemoveProtoSessionHitsResponse, err error) {
	for i := range responses {
		if responses[i] == nil {
			responses[i] = protosessions.NewRemoveProtoSessionHitsResponse(err)
		}
	}
}

func fillNilMetadataResponses(responses []*protosessions.RemoveAllHitRelatedMetadataResponse, err error) {
	for i := range responses {
		if responses[i] == nil {
			responses[i] = protosessions.NewRemoveAllHitRelatedMetadataResponse(err)
		}
	}
}

func fillNilBucketResponses(responses []*protosessions.RemoveBucketMetadataResponse, err error) {
	for i := range responses {
		if responses[i] == nil {
			responses[i] = protosessions.NewRemoveBucketMetadataResponse(err)
		}
	}
}

// Stop closes the BoltDB connection
func (b *boltBatchedIOBackend) Stop(_ context.Context) error {
	return b.db.Close()
}

// rekeyAnnotations moves a proto-session's annotations from its bounded ID (the only one stored)
// to its real isolated client ID, taken from its first hit, which the orchestrator looks up.
func rekeyAnnotations(
	annotations map[hits.ClientID][][]byte, storedID hits.ClientID, sessionHits []*hits.Hit,
) map[hits.ClientID][][]byte {
	if len(sessionHits) == 0 || sessionHits[0] == nil {
		return annotations
	}
	realID := protosessions.GetIsolatedClientID(sessionHits[0])
	if realID == storedID || boundedID(realID) != storedID {
		return annotations
	}
	if values, ok := annotations[storedID]; ok {
		annotations[realID] = values
		delete(annotations, storedID)
	}
	return annotations
}

// hitKey is the Bolt key of a hit: its ID, or for a hit without one (not produced by the receiver)
// the digest of its encoding, because Bolt rejects empty keys.
func hitKey(id string, encoded []byte) string {
	if id != "" {
		return id
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}
