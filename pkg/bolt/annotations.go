package bolt

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"
)

const (
	// annotationsBucket holds, per proto-session, hit ID -> encoded annotation hit. Keying by ID
	// keeps keys small (Bolt caps keys at 32 KiB) and makes retries idempotent whatever the
	// encoder's byte order.
	annotationsBucket = "annotations.v2"
	// legacyAnnotationsBucket used the encoded hit as the key; it is dropped on open (annotations
	// only enrich sessions, so in-flight legacy ones may be lost).
	legacyAnnotationsBucket = "annotations"
	// closeClaimsBucket held close claims, which no longer exist; it is dropped on open.
	closeClaimsBucket = "closeClaims"
)

func (b *boltBatchedIOBackend) annotationsKey(clientID hits.ClientID) []byte {
	return []byte(fmt.Sprintf("sessions.annotations.%s", boundedKeyPart(string(clientID))))
}

func ensureAnnotationBuckets(tx *bolt.Tx) error {
	for _, obsolete := range []string{legacyAnnotationsBucket, closeClaimsBucket} {
		if tx.Bucket([]byte(obsolete)) != nil {
			if err := tx.DeleteBucket([]byte(obsolete)); err != nil {
				return err
			}
		}
	}
	_, err := tx.CreateBucketIfNotExists([]byte(annotationsBucket))
	return err
}

// processAttachRequests attaches each append request's annotations to its proto-session if it is
// still open. The closing bucket is read from the persisted session-to-bucket map, including the
// marks of this transaction.
func (b *boltBatchedIOBackend) processAttachRequests(
	sessionsBucket, mapBucket, annotationsRoot *bolt.Bucket,
	requests []*protosessions.AppendHitsToProtoSessionRequest,
	encoded []encodedAppend,
	responses []*protosessions.AppendHitsToProtoSessionResponse,
	outcomes *appendOutcomes,
) {
	for i, request := range requests {
		if responses[i] != nil || outcomes.errs[i] != nil || len(request.Annotations) == 0 {
			continue
		}
		closing := mapBucket.Get([]byte(boundedID(request.ProtoSessionID)))
		if closing == nil {
			outcomes.missing[i] = true
			continue
		}
		closingBucket := int64(binary.BigEndian.Uint64(closing)) //nolint:gosec // bucket IDs are always positive
		outcomes.attached[i], outcomes.errs[i] = b.attach(
			sessionsBucket, annotationsRoot, closingBucket, request, encoded[i].annotations,
		)
	}
}

func (b *boltBatchedIOBackend) attach(
	sessionsBucket, annotationsRoot *bolt.Bucket,
	closingBucket int64,
	request *protosessions.AppendHitsToProtoSessionRequest,
	encoded [][]byte,
) ([]bool, error) {
	attached := make([]bool, len(request.Annotations))
	maxCount, maxBytes := protosessions.AnnotationLimits(
		ordinaryHitCount(sessionsBucket.Bucket(b.protoSessionKey(request.ProtoSessionID))),
	)
	stored := annotationsRoot.Bucket(b.annotationsKey(request.ProtoSessionID))
	count, size := 0, 0
	if stored != nil {
		if err := stored.ForEach(func(_, v []byte) error {
			count++
			size += len(v)
			return nil
		}); err != nil {
			return attached, err
		}
	}
	for j, annotation := range encoded {
		toAttach := request.Annotations[j]
		id := toAttach.Hit.ID
		// Not attachable, whatever is retried: no or oversized ID, or the session closes first.
		if !protosessions.ValidAnnotationID(id) || closingBucket <= toAttach.RequireOpenAfterBucket {
			continue
		}
		if stored == nil {
			var err error
			if stored, err = annotationsRoot.CreateBucketIfNotExists(b.annotationsKey(request.ProtoSessionID)); err != nil {
				return attached, err
			}
		}
		if stored.Get([]byte(id)) != nil {
			attached[j] = true // the same annotation, e.g. from a retried task
			continue
		}
		// Over the limits (including a single annotation larger than the byte budget): dropped.
		if count >= maxCount || size+len(annotation) > maxBytes {
			continue
		}
		if err := stored.Put([]byte(id), annotation); err != nil {
			return attached, err
		}
		count++
		size += len(annotation)
		attached[j] = true
	}
	return attached, nil
}

// countKeys counts a bucket's keys.
func countKeys(bucket *bolt.Bucket) uint64 {
	var count uint64
	c := bucket.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		count++
	}
	return count
}

// copyAnnotations copies a proto-session's stored annotations, if any, into the map (values are
// only valid within the transaction).
func (b *boltBatchedIOBackend) copyAnnotations(
	root *bolt.Bucket,
	sessionID hits.ClientID,
	into map[hits.ClientID][][]byte,
) error {
	stored := root.Bucket(b.annotationsKey(sessionID))
	if stored == nil {
		return nil
	}
	values, err := copyValues(stored)
	if err != nil {
		return err
	}
	into[sessionID] = values
	return nil
}

// decodeAnnotations decodes the annotations read in a bucket snapshot (see decodeAnnotationValues).
func (b *boltBatchedIOBackend) decodeAnnotations(
	encoded map[hits.ClientID][][]byte,
) map[hits.ClientID][]*hits.Hit {
	decoded := make(map[hits.ClientID][]*hits.Hit, len(encoded))
	for sessionID, values := range encoded {
		decoded[sessionID] = b.decodeAnnotationValues(sessionID, values)
	}
	return decoded
}

// decodeAnnotationValues decodes a proto-session's stored annotations. An unreadable annotation
// is reported and omitted: annotations only enrich sessions, so one must never fail the closing
// or eviction of ordinary sessions. Its stored value is deleted with the session.
func (b *boltBatchedIOBackend) decodeAnnotationValues(sessionID hits.ClientID, values [][]byte) []*hits.Hit {
	annotations := make([]*hits.Hit, 0, len(values))
	for _, value := range values {
		var annotation *hits.Hit
		if err := b.decoder(bytes.NewBuffer(value), &annotation); err != nil {
			logrus.WithError(err).WithField("session", sessionID).Warn("omitting an unreadable annotation")
			continue
		}
		if annotation == nil {
			continue
		}
		annotations = append(annotations, annotation)
	}
	return annotations
}

// removeAnnotationState deletes a proto-session's annotations, with its hits.
func (b *boltBatchedIOBackend) removeAnnotationState(tx *bolt.Tx, sessionID hits.ClientID) error {
	if err := ensureAnnotationBuckets(tx); err != nil {
		return err
	}
	annotations := tx.Bucket([]byte(annotationsBucket))
	key := b.annotationsKey(sessionID)
	if annotations.Bucket(key) == nil {
		return nil
	}
	return annotations.DeleteBucket(key)
}

// copyValues copies a bucket's values in key order (values are only valid within the transaction).
func copyValues(bucket *bolt.Bucket) ([][]byte, error) {
	var values [][]byte
	err := bucket.ForEach(func(_, v []byte) error {
		copied := make([]byte, len(v))
		copy(copied, v)
		values = append(values, copied)
		return nil
	})
	return values, err
}
