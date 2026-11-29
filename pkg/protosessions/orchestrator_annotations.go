package protosessions

import (
	"context"
	"errors"
	"sort"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	annotationsAttachedCounter metric.Int64Counter
	annotationsDroppedCounter  metric.Int64Counter
)

func init() {
	meter := otel.GetMeterProvider().Meter("protosessions")
	annotationsAttachedCounter, _ = meter.Int64Counter(
		"protosessions.annotations.attached",
		metric.WithDescription("Annotation hits attached to an open proto-session"),
	)
	annotationsDroppedCounter, _ = meter.Int64Counter(
		"protosessions.annotations.dropped",
		metric.WithDescription("Annotation hits dropped: no open proto-session, ambiguous owner or limits"),
	)
}

// partitionAnnotations splits a batch into ordinary hits (original order) and annotations,
// sorted deterministically by time, then ID.
func partitionAnnotations(batch []*hits.Hit) (ordinary, annotations []*hits.Hit) {
	for _, hit := range batch {
		if hit != nil && hit.Annotation {
			annotations = append(annotations, hit)
		} else {
			ordinary = append(ordinary, hit)
		}
	}
	sort.SliceStable(annotations, func(i, j int) bool {
		ti := annotations[i].MustParsedRequest().ServerReceivedTime
		tj := annotations[j].MustParsedRequest().ServerReceivedTime
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return annotations[i].ID < annotations[j].ID
	})
	return ordinary, annotations
}

// annotationAppends resolves the open proto-sessions annotations belong to and builds the append
// requests that attach them, to be sent in the same HandleBatch as the batch's ordinary hits. They
// take none of the ordinary steps: no identifier registration, eviction, outdated-hit cleanup,
// closing bucket mark or timing wheel update, so they can't create, extend or merge sessions.
func (o *Orchestrator) annotationAppends(
	ctx context.Context,
	annotations []*hits.Hit,
) (requests []*AppendHitsToProtoSessionRequest, dropped int64, err ProtosessionError) {
	if len(annotations) == 0 {
		return nil, 0, nil
	}
	resolved, dropped, err := o.resolveAnnotationOwners(ctx, annotations)
	if err != nil {
		return nil, 0, err
	}
	return o.buildAttachRequests(resolved), dropped, nil
}

// countAnnotations records attached and dropped annotations from the HandleBatch responses.
func countAnnotations(ctx context.Context, responses []*AppendHitsToProtoSessionResponse, dropped int64) {
	attached := int64(0)
	for _, response := range responses {
		for _, ok := range response.Attached {
			if ok {
				attached++
			} else {
				dropped++
			}
		}
	}
	annotationsAttachedCounter.Add(ctx, attached)
	annotationsDroppedCounter.Add(ctx, dropped)
}

// resolveAnnotationOwners finds, read-only, the proto-session each annotation belongs to, with
// the same isolation as ordinary hits. When session stamps or user IDs join sessions, a
// registered owner of the annotation's identifiers wins; owners that disagree make it ambiguous.
func (o *Orchestrator) resolveAnnotationOwners(
	ctx context.Context,
	annotations []*hits.Hit,
) (resolved []*hits.Hit, dropped int64, err ProtosessionError) {
	type candidate struct {
		hit      *hits.Hit
		settings *properties.Settings
		lookups  []int
	}
	var candidates []candidate
	var lookups []*IdentifierConflictRequest
	for _, annotation := range annotations {
		settings, getErr := o.settingsRegistry.GetByPropertyID(annotation.PropertyID)
		if getErr != nil {
			var notFoundError *properties.NotFoundError
			if errors.As(getErr, &notFoundError) {
				dropped++
				continue
			}
			return nil, 0, NewErrorCausingTaskRetry(getErr)
		}
		guard := o.identifierIsolationGuardFactory.New(settings)
		if settings.SessionJoinBySessionStamp {
			SetIsolatedSessionStamp(annotation, guard.IsolatedSessionStamp(annotation))
		}
		if settings.SessionJoinByUserID && annotation.UserID != nil {
			SetIsolatedUserIDStamp(annotation, guard.IsolatedUserID(annotation))
		}
		c := candidate{hit: annotation, settings: settings}
		for _, request := range GetConflictCheckRequests(annotation, settings) {
			request.ReadOnly = true
			c.lookups = append(c.lookups, len(lookups))
			lookups = append(lookups, request)
		}
		candidates = append(candidates, c)
	}

	var owners []*IdentifierConflictResponse
	if len(lookups) > 0 {
		owners = o.backend.GetIdentifierConflicts(ctx, lookups)
	}
	for _, c := range candidates {
		owner := c.hit.AuthoritativeClientID
		ambiguous := false
		var found hits.ClientID
		for _, index := range c.lookups {
			response := owners[index]
			if response.Err != nil {
				return nil, 0, NewErrorCausingTaskRetry(response.Err)
			}
			if response.Owner == "" {
				continue
			}
			if found != "" && found != response.Owner {
				ambiguous = true
			}
			found = response.Owner
		}
		if ambiguous {
			dropped++
			continue
		}
		if found != "" {
			owner = found
		}
		c.hit.AuthoritativeClientID = owner
		guard := o.identifierIsolationGuardFactory.New(c.settings)
		SetIsolatedClientID(c.hit, guard.IsolatedClientID(c.hit))
		resolved = append(resolved, c.hit)
	}
	return resolved, dropped, nil
}

// buildAttachRequests groups resolved annotations per proto-session, in first-seen order. Each
// must find its proto-session open after the later of the current bucket and its own event
// bucket: an annotation can't belong to a session whose inactivity deadline passed before it.
func (o *Orchestrator) buildAttachRequests(resolved []*hits.Hit) []*AppendHitsToProtoSessionRequest {
	nowBucket := o.timingWheel.BucketNumber(o.timingWheel.CurrentTime())
	index := make(map[hits.ClientID]int)
	var requests []*AppendHitsToProtoSessionRequest
	for _, annotation := range resolved {
		id := GetIsolatedClientID(annotation)
		i, ok := index[id]
		if !ok {
			i = len(requests)
			index[id] = i
			requests = append(requests, &AppendHitsToProtoSessionRequest{ProtoSessionID: id})
		}
		eventBucket := o.timingWheel.BucketNumber(annotation.MustParsedRequest().ServerReceivedTime)
		requests[i].Annotations = append(requests[i].Annotations, &AnnotationToAttach{
			Hit:                    annotation,
			RequireOpenAfterBucket: max(nowBucket, eventBucket),
		})
	}
	return requests
}

// appendSnapshotAnnotations appends to each proto-session (sorted ordinary hits) its annotations
// from the closing bucket snapshot, in deterministic order. It returns new slices.
func appendSnapshotAnnotations(batch [][]*hits.Hit, snapshot map[hits.ClientID][]*hits.Hit) [][]*hits.Hit {
	if len(snapshot) == 0 {
		return batch
	}
	withAnnotations := make([][]*hits.Hit, len(batch))
	for i, protoSession := range batch {
		withAnnotations[i] = protoSession
		_, annotations := partitionAnnotations(snapshot[GetIsolatedClientID(protoSession[0])])
		if len(annotations) == 0 {
			continue
		}
		combined := make([]*hits.Hit, 0, len(protoSession)+len(annotations))
		withAnnotations[i] = append(append(combined, protoSession...), annotations...)
	}
	return withAnnotations
}
