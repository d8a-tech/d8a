package protosessions

import (
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	annotationsAttachedCounter     metric.Int64Counter
	annotationsAttachedLateCounter metric.Int64Counter
	annotationsDroppedCounter      metric.Int64Counter
)

func init() {
	meter := otel.GetMeterProvider().Meter("protosessions")
	annotationsAttachedCounter, _ = meter.Int64Counter(
		"protosessions.annotations.attached",
		metric.WithDescription("Annotation hits attached to an open proto-session"),
	)
	annotationsAttachedLateCounter, _ = meter.Int64Counter(
		"protosessions.annotations.attached_late",
		metric.WithDescription("Attached annotation hits that had waited for their proto-session to open"),
	)
	annotationsDroppedCounter, _ = meter.Int64Counter(
		"protosessions.annotations.dropped",
		metric.WithDescription("Annotation hits dropped: no open proto-session in time, ambiguous owner or limits"),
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
		return annotationBefore(annotations[i], annotations[j])
	})
	return ordinary, annotations
}

// annotationBefore orders annotations by time, then ID.
func annotationBefore(a, b *hits.Hit) bool {
	ta, tb := a.MustParsedRequest().ServerReceivedTime, b.MustParsedRequest().ServerReceivedTime
	if !ta.Equal(tb) {
		return ta.Before(tb)
	}
	return a.ID < b.ID
}

// annotationAppends are the requests that attach annotations in one HandleBatch.
type annotationAppends struct {
	requests []*AppendHitsToProtoSessionRequest
	entries  [][]*annotationEntry // of each request's Annotations
	refused  []*annotationEntry   // dropped whatever storage answers: no property, ambiguous owner or expired
	now      time.Time            // the time annotations expire at in this batch
}

// buildAnnotationAppends resolves the proto-sessions annotations belong to and builds the append
// requests that attach them, to be sent in the same HandleBatch as the batch's ordinary hits. They
// take none of the ordinary steps: no identifier registration, eviction, outdated-hit cleanup,
// closing bucket mark or timing wheel update, so they can't create, extend or merge sessions.
//
// With ordinary hits (accepted, sorted by time, and their append requests), the annotations that
// wait for their proto-session are tried again: only ordinary hits open proto-sessions. They keep
// waiting, also when they expired, until settleAnnotations, so a batch that fails before that
// changes neither them nor the metrics.
func (o *Orchestrator) buildAnnotationAppends(
	ctx context.Context,
	annotations, ordinary []*hits.Hit,
	ordinaryAppends []*AppendHitsToProtoSessionRequest,
) (*annotationAppends, ProtosessionError) {
	// The timing wheel only moves at the end of a batch, so after a quiet period its time is too old.
	// In a batch that spans a long time, this can expire an annotation somewhat early.
	now := o.timingWheel.CurrentTime()
	if len(ordinary) > 0 {
		if newest := ordinary[len(ordinary)-1].MustParsedRequest().ServerReceivedTime; newest.After(now) {
			now = newest
		}
	}
	appends := &annotationAppends{now: now}
	entries := o.annotationsToAttach(annotations, len(ordinaryAppends) > 0, appends)
	resolved, err := o.resolveAnnotationOwners(ctx, entries, appends)
	if err != nil {
		return nil, err
	}
	if len(o.pendingAnnotations.entries) > 0 {
		opened := make(map[hits.ClientID]bool, len(ordinaryAppends))
		for _, request := range ordinaryAppends {
			opened[request.ProtoSessionID] = true
		}
		// A waiting annotation's proto-session can only have been opened by this batch. Sending the
		// others would encode them again with every batch, for nothing.
		resolved = slices.DeleteFunc(resolved, func(entry *annotationEntry) bool {
			return o.pendingAnnotations.has(entry) && !entry.lookupFailed && !opened[GetIsolatedClientID(entry.hit)]
		})
	}
	o.buildAttachRequests(resolved, appends)
	return appends, nil
}

// annotationsToAttach returns a batch's own annotations and optionally the waiting ones, in order.
// It refuses the waiting ones that expired. A batch's own annotation that already waits is left
// out, expired or not: the waiting one decides what becomes of it.
func (o *Orchestrator) annotationsToAttach(
	annotations []*hits.Hit,
	withWaiting bool,
	appends *annotationAppends,
) []*annotationEntry {
	entries := make([]*annotationEntry, 0, len(annotations)+len(o.pendingAnnotations.entries))
	for _, annotation := range annotations {
		if entry := newAnnotationEntry(annotation); !o.pendingAnnotations.has(entry) {
			entries = append(entries, entry)
		}
	}
	own := len(entries)
	for _, entry := range o.pendingAnnotations.entries {
		switch {
		case entry.expired(appends.now):
			appends.refused = append(appends.refused, entry)
		case withWaiting:
			entries = append(entries, entry)
		}
	}
	if len(entries) > own {
		sort.SliceStable(entries, func(i, j int) bool { return annotationBefore(entries[i].hit, entries[j].hit) })
	}
	return entries
}

// settleAnnotations records, after a committed HandleBatch, what became of each annotation: it is
// attached, waits for its proto-session, or is dropped.
func (o *Orchestrator) settleAnnotations(
	ctx context.Context,
	appends *annotationAppends,
	responses []*AppendHitsToProtoSessionResponse,
) {
	attached, late, dropped := int64(0), int64(0), int64(0)
	// First, so that expired annotations make room for new ones.
	for _, entry := range appends.refused {
		dropped++
		o.pendingAnnotations.remove(entry)
	}
	for i, response := range responses {
		for j, entry := range appends.entries[i] {
			waited := o.pendingAnnotations.has(entry)
			entry.lookupFailed = false
			switch {
			case response.Attached[j]:
				attached++
				if waited {
					late++
				}
				o.pendingAnnotations.remove(entry)
			case response.ProtoSessionMissing && o.pendingAnnotations.add(entry, appends.now):
			default:
				dropped++
				o.pendingAnnotations.remove(entry)
			}
		}
	}
	annotationsAttachedCounter.Add(ctx, attached)
	annotationsAttachedLateCounter.Add(ctx, late)
	annotationsDroppedCounter.Add(ctx, dropped)
}

// annotationLookup is an annotation with the positions of its identifiers' lookups.
type annotationLookup struct {
	entry    *annotationEntry
	settings *properties.Settings
	lookups  []int
}

// resolveAnnotationOwners finds, read-only, the proto-session each annotation belongs to, with
// the same isolation as ordinary hits. When session stamps or user IDs join sessions, a
// registered owner of the annotation's identifiers wins; owners that disagree make it ambiguous.
//
// A failed lookup makes the batch fail, to be retried, only for the batch's own annotations. A
// waiting one keeps waiting instead: it must not hold up the ordinary hits of other sessions.
func (o *Orchestrator) resolveAnnotationOwners(
	ctx context.Context,
	entries []*annotationEntry,
	appends *annotationAppends,
) ([]*annotationEntry, ProtosessionError) {
	candidates, requests, err := o.annotationLookups(entries, appends)
	if err != nil {
		return nil, err
	}
	var owners []*IdentifierConflictResponse
	if len(requests) > 0 {
		owners = o.backend.GetIdentifierConflicts(ctx, requests)
	}
	resolved := make([]*annotationEntry, 0, len(candidates))
	for _, c := range candidates {
		owner, ambiguous, lookupErr := registeredOwner(owners, c.lookups)
		switch {
		case lookupErr != nil && !o.keepWaiting(c.entry, lookupErr):
			return nil, NewErrorCausingTaskRetry(lookupErr)
		case lookupErr != nil:
			continue
		case ambiguous:
			appends.refused = append(appends.refused, c.entry)
			continue
		case owner != "":
			c.entry.hit.AuthoritativeClientID = owner
		}
		guard := o.identifierIsolationGuardFactory.New(c.settings)
		SetIsolatedClientID(c.entry.hit, guard.IsolatedClientID(c.entry.hit))
		resolved = append(resolved, c.entry)
	}
	return resolved, nil
}

// annotationLookups builds the read-only lookups of the annotations' identifiers.
func (o *Orchestrator) annotationLookups(
	entries []*annotationEntry,
	appends *annotationAppends,
) ([]annotationLookup, []*IdentifierConflictRequest, ProtosessionError) {
	candidates := make([]annotationLookup, 0, len(entries))
	var requests []*IdentifierConflictRequest
	for _, entry := range entries {
		annotation := entry.hit
		annotation.AuthoritativeClientID = entry.clientID
		settings, err := o.settingsRegistry.GetByPropertyID(annotation.PropertyID)
		if err != nil {
			var notFoundError *properties.NotFoundError
			if errors.As(err, &notFoundError) {
				appends.refused = append(appends.refused, entry)
				continue
			}
			if o.keepWaiting(entry, err) {
				continue
			}
			return nil, nil, NewErrorCausingTaskRetry(err)
		}
		guard := o.identifierIsolationGuardFactory.New(settings)
		if settings.SessionJoinBySessionStamp {
			SetIsolatedSessionStamp(annotation, guard.IsolatedSessionStamp(annotation))
		}
		if settings.SessionJoinByUserID && annotation.UserID != nil {
			SetIsolatedUserIDStamp(annotation, guard.IsolatedUserID(annotation))
		}
		c := annotationLookup{entry: entry, settings: settings}
		for _, request := range GetConflictCheckRequests(annotation, settings) {
			request.ReadOnly = true
			c.lookups = append(c.lookups, len(requests))
			requests = append(requests, request)
		}
		candidates = append(candidates, c)
	}
	return candidates, requests, nil
}

// keepWaiting tells if an annotation whose lookup failed is a waiting one, which stays so. Only the
// first of consecutive failures is logged: many annotations can wait, and each batch retries them.
func (o *Orchestrator) keepWaiting(entry *annotationEntry, err error) bool {
	if !o.pendingAnnotations.has(entry) {
		return false
	}
	if !entry.lookupFailed {
		logrus.WithError(err).Warnf("could not look up the session of waiting annotation %s", entry.hit.ID)
	}
	entry.lookupFailed = true
	return true
}

// registeredOwner returns the owner registered for an annotation's identifiers, if any.
func registeredOwner(
	responses []*IdentifierConflictResponse,
	lookups []int,
) (owner hits.ClientID, ambiguous bool, err error) {
	for _, index := range lookups {
		response := responses[index]
		if response.Err != nil {
			return "", false, response.Err
		}
		if response.Owner == "" {
			continue
		}
		if owner != "" && owner != response.Owner {
			ambiguous = true
		}
		owner = response.Owner
	}
	return owner, ambiguous, nil
}

// buildAttachRequests groups resolved annotations per proto-session, in first-seen order. Each
// must find its proto-session open after the later of the current bucket and its own event
// bucket: an annotation can't belong to a session whose inactivity deadline passed before it.
func (o *Orchestrator) buildAttachRequests(resolved []*annotationEntry, appends *annotationAppends) {
	nowBucket := o.timingWheel.BucketNumber(o.timingWheel.CurrentTime())
	index := make(map[hits.ClientID]int)
	for _, entry := range resolved {
		id := GetIsolatedClientID(entry.hit)
		i, ok := index[id]
		if !ok {
			i = len(appends.requests)
			index[id] = i
			appends.requests = append(appends.requests, &AppendHitsToProtoSessionRequest{ProtoSessionID: id})
			appends.entries = append(appends.entries, nil)
		}
		appends.requests[i].Annotations = append(appends.requests[i].Annotations, &AnnotationToAttach{
			Hit:                    entry.hit,
			RequireOpenAfterBucket: max(nowBucket, o.timingWheel.BucketNumber(entry.receivedAt)),
		})
		appends.entries[i] = append(appends.entries[i], entry)
	}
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
