package protosessions_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Annotations processed before the first ordinary hit of their proto-session: two receivers flush
// independently, so a signal can overtake the page view it was sent after.

var errInjected = errors.New("injected failure")

// faults fails backend calls and settings lookups on demand.
type faults struct {
	protosessions.BatchedIOBackend
	properties.SettingsRegistry
	failBatches   bool
	failOwnersOf  string // hit ID
	failProperty  string
	handleBatches int
}

func (f *faults) wrap(backend protosessions.BatchedIOBackend) protosessions.BatchedIOBackend {
	f.BatchedIOBackend = backend
	return f
}

func (f *faults) HandleBatch(
	ctx context.Context,
	appends []*protosessions.AppendHitsToProtoSessionRequest,
	gets []*protosessions.GetProtoSessionHitsRequest,
	marks []*protosessions.MarkProtoSessionClosingForGivenBucketRequest,
) (
	[]*protosessions.AppendHitsToProtoSessionResponse,
	[]*protosessions.GetProtoSessionHitsResponse,
	[]*protosessions.MarkProtoSessionClosingForGivenBucketResponse,
) {
	f.handleBatches++
	if !f.failBatches {
		return f.BatchedIOBackend.HandleBatch(ctx, appends, gets, marks)
	}
	appendResponses := make([]*protosessions.AppendHitsToProtoSessionResponse, len(appends))
	for i := range appends {
		appendResponses[i] = protosessions.NewAppendHitsToProtoSessionResponse(errInjected)
	}
	return appendResponses,
		make([]*protosessions.GetProtoSessionHitsResponse, len(gets)),
		make([]*protosessions.MarkProtoSessionClosingForGivenBucketResponse, len(marks))
}

func (f *faults) GetIdentifierConflicts(
	ctx context.Context,
	requests []*protosessions.IdentifierConflictRequest,
) []*protosessions.IdentifierConflictResponse {
	responses := f.BatchedIOBackend.GetIdentifierConflicts(ctx, requests)
	for i, request := range requests {
		if request.Hit.ID == f.failOwnersOf {
			responses[i] = protosessions.NewIdentifierConflictResponse(request, errInjected, false, "")
		}
	}
	return responses
}

func (f *faults) GetByPropertyID(propertyID string) (*properties.Settings, error) {
	if propertyID == f.failProperty {
		return nil, errInjected
	}
	return f.SettingsRegistry.GetByPropertyID(propertyID)
}

func newFaultyPipeline(t *testing.T) (*pipeline, *faults) {
	f := &faults{SettingsRegistry: properties.NewTestSettingRegistry()}
	return newPipelineOver(t, f.wrap, f), f
}

type annotationCounts struct{ attached, late, dropped int64 }

var annotationMetrics = sync.OnceValue(func() *sdkmetric.ManualReader {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	return reader
})

// countingAnnotations returns a function that reports the annotations counted since this call.
func countingAnnotations(t testing.TB) func() annotationCounts {
	read := func() (counts annotationCounts) {
		var data metricdata.ResourceMetrics
		require.NoError(t, annotationMetrics().Collect(context.Background(), &data))
		targets := map[string]*int64{
			"protosessions.annotations.attached":      &counts.attached,
			"protosessions.annotations.attached_late": &counts.late,
			"protosessions.annotations.dropped":       &counts.dropped,
		}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if target, ok := targets[m.Name]; ok {
					sum, isSum := m.Data.(metricdata.Sum[int64])
					require.True(t, isSum)
					for _, point := range sum.DataPoints {
						*target += point.Value
					}
				}
			}
		}
		return counts
	}
	before := read()
	return func() annotationCounts {
		now := read()
		return annotationCounts{now.attached - before.attached, now.late - before.late, now.dropped - before.dropped}
	}
}

func TestAnEarlyAnnotationIsAttachedOnceItsSessionOpens(t *testing.T) {
	testCases := []struct {
		name       string
		annotation func() *hits.Hit
	}{
		{name: "same client", annotation: func() *hits.Hit { return annotationAt("a", "note", 0) }},
		{name: "another client with the session's stamp", annotation: func() *hits.Hit {
			note := annotationAt("b", "note", 0)
			note.Request.QueryParams.Set("fss", "stamp-a")
			return note
		}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			counts := countingAnnotations(t)
			p := newPipeline(t)
			identifiersBefore := p.countKeys("identifiers")

			// when: the annotation is processed first
			p.send(tc.annotation())
			identifiersWhileWaiting, storedWhileWaiting := p.countKeys("identifiers"), p.countKeys("annotations.v2")
			p.send(hitAt("a", "a1", 1))

			// then: it waited without leaving anything in storage, and joined the session
			assert.Equal(t, identifiersBefore, identifiersWhileWaiting)
			assert.Equal(t, 0, storedWhileWaiting)
			assert.Equal(t, []string{"a1 | note"}, summary(p.closeUpTo(200, 1)))
			assert.Equal(t, annotationCounts{attached: 1, late: 1}, counts())
		})
	}
}

func TestAnEarlyAnnotationWaitsForThirtySeconds(t *testing.T) {
	testCases := []struct {
		name    string
		others  []int // when ordinary hits of other clients arrive
		opensAt int
		want    string
		counts  annotationCounts
	}{
		{name: "30 s, no traffic", opensAt: 30, want: "a1 | note", counts: annotationCounts{attached: 1, late: 1}},
		{name: "31 s, no traffic", opensAt: 31, want: "a1 | ", counts: annotationCounts{dropped: 1}},
		{
			name: "30 s, other traffic", others: []int{5, 15, 25}, opensAt: 30,
			want: "a1 | note", counts: annotationCounts{attached: 1, late: 1},
		},
		{
			name: "31 s, other traffic does not extend the wait", others: []int{5, 15, 25}, opensAt: 31,
			want: "a1 | ", counts: annotationCounts{dropped: 1},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			counts := countingAnnotations(t)
			p := newPipeline(t)
			p.send(annotationAt("a", "note", 0))
			for i, second := range tc.others {
				p.send(hitAt("other-"+string(rune('0'+i)), "o"+string(rune('0'+i)), second))
			}

			// when
			p.send(hitAt("a", "a1", tc.opensAt))

			// then
			assert.Contains(t, summary(p.closeUpTo(200, 1+len(tc.others))), tc.want)
			assert.Equal(t, tc.counts, counts())
		})
	}
}

func TestAnEarlyAnnotationSurvivesAFailedBatch(t *testing.T) {
	// given
	counts := countingAnnotations(t)
	p, f := newFaultyPipeline(t)
	p.send(annotationAt("a", "note", 0))

	// when: saving the batch that opens the session fails, then its task is retried
	f.failBatches = true
	failed := p.handler(map[string]string{}, &hits.HitProcessingTask{Hits: []*hits.Hit{hitAt("a", "a1", 1)}})
	f.failBatches = false
	p.send(hitAt("a", "a1", 1))

	// then
	require.NotNil(t, failed)
	assert.Equal(t, []string{"a1 | note"}, summary(p.closeUpTo(200, 1)))
	assert.Equal(t, annotationCounts{attached: 1, late: 1}, counts())
}

func TestAFailedBatchDoesNotExpireWaitingAnnotations(t *testing.T) {
	// given
	counts := countingAnnotations(t)
	p, f := newFaultyPipeline(t)
	p.send(annotationAt("a", "note", 0))

	// when: a batch after the annotation's wait can't be saved, and an older hit is processed next
	f.failBatches = true
	failed := p.handler(map[string]string{}, &hits.HitProcessingTask{Hits: []*hits.Hit{hitAt("b", "b1", 31)}})
	f.failBatches = false
	countsAfterFailure := counts()
	p.send(hitAt("a", "a1", 1))

	// then
	require.NotNil(t, failed)
	assert.Equal(t, annotationCounts{}, countsAfterFailure)
	assert.Equal(t, []string{"a1 | note"}, summary(p.closeUpTo(200, 1)))
	assert.Equal(t, annotationCounts{attached: 1, late: 1}, counts())
}

func TestARepeatedAnnotationExpiresWithTheWaitingOne(t *testing.T) {
	// given
	counts := countingAnnotations(t)
	p := newPipeline(t)
	p.send(annotationAt("a", "note", 0))

	// when: its session opens too late, in a batch that repeats it
	p.send(annotationAt("a", "note", 0), hitAt("a", "a1", 31))

	// then
	assert.Equal(t, []string{"a1 | "}, summary(p.closeUpTo(200, 1)))
	assert.Equal(t, annotationCounts{dropped: 1}, counts())
}

func TestExpiredAnnotationsMakeRoomForNewOnes(t *testing.T) {
	// given: as many waiting annotations as there is room for
	const room = 1024
	counts := countingAnnotations(t)
	p := newPipeline(t)
	early := make([]*hits.Hit, room)
	for i := range early {
		early[i] = annotationAt(fmt.Sprintf("ghost-%d", i), fmt.Sprintf("ghost-note-%d", i), 0)
	}
	p.send(early...)

	// when: a new early annotation comes in the batch in which all of them expire
	p.send(hitAt("b", "b1", 31), annotationAt("a", "note", 31))
	p.send(hitAt("a", "a1", 32))

	// then
	assert.Equal(t, []string{"a1 | note", "b1 | "}, summary(p.closeUpTo(200, 2)))
	assert.Equal(t, annotationCounts{attached: 1, late: 1, dropped: room}, counts())
}

// lookupWarnings counts the warnings about failed lookups of waiting annotations.
type lookupWarnings struct{ count atomic.Int64 }

func (*lookupWarnings) Levels() []logrus.Level { return []logrus.Level{logrus.WarnLevel} }

func (w *lookupWarnings) Fire(entry *logrus.Entry) error {
	if strings.HasPrefix(entry.Message, "could not look up the session of waiting annotation") {
		w.count.Add(1)
	}
	return nil
}

func countingLookupWarnings(t *testing.T) *lookupWarnings {
	logger, warnings := logrus.StandardLogger(), &lookupWarnings{}
	hooks := make(logrus.LevelHooks)
	for level, existing := range logger.Hooks {
		hooks[level] = append([]logrus.Hook(nil), existing...)
	}
	hooks.Add(warnings)
	before := logger.ReplaceHooks(hooks)
	t.Cleanup(func() { logger.ReplaceHooks(before) })
	return warnings
}

func TestAWaitingAnnotationWhoseLookupFailsBlocksNoOtherHits(t *testing.T) {
	testCases := []struct {
		name    string
		breakIt func(*faults)
	}{
		{name: "owner lookup", breakIt: func(f *faults) { f.failOwnersOf = "note" }},
		{name: "property settings", breakIt: func(f *faults) { f.failProperty = "broken" }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given: a waiting annotation whose lookup starts to fail
			counts, warnings := countingAnnotations(t), countingLookupWarnings(t)
			p, f := newFaultyPipeline(t)
			p.send(annotationIn("broken", "a", "s", "note", 0))
			tc.breakIt(f)

			// when: other hits arrive, the lookup recovers and the session opens
			p.send(hitIn("fine", "b", "s-b", "b1", 1))
			p.send(hitIn("fine", "c", "s-c", "c1", 2))
			f.failOwnersOf, f.failProperty = "", ""
			p.send(hitIn("broken", "a", "s", "a1", 3))

			// then: every batch succeeded (send requires it) and the annotation joined its session
			assert.Equal(t, []string{"a1 | note", "b1 | ", "c1 | "}, summary(p.closeUpTo(200, 3)))
			assert.Equal(t, annotationCounts{attached: 1, late: 1}, counts())
			assert.Equal(t, int64(1), warnings.count.Load(), "only the first of the two failures is logged")
		})
	}
}

func TestAnAnnotationWhoseLookupFailedWhenItsSessionOpenedJoinsItLater(t *testing.T) {
	// given
	p, f := newFaultyPipeline(t)
	p.send(annotationAt("a", "note", 0))

	// when: the lookup fails in the very batch that opens the session, then recovers
	f.failOwnersOf = "note"
	p.send(hitAt("a", "a1", 1))
	f.failOwnersOf = ""
	p.send(hitAt("b", "b1", 2))

	// then
	assert.Equal(t, []string{"a1 | note", "b1 | "}, summary(p.closeUpTo(200, 2)))
}

func TestARepeatedEarlyAnnotationCountsOnce(t *testing.T) {
	testCases := []struct {
		name    string
		batches func() [][]*hits.Hit
	}{
		{name: "repeated alone, then its session opens", batches: func() [][]*hits.Hit {
			return [][]*hits.Hit{
				{annotationAt("a", "note", 0)}, {annotationAt("a", "note", 0)}, {hitAt("a", "a1", 1)},
			}
		}},
		{name: "repeated in the batch that opens its session", batches: func() [][]*hits.Hit {
			return [][]*hits.Hit{
				{annotationAt("a", "note", 0)}, {annotationAt("a", "note", 0), hitAt("a", "a1", 1)},
			}
		}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			counts := countingAnnotations(t)
			p := newPipeline(t)

			// when
			for _, batch := range tc.batches() {
				p.send(batch...)
			}

			// then
			assert.Equal(t, []string{"a1 | note"}, summary(p.closeUpTo(200, 1)))
			assert.Equal(t, annotationCounts{attached: 1, late: 1}, counts())
		})
	}
}

func TestAWaitingAnnotationIsOnlySentWithItsOwnSession(t *testing.T) {
	// given: annotations of clients that never send an ordinary hit
	p, f := newFaultyPipeline(t)
	p.send(annotationAt("ghost", "note", 0))
	before := f.handleBatches

	// when: the same annotation is repeated alone
	p.send(annotationAt("ghost", "note", 0))

	// then: storage is not asked again
	assert.Equal(t, before, f.handleBatches)
}
