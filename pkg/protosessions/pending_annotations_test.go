package protosessions

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var pendingTestTime = time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

func pendingTestEntry(id string, bodyBytes int) *annotationEntry {
	hit := hits.New()
	hit.ID = id
	hit.Annotation = true
	hit.Request.ServerReceivedTime = pendingTestTime
	hit.Request.Body = make([]byte, bodyBytes)
	return newAnnotationEntry(hit)
}

func TestPendingAnnotationsAcceptOnlyWhatCanStillBeAttached(t *testing.T) {
	testCases := []struct {
		name string
		id   string
		now  time.Time
		want bool
	}{
		{name: "valid", id: "a", now: pendingTestTime, want: true},
		{name: "at the end of the wait", id: "a", now: pendingTestTime.Add(pendingAnnotationWait), want: true},
		{name: "after the wait", id: "a", now: pendingTestTime.Add(pendingAnnotationWait + 1), want: false},
		{name: "no time known yet", id: "a", want: true},
		{name: "no ID", id: "", now: pendingTestTime, want: false},
		{name: "longest ID", id: strings.Repeat("i", MaxAnnotationIDBytes), now: pendingTestTime, want: true},
		{name: "oversized ID", id: strings.Repeat("i", MaxAnnotationIDBytes+1), now: pendingTestTime, want: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			pending := newPendingAnnotations()

			// when
			added := pending.add(pendingTestEntry(tc.id, 0), tc.now)

			// then
			assert.Equal(t, tc.want, added)
			assert.Equal(t, tc.want, len(pending.entries) == 1)
		})
	}
}

func TestPendingAnnotationsAreLimited(t *testing.T) {
	const mib = 1024 * 1024
	testCases := []struct {
		name      string
		bodyBytes int
		want      int
	}{
		{name: "by count", bodyBytes: 0, want: pendingAnnotationsMaxCount},
		{name: "by bytes", bodyBytes: mib, want: pendingAnnotationsMaxBytes/mib - 1}, // each is a bit over 1 MiB
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given: a full buffer
			pending := newPendingAnnotations()
			for i := range tc.want {
				require.True(t, pending.add(pendingTestEntry(fmt.Sprintf("a%d", i), tc.bodyBytes), pendingTestTime))
			}
			bytes := pending.bytes

			// when
			another := pending.add(pendingTestEntry("another", tc.bodyBytes), pendingTestTime)
			repeated := pending.add(pendingTestEntry("a0", tc.bodyBytes), pendingTestTime)

			// then: a new one is refused; one that already waits takes no more room
			assert.False(t, another)
			assert.True(t, repeated)
			assert.Len(t, pending.entries, tc.want)
			assert.Equal(t, bytes, pending.bytes)

			// then: removing one makes room again, and all of it is given back in the end
			pending.remove(pendingTestEntry("a0", 0))
			assert.True(t, pending.add(pendingTestEntry("another", tc.bodyBytes), pendingTestTime))
			assert.Equal(t, int64(tc.want), pending.expire(pendingTestTime.Add(pendingAnnotationWait+1)))
			assert.Equal(t, 0, pending.bytes)
		})
	}
}

func TestARepeatedPendingAnnotationKeepsItsAge(t *testing.T) {
	// given
	pending := newPendingAnnotations()
	require.True(t, pending.add(pendingTestEntry("a", 0), pendingTestTime))

	// when: the same annotation comes again, with a later time
	repeated := pendingTestEntry("a", 0)
	repeated.receivedAt = pendingTestTime.Add(20 * time.Second)
	require.True(t, pending.add(repeated, repeated.receivedAt))

	// then
	assert.Equal(t, int64(1), pending.expire(pendingTestTime.Add(pendingAnnotationWait+1)))
}
