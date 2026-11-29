package protosessions

import (
	"sort"
	"testing"

	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/stretchr/testify/assert"
)

func stampedHit(id, sessionStamp, userIDStamp string, annotation bool) *hits.Hit {
	h := hits.New()
	h.ID = id
	h.Annotation = annotation
	userID := "user-" + id
	h.UserID = &userID
	SetIsolatedSessionStamp(h, sessionStamp)
	SetIsolatedUserIDStamp(h, userIDStamp)
	return h
}

func removedIdentifiers(requests []*RemoveAllHitRelatedMetadataRequest) []string {
	out := make([]string, 0, len(requests))
	for _, request := range requests {
		out = append(out, request.IdentifierType+":"+request.ExtractIdentifier(request.Hit))
	}
	sort.Strings(out)
	return out
}

func TestIdentifierCleanupSkipsAnnotations(t *testing.T) {
	settings := &properties.Settings{SessionJoinBySessionStamp: true, SessionJoinByUserID: true}
	testCases := []struct {
		name     string
		hits     []*hits.Hit
		expected []string
	}{
		{
			name:     "only annotations",
			hits:     []*hits.Hit{stampedHit("n1", "s-note", "u-note", true)},
			expected: []string{},
		},
		{
			name: "mixed hits",
			hits: []*hits.Hit{
				stampedHit("h1", "s-1", "u-1", false),
				stampedHit("n1", "s-note", "u-note", true),
			},
			expected: []string{"session_stamp:s-1", "user_id:u-1"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// when
			requests := GetRemoveHitRelatedMetadataRequests(tc.hits, settings)

			// then: only the ordinary hits' identifiers are removed
			assert.Equal(t, tc.expected, removedIdentifiers(requests))
		})
	}
}
