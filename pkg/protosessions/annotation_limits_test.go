package protosessions

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAnnotationLimits(t *testing.T) {
	const kib, mib = 1024, 1024 * 1024
	cases := []struct {
		ordinaryHits uint64
		wantCount    int
		wantBytes    int
	}{
		{ordinaryHits: 0, wantCount: 64, wantBytes: 512 * kib},
		{ordinaryHits: 16, wantCount: 64, wantBytes: 512 * kib},
		{ordinaryHits: 17, wantCount: 68, wantBytes: 544 * kib},
		{ordinaryHits: 100, wantCount: 400, wantBytes: 3200 * kib},
		{ordinaryHits: 128, wantCount: 512, wantBytes: 4 * mib},
		{ordinaryHits: 256, wantCount: 1024, wantBytes: 4 * mib},
		{ordinaryHits: 10000, wantCount: 1024, wantBytes: 4 * mib},
	}
	for _, tc := range cases {
		// given
		hits := tc.ordinaryHits

		// when
		count, bytes := AnnotationLimits(hits)

		// then
		assert.Equal(t, tc.wantCount, count, "count for %d ordinary hits", hits)
		assert.Equal(t, tc.wantBytes, bytes, "bytes for %d ordinary hits", hits)
	}
}
