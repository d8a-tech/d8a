package ga4

import (
	"bytes"
	"github.com/d8a-tech/d8a/pkg/encoding"
	"iter"
	"net/url"
	"strings"
	"testing"

	"github.com/d8a-tech/d8a/pkg/currency"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func TestHits(t *testing.T) {
	// given
	testCases := []struct {
		name           string
		queryParams    url.Values
		body           string
		expectedHits   int
		expectedParams []map[string]string // slice of param maps, one per hit
	}{
		{
			name: "only_query_params",
			queryParams: url.Values{
				"v":   []string{"2"},
				"tid": []string{"G-2VEWJC5YPE"},
				"cid": []string{"1369988567.1756151735"},
				"_p":  []string{"1758117262938"},
				"en":  []string{"page_view"},
			},
			body:         "",
			expectedHits: 1,
			expectedParams: []map[string]string{
				{
					"v":   "2",
					"tid": "G-2VEWJC5YPE",
					"cid": "1369988567.1756151735",
					"_p":  "1758117262938",
					"en":  "page_view",
				},
			},
		},
		{
			name: "query_params_plus_one_line",
			queryParams: url.Values{
				"v":   []string{"2"},
				"tid": []string{"G-2VEWJC5YPE"},
				"cid": []string{"1369988567.1756151735"},
				"_p":  []string{"1758117262938"},
			},
			body:         "en=page_view&_et=3674",
			expectedHits: 1,
			expectedParams: []map[string]string{
				{
					"v":   "2",
					"tid": "G-2VEWJC5YPE",
					"cid": "1369988567.1756151735",
					"_p":  "1758117262938",
					"en":  "page_view",
					"_et": "3674",
				},
			},
		},
		{
			name:         "only_body_line_with_json_param",
			queryParams:  url.Values{},
			body:         "v=2&tid=G-2VEWJC5YPE&cid=1369988567.1756151735&en=ext_event&_xj=%7B%22a%22%3A%5B1%2C2%5D%7D",
			expectedHits: 1,
			expectedParams: []map[string]string{
				{
					"tid": "G-2VEWJC5YPE",
					"cid": "1369988567.1756151735",
					"en":  "ext_event",
					"_xj": `{"a":[1,2]}`,
				},
			},
		},
		{
			name: "query_params_plus_two_lines_with_override",
			queryParams: url.Values{
				"v":   []string{"2"},
				"tid": []string{"G-2VEWJC5YPE"},
				"cid": []string{"1369988567.1756151735"},
				"_p":  []string{"1758117262938"},
				"en":  []string{"page_view"},
			},
			body:         "en=page_view&_et=3674\nen=click&_et=799&dt=Test%20Page",
			expectedHits: 2,
			expectedParams: []map[string]string{
				{
					"v":   "2",
					"tid": "G-2VEWJC5YPE",
					"cid": "1369988567.1756151735",
					"_p":  "1758117262938",
					"en":  "page_view",
					"_et": "3674",
				},
				{
					"v":   "2",
					"tid": "G-2VEWJC5YPE",
					"cid": "1369988567.1756151735",
					"_p":  "1758117262938",
					"en":  "click",
					"_et": "799",
					"dt":  "Test Page",
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			ga4Protocol := NewGA4Protocol(
				currency.NewDummyConverter(1),
				properties.NewTestSettingRegistry())
			request := &hits.ParsedRequest{
				QueryParams: tc.queryParams,
				Headers:     map[string][]string{},
				Host:        "example.com",
				Path:        "/g/collect",
				Method:      "POST",
				Body:        []byte(tc.body),
			}

			// when
			hits, err := collectHits(ga4Protocol.Hits(&fasthttp.RequestCtx{}, request))

			// then
			require.NoError(t, err)
			assert.Len(t, hits, tc.expectedHits)

			// Check parameters for each hit
			for i, expectedParams := range tc.expectedParams {
				hit := hits[i]
				for param, expectedValue := range expectedParams {
					actualValue := hit.MustParsedRequest().QueryParams.Get(param)
					assert.Equal(t, expectedValue, actualValue, "Hit %d: Parameter %s should match", i, param)
				}
			}
		})
	}
}

func ga4BatchBody(lines int) string {
	parts := make([]string, 0, lines)
	for i := 0; i < lines; i++ {
		parts = append(parts, "en=page_view&_et=3674&dl=https%3A%2F%2Fexample.com%2Fpage")
	}
	return strings.Join(parts, "\n")
}

func TestHitsBatchBodyIsEmptyAndTaskSizeIsLinear(t *testing.T) {
	// given
	proto := NewGA4Protocol(currency.NewDummyConverter(1), properties.NewTestSettingRegistry())
	sizeFor := func(lines int) int {
		request := &hits.ParsedRequest{
			QueryParams: url.Values{
				"v": []string{"2"}, "tid": []string{"G-2VEWJC5YPE"}, "cid": []string{"1369988567.1756151735"},
			},
			Headers: map[string][]string{},
			Host:    "example.com",
			Path:    "/g/collect",
			Method:  "POST",
			Body:    []byte(ga4BatchBody(lines)),
		}

		// when
		result, err := collectHits(proto.Hits(&fasthttp.RequestCtx{}, request))

		// then
		require.NoError(t, err)
		require.Len(t, result, lines)
		for _, hit := range result {
			require.NotNil(t, hit.Request.Body)
			assert.Empty(t, hit.Request.Body)
		}
		var buf bytes.Buffer
		n, err := encoding.CBOREncoder(&buf, result)
		require.NoError(t, err)
		return n
	}

	// when
	size10, size20, size40 := sizeFor(10), sizeFor(20), sizeFor(40)

	// then: doubling the lines roughly doubles the size (quadratic growth would give ~4x)
	assert.InDelta(t, 2.0, float64(size40)/float64(size20), 0.2)
	assert.InDelta(t, 2.0, float64(size20)/float64(size10), 0.2)
}

func collectHits(seq iter.Seq2[*hits.Hit, error]) ([]*hits.Hit, error) {
	var out []*hits.Hit
	for hit, err := range seq {
		if err != nil {
			return nil, err
		}
		out = append(out, hit)
	}
	return out, nil
}

func TestHitsAreBuiltLazily(t *testing.T) {
	// given
	proto := NewGA4Protocol(currency.NewDummyConverter(1), properties.NewTestSettingRegistry())
	// the third line is invalid: building it would fail
	body := "en=a\nen=b\n\n%zz=1\nen=d"
	request := &hits.ParsedRequest{
		QueryParams: url.Values{"v": []string{"2"}, "tid": []string{"G-2VEWJC5YPE"}, "cid": []string{"1"}},
		Headers:     map[string][]string{},
		Body:        []byte(body),
	}

	// when
	n := 0
	for hit, err := range proto.Hits(&fasthttp.RequestCtx{}, request) {
		require.NoError(t, err)
		require.NotNil(t, hit)
		n++
		if n == 2 {
			break
		}
	}

	// then
	assert.Equal(t, 2, n)

	// when consumed fully, the invalid line is an error and the sequence stops
	_, err := collectHits(proto.Hits(&fasthttp.RequestCtx{}, request))
	assert.Error(t, err)
}
