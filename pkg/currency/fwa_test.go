package currency

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type downloaderFunc func(context.Context) (*Snapshot, error)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newMockClient(fn roundTripFunc) *http.Client {
	return &http.Client{Transport: fn}
}

func httpJSON(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Body:       io.NopCloser(bytes.NewBufferString(body)),
		Header:     make(http.Header),
	}
}

func (f downloaderFunc) Download(ctx context.Context) (*Snapshot, error) {
	return f(ctx)
}

func TestFWAConverter_LoadsLatestSnapshotFromStore(t *testing.T) {
	// given
	dir := t.TempDir()
	store := NewFileStore(dir)
	require.NoError(t, store.Append(&Snapshot{
		CreatedAt: time.Date(2026, 3, 20, 9, 0, 0, 0, time.UTC),
		Rates: map[string]map[string]float64{
			"usd": {"eur": 0.9},
		},
	}))
	require.NoError(t, store.Append(&Snapshot{
		CreatedAt: time.Date(2026, 3, 21, 9, 0, 0, 0, time.UTC),
		Rates: map[string]map[string]float64{
			"usd": {"eur": 0.95},
		},
	}))

	// when
	converter, err := NewFWAConverter(nil, WithStore(store), WithInterval(IntervalNever))

	// then
	require.NoError(t, err)
	assert.True(t, converter.HasSnapshot())
	value, err := converter.Convert("USD", "EUR", 10)
	require.NoError(t, err)
	assert.Equal(t, 9.5, value)
}

func TestFWAConverter_ConvertReturnsUnavailableWithoutSnapshot(t *testing.T) {
	// given
	converter, err := NewFWAConverter(nil, WithStore(NewFileStore(t.TempDir())), WithInterval(IntervalNever))
	require.NoError(t, err)

	// when
	_, err = converter.Convert("USD", "EUR", 10)

	// then
	assert.ErrorIs(t, err, ErrUnavailable)
	assert.False(t, converter.HasSnapshot())
}

func TestFWAConverter_Convert(t *testing.T) {
	testCases := []struct {
		name        string
		base        string
		quote       string
		expected    float64
		expectedErr error
	}{
		{name: "direct rate", base: "EUR", quote: "USD", expected: 11},
		{name: "direct rate wins over the reverse one", base: "USD", quote: "EUR", expected: 8},
		{name: "reverse rate without a table for the base", base: "PLN", quote: "USD", expected: 2.5},
		{name: "reverse rate when the base table lacks the quote", base: "EUR", quote: "GBP", expected: 20},
		{name: "code is normalized for the reverse rate", base: " pln ", quote: "usd", expected: 2.5},
		{name: "unknown currency", base: "XXX", quote: "USD", expectedErr: ErrUnavailable},
		{name: "zero reverse rate", base: "BAD", quote: "USD", expectedErr: ErrUnavailable},
		{name: "zero direct rate", base: "GBP", quote: "ZERO", expectedErr: ErrUnavailable},
		{name: "negative direct rate", base: "GBP", quote: "NEG", expectedErr: ErrUnavailable},
		{name: "no table for either currency", base: "PLN", quote: "SEK", expectedErr: ErrUnavailable},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// given
			store := NewFileStore(t.TempDir())
			require.NoError(t, store.Append(&Snapshot{
				Rates: map[string]map[string]float64{
					"usd": {"eur": 0.8, "pln": 4, "sek": 10, "bad": 0},
					"eur": {"usd": 1.1},
					"gbp": {"eur": 0.5, "zero": 0, "neg": -1.1},
				},
			}))
			converter, err := NewFWAConverter(nil, WithStore(store), WithInterval(IntervalNever))
			require.NoError(t, err)

			// when
			value, err := converter.Convert(tc.base, tc.quote, 10)

			// then
			assert.ErrorIs(t, err, tc.expectedErr)
			assert.InDelta(t, tc.expected, value, 1e-9)
		})
	}
}

func TestFWAConverter_RunRefreshesAndPersistsSnapshot(t *testing.T) {
	// given
	dir := t.TempDir()
	refreshDone := make(chan struct{}, 1)
	converter, err := NewFWAConverter(
		nil,
		WithStore(NewFileStore(dir)),
		WithInterval(10*time.Millisecond),
		WithDownloader(downloaderFunc(func(context.Context) (*Snapshot, error) {
			select {
			case refreshDone <- struct{}{}:
			default:
			}
			return &Snapshot{
				CreatedAt: time.Date(2026, 3, 22, 8, 0, 0, 0, time.UTC),
				Rates: map[string]map[string]float64{
					"usd": {"eur": 0.91},
				},
			}, nil
		})),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// when
	converter.Run(ctx)

	select {
	case <-refreshDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected refresh to run")
	}

	// then
	assert.Eventually(t, func() bool {
		value, convErr := converter.Convert("USD", "EUR", 10)
		return convErr == nil && value == 9.1
	}, time.Second, 10*time.Millisecond)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.NotEmpty(t, entries)
}

func TestFWAConverter_RunRefreshesImmediatelyWithoutSnapshot(t *testing.T) {
	// given
	refreshDone := make(chan struct{}, 1)
	converter, err := NewFWAConverter(
		nil,
		WithStore(NewFileStore(t.TempDir())),
		WithInterval(time.Hour),
		WithDownloader(downloaderFunc(func(context.Context) (*Snapshot, error) {
			select {
			case refreshDone <- struct{}{}:
			default:
			}
			return &Snapshot{
				CreatedAt: time.Date(2026, 3, 23, 8, 0, 0, 0, time.UTC),
				Rates: map[string]map[string]float64{
					"usd": {"eur": 0.92},
				},
			}, nil
		})),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// when
	converter.Run(ctx)

	// then
	select {
	case <-refreshDone:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("expected immediate refresh on startup")
	}

	assert.Eventually(t, func() bool {
		value, convErr := converter.Convert("USD", "EUR", 10)
		return convErr == nil && assert.InDelta(t, 9.2, value, 0.0001)
	}, time.Second, 10*time.Millisecond)
}

func TestFWAConverter_RunSkipsDownloadWhenSnapshotIsFresh(t *testing.T) {
	// given
	store := NewFileStore(t.TempDir())
	require.NoError(t, store.Append(&Snapshot{
		CreatedAt: time.Now().UTC().Add(-30 * time.Second),
		Rates: map[string]map[string]float64{
			"usd": {"eur": 0.94},
		},
	}))

	downloadCalled := make(chan struct{}, 1)
	converter, err := NewFWAConverter(
		nil,
		WithStore(store),
		WithInterval(time.Hour),
		WithDownloader(downloaderFunc(func(context.Context) (*Snapshot, error) {
			select {
			case downloadCalled <- struct{}{}:
			default:
			}
			return &Snapshot{
				CreatedAt: time.Now().UTC(),
				Rates: map[string]map[string]float64{
					"usd": {"eur": 0.5},
				},
			}, nil
		})),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// when
	converter.Run(ctx)

	// then
	select {
	case <-downloadCalled:
		t.Fatal("expected fresh local snapshot to skip download")
	case <-time.After(150 * time.Millisecond):
	}

	value, convErr := converter.Convert("USD", "EUR", 10)
	require.NoError(t, convErr)
	assert.InDelta(t, 9.4, value, 0.0001)
}

func TestFWAConverter_RefreshFailureKeepsExistingSnapshot(t *testing.T) {
	// given
	dir := t.TempDir()
	store := NewFileStore(dir)
	require.NoError(t, store.Append(&Snapshot{
		CreatedAt: time.Date(2026, 3, 20, 9, 0, 0, 0, time.UTC),
		Rates: map[string]map[string]float64{
			"usd": {"eur": 0.8},
		},
	}))

	converter, err := NewFWAConverter(
		nil,
		WithStore(store),
		WithInterval(10*time.Millisecond),
		WithDownloader(downloaderFunc(func(context.Context) (*Snapshot, error) {
			return nil, errors.New("boom")
		})),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// when
	converter.Run(ctx)

	// then
	assert.Eventually(t, func() bool {
		value, convErr := converter.Convert("USD", "EUR", 10)
		return convErr == nil && value == 8
	}, 300*time.Millisecond, 10*time.Millisecond)
}

func TestFileStoreLatestSkipsInvalidNewestSnapshot(t *testing.T) {
	// given
	dir := t.TempDir()
	store := NewFileStore(dir)
	require.NoError(t, store.Append(&Snapshot{
		CreatedAt: time.Date(2026, 3, 20, 9, 0, 0, 0, time.UTC),
		Rates: map[string]map[string]float64{
			"usd": {"eur": 0.8},
		},
	}))
	invalidPath := filepath.Join(dir, "rates-99999999T999999.000000000Z.json")
	require.NoError(t, os.WriteFile(invalidPath, []byte(`{"created_at":"2026-03-22T09:00:00Z","rates":{}}`), 0o600))

	// when
	snapshot, err := store.Latest()

	// then
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	assert.Equal(t, time.Date(2026, 3, 20, 9, 0, 0, 0, time.UTC), snapshot.CreatedAt)
}

func TestAPIDownloader_Download_ArrayDriven(t *testing.T) {
	// given
	jsURL := func(base string) string {
		return jsDelivrBase + "/" + base + ".json"
	}
	cfURL := func(base string) string {
		return cloudflareBase + "/" + base + ".json"
	}

	tests := []struct {
		name      string
		bases     []string
		responses map[string]struct {
			status int
			body   string
		}
		errors      map[string]error
		expectRates map[string]map[string]float64
		expectErr   bool
	}{
		{
			name:  "downloads all requested bases",
			bases: []string{"USD", "EUR"},
			responses: map[string]struct {
				status int
				body   string
			}{
				jsURL("usd"): {status: 200, body: `{"usd":{"eur":0.9}}`},
				jsURL("eur"): {status: 200, body: `{"eur":{"usd":1.1}}`},
			},
			expectRates: map[string]map[string]float64{
				"usd": {"eur": 0.9},
				"eur": {"usd": 1.1},
			},
		},
		{
			name:  "falls back to secondary endpoint",
			bases: []string{"USD"},
			responses: map[string]struct {
				status int
				body   string
			}{
				jsURL("usd"): {status: 500, body: ""},
				cfURL("usd"): {status: 200, body: `{"usd":{"gbp":0.8}}`},
			},
			expectRates: map[string]map[string]float64{
				"usd": {"gbp": 0.8},
			},
		},
		{
			name:  "returns error when every endpoint fails",
			bases: []string{"USD"},
			responses: map[string]struct {
				status int
				body   string
			}{
				jsURL("usd"): {status: 500, body: ""},
				cfURL("usd"): {status: 500, body: ""},
			},
			expectErr: true,
		},
		{
			name:  "returns error on malformed payload",
			bases: []string{"USD"},
			responses: map[string]struct {
				status int
				body   string
			}{
				jsURL("usd"): {status: 200, body: `{"usd":{"eur":"bad"}}`},
			},
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// when
			downloader := &apiDownloader{
				httpClient: newMockClient(func(r *http.Request) (*http.Response, error) {
					if err := tt.errors[r.URL.String()]; err != nil {
						return nil, err
					}
					if response, ok := tt.responses[r.URL.String()]; ok {
						return httpJSON(response.status, response.body), nil
					}
					return httpJSON(404, ""), nil
				}),
				bases: tt.bases,
			}

			snapshot, err := downloader.Download(context.Background())

			// then
			if tt.expectErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectRates, snapshot.Rates)
		})
	}
}

func TestAPIDownloader_FetchRates_TriesEndpointsInOrder(t *testing.T) {
	// given
	var requested []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requested = append(requested, r.Header.Get("X-Original-URL"))
		if strings.HasPrefix(r.Header.Get("X-Original-URL"), cloudflareBase) {
			_, _ = w.Write([]byte(`{"date":"2026-10-30","eur":{"usd":1.12}}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	downloader := &apiDownloader{
		httpClient: newMockClient(func(r *http.Request) (*http.Response, error) {
			r = r.Clone(r.Context())
			r.Header.Set("X-Original-URL", r.URL.String())
			r.URL.Scheme = serverURL.Scheme
			r.URL.Host = serverURL.Host
			return http.DefaultTransport.RoundTrip(r)
		}),
		bases: []string{"EUR"},
	}

	// when
	rates, err := downloader.fetchRates(context.Background(), "eur")

	// then
	require.NoError(t, err)
	assert.Equal(t, map[string]float64{"usd": 1.12}, rates)
	assert.Equal(t, []string{
		"https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@latest/v1/currencies/eur.json",
		"https://latest.currency-api.pages.dev/v1/currencies/eur.json",
	}, requested)
}

func TestAPIDownloader_FetchRates_TriesExtraSourcesAfterMirrors(t *testing.T) {
	// given
	var requested []string
	converter, err := NewFWAConverter(
		[]string{"USD"},
		WithStore(NewFileStore(t.TempDir())),
		WithExtraSourceURLs([]string{
			" https://extra-one.example/v1/currencies/ ",
			"",
			"https://extra-two.example/v1/currencies",
		}),
	)
	require.NoError(t, err)
	fwa, ok := converter.(*FWAConverter)
	require.True(t, ok)
	downloader, ok := fwa.downloader.(*apiDownloader)
	require.True(t, ok)
	downloader.httpClient = newMockClient(func(r *http.Request) (*http.Response, error) {
		requested = append(requested, r.URL.String())
		if r.URL.String() == "https://extra-two.example/v1/currencies/usd.json" {
			return httpJSON(200, `{"usd":{"eur":0.9}}`), nil
		}
		return httpJSON(503, ""), nil
	})

	// when
	snapshot, err := downloader.Download(context.Background())

	// then
	require.NoError(t, err)
	assert.Equal(t, map[string]map[string]float64{"usd": {"eur": 0.9}}, snapshot.Rates)
	assert.Equal(t, []string{
		jsDelivrBase + "/usd.json",
		cloudflareBase + "/usd.json",
		"https://extra-one.example/v1/currencies/usd.json",
		"https://extra-two.example/v1/currencies/usd.json",
	}, requested)
}
