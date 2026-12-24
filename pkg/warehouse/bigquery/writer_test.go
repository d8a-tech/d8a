package bigquery

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"cloud.google.com/go/bigquery"
	"github.com/stretchr/testify/assert"
)

func detailsN(n int) []*bigquery.Error {
	out := make([]*bigquery.Error, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, &bigquery.Error{
			Message:  "no such field: f",
			Reason:   fmt.Sprintf("r%d", i+1),
			Location: fmt.Sprintf("l%d", i+1),
		})
	}
	return out
}

func TestBuildLoadJobError(t *testing.T) {
	generic := errors.New("Error while reading data, error message: JSON table encountered too many errors, " +
		"giving up. Rows: 1; errors: 1. Please look into the errors[] collection for more details.")
	tests := []struct {
		name       string
		cause      error
		details    []*bigquery.Error
		contains   []string
		notContain []string
	}{
		{
			"no details", generic, nil,
			[]string{"job id: job1", "JSON table encountered too many errors"}, []string{"more errors"},
		},
		{
			"one", generic, detailsN(1),
			[]string{"job id: job1", "[1] no such field, reason: r1, location: l1"}, []string{"more errors", "[2]"},
		},
		{"exactly 5", generic, detailsN(5), []string{"[5]"}, []string{"more errors", "[6]"}},
		{"more than 5", generic, detailsN(8), []string{"[5]", "and 3 more errors"}, []string{"[6]"}},
		{"empty fields", generic, []*bigquery.Error{{}}, []string{"[1] no details"}, nil},
		{
			"unknown message withheld", errors.New("boom"),
			[]*bigquery.Error{{Message: "weird SECRET-1", Reason: "invalid", Location: "col"}},
			[]string{"message withheld, reason: invalid, location: col"}, []string{"SECRET-1"},
		},
		{
			"quoted value in known template",
			&bigquery.Error{Message: "Invalid timestamp: 'SECRET-2'", Reason: "invalid"},
			[]*bigquery.Error{{Message: "Invalid timestamp: 'SECRET-3'", Reason: "invalid", Location: "ts"}},
			[]string{"Invalid timestamp, reason: invalid, location: ts"}, []string{"SECRET-2", "SECRET-3"},
		},
		{
			"top-level sentinel, no details",
			&bigquery.Error{Message: "Invalid timestamp: 'SECRET-4'", Reason: "invalid"}, nil,
			[]string{"Invalid timestamp, reason: invalid"}, []string{"SECRET-4"},
		},
		{
			"top-level unknown sentinel, no details", errors.New("bad value 'SECRET-5'"), nil,
			[]string{"job id: job1", "message withheld"}, []string{"SECRET-5"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// when
			err := buildLoadJobError("job1", tc.cause, tc.details)

			// then
			for _, c := range tc.contains {
				assert.Contains(t, err.Error(), c)
			}
			for _, c := range tc.notContain {
				assert.False(t, strings.Contains(err.Error(), c), "%q in %q", c, err.Error())
			}
			assert.Equal(t, tc.cause, errors.Unwrap(err))
			assert.ErrorIs(t, err, tc.cause)
		})
	}
}

func TestLoadJobErrorAs(t *testing.T) {
	// given
	cause := &bigquery.Error{Message: "x", Reason: "r"}

	// when
	err := buildLoadJobError("j", cause, nil)

	// then
	var bqErr *bigquery.Error
	assert.True(t, errors.As(err, &bqErr))
	assert.Same(t, cause, bqErr)
}
