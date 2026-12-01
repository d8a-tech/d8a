package splitter

import (
	"encoding/json"
	"testing"

	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sessionWithValues(values map[string]any) *schema.Session {
	session := schema.NewSession([]*schema.Event{
		{Metadata: map[string]any{}, Values: map[string]any{}},
		{Metadata: map[string]any{}, Values: map[string]any{}},
	})
	session.Values = values
	return session
}

func sessionCondition(name string, filterType properties.FilterType, expression string) properties.ConditionConfig {
	return properties.ConditionConfig{
		Name:       name,
		Type:       filterType,
		Target:     properties.FilterTargetSession,
		Expression: expression,
	}
}

func testMode(cond properties.ConditionConfig) properties.ConditionConfig {
	cond.TestMode = true
	return cond
}

func TestSessionFilterDecision(t *testing.T) {
	emptyString := ""
	var nilString *string
	tests := []struct {
		name       string
		conditions []properties.ConditionConfig
		values     map[string]any
		wantKeep   bool
		wantLabel  any
	}{
		{
			name: "live exclude drops a matching session",
			conditions: []properties.ConditionConfig{
				sessionCondition("bots", properties.FilterTypeExclude, `actor == "bot"`),
			},
			values:   map[string]any{"actor": "bot"},
			wantKeep: false,
		},
		{
			name: "live exclude keeps a session that does not match",
			conditions: []properties.ConditionConfig{
				sessionCondition("bots", properties.FilterTypeExclude, `actor == "bot"`),
			},
			values:   map[string]any{"actor": "human"},
			wantKeep: true,
		},
		{
			name: "matching any live allow is enough",
			conditions: []properties.ConditionConfig{
				sessionCondition("humans", properties.FilterTypeAllow, `actor == "human"`),
				sessionCondition("agents", properties.FilterTypeAllow, `actor == "agent"`),
			},
			values:   map[string]any{"actor": "agent"},
			wantKeep: true,
		},
		{
			name: "a session matching no live allow is dropped",
			conditions: []properties.ConditionConfig{
				sessionCondition("humans", properties.FilterTypeAllow, `actor == "human"`),
			},
			values:   map[string]any{"actor": "bot"},
			wantKeep: false,
		},
		{
			name: "a matching live exclude wins over a matching allow",
			conditions: []properties.ConditionConfig{
				sessionCondition("humans", properties.FilterTypeAllow, `actor == "human"`),
				sessionCondition("short", properties.FilterTypeExclude, `length < 5`),
			},
			values:   map[string]any{"actor": "human", "length": int64(2)},
			wantKeep: false,
		},
		{
			name: "a test-mode allow does not enable allowlisting",
			conditions: []properties.ConditionConfig{
				testMode(sessionCondition("humans", properties.FilterTypeAllow, `actor == "human"`)),
			},
			values:   map[string]any{"actor": "bot"},
			wantKeep: true,
		},
		{
			name: "a missing value does not match, including for !=",
			conditions: []properties.ConditionConfig{
				sessionCondition("not bots", properties.FilterTypeExclude, `actor != "bot"`),
			},
			values:   map[string]any{},
			wantKeep: true,
		},
		{
			name: "a null pointer value does not match",
			conditions: []properties.ConditionConfig{
				sessionCondition("not bots", properties.FilterTypeExclude, `actor != "bot"`),
			},
			values:   map[string]any{"actor": nilString},
			wantKeep: true,
		},
		{
			name: "a session without a value does not pass a live allowlist",
			conditions: []properties.ConditionConfig{
				sessionCondition("not bots", properties.FilterTypeAllow, `actor != "bot"`),
			},
			values:   map[string]any{"actor": nil},
			wantKeep: false,
		},
		{
			name: "an empty string is a value, distinct from a missing one",
			conditions: []properties.ConditionConfig{
				sessionCondition("empty", properties.FilterTypeExclude, `actor == ""`),
			},
			values:   map[string]any{"actor": &emptyString},
			wantKeep: false,
		},
		{
			name: "numbers compare numerically",
			conditions: []properties.ConditionConfig{
				sessionCondition("long", properties.FilterTypeExclude, `length > 9`),
			},
			values:   map[string]any{"length": int64(10)},
			wantKeep: false,
		},
		{
			name: "floats compare with integer literals",
			conditions: []properties.ConditionConfig{
				sessionCondition("short", properties.FilterTypeExclude, `length <= 1`),
			},
			values:   map[string]any{"length": 0.5},
			wantKeep: false,
		},
		{
			name: "boolean false is a value",
			conditions: []properties.ConditionConfig{
				sessionCondition("bounced", properties.FilterTypeExclude, `engaged == false`),
			},
			values:   map[string]any{"engaged": false},
			wantKeep: false,
		},
		{
			name: "list membership matches an exact member",
			conditions: []properties.ConditionConfig{
				sessionCondition("vpn", properties.FilterTypeExclude, `"vpn" in reasons`),
			},
			values:   map[string]any{"reasons": []string{"datacenter", "vpn"}},
			wantKeep: false,
		},
		{
			name: "list membership does not match a substring of a member",
			conditions: []properties.ConditionConfig{
				sessionCondition("vpn", properties.FilterTypeExclude, `"vp" in reasons`),
			},
			values:   map[string]any{"reasons": []string{"datacenter", "vpn"}},
			wantKeep: true,
		},
		{
			name: "the last matching test-mode condition labels the events",
			conditions: []properties.ConditionConfig{
				testMode(sessionCondition("first", properties.FilterTypeExclude, `actor == "bot"`)),
				testMode(sessionCondition("second", properties.FilterTypeAllow, `actor == "bot"`)),
			},
			values:    map[string]any{"actor": "bot"},
			wantKeep:  true,
			wantLabel: "second",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// given
			filters, err := CompileFilters(properties.FiltersConfig{Conditions: tt.conditions})
			require.NoError(t, err)
			require.Nil(t, filters.Event)
			session := sessionWithValues(tt.values)

			// when
			keep := filters.Session.FilterSession(session)

			// then
			assert.Equal(t, tt.wantKeep, keep)
			for _, event := range session.Events {
				assert.Equal(t, tt.wantLabel, event.Metadata["traffic_filter_name"])
			}
		})
	}
}

func TestSessionFilterKeepsEventLabelsWhenNoSessionTestRuleMatches(t *testing.T) {
	// given
	filters, err := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{
		testMode(sessionCondition("bots", properties.FilterTypeExclude, `actor == "bot"`)),
	}})
	require.NoError(t, err)
	session := sessionWithValues(map[string]any{"actor": "human"})
	session.Events[0].Metadata["traffic_filter_name"] = "internal"

	// when
	keep := filters.Session.FilterSession(session)

	// then
	assert.True(t, keep)
	assert.Equal(t, "internal", session.Events[0].Metadata["traffic_filter_name"])
	assert.Nil(t, session.Events[1].Metadata["traffic_filter_name"])
}

func TestSessionFilterTreatsEvaluationErrorsAsNoMatch(t *testing.T) {
	tests := []struct {
		name       string
		filterType properties.FilterType
		wantKeep   bool
	}{
		{name: "an exclude that fails keeps the session", filterType: properties.FilterTypeExclude, wantKeep: true},
		{name: "a live allow that fails drops the session", filterType: properties.FilterTypeAllow, wantKeep: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// given: a number comparison on a text value, which fails at runtime
			filters, err := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{
				sessionCondition("broken", tt.filterType, `length > 5`),
			}})
			require.NoError(t, err)
			session := sessionWithValues(map[string]any{"length": "long"})

			// when
			keep := filters.Session.FilterSession(session)

			// then
			assert.Equal(t, tt.wantKeep, keep)
		})
	}
}

func TestCompileFiltersPartitionsByTarget(t *testing.T) {
	tests := []struct {
		name        string
		target      properties.FilterTarget
		wantEvent   bool
		wantSession bool
		wantErr     bool
	}{
		{name: "omitted target is event", target: "", wantEvent: true},
		{name: "explicit event target", target: properties.FilterTargetEvent, wantEvent: true},
		{name: "session target", target: properties.FilterTargetSession, wantSession: true},
		{name: "unknown target is rejected", target: "visitor", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// given
			config := properties.FiltersConfig{Conditions: []properties.ConditionConfig{{
				Name: "rule", Type: properties.FilterTypeExclude, Target: tt.target, Expression: `a == "b"`,
			}}}

			// when
			filters, err := CompileFilters(config)

			// then
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantEvent, filters.Event != nil)
			assert.Equal(t, tt.wantSession, filters.Session != nil)
		})
	}
}

func TestExpressionIdentifiers(t *testing.T) {
	// when
	identifiers, err := ExpressionIdentifiers(
		`inCidr(ip, "10.0.0.0/8") && "vpn" in reasons && len(name) > 0 && (let x = 1; x > 0) && ip != ""`,
	)

	// then
	require.NoError(t, err)
	assert.Equal(t, []string{"ip", "reasons", "name"}, identifiers)
}

func TestInlineSessionExclude(t *testing.T) {
	for _, tt := range []struct {
		name, flag string
		wantKeep   bool
	}{
		{"test", `"test_mode":true,`, true},
		{"legacy test", `"TestMode":true,`, true},
		{"live", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// given
			var rule properties.ConditionConfig
			input := `{` + tt.flag + `"name":"trial","type":"exclude","target":"session","expression":"total == 2"}`
			require.NoError(t, json.Unmarshal([]byte(input), &rule))
			filters, err := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{rule}})
			require.NoError(t, err)
			session := sessionWithValues(map[string]any{"total": 2})

			// when
			keep := filters.Session.FilterSession(session)

			// then
			assert.Equal(t, tt.wantKeep, keep)
			if tt.wantKeep {
				for _, event := range session.Events {
					assert.Equal(t, "trial", event.Metadata["traffic_filter_name"])
				}
			}
		})
	}
}

func TestSessionColumnReferences(t *testing.T) {
	const folded = `total == 2 || true`
	present := map[string]any{"total": 2}
	for _, tt := range []struct {
		expression string
		values     map[string]any
		wantKeep   bool
	}{
		{`total == 2`, present, true},
		{`$env.total == 2`, present, true},
		{`$env["total"] == 2`, present, true},
		{`(let total = 1; total == 1) && total == 2`, present, true},
		{`let total = total + 1; total == 3`, present, true},
		{folded, nil, false},
		{folded, map[string]any{"total": nil}, false},
		{folded, present, true},
	} {
		t.Run(tt.expression, func(t *testing.T) {
			// given
			rule := sessionCondition("allow", properties.FilterTypeAllow, tt.expression)
			filters, err := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{rule}})
			require.NoError(t, err)

			// when
			ids, err := ExpressionIdentifiers(tt.expression)
			keep := filters.Session.FilterSession(sessionWithValues(tt.values))

			// then
			require.NoError(t, err)
			assert.Equal(t, []string{"total"}, ids)
			assert.Equal(t, tt.wantKeep, keep)
		})
	}
}

func TestDynamicEnvironmentAccess(t *testing.T) {
	// given
	rule := sessionCondition("dynamic", properties.FilterTypeAllow, `$env[key] == 2`)

	// when
	_, validationErr := ExpressionIdentifiers(rule.Expression)
	_, sessionErr := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{rule}})
	rule.Target = properties.FilterTargetEvent
	_, eventErr := CompileFilters(properties.FiltersConfig{Conditions: []properties.ConditionConfig{rule}})

	// then
	require.ErrorContains(t, validationErr, "static column name")
	require.ErrorContains(t, sessionErr, "static column name")
	require.NoError(t, eventErr)
}
