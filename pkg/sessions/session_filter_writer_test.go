package sessions

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/d8a-tech/d8a/pkg/columns"
	"github.com/d8a-tech/d8a/pkg/columns/eventcolumns"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/schema"
	"github.com/d8a-tech/d8a/pkg/splitter"
	"github.com/d8a-tech/d8a/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sessionActorColumn copies the first event's "actor" value to the session, standing in
// for a session column a deployment registers.
var sessionActorColumn = columns.NewSimpleSessionColumn(
	"test.d8a.tech/sessions/actor",
	&arrow.Field{Name: "session_actor", Type: arrow.BinaryTypes.String, Nullable: true},
	func(s *schema.Session) (any, schema.D8AColumnWriteError) {
		return s.Events[0].Values["actor"], nil
	},
)

func newFilteringTestWriter(
	ctx context.Context, driver warehouse.Driver, conditions ...properties.ConditionConfig,
) SessionWriter {
	settings := properties.NewStaticSettingsRegistry(nil, properties.WithDefaultConfig(&properties.Settings{
		SplitByTimeSinceFirstEvent: time.Hour,
		SplitByMaxEvents:           2,
		Filters: &properties.FiltersConfig{
			Fields:     []string{"page"},
			Conditions: conditions,
		},
	}))
	return NewSessionWriter(
		ctx,
		warehouse.NewStaticDriverRegistry(driver),
		schema.NewStaticColumnsRegistry(
			map[string]schema.Columns{},
			schema.NewColumns(
				[]schema.SessionColumn{sessionActorColumn},
				[]schema.EventColumn{},
				[]schema.SessionScopedEventColumn{eventcolumns.SSETrafficFilterName},
			),
		),
		schema.NewStaticLayoutRegistry(map[string]schema.Layout{}, schema.NewEmbeddedSessionColumnsLayout("events", "")),
		splitter.NewFromPropertySettingsRegistry(settings),
	)
}

type testEvent struct{ actor, page string }

func filterTestSession(events ...testEvent) *schema.Session {
	schemaEvents := make([]*schema.Event, 0, len(events))
	for _, event := range events {
		schemaEvents = append(schemaEvents, schema.NewEvent(hits.New()).
			WithValueKey("actor", event.actor).
			WithValueKey("page", event.page))
	}
	session := schema.NewSession(schemaEvents)
	session.PropertyID = "1"
	return session
}

type writtenRow struct {
	page, trafficFilterName any
}

func writtenRows(driver *warehouse.MockWarehouseDriver) []writtenRow {
	rows := []writtenRow{}
	for _, call := range driver.WriteCalls {
		for _, record := range call.Records {
			rows = append(rows, writtenRow{page: record["page"], trafficFilterName: record["traffic_filter_name"]})
		}
	}
	return rows
}

func sessionRule(
	name string, filterType properties.FilterType, expression string, testMode bool,
) properties.ConditionConfig {
	return properties.ConditionConfig{
		Name: name, Type: filterType, Target: properties.FilterTargetSession, Expression: expression, TestMode: testMode,
	}
}

func eventRule(
	name string, filterType properties.FilterType, expression string, testMode bool,
) properties.ConditionConfig {
	return properties.ConditionConfig{Name: name, Type: filterType, Expression: expression, TestMode: testMode}
}

func TestWriterSessionFilters(t *testing.T) {
	tests := []struct {
		name       string
		conditions []properties.ConditionConfig
		sessions   []*schema.Session
		want       []writtenRow
	}{
		{
			name: "a live session exclusion drops the session with all its events",
			conditions: []properties.ConditionConfig{
				sessionRule("bots", properties.FilterTypeExclude, `session_actor == "bot"`, false),
			},
			sessions: []*schema.Session{
				filterTestSession(testEvent{"bot", "/a"}),
				filterTestSession(testEvent{"human", "/b"}, testEvent{"bot", "/c"}),
			},
			want: []writtenRow{{"/b", nil}, {"/c", nil}},
		},
		{
			name: "each session a split produces gets its own decision",
			conditions: []properties.ConditionConfig{
				sessionRule("bots", properties.FilterTypeExclude, `session_actor == "bot"`, false),
			},
			sessions: []*schema.Session{
				filterTestSession(
					testEvent{"bot", "/1"}, testEvent{"human", "/2"},
					testEvent{"human", "/3"}, testEvent{"bot", "/4"},
				),
			},
			want: []writtenRow{{"/3", nil}, {"/4", nil}},
		},
		{
			name: "event and session allows must both pass",
			conditions: []properties.ConditionConfig{
				eventRule("home", properties.FilterTypeAllow, `page == "/home"`, false),
				sessionRule("humans", properties.FilterTypeAllow, `session_actor == "human"`, false),
			},
			sessions: []*schema.Session{
				filterTestSession(testEvent{"human", "/home"}, testEvent{"human", "/other"}),
				filterTestSession(testEvent{"bot", "/home"}),
			},
			want: []writtenRow{{"/home", nil}},
		},
		{
			name: "the session rule sees the session value computed from the events the event stage kept",
			conditions: []properties.ConditionConfig{
				eventRule("drop landing", properties.FilterTypeExclude, `page == "/landing"`, false),
				sessionRule("bots", properties.FilterTypeExclude, `session_actor == "bot"`, false),
			},
			sessions: []*schema.Session{
				filterTestSession(testEvent{"human", "/landing"}, testEvent{"bot", "/next"}),
			},
			want: []writtenRow{},
		},
		{
			name: "a matching session test rule labels every row, overriding event labels",
			conditions: []properties.ConditionConfig{
				eventRule("internal page", properties.FilterTypeExclude, `page == "/admin"`, true),
				sessionRule("bots", properties.FilterTypeExclude, `session_actor == "bot"`, true),
			},
			sessions: []*schema.Session{
				filterTestSession(testEvent{"bot", "/admin"}, testEvent{"bot", "/b"}),
			},
			want: []writtenRow{{"/admin", "bots"}, {"/b", "bots"}},
		},
		{
			name: "event labels survive when no session test rule matches",
			conditions: []properties.ConditionConfig{
				eventRule("internal page", properties.FilterTypeExclude, `page == "/admin"`, true),
				sessionRule("bots", properties.FilterTypeExclude, `session_actor == "bot"`, true),
			},
			sessions: []*schema.Session{
				filterTestSession(testEvent{"human", "/admin"}, testEvent{"human", "/b"}),
			},
			want: []writtenRow{{"/admin", "internal page"}, {"/b", nil}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// given
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			driver := warehouse.NewMockWarehouseDriver()
			writer := newFilteringTestWriter(ctx, driver, tt.conditions...)

			// when
			err := writer.Write(tt.sessions...)

			// then
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, writtenRows(driver))
		})
	}
}

func TestWriterSessionFiltersExcludingEverythingWritesNothing(t *testing.T) {
	// given
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	driver := warehouse.NewMockWarehouseDriver()
	writer := newFilteringTestWriter(ctx, driver,
		sessionRule("all", properties.FilterTypeExclude, `session_actor != ""`, false))

	// when
	err := writer.Write(filterTestSession(testEvent{"bot", "/a"}), filterTestSession(testEvent{"human", "/b"}))

	// then
	require.NoError(t, err)
	assert.Empty(t, driver.WriteCalls)
}

func TestWriterSessionFilterEvaluationErrorWritesTheSession(t *testing.T) {
	// given: an exclude rule that fails at runtime, which counts as not matching
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	driver := warehouse.NewMockWarehouseDriver()
	writer := newFilteringTestWriter(ctx, driver,
		sessionRule("broken", properties.FilterTypeExclude, `session_actor > 5`, false))

	// when
	err := writer.Write(filterTestSession(testEvent{"bot", "/a"}))

	// then
	require.NoError(t, err)
	assert.Equal(t, []writtenRow{{"/a", nil}}, writtenRows(driver))
}
