package sessions

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/d8a-tech/d8a/pkg/columns"
	"github.com/d8a-tech/d8a/pkg/monitoring"
	"github.com/d8a-tech/d8a/pkg/schema"
	"github.com/d8a-tech/d8a/pkg/splitter"
	"github.com/d8a-tech/d8a/pkg/warehouse"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/errgroup"
)

// sessionWriterImpl writes session data to a warehouse using the configured layout and column sources.
type sessionWriterImpl struct {
	writeTimeout time.Duration
	concurrency  int

	cacheTTL time.Duration

	layoutRegistry schema.LayoutRegistry
	layoutsCache   *ristretto.Cache[string, schema.Layout]
	layoutsLock    sync.Mutex

	warehouseRegistry warehouse.Registry

	columnsRegistry schema.ColumnsRegistry
	columnsCache    *ristretto.Cache[string, schema.Columns]
	columnsLock     sync.Mutex

	smRegistry splitter.Registry
	parentCtx  context.Context

	sessionsProcessedCounter metric.Int64Counter
	writeCallsCounter        metric.Int64Counter
	prepareDepsHist          metric.Float64Histogram
	splitterHist             metric.Float64Histogram
	eventColumnsHist         metric.Float64Histogram
	sessionScopedEventHist   metric.Float64Histogram
	sessionColumnsHist       metric.Float64Histogram
}

// Compile-time check to ensure SessionWriter implements SessionWriterInterface
var _ SessionWriter = (*sessionWriterImpl)(nil)

var (
	sessionsProcessedCounter metric.Int64Counter
	writeCallsCounter        metric.Int64Counter
	prepareDepsHist          metric.Float64Histogram
	splitterHist             metric.Float64Histogram
	eventColumnsHist         metric.Float64Histogram
	sessionScopedEventHist   metric.Float64Histogram
	sessionColumnsHist       metric.Float64Histogram
)

func init() {
	meter := otel.GetMeterProvider().Meter("sessions")
	sessionsProcessedCounter, _ = meter.Int64Counter(
		"sessions.processed",
		metric.WithDescription("Number of sessions processed"),
	)
	writeCallsCounter, _ = meter.Int64Counter(
		"sessions.write.calls",
		metric.WithDescription("Number of Write calls"),
	)
	prepareDepsHist, _ = meter.Float64Histogram(
		"sessions.prepare_deps.duration",
		metric.WithDescription("Duration of prepareDeps"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(monitoring.MsBuckets...),
	)
	splitterHist, _ = meter.Float64Histogram(
		"sessions.splitter.duration",
		metric.WithDescription("Duration of session splitting"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(monitoring.MsBuckets...),
	)
	eventColumnsHist, _ = meter.Float64Histogram(
		"sessions.write.event_columns.duration",
		metric.WithDescription("Duration of writing event columns"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(monitoring.MsBuckets...),
	)
	sessionScopedEventHist, _ = meter.Float64Histogram(
		"sessions.write.session_scoped_event_columns.duration",
		metric.WithDescription("Duration of writing session-scoped event columns"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(monitoring.MsBuckets...),
	)
	sessionColumnsHist, _ = meter.Float64Histogram(
		"sessions.write.session_columns.duration",
		metric.WithDescription("Duration of writing session columns"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(monitoring.MsBuckets...),
	)
}

func (m *sessionWriterImpl) getSchemaForWriting(propertyID, table string) (*arrow.Schema, error) {
	layout, err := m.getLayout(propertyID)
	if err != nil {
		return nil, err
	}
	columns, err := m.getColumns(propertyID)
	if err != nil {
		return nil, err
	}
	schemas := layout.Tables(columns)
	for _, schema := range schemas {
		if schema.Table == table {
			return schema.Schema, nil
		}
	}
	return nil, fmt.Errorf("table %s not found", table)
}

func (m *sessionWriterImpl) getColumns(propertyID string) (schema.Columns, error) {
	columns, err := getCached(m.columnsCache, &m.columnsLock, m.columnsRegistry.Get, propertyID, m.cacheTTL)
	if err != nil {
		return schema.Columns{}, err
	}
	return columns, nil
}

func (m *sessionWriterImpl) getLayout(propertyID string) (schema.Layout, error) {
	layout, err := getCached(m.layoutsCache, &m.layoutsLock, m.layoutRegistry.Get, propertyID, m.cacheTTL)
	if err != nil {
		return nil, err
	}
	return layout, nil
}

// Write method writes the sessions to the warehouse. It first determines where the data
// should be written, then executes the writes in parallel for every table. It waits for
// all the writes to complete and returns an error if any of the writes fail.
func (m *sessionWriterImpl) Write(sessions ...*schema.Session) error {
	ctx := m.parentCtx
	m.writeCallsCounter.Add(ctx, 1)

	prepareDepsStart := time.Now()
	writeDeps, err := m.prepareDeps(sessions)
	m.prepareDepsHist.Record(ctx, time.Since(prepareDepsStart).Seconds())
	if err != nil {
		return err
	}

	allSplitSessions := make([]*schema.Session, 0, len(sessions)*2)
	for _, session := range sessions {
		splitSessions, err := m.writeColumnValuesAndSplit(writeDeps.columns, session)
		if err != nil {
			return err
		}
		allSplitSessions = append(allSplitSessions, splitSessions...)
	}

	m.sessionsProcessedCounter.Add(ctx, int64(len(sessions)))

	perTableRows, err := NewBrokenFilteringSchemaLayout(
		NewBatchingSchemaLayout(writeDeps.layout),
	).ToRows(writeDeps.columns, allSplitSessions...)
	if err != nil {
		return err
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(m.concurrency)
	for _, allRowsForGivenTable := range perTableRows {
		if len(allRowsForGivenTable.Rows) == 0 {
			continue
		}
		table, rows := allRowsForGivenTable.Table, allRowsForGivenTable.Rows
		g.Go(func() error {
			schema, err := m.getSchemaForWriting(writeDeps.propertyID, allRowsForGivenTable.Table)
			if err != nil {
				return err
			}
			gCtx, cancel := context.WithTimeout(gCtx, m.writeTimeout)
			defer cancel()
			return writeDeps.warehouse.Write(gCtx, table, schema, rows)
		})
	}
	return g.Wait()
}

type writeDeps struct {
	propertyID string
	warehouse  warehouse.Driver
	layout     schema.Layout
	columns    schema.Columns
}

func (m *sessionWriterImpl) prepareDeps(sessions []*schema.Session) (*writeDeps, error) {
	if len(sessions) == 0 {
		return nil, fmt.Errorf("no sessions provided")
	}
	uniquePropertyIDs := map[string]struct{}{}
	for _, session := range sessions {
		uniquePropertyIDs[session.PropertyID] = struct{}{}
	}
	if len(uniquePropertyIDs) > 1 {
		return nil, fmt.Errorf("all sessions must have the same property ID")
	}

	propertyID := sessions[0].PropertyID

	driver, err := m.warehouseRegistry.Get(propertyID)
	if err != nil {
		return nil, fmt.Errorf("failed to get warehouse for property ID %s: %w", propertyID, err)
	}
	layout, err := m.getLayout(propertyID)
	if err != nil {
		return nil, fmt.Errorf("failed to get layout for property ID %s: %w", propertyID, err)
	}
	columns, err := m.getColumns(propertyID)
	if err != nil {
		return nil, fmt.Errorf("failed to get columns for property ID %s: %w", propertyID, err)
	}

	return &writeDeps{
		propertyID: propertyID,
		warehouse:  driver,
		layout:     layout,
		columns:    columns,
	}, nil
}

func (m *sessionWriterImpl) writeColumnValuesAndSplit(
	theColumns schema.Columns,
	session *schema.Session,
) ([]*schema.Session, error) {
	ctx := m.parentCtx
	eventColumnsStart := time.Now()
	for _, column := range theColumns.Event {
		for _, event := range session.Events {
			if err := column.Write(event); err != nil {
				if !err.IsRetryable() {
					event.IsBroken = true
					event.BrokenReason = fmt.Sprintf(
						"failed to write event column %s: %s",
						column.Implements().Field.Name,
						err.Error())
					break // we may break as the event will be filtered from dwh write
				}
				return nil, err
			}
		}
	}
	m.eventColumnsHist.Record(ctx, time.Since(eventColumnsStart).Seconds())
	smObj, err := m.smRegistry.SessionModifier(session.PropertyID)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to get session modifier for property ID %s: %w",
			session.PropertyID,
			err,
		)
	}
	splitterStart := time.Now()
	splitSessions, err := smObj.Split(session)
	m.splitterHist.Record(ctx, time.Since(splitterStart).Seconds())
	if err != nil {
		logrus.Warnf(
			"could not split session for property ID %s: %s. Writing unsplit session.",
			session.PropertyID,
			err.Error(),
		)
		splitSessions = []*schema.Session{session}
	}
	for _, splitSession := range splitSessions {
		sessionScopedEventStart := time.Now()
		for _, column := range theColumns.SessionScopedEvent {
			for i := range splitSession.Events {
				if err := column.Write(splitSession, i); err != nil {
					if !err.IsRetryable() {
						splitSession.IsBroken = true
						splitSession.BrokenReason = fmt.Sprintf(
							"failed to write session-scoped event column %s: %s",
							column.Implements().Field.Name,
							err.Error())
						break
					}
					return nil, err
				}
			}
		}
		m.sessionScopedEventHist.Record(ctx, time.Since(sessionScopedEventStart).Seconds())
		sessionColumnsStart := time.Now()
		for _, column := range theColumns.Session {
			if err := column.Write(splitSession); err != nil {
				if !err.IsRetryable() {
					splitSession.IsBroken = true
					splitSession.BrokenReason = fmt.Sprintf(
						"failed to write session column %s: %s",
						column.Implements().Field.Name,
						err.Error())
					break // we may break as the session will be filtered from dwh write
				}
				return nil, err
			}
		}
		m.sessionColumnsHist.Record(ctx, time.Since(sessionColumnsStart).Seconds())
	}
	return filterSessions(theColumns, smObj, splitSessions)
}

// filterSessions applies the session stage of the modifier, if it has one, to
// sessions whose columns are written.
func filterSessions(
	theColumns schema.Columns,
	smObj splitter.SessionModifier,
	sessions []*schema.Session,
) ([]*schema.Session, error) {
	sessionFilter, ok := smObj.(splitter.SessionFilter)
	if !ok {
		return sessions, nil
	}
	keptSessions := make([]*schema.Session, 0, len(sessions))
	for _, session := range sessions {
		keep, err := applySessionFilter(theColumns, sessionFilter, session)
		if err != nil {
			return nil, err
		}
		if keep {
			keptSessions = append(keptSessions, session)
		}
	}
	return keptSessions, nil
}

// applySessionFilter decides on a session whose columns are written. A session the
// filter cannot evaluate is marked broken rather than written unfiltered.
func applySessionFilter(
	theColumns schema.Columns,
	sessionFilter splitter.SessionFilter,
	session *schema.Session,
) (bool, error) {
	if session.IsBroken {
		return true, nil
	}
	keep, err := sessionFilter.FilterSession(session)
	if err != nil {
		session.IsBroken = true
		session.BrokenReason = fmt.Sprintf("failed to evaluate session traffic filters: %s", err.Error())
		return true, nil
	}
	if !keep {
		return false, nil
	}
	return true, rewriteTrafficFilterName(theColumns, session)
}

// rewriteTrafficFilterName writes the traffic filter name column again, as the session
// filter may have labeled events after session-scoped event columns were written.
func rewriteTrafficFilterName(theColumns schema.Columns, session *schema.Session) error {
	for _, column := range theColumns.SessionScopedEvent {
		if column.Implements().ID != columns.CoreInterfaces.SSETrafficFilterName.ID {
			continue
		}
		for i := range session.Events {
			if err := column.Write(session, i); err != nil {
				if !err.IsRetryable() {
					session.IsBroken = true
					session.BrokenReason = fmt.Sprintf(
						"failed to write session-scoped event column %s: %s",
						column.Implements().Field.Name,
						err.Error())
					return nil
				}
				return err
			}
		}
	}
	return nil
}

// SessionWriterOption configures the SessionWriter.
type SessionWriterOption func(*sessionWriterImpl)

// WithConcurrency sets the concurrency limit for parallel writes.
func WithConcurrency(n int) SessionWriterOption {
	return func(w *sessionWriterImpl) {
		w.concurrency = n
	}
}

// WithWriteTimeout sets the timeout for individual write operations.
func WithWriteTimeout(d time.Duration) SessionWriterOption {
	return func(w *sessionWriterImpl) {
		w.writeTimeout = d
	}
}

// WithCacheTTL sets the TTL for cached registries.
func WithCacheTTL(d time.Duration) SessionWriterOption {
	return func(w *sessionWriterImpl) {
		w.cacheTTL = d
	}
}

// NewSessionWriter creates a new SessionWriter with the provided warehouse, column sources, and layout sources.
// It caches each entity (warehouse, columns, layout) for 5 minutes.
func NewSessionWriter(
	parentCtx context.Context,
	whr warehouse.Registry,
	columnsRegistry schema.ColumnsRegistry,
	layouts schema.LayoutRegistry,
	splitterRegistry splitter.Registry,
	opts ...SessionWriterOption,
) SessionWriter {
	w := &sessionWriterImpl{
		writeTimeout:             30 * time.Second,
		concurrency:              10,
		warehouseRegistry:        whr,
		columnsRegistry:          columnsRegistry,
		columnsCache:             createDefaultCache[schema.Columns](),
		layoutRegistry:           layouts,
		layoutsCache:             createDefaultCache[schema.Layout](),
		cacheTTL:                 5 * time.Minute,
		parentCtx:                parentCtx,
		smRegistry:               splitterRegistry,
		sessionsProcessedCounter: sessionsProcessedCounter,
		writeCallsCounter:        writeCallsCounter,
		prepareDepsHist:          prepareDepsHist,
		splitterHist:             splitterHist,
		eventColumnsHist:         eventColumnsHist,
		sessionScopedEventHist:   sessionScopedEventHist,
		sessionColumnsHist:       sessionColumnsHist,
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

func createDefaultCache[T any]() *ristretto.Cache[string, T] {
	cache, err := ristretto.NewCache(&ristretto.Config[string, T]{
		NumCounters: 8096,
		MaxCost:     8096,
		BufferItems: 64,
	})
	if err != nil {
		panic(err)
	}
	return cache
}

// getCached implements the double-checked locking pattern for caching registry lookups
func getCached[T any](
	cache *ristretto.Cache[string, T],
	lock *sync.Mutex,
	getter func(string) (T, error),
	propertyID string,
	cacheTTL time.Duration,
) (T, error) {
	// First check without lock
	item, ok := cache.Get(propertyID)
	if ok {
		return item, nil
	}

	// Acquire lock and double-check
	lock.Lock()
	defer lock.Unlock()
	item, ok = cache.Get(propertyID)
	if ok {
		return item, nil
	}

	// Get from registry
	item, err := getter(propertyID)
	if err != nil {
		var zero T
		return zero, err
	}

	// Cache the result
	cache.SetWithTTL(propertyID, item, 1, cacheTTL)
	return item, nil
}
