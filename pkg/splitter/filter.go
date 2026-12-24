package splitter

import (
	"fmt"
	"time"

	"github.com/d8a-tech/d8a/pkg/expressions"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/schema"
	expr "github.com/expr-lang/expr"
	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
	"github.com/expr-lang/expr/vm"
	"github.com/sirupsen/logrus"
)

// trafficFilterNameKey is the event metadata key holding the name of the test-mode
// filter that matched the event.
const trafficFilterNameKey = "traffic_filter_name"

// compiledCondition holds a compiled filter condition.
type compiledCondition struct {
	config  properties.ConditionConfig
	program *vm.Program
	// identifiers are the variables the expression reads.
	identifiers []string
}

func (c *compiledCondition) run(env map[string]any) (bool, error) {
	result, err := expr.Run(c.program, env)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate filter condition %q: %w", c.config.Name, err)
	}
	matched, ok := result.(bool)
	if !ok {
		return false, fmt.Errorf("filter condition %q did not return a boolean result", c.config.Name)
	}
	return matched, nil
}

// conditionSet holds the conditions of one filter stage.
type conditionSet []compiledCondition

// allowlisting reports whether any live allow condition exists, in which case
// a unit must match at least one live allow condition to be kept.
func (c conditionSet) allowlisting() bool {
	for i := range c {
		if !c[i].config.TestMode && c[i].config.Type == properties.FilterTypeAllow {
			return true
		}
	}
	return false
}

// decide evaluates all conditions against one unit (an event or a session).
// Live allows are ORed, a matching live exclude wins and test-mode conditions only
// label: testLabel is the name of the last matching test-mode condition.
func (c conditionSet) decide(
	allowlisting bool,
	match func(*compiledCondition) bool,
) (keep bool, testLabel string) {
	excluded := false
	anyAllowMatched := false
	for i := range c {
		cond := &c[i]
		if !match(cond) {
			continue
		}
		if cond.config.TestMode {
			testLabel = cond.config.Name
			continue
		}
		switch cond.config.Type {
		case properties.FilterTypeExclude:
			excluded = true
		case properties.FilterTypeAllow:
			anyAllowMatched = true
		}
	}
	keep = !excluded && (!allowlisting || anyAllowMatched)
	return keep, testLabel
}

// matches runs a condition; a condition that fails to evaluate is logged and doesn't match.
func (c *compiledCondition) matches(env map[string]any) bool {
	matched, err := c.run(env)
	if err != nil {
		logrus.Warn(err)
		return false
	}
	return matched
}

// filterModifier implements SessionModifier for event filtering.
type filterModifier struct {
	fields       []string
	conditions   conditionSet
	allowlisting bool
}

// Split implements SessionModifier.
// It evaluates filter conditions against events and removes matching/non-matching
// events depending on filter type (exclude/allow). For conditions in testing mode,
// it sets event metadata instead of removing events.
func (f *filterModifier) Split(session *schema.Session) ([]*schema.Session, error) {
	if len(session.Events) == 0 {
		return []*schema.Session{session}, nil
	}

	filteredEvents := make([]*schema.Event, 0, len(session.Events))
	for _, event := range session.Events {
		env := f.buildEventEnvironment(event)
		shouldKeep, testLabel := f.conditions.decide(f.allowlisting, func(cond *compiledCondition) bool {
			return cond.matches(env)
		})
		if testLabel != "" {
			event.Metadata[trafficFilterNameKey] = testLabel
		}
		if shouldKeep {
			filteredEvents = append(filteredEvents, event)
		}
	}

	// If all events were filtered, return empty slice
	if len(filteredEvents) == 0 {
		return []*schema.Session{}, nil
	}

	// Update session with filtered events
	session.Events = filteredEvents
	return []*schema.Session{session}, nil
}

// buildEventEnvironment creates an expr environment from event field values.
func (f *filterModifier) buildEventEnvironment(event *schema.Event) map[string]any {
	env := make(map[string]any)
	for _, field := range f.fields {
		if value, ok := event.Values[field]; ok {
			// Convert to string for expr evaluation
			switch str := value.(type) {
			case string:
				env[field] = str
			case *string:
				if str != nil {
					env[field] = *str
				} else {
					env[field] = ""
				}
			default:
				// Try to convert other types to string
				env[field] = fmt.Sprintf("%v", value)
			}
		} else {
			env[field] = ""
		}
	}
	return env
}

// SessionFilter decides whether a finalized session is written. It runs after the
// session's columns are written, so its conditions see the values that would be stored.
type SessionFilter interface {
	// FilterSession reports whether the session is kept. When a kept session matches
	// a test-mode condition, every event in it is labeled with that condition's name.
	// As for events, a condition that fails to evaluate is logged and doesn't match.
	FilterSession(session *schema.Session) bool
}

type sessionFilter struct {
	conditions   conditionSet
	allowlisting bool
}

// FilterSession implements SessionFilter.
func (f *sessionFilter) FilterSession(session *schema.Session) bool {
	keep, testLabel := f.conditions.decide(f.allowlisting, func(cond *compiledCondition) bool {
		env, ok := sessionEnvironment(session, cond.identifiers)
		// A condition referencing a missing or null value does not match.
		return ok && cond.matches(env)
	})
	if keep && testLabel != "" {
		for _, event := range session.Events {
			event.Metadata[trafficFilterNameKey] = testLabel
		}
	}
	return keep
}

// sessionEnvironment builds the expr environment from the session values the expression
// reads, keeping their types. It returns false when any of them is missing or null.
func sessionEnvironment(session *schema.Session, identifiers []string) (map[string]any, bool) {
	env := make(map[string]any, len(identifiers))
	for _, identifier := range identifiers {
		value, ok := dereference(session.Values[identifier])
		if !ok {
			return nil, false
		}
		env[identifier] = value
	}
	return env, true
}

// dereference unwraps the pointer types session columns may store; it returns false
// for nil values.
func dereference(value any) (any, bool) {
	switch typed := value.(type) {
	case nil:
		return nil, false
	case *string:
		return derefPointer(typed)
	case *int:
		return derefPointer(typed)
	case *int64:
		return derefPointer(typed)
	case *float64:
		return derefPointer(typed)
	case *bool:
		return derefPointer(typed)
	case *time.Time:
		return derefPointer(typed)
	}
	return value, true
}

func derefPointer[T any](pointer *T) (any, bool) {
	if pointer == nil {
		return nil, false
	}
	return *pointer, true
}

// Filters is a property's compiled filter configuration. A stage without
// conditions is nil.
type Filters struct {
	Event   SessionModifier
	Session SessionFilter
}

// CompileFilters compiles the filter conditions and partitions them by target.
func CompileFilters(config properties.FiltersConfig) (Filters, error) {
	var eventConditions, sessionConditions conditionSet
	for _, cond := range config.Conditions {
		compiled, err := compileCondition(cond)
		if err != nil {
			return Filters{}, err
		}
		switch cond.EffectiveTarget() {
		case properties.FilterTargetEvent:
			eventConditions = append(eventConditions, compiled)
		case properties.FilterTargetSession:
			sessionConditions = append(sessionConditions, compiled)
		default:
			return Filters{}, fmt.Errorf("filter condition %q has unknown target %q", cond.Name, cond.Target)
		}
	}

	var filters Filters
	if len(eventConditions) > 0 {
		filters.Event = &filterModifier{
			fields:       config.Fields,
			conditions:   eventConditions,
			allowlisting: eventConditions.allowlisting(),
		}
	}
	if len(sessionConditions) > 0 {
		filters.Session = &sessionFilter{
			conditions:   sessionConditions,
			allowlisting: sessionConditions.allowlisting(),
		}
	}
	return filters, nil
}

func compileOptions() []expr.Option {
	return append(expressions.FunctionOptions(), expr.AllowUndefinedVariables())
}

func compileCondition(cond properties.ConditionConfig) (compiledCondition, error) {
	program, err := expr.Compile(cond.Expression, compileOptions()...)
	if err != nil {
		return compiledCondition{}, fmt.Errorf("failed to compile filter expression %q: %w", cond.Name, err)
	}
	var names []string
	if cond.EffectiveTarget() == properties.FilterTargetSession {
		names, err = sessionColumnNames(cond.Expression)
		if err != nil {
			return compiledCondition{}, fmt.Errorf("filter condition %q: %w", cond.Name, err)
		}
	}
	return compiledCondition{
		config:      cond,
		program:     program,
		identifiers: names,
	}, nil
}

// ExpressionIdentifiers returns the distinct variable names a filter expression reads,
// excluding called function names and variables the expression declares itself.
func ExpressionIdentifiers(expression string) ([]string, error) {
	_, err := expr.Compile(expression, compileOptions()...)
	if err != nil {
		return nil, err
	}
	return sessionColumnNames(expression)
}

// Read the source tree: optimization can fold away a required column reference.
func sessionColumnNames(expression string) ([]string, error) {
	tree, err := parser.Parse(expression)
	if err != nil {
		return nil, err
	}
	refs := columnReferences{skip: make(map[ast.Node]bool), staticKeys: make(map[*ast.IdentifierNode]string)}
	ast.Find(tree.Node, func(node ast.Node) bool {
		refs.collect(node)
		return false
	})
	return refs.names()
}

type columnReferences struct {
	found      []*ast.IdentifierNode
	skip       map[ast.Node]bool
	staticKeys map[*ast.IdentifierNode]string
}

func (r *columnReferences) collect(node ast.Node) {
	switch n := node.(type) {
	case *ast.IdentifierNode:
		r.found = append(r.found, n)
	case *ast.CallNode:
		r.skip[n.Callee] = true
	case *ast.MemberNode:
		env, ok := n.Node.(*ast.IdentifierNode)
		key, literal := n.Property.(*ast.StringNode)
		if ok && env.Value == "$env" && literal {
			r.staticKeys[env] = key.Value
		}
	case *ast.VariableDeclaratorNode:
		ast.Find(n.Expr, func(child ast.Node) bool {
			if id, ok := child.(*ast.IdentifierNode); ok && id.Value == n.Name {
				r.skip[id] = true
			}
			return false
		})
	}
}

func (r *columnReferences) names() ([]string, error) {
	seen := map[string]bool{}
	names := make([]string, 0, len(r.found))
	for _, id := range r.found {
		if r.skip[id] {
			continue
		}
		name := id.Value
		if name == "$env" {
			key, ok := r.staticKeys[id]
			if !ok {
				return nil, fmt.Errorf("session filters require a static column name when accessing $env")
			}
			name = key
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	return names, nil
}

// NewFilter creates the event filter modifier from configuration; session-target
// conditions are compiled but not applied. It returns a noop modifier when there
// are no event conditions.
func NewFilter(config properties.FiltersConfig) (SessionModifier, error) {
	filters, err := CompileFilters(config)
	if err != nil {
		return nil, err
	}
	if filters.Event == nil {
		return &filterModifier{}, nil
	}
	return filters.Event, nil
}
