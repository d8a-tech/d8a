package splitter

import (
	"fmt"
	"time"

	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/schema"
	expr "github.com/expr-lang/expr"
	"github.com/expr-lang/expr/ast"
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
	match func(*compiledCondition) (bool, error),
) (keep bool, testLabel string, err error) {
	excluded := false
	anyAllowMatched := false
	for i := range c {
		cond := &c[i]
		matched, err := match(cond)
		if err != nil {
			return false, "", err
		}
		if !matched {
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
	return keep, testLabel, nil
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
		// Event conditions that fail to evaluate are logged and treated as not matching.
		shouldKeep, testLabel, _ := f.conditions.decide(f.allowlisting, func(cond *compiledCondition) (bool, error) {
			matched, err := cond.run(env)
			if err != nil {
				logrus.Warn(err)
				return false, nil
			}
			return matched, nil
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
	FilterSession(session *schema.Session) (bool, error)
}

type sessionFilter struct {
	conditions   conditionSet
	allowlisting bool
}

// FilterSession implements SessionFilter.
func (f *sessionFilter) FilterSession(session *schema.Session) (bool, error) {
	keep, testLabel, err := f.conditions.decide(f.allowlisting, func(cond *compiledCondition) (bool, error) {
		env, ok := sessionEnvironment(session, cond.identifiers)
		if !ok {
			// A condition referencing a missing or null value does not match.
			return false, nil
		}
		return cond.run(env)
	})
	if err != nil {
		return false, err
	}
	if keep && testLabel != "" {
		for _, event := range session.Events {
			event.Metadata[trafficFilterNameKey] = testLabel
		}
	}
	return keep, nil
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
	return append(FunctionOptions(), expr.AllowUndefinedVariables())
}

func compileCondition(cond properties.ConditionConfig) (compiledCondition, error) {
	program, err := expr.Compile(cond.Expression, compileOptions()...)
	if err != nil {
		return compiledCondition{}, fmt.Errorf("failed to compile filter expression %q: %w", cond.Name, err)
	}
	return compiledCondition{
		config:      cond,
		program:     program,
		identifiers: identifiers(program.Node()),
	}, nil
}

// ExpressionIdentifiers returns the distinct variable names a filter expression reads,
// excluding called function names and variables the expression declares itself.
func ExpressionIdentifiers(expression string) ([]string, error) {
	program, err := expr.Compile(expression, compileOptions()...)
	if err != nil {
		return nil, err
	}
	return identifiers(program.Node()), nil
}

func identifiers(node ast.Node) []string {
	var found []*ast.IdentifierNode
	callees := map[ast.Node]bool{}
	declared := map[string]bool{}
	ast.Find(node, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.IdentifierNode:
			found = append(found, typed)
		case *ast.CallNode:
			callees[typed.Callee] = true
		case *ast.VariableDeclaratorNode:
			declared[typed.Name] = true
		}
		return false // visit every node
	})
	seen := map[string]bool{}
	names := make([]string, 0, len(found))
	for _, identifier := range found {
		if callees[identifier] || declared[identifier.Value] || seen[identifier.Value] {
			continue
		}
		seen[identifier.Value] = true
		names = append(names, identifier.Value)
	}
	return names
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
