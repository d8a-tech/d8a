// Package filter provides event filtering functionality.
package properties

import (
	"encoding/json"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// FilterType indicates the type of filter (exclude or allow).
type FilterType string

const (
	// FilterTypeExclude removes matching events from sessions.
	FilterTypeExclude FilterType = "exclude"
	// FilterTypeAllow removes non-matching events from sessions.
	FilterTypeAllow FilterType = "allow"
)

// FilterTarget is the unit a filter condition keeps or drops.
type FilterTarget string

const (
	// FilterTargetEvent evaluates individual events before session columns are written.
	// It is the default when no target is set.
	FilterTargetEvent FilterTarget = "event"
	// FilterTargetSession evaluates finalized sessions after their session columns are
	// written and keeps or drops each session with all its events.
	FilterTargetSession FilterTarget = "session"
)

// ConditionConfig defines a single filter condition.
type ConditionConfig struct {
	Name   string       `yaml:"name"`
	Type   FilterType   `yaml:"type"`
	Target FilterTarget `yaml:"target"`
	// TestMode when true sets metadata only instead of excluding events
	TestMode   bool   `yaml:"test_mode" json:"test_mode"`
	Expression string `yaml:"expression"`
}

// UnmarshalJSON also accepts TestMode, the original inline JSON spelling.
func (c *ConditionConfig) UnmarshalJSON(data []byte) error {
	type condition ConditionConfig
	input := struct {
		*condition
		TestMode  *bool `json:"TestMode"`
		Canonical *bool `json:"test_mode"`
	}{condition: (*condition)(c)}
	if err := json.Unmarshal(data, &input); err != nil {
		return err
	}
	if input.Canonical != nil {
		c.TestMode = *input.Canonical
	} else if input.TestMode != nil {
		c.TestMode = *input.TestMode
	}
	return nil
}

// EffectiveTarget returns the condition's target, treating an empty target as event.
func (c ConditionConfig) EffectiveTarget() FilterTarget {
	if c.Target == "" {
		return FilterTargetEvent
	}
	return c.Target
}

// FiltersConfig defines the complete filters configuration.
type FiltersConfig struct {
	Fields     []string          `yaml:"fields"`
	Conditions []ConditionConfig `yaml:"conditions"`
}

// ParseFilterConfig reads the filters section from a YAML config file.
func ParseFilterConfig(configFilePath string) (FiltersConfig, error) {
	// nolint:gosec // configFilePath comes from CLI, not user input
	content, err := os.ReadFile(configFilePath)
	if err != nil {
		return FiltersConfig{}, fmt.Errorf("failed to read config file: %w", err)
	}

	var rawConfig struct {
		Filters FiltersConfig `yaml:"filters"`
	}
	if err := yaml.Unmarshal(content, &rawConfig); err != nil {
		return FiltersConfig{}, fmt.Errorf("failed to unmarshal YAML: %w", err)
	}

	return rawConfig.Filters, nil
}
