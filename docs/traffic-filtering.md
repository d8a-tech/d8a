# Traffic filtering

Traffic filtering allows excluding or allowing tracking events based on conditions evaluated during hit processing before warehouse writes.

## Filter condition structure

Each filter condition consists of:
- **name**: String identifier
- **type**: `exclude` (block matching traffic) or `allow` (permit only matching traffic)
- **target**: `event` (the default) or `session`, see [Event and session filters](#event-and-session-filters)
- **test_mode**: When `true`, sets `traffic_filter_name` column value without including or excluding events
- **expression**: Expression evaluated against available fields

When any `allow` filter exists, only traffic matching at least one allow condition is processed. Exclude filters block matching traffic.

## Configuration

### YAML configuration file

```yaml
filters:
  fields:
    - ip_address

  conditions:
    - name: "internal_traffic"
      type: exclude
      test_mode: false
      expression: 'ip_address startsWith "192.168"'
```

### Inline flags (CLI/environment variables)

```bash
export FILTERS_FIELDS="ip_address"
export FILTERS_CONDITIONS='{"name":"internal_traffic","type":"exclude","test_mode":false,"expression":"ip_address startsWith \"192.168\""}'
```

Or via CLI:
```bash
./tracker-api run --filters-conditions '{"name":"internal_traffic","type":"exclude","test_mode":false,"expression":"ip_address == \"10.0.0.1\""}'
```

### Precedence rules

When both YAML and inline flags are provided:
- `filters.fields`: Flag value replaces YAML value
- `filters.conditions`: Flag values are appended to YAML conditions

## Available fields

The `filters.fields` configuration specifies which event columns are injected into the expression environment of event filters. Session filters read the session columns their expression names.

Use `session_total_events`, `$env.session_total_events`, or `$env["session_total_events"]` to reference a session column. Session filters require a static column name: `$env[key]` is rejected.

## Event and session filters

Filters run in two stages:

1. **Event filters** (`target: event` or no target) run on each event after session splitting and before session columns are calculated. Field values are compared as text, and a missing field reads as an empty string (`ip_address` is the stored, masked address). [Event transformations](event-transformations.md) use the same field names but represent missing values as `nil`.
2. **Session filters** (`target: session`) run on each finalized session after its session columns are calculated from the events the event stage kept. A session that fails is dropped with all its events; a session that passes is written unchanged, so session totals and first and last values always describe the written events.

A unit has to pass both stages, and neither stage restores what the other dropped. Within a stage, matching any live `allow` filter is enough, a matching live `exclude` filter wins, and filters in test mode never turn on allowlisting.

Session filter values keep their column types: numbers compare as numbers, booleans as `true` or `false`, and lists support membership with `in`. A session filter referencing a session column that is missing or null doesn't match, even with `!=`. An empty string is a value. In both stages, a filter that fails to evaluate, for example because it compares text with a number, is logged and doesn't match; with a live `allow` filter, that drops what no other allow filter matches.

When a session matches a session filter in test mode, every event in it gets that filter's name in `traffic_filter_name`, replacing any event filter name. Otherwise events keep their event filter names.

## Expression interpreter

Filter expressions are evaluated using [expr-lang](https://expr-lang.org/), a fast expression language for Go. See the [expr language definition](https://expr-lang.org/docs/language-definition) for complete syntax reference.

## API reference

d8a provides the following custom function for filter expressions. All standard expr-lang operators and string functions are also available — see [expr-lang string functions](https://expr-lang.org/docs/language-definition#string-functions) for the full reference.

### Network functions

#### `inCidr(ip string, cidr string) bool`
Returns `true` if IP address `ip` is within CIDR range `cidr`. Supports both IPv4 and IPv6.

```yaml
expression: 'inCidr(ip_address, "10.0.0.0/8")'
```

### Standard expr operators

All standard expr-lang operators are available, including:
- Comparison: `==`, `!=`, `<`, `>`, `<=`, `>=`
- Logical: `&&` (and), `||` (or), `!` (not)
- Arithmetic: `+`, `-`, `*`, `/`, `%`
- Ternary: `condition ? true_value : false_value`
- String: `contains`, `startsWith`, `endsWith`, `matches` (regex)

Examples:

```yaml
expression: 'ip_address startsWith "192.168"'
expression: 'hostname endsWith ".internal"'
expression: 'ip_address matches "^10\\.0\\.0\\.[0-9]{1,3}$"'
expression: 'user_agent contains "bot"'
```

See [expr-lang language definition](https://expr-lang.org/docs/language-definition) for complete syntax and function reference.

## Examples

### Block internal traffic
```yaml
- name: "internal_traffic"
  type: exclude
  test_mode: false
  expression: 'inCidr(ip_address, "192.168.0.0/16") || inCidr(ip_address, "10.0.0.0/8")'
```

### Test mode for office traffic
```yaml
- name: "office_traffic"
  type: exclude
  test_mode: true  # Sets traffic_filter_name without excluding
  expression: 'ip_address == "203.0.113.50"'
```

### Allow only specific events
```yaml
- name: "page_views_only"
  type: allow
  test_mode: false
  expression: 'name == "page_view" || name == "screen_view"' # requires name in filters.fields
```

### Drop sessions with few events
```yaml
- name: "single_event_sessions"
  type: exclude
  target: session
  test_mode: false
  expression: 'session_total_events < 2'
```

### Keep only sessions from one campaign
```yaml
- name: "spring_campaign"
  type: allow
  target: session
  test_mode: false
  expression: 'session_utm_campaign == "spring"'
```

### Complex condition with multiple fields
```yaml
filters:
  fields:
    - ip_address
    - user_id

  conditions:
    - name: "internal_test_users"
      type: exclude
      test_mode: false
      expression: 'user_id startsWith "test_" && inCidr(ip_address, "10.0.0.0/8")'
```

## Related configuration

See the [Configuration](./config.md) reference for all available configuration options.
