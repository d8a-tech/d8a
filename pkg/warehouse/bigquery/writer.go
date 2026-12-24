package bigquery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/d8a-tech/d8a/pkg/warehouse"
)

// Writer is an interface that represents a writer for BigQuery
type Writer interface {
	Write(ctx context.Context, tableName string, schema *arrow.Schema, rows []map[string]any) error
}

type streamingWriter struct {
	db              *bigquery.Client
	dataset         string
	queryTimeout    time.Duration
	fieldTypeMapper warehouse.FieldTypeMapper[SpecificBigQueryType]
}

// NewStreamingWriter creates a new non-free tier writer, using streaming insert
func NewStreamingWriter(
	db *bigquery.Client,
	dataset string,
	queryTimeout time.Duration,
	fieldTypeMapper warehouse.FieldTypeMapper[SpecificBigQueryType],
) Writer {
	return &streamingWriter{
		db:              db,
		dataset:         dataset,
		queryTimeout:    queryTimeout,
		fieldTypeMapper: fieldTypeMapper,
	}
}

// Write implements Writer
func (w *streamingWriter) Write(ctx context.Context, table string, schema *arrow.Schema, rows []map[string]any) error {
	fields := map[string]SpecificBigQueryType{}
	for _, field := range schema.Fields() {
		fieldSchema, err := w.fieldTypeMapper.ArrowToWarehouse(
			warehouse.ArrowType{
				ArrowDataType: field.Type,
				Nullable:      field.Nullable,
			},
		)
		if err != nil {
			return err
		}
		fields[field.Name] = fieldSchema
	}
	dataToInsert := make([]bigquery.ValueSaver, 0, len(rows))
	for _, row := range rows {
		batchRow := map[string]any{}
		for _, field := range schema.Fields() {
			fieldSchema, ok := fields[field.Name]
			if !ok {
				return fmt.Errorf("field %s not found in schema", field.Name)
			}
			formatted, err := fieldSchema.Format(row[field.Name], arrow.Metadata{})
			if err != nil {
				return err
			}
			batchRow[field.Name] = formatted
		}
		dataToInsert = append(dataToInsert, &dynamicRowSaver{Data: batchRow})
	}
	ctx, cancel := context.WithTimeout(ctx, w.queryTimeout)
	defer cancel()
	tableRef := w.db.Dataset(w.dataset).Table(table)
	inserter := tableRef.Inserter()
	err := inserter.Put(ctx, dataToInsert)
	if err != nil {
		return err
	}
	return nil
}

type loadJobWriter struct {
	db              *bigquery.Client
	dataset         string
	queryTimeout    time.Duration
	fieldTypeMapper warehouse.FieldTypeMapper[SpecificBigQueryType]
}

// NewLoadJobWriter creates a new free tier compatible writer, using load jobs with NDJSON
func NewLoadJobWriter(
	db *bigquery.Client,
	dataset string,
	queryTimeout time.Duration,
	fieldTypeMapper warehouse.FieldTypeMapper[SpecificBigQueryType],
) Writer {
	return &loadJobWriter{
		db:              db,
		dataset:         dataset,
		queryTimeout:    queryTimeout,
		fieldTypeMapper: fieldTypeMapper,
	}
}

// Write implements Writer
func (w *loadJobWriter) Write(
	ctx context.Context,
	table string,
	schema *arrow.Schema,
	rows []map[string]any,
) error {
	if len(rows) == 0 {
		return nil
	}

	// Convert arrow schema to field type map
	fields := map[string]SpecificBigQueryType{}
	for _, field := range schema.Fields() {
		fieldSchema, err := w.fieldTypeMapper.ArrowToWarehouse(
			warehouse.ArrowType{
				ArrowDataType: field.Type,
				Nullable:      field.Nullable,
			},
		)
		if err != nil {
			return err
		}
		fields[field.Name] = fieldSchema
	}

	// Format data and convert to NDJSON
	buf, err := w.formatRowsToNDJSON(schema, rows, fields)
	if err != nil {
		return err
	}

	// Create load job
	ctx, cancel := context.WithTimeout(ctx, w.queryTimeout)
	defer cancel()

	tableRef := w.db.Dataset(w.dataset).Table(table)
	source := bigquery.NewReaderSource(buf)
	source.SourceFormat = bigquery.JSON

	loader := tableRef.LoaderFrom(source)
	loader.WriteDisposition = bigquery.WriteAppend

	// Run the load job
	job, err := loader.Run(ctx)
	if err != nil {
		return fmt.Errorf("error starting load job: %w", err)
	}

	// Wait for the job to complete
	status, err := job.Wait(ctx)
	if err != nil {
		return fmt.Errorf("error waiting for load job: %w", err)
	}

	if status.Err() != nil {
		return newLoadJobError(job.ID(), status)
	}

	return nil
}

// formatRowsToNDJSON formats rows to NDJSON format
func (w *loadJobWriter) formatRowsToNDJSON(
	schema *arrow.Schema,
	rows []map[string]any,
	fields map[string]SpecificBigQueryType,
) (*bytes.Buffer, error) {
	var buf bytes.Buffer
	for _, row := range rows {
		formattedRow := map[string]any{}
		for _, field := range schema.Fields() {
			fieldSchema, ok := fields[field.Name]
			if !ok {
				return nil, fmt.Errorf("field %s not found in schema", field.Name)
			}
			formatted, err := fieldSchema.Format(row[field.Name], arrow.Metadata{})
			if err != nil {
				return nil, err
			}
			formattedRow[field.Name] = formatted
		}

		// Convert row to JSON and write to buffer
		jsonData, err := json.Marshal(formattedRow)
		if err != nil {
			return nil, fmt.Errorf("error marshaling row to JSON: %w", err)
		}
		buf.Write(jsonData)
		buf.WriteByte('\n')
	}

	return &buf, nil
}

// maxLoadJobErrorDetails is the number of detailed job errors listed in a load job failure message.
const maxLoadJobErrorDetails = 5

// safeMessageTemplates maps known BigQuery message shapes to a safe text without
// any value (BigQuery may quote rejected row data in messages).
var safeMessageTemplates = []struct {
	re   *regexp.Regexp
	text func(m []string) string
}{
	{
		regexp.MustCompile(`^Too many errors encountered\. Limit is: \d+\.?$`),
		func([]string) string { return "Too many errors encountered" },
	},
	{
		regexp.MustCompile(
			`^Error while reading data, error message: JSON table encountered too many errors, giving up\. ` +
				`Rows: \d+; errors: \d+\. Please look into the errors\[\] collection for more details\.?$`,
		),
		func([]string) string {
			return "JSON table encountered too many errors, giving up; see the job's errors[] collection"
		},
	},
	{
		regexp.MustCompile(
			`^(?:Error while reading data, error message: )?JSON parsing error in row starting at position \d+(?:\b.*)?$`,
		),
		func([]string) string { return "JSON parsing error" },
	},
	{
		regexp.MustCompile(`^no such field(?:\b.*)?$`),
		func([]string) string { return "no such field" },
	},
	{
		regexp.MustCompile(`^(?:Error while reading data, error message: )?Invalid ([A-Za-z0-9_]+)\b.*$`),
		func(m []string) string { return "Invalid " + m[1] },
	},
}

// safeMessage returns the message reduced to a known template, or false when
// the message is not of a known safe form.
func safeMessage(msg string) (string, bool) {
	msg = strings.TrimSpace(msg)
	for _, t := range safeMessageTemplates {
		if m := t.re.FindStringSubmatch(msg); m != nil {
			return t.text(m), true
		}
	}
	return "", false
}

// describeLoadJobError renders one error as safe text: a known message template
// when recognized, otherwise reason and location with the message withheld.
func describeLoadJobError(message, reason, location string) string {
	parts := make([]string, 0, 3)
	if text, ok := safeMessage(message); ok {
		parts = append(parts, text)
	} else if strings.TrimSpace(message) != "" {
		parts = append(parts, "message withheld")
	}
	if reason != "" {
		parts = append(parts, "reason: "+reason)
	}
	if location != "" {
		parts = append(parts, "location: "+location)
	}
	if len(parts) == 0 {
		return "no details"
	}
	return strings.Join(parts, ", ")
}

// loadJobError is a load job failure with a safe, value-free text. The original
// error is reachable through Unwrap but never rendered.
type loadJobError struct {
	text  string
	cause error
}

func (e *loadJobError) Error() string { return e.text }

func (e *loadJobError) Unwrap() error { return e.cause }

func newLoadJobError(jobID string, status *bigquery.JobStatus) error {
	return buildLoadJobError(jobID, status.Err(), status.Errors)
}

func buildLoadJobError(jobID string, cause error, details []*bigquery.Error) error {
	var sb strings.Builder
	fmt.Fprintf(&sb, "load job failed (job id: %s)", jobID)
	listed := make([]string, 0, maxLoadJobErrorDetails)
	nonNil := 0
	for _, d := range details {
		if d == nil {
			continue
		}
		nonNil++
		if len(listed) < maxLoadJobErrorDetails {
			listed = append(listed, describeLoadJobError(d.Message, d.Reason, d.Location))
		}
	}
	if nonNil == 0 {
		if cause != nil {
			var bqErr *bigquery.Error
			if errors.As(cause, &bqErr) && bqErr != nil {
				sb.WriteString(": " + describeLoadJobError(bqErr.Message, bqErr.Reason, bqErr.Location))
			} else {
				sb.WriteString(": " + describeLoadJobError(cause.Error(), "", ""))
			}
		}
		return &loadJobError{text: sb.String(), cause: cause}
	}
	sb.WriteString(": ")
	for i, l := range listed {
		if i > 0 {
			sb.WriteString("; ")
		}
		fmt.Fprintf(&sb, "[%d] %s", i+1, l)
	}
	if rest := nonNil - len(listed); rest > 0 {
		fmt.Fprintf(&sb, "; and %d more errors", rest)
	}
	return &loadJobError{text: sb.String(), cause: cause}
}
