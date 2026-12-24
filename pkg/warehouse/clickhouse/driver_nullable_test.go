package clickhouse

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/d8a-tech/d8a/pkg/warehouse/meta"
)

var nullableMetadata = arrow.NewMetadata([]string{meta.ClickhouseNullableMetadata}, []string{"true"})

func (suite *ClickHouseTestSuite) readNullableFloats(table, column string) map[string]sql.NullFloat64 {
	db := clickhouse.OpenDB(suite.opts)
	defer func() { suite.Require().NoError(db.Close()) }()
	rows, err := db.Query(fmt.Sprintf("SELECT id, %s FROM testdb.%s", column, table))
	suite.Require().NoError(err)
	defer func() { suite.Require().NoError(rows.Close()) }()
	out := map[string]sql.NullFloat64{}
	for rows.Next() {
		var id string
		var value sql.NullFloat64
		suite.Require().NoError(rows.Scan(&id, &value))
		out[id] = value
	}
	suite.Require().NoError(rows.Err())
	return out
}

func (suite *ClickHouseTestSuite) TestNullableOptInKeepsNullDistinctFromZero() {
	// given: an opted-in nullable column next to one with the default mapping
	tableName := "test_nullable_opt_in"
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.BinaryTypes.String},
		{Name: "measured", Type: arrow.PrimitiveTypes.Float64, Nullable: true, Metadata: nullableMetadata},
		{Name: "defaulted", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	suite.Require().NoError(suite.driver.CreateTable(tableName, schema))

	// when
	err := suite.driver.Write(context.Background(), tableName, schema, []map[string]any{
		{"id": "missing", "measured": nil, "defaulted": nil},
		{"id": "zero", "measured": 0.0, "defaulted": 0.0},
		{"id": "value", "measured": 2.5, "defaulted": 2.5},
	})

	// then: the opted-in column stores NULL; the default mapping stores 0 for a missing value
	suite.Require().NoError(err)
	measured := suite.readNullableFloats(tableName, "measured")
	suite.False(measured["missing"].Valid)
	suite.Equal(sql.NullFloat64{Float64: 0, Valid: true}, measured["zero"])
	suite.Equal(sql.NullFloat64{Float64: 2.5, Valid: true}, measured["value"])
	defaulted := suite.readNullableFloats(tableName, "defaulted")
	suite.Equal(sql.NullFloat64{Float64: 0, Valid: true}, defaulted["missing"])
	// and the table's schema reads back without missing columns
	missing, err := suite.driver.MissingColumns(tableName, schema)
	suite.Require().NoError(err)
	suite.Empty(missing)
}

func (suite *ClickHouseTestSuite) TestNullableOptInColumnAddedToExistingRows() {
	// given: a table with rows written before the column existed
	tableName := "test_nullable_add_column"
	before := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.BinaryTypes.String}}, nil)
	suite.Require().NoError(suite.driver.CreateTable(tableName, before))
	historical := []map[string]any{{"id": "historical"}}
	suite.Require().NoError(suite.driver.Write(context.Background(), tableName, before, historical))
	field := arrow.Field{Name: "measured", Type: arrow.PrimitiveTypes.Float64, Nullable: true, Metadata: nullableMetadata}
	after := arrow.NewSchema(append(before.Fields(), field), nil)

	// when
	missing, err := suite.driver.MissingColumns(tableName, after)
	suite.Require().NoError(err)
	suite.Require().Len(missing, 1)
	suite.Require().NoError(suite.driver.AddColumn(tableName, missing[0]))
	// a migration runs before writers start; a fresh driver reads the migrated table
	writer, err := NewClickHouseTableDriver(suite.opts, "testdb", WithOrderBy([]string{"tuple()"}))
	suite.Require().NoError(err)
	suite.Require().NoError(writer.Write(context.Background(), tableName, after, []map[string]any{
		{"id": "new", "measured": 0.0},
		{"id": "new-missing", "measured": nil},
	}))

	// then: historical rows read as NULL, not as 0
	values := suite.readNullableFloats(tableName, "measured")
	suite.False(values["historical"].Valid)
	suite.Equal(sql.NullFloat64{Float64: 0, Valid: true}, values["new"])
	suite.False(values["new-missing"].Valid)
	var columnType string
	db := clickhouse.OpenDB(suite.opts)
	defer func() { suite.Require().NoError(db.Close()) }()
	suite.Require().NoError(db.QueryRow(
		"SELECT type FROM system.columns WHERE database = 'testdb' AND table = ? AND name = 'measured'", tableName,
	).Scan(&columnType))
	suite.Equal("Nullable(Float64)", columnType)
}
