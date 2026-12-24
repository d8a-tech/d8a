# ClickHouse

ClickHouse is a fast, open-source column-oriented database management system. Configuring d8a to use ClickHouse is straightforward and requires no external setup.

## Configuration

:::info Tip
   Full configuration reference is available [here](/articles/config#--warehouse-clickhouse-database).
:::

Add the following to your `config.yaml` file:

```yaml
warehouse:
  driver: clickhouse
  clickhouse:
    host: localhost
    port: "9000"
    database: d8a
    username: default
    password: "your-password"
```

## Important notes

- **Engine Support**: d8a currently supports only the `MergeTree` engine. Tables are created with `ENGINE = MergeTree()`.
- **Distributed/Replicated Setups**: Distributed and Replicated table setups are not supported at the moment. Use a single ClickHouse instance or request this feature in GitHub issues.
- **Nullability**: Nullable columns from the schema in Clickhouse are stored as `NOT NULL` with `DEFAULT`. This avoids [`Nullable(T)` storage overhead](https://clickhouse.com/docs/optimize/avoid-nullable-columns) while preserving semantic nullability. Missing or `nil` values are automatically converted to type-specific defaults (e.g., `''` for strings, `0` for numbers, `'1970-01-01'` for dates). Columns that opt in with the `d8a.warehouse.clickhouse.nullable` [metadata key](#metadata) are stored as `Nullable(T)` instead, so a missing value stays `NULL` and is distinct from a real `0` or `''`.

## Metadata

ClickHouse-specific optimizations can be applied via Arrow field metadata (this information is usable for developers implementing new columns, currently this cannot be controlled from configuration):

| Metadata Key | Value | Description |
|--------------|-------|-------------|
| `d8a.warehouse.clickhouse.low_cardinality` | `"true"` | Wraps the column type as `LowCardinality(T)` for improved storage efficiency and query performance on columns with low cardinality. Applies to any type supported by Clickhouse; |
| `d8a.warehouse.clickhouse.codec` | `"CODEC(Delta, ZSTD)"` | Appends a CODEC clause to the column definition in ClickHouse DDL. The value should be a complete CODEC clause (e.g., `CODEC(Delta, ZSTD)` or `CODEC(Delta)`). Use the `meta.Codec(codec, compressionAlg)` helper function to generate the value. Codec metadata does not affect semantic schema compatibility checks. |
| `d8a.warehouse.clickhouse.nullable` | `"true"` | Stores a nullable scalar field as `Nullable(T)` without a `DEFAULT`. `nil` is written as `NULL`, and rows written before the column was added read as `NULL`. Use it only where a missing value must stay distinguishable from the type's default (for example, a measured `0`), as `Nullable(T)` adds storage and query overhead. Ignored on non-nullable fields, arrays and structs. |

## Verifying your setup

After configuring ClickHouse, start d8a and check the logs. You should see messages indicating successful connection to ClickHouse.

