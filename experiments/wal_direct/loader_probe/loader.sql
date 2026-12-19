-- Reconstruct the pinned native locked data-file query on disposable fixtures.
-- Replace the marked clause only for the selective statistics arm.
SELECT f.id, f.path, f.content, f.row_count, f.file_size, f.deleted_row_count,
       f.updated_time, f.first_row_id, sma.field_id, sma.field_pg_type,
       sma.field_pg_typemod, sma.lower_bound, sma.upper_bound,
       p.partition_field_id, p.partition_field_name, p.value, p.spec_id
FROM (SELECT * FROM lake_table.files
      WHERE table_name OPERATOR(pg_catalog.=) $1 AND content OPERATOR(pg_catalog.=) 0 FOR UPDATE) f
LEFT JOIN (lake_table.data_file_partition_values JOIN lake_table.partition_fields
           USING (table_name, partition_field_id)) p USING (table_name, id)
LEFT JOIN (lake_table.data_file_column_stats s JOIN lake_table.field_id_mappings m
           USING (table_name, field_id)
           JOIN pg_attribute a ON (a.attrelid OPERATOR(pg_catalog.=) m.table_name
               AND a.attnum OPERATOR(pg_catalog.=) m.pg_attnum AND NOT a.attisdropped
               /*SELECTIVE*/)) sma USING (table_name, path)
