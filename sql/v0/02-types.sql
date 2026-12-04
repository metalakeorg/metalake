-- v0 protocol · call records (ADR 0003 §2.3)

-- added file; inline bytes optional, footer optional (FTR-1)
create type @schema@.file_add as (
  table_id uuid,
  file_id bigint,
  path text,
  spec_id int,
  partition jsonb,
  sort_order_id int,
  record_count bigint,
  file_size bigint,
  footer_size int,
  first_row_id bigint,
  stat_field_ids int[],
  lower bytea[],
  upper bytea[],
  null_count bigint[],
  nan_count bigint[],
  value_count bigint[],
  content bytea,
  footer bytea);

create type @schema@.file_ref as (
  table_id uuid,
  file_id bigint);

-- DV-4: replaces the vector from base_seq
create type @schema@.vector_set as (
  table_id uuid,
  file_id bigint,
  base_seq bigint,
  path text,
  content_offset bigint,
  content_size bigint,
  cardinality bigint,
  inline bytea);

-- CMT-6
create type @schema@.table_expect as (
  table_id uuid,
  snapshot_id bigint);

-- CMT-5: seq and whether already applied
create type @schema@.commit_result as (
  commit_seq bigint,
  applied boolean);

-- DV-1: a planned file with its vector
create type @schema@.planned_file as (
  file_id bigint,
  path text,
  spec_id int,
  partition jsonb,
  record_count bigint,
  file_size bigint,
  footer_size int,
  first_row_id bigint,
  content bytea,
  footer bytea,
  vector_begin_seq bigint,
  vector_path text,
  vector_offset bigint,
  vector_size bigint,
  vector_cardinality bigint,
  vector_inline bytea,
  begin_seq bigint);

-- listed_files row: plan fields plus statistics and begin_seq
create type @schema@.listed_file as (
  file_id bigint,
  begin_seq bigint,
  path text,
  spec_id int,
  partition jsonb,
  record_count bigint,
  file_size bigint,
  footer_size int,
  sort_order_id int,
  stat_field_ids int[],
  lower bytea[],
  upper bytea[],
  null_count bigint[],
  nan_count bigint[],
  value_count bigint[],
  content bytea,
  vector_begin_seq bigint,
  vector_path text,
  vector_offset bigint,
  vector_size bigint,
  vector_cardinality bigint,
  vector_inline bytea);
