-- Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
-- Boundary: postgres (medium wire, direction inbound, control both_ours, fidelity lossless).
-- Standard: postgres-errorresponse. Discriminator: D, then C, then n.

-- CANNOT_DROP_REF: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_drop_ref(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot drop ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'CANNOT_DROP_REF',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- TABLE_NOT_FOUND: SQLSTATE 42P01 · usage · never. Optional: ref, namespace, pipeline, seq, tables. Subconditions, by
-- `reason`: AT_SEQUENCE, IN_ANY_BRANCH, AT_STATEMENT_START, IN_TABLE_LIST.
create or replace function @schema@.raise_table_not_found(
  "table" text,
  ref text default null,
  namespace text default null,
  pipeline text default null,
  seq bigint default null,
  tables text[] default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'AT_SEQUENCE' then 'table <table> not found (at sequence)[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]'
    when 'IN_ANY_BRANCH' then 'table <table> not found (in any branch)[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]'
    when 'AT_STATEMENT_START' then 'table <table> not found (at statement start)[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]'
    when 'IN_TABLE_LIST' then 'table <table> not found (in table list)[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]'
    else 'table <table> not found[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]'
  end;
begin
  if reason is not null and reason not in ('AT_SEQUENCE', 'IN_ANY_BRANCH', 'AT_STATEMENT_START', 'IN_TABLE_LIST') then
    raise exception 'TABLE_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42P01',
    message = @schema@.render(template, jsonb_build_object(
      'table', "table", 'ref', ref, 'namespace', namespace, 'pipeline', pipeline, 'seq', seq::text,
      'tables', array_to_string(tables, ', ')
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'TABLE_NOT_FOUND' else 'TABLE_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'ref', ref, 'namespace', namespace, 'pipeline', pipeline, 'seq', seq::text,
        'tables', to_jsonb(tables)::text
      ))
    )::text;
end $$;

-- TABLE_SNAPSHOT_CONFLICT: SQLSTATE 40001 · conflict · transaction.
create or replace function @schema@.raise_table_snapshot_conflict("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('table <table> snapshot conflict', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'TABLE_SNAPSHOT_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;
