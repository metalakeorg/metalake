-- Generated from conditions.toml and transport.toml by metalake-errors-gen: do not edit.
-- Boundary: postgres (medium wire, direction inbound, control both_ours, fidelity lossless).
-- Standard: postgres-errorresponse. Discriminator: D, then C, then n.

-- AMBIGUOUS_CHANGE_FEED_START: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_ambiguous_change_feed_start("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('ambiguous change feed start: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'AMBIGUOUS_CHANGE_FEED_START',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- AMBIGUOUS_POSTGRES_CREDENTIAL: SQLSTATE 28000 · failed · never. Subconditions, by `reason`:
-- CONNECTION_STRING_CREDENTIAL.
create or replace function @schema@.raise_ambiguous_postgres_credential(
  credential text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CONNECTION_STRING_CREDENTIAL' then 'ambiguous postgres credential <credential> (connection string credential)'
    else 'ambiguous postgres credential <credential>'
  end;
begin
  if reason is not null and reason not in ('CONNECTION_STRING_CREDENTIAL') then
    raise exception 'AMBIGUOUS_POSTGRES_CREDENTIAL has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '28000',
    message = @schema@.render(template, jsonb_build_object('credential', credential)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'AMBIGUOUS_POSTGRES_CREDENTIAL' else 'AMBIGUOUS_POSTGRES_CREDENTIAL.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('credential', credential))
    )::text;
end $$;

-- AMBIGUOUS_REFERENCE: SQLSTATE 42702 · usage · never. Optional: column, cause.
create or replace function @schema@.raise_ambiguous_reference(
  "column" text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42702',
    message = @schema@.render('ambiguous reference[, column <column>][: <cause>]', jsonb_build_object(
      'column', "column", 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'AMBIGUOUS_REFERENCE',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'cause', cause))
    )::text;
end $$;

-- AMBIGUOUS_TIME_POINT: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_ambiguous_time_point(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('ambiguous time point: ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'AMBIGUOUS_TIME_POINT',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- ARROW_BATCH_BUILD_FAILED: SQLSTATE XX001 · failed · never.
create or replace function @schema@.raise_arrow_batch_build_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX001',
    message = @schema@.render('arrow batch build failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'ARROW_BATCH_BUILD_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- ARROW_CAST_FAILED: SQLSTATE XX001 · failed · never. Optional: value, type, cause. Subconditions, by `reason`:
-- PARTITION_VALUE_TYPE, DEFAULT_TYPE, UNSUPPORTED_DEFAULT_TYPE, REQUIRED_MISSING, OVERFLOW.
create or replace function @schema@.raise_arrow_cast_failed(
  field text,
  value text default null,
  type text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PARTITION_VALUE_TYPE' then 'arrow cast failed (partition value type): field <field>[, value <value>][, type <type>][: <cause>]'
    when 'DEFAULT_TYPE' then 'arrow cast failed (default type): field <field>[, value <value>][, type <type>][: <cause>]'
    when 'UNSUPPORTED_DEFAULT_TYPE' then 'arrow cast failed (unsupported default type): field <field>[, value <value>][, type <type>][: <cause>]'
    when 'REQUIRED_MISSING' then 'arrow cast failed (required missing): field <field>[, value <value>][, type <type>][: <cause>]'
    when 'OVERFLOW' then 'arrow cast failed (overflow): field <field>[, value <value>][, type <type>][: <cause>]'
    else 'arrow cast failed: field <field>[, value <value>][, type <type>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('PARTITION_VALUE_TYPE', 'DEFAULT_TYPE', 'UNSUPPORTED_DEFAULT_TYPE', 'REQUIRED_MISSING', 'OVERFLOW') then
    raise exception 'ARROW_CAST_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX001',
    message = @schema@.render(template, jsonb_build_object(
      'field', field, 'value', value, 'type', type, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ARROW_CAST_FAILED' else 'ARROW_CAST_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('field', field, 'value', value, 'type', type, 'cause', cause))
    )::text;
end $$;

-- ARROW_READ_FAILED: SQLSTATE XX001 · failed · never.
create or replace function @schema@.raise_arrow_read_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX001',
    message = @schema@.render('arrow read failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'ARROW_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- ARROW_WRITE_FAILED: SQLSTATE XX001 · failed · never. Optional: field.
create or replace function @schema@.raise_arrow_write_failed(
  cause text,
  field text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX001',
    message = @schema@.render('arrow write failed[, field <field>]: <cause>', jsonb_build_object(
      'field', field, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'ARROW_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('field', field, 'cause', cause))
    )::text;
end $$;

-- ARROYO_CHANGE_UNKNOWN: SQLSTATE 22023 · usage · never. Optional: seq.
create or replace function @schema@.raise_arroyo_change_unknown(
  change text,
  seq bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('arroyo change <change> unknown[, seq <seq>]', jsonb_build_object(
      'change', change, 'seq', seq::text
    )),
    detail = jsonb_build_object(
      'condition', 'ARROYO_CHANGE_UNKNOWN',
      'params', jsonb_strip_nulls(jsonb_build_object('change', change, 'seq', seq::text))
    )::text;
end $$;

-- ARTIFACT_CHECKSUM_MISMATCH: SQLSTATE 58M04 · failed · never. Optional: url.
create or replace function @schema@.raise_artifact_checksum_mismatch(
  artifact text,
  value text,
  expected text,
  url text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M04',
    message = @schema@.render('artifact <artifact> checksum mismatch: value <value>, expected <expected>[, url <url>]', jsonb_build_object(
      'artifact', artifact, 'value', value, 'expected', expected, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', 'ARTIFACT_CHECKSUM_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'artifact', artifact, 'value', value, 'expected', expected, 'url', url
      ))
    )::text;
end $$;

-- ARTIFACT_CLIENT_BUILD_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_artifact_client_build_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('artifact client build failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'ARTIFACT_CLIENT_BUILD_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- ARTIFACT_DOWNLOAD_FAILED: SQLSTATE 58030 · failed · call. Optional: url.
create or replace function @schema@.raise_artifact_download_failed(
  artifact text,
  cause text,
  url text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('artifact <artifact> download failed[, url <url>]: <cause>', jsonb_build_object(
      'artifact', artifact, 'url', url, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'ARTIFACT_DOWNLOAD_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('artifact', artifact, 'url', url, 'cause', cause))
    )::text;
end $$;

-- BALLISTA_START_FAILED: SQLSTATE 58000 · failed · never.
create or replace function @schema@.raise_ballista_start_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('ballista start failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'BALLISTA_START_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- BINARY_NOT_FOUND: SQLSTATE 42704 · failed · never. Optional: variable.
create or replace function @schema@.raise_binary_not_found(
  "binary" text,
  variable text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('binary <binary> not found[, variable <variable>]', jsonb_build_object(
      'binary', "binary", 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'BINARY_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('binary', "binary", 'variable', variable))
    )::text;
end $$;

-- BUILD_FEATURE_NOT_ENABLED: SQLSTATE 0A000 · failed · never. Optional: path, credential, url. Subconditions, by
-- `reason`: HDFS, DISTRIBUTED, CLOUD_CREDENTIAL.
create or replace function @schema@.raise_build_feature_not_enabled(
  feature text,
  path text default null,
  credential text default null,
  url text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'HDFS' then 'build feature <feature> not enabled (hdfs)[, path <path>][, credential <credential>]'
    when 'DISTRIBUTED' then 'build feature <feature> not enabled (distributed)[, path <path>][, credential <credential>][, url <url>]'
    when 'CLOUD_CREDENTIAL' then 'build feature <feature> not enabled (cloud credential)[, path <path>][, credential <credential>]'
    else 'build feature <feature> not enabled[, path <path>][, credential <credential>]'
  end;
begin
  if reason is not null and reason not in ('HDFS', 'DISTRIBUTED', 'CLOUD_CREDENTIAL') then
    raise exception 'BUILD_FEATURE_NOT_ENABLED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object(
      'feature', feature, 'path', path, 'credential', credential, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'BUILD_FEATURE_NOT_ENABLED' else 'BUILD_FEATURE_NOT_ENABLED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'feature', feature, 'path', path, 'credential', credential, 'url', url
      ))
    )::text;
end $$;

-- CANNOT_CHANGE_COLUMN_TYPE: SQLSTATE 42804 · usage · never. Optional: from.
create or replace function @schema@.raise_cannot_change_column_type(
  "column" text,
  "to" text,
  engine_type text,
  "from" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42804',
    message = @schema@.render('cannot change column <column> type: to <to>, engine type <engine_type>[, from <from>]', jsonb_build_object(
      'column', "column", 'to', "to", 'engine_type', engine_type, 'from', "from"
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_CHANGE_COLUMN_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'to', "to", 'engine_type', engine_type, 'from', "from"
      ))
    )::text;
end $$;

-- CANNOT_COMMIT_TO_REF: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_commit_to_ref(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot commit to ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'CANNOT_COMMIT_TO_REF',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- CANNOT_DROP_PARTITION_SOURCE_COLUMN: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_drop_partition_source_column("column" text, partition_spec bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot drop partition source column <column>: partition spec <partition_spec>', jsonb_build_object(
      'column', "column", 'partition_spec', partition_spec::text
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_DROP_PARTITION_SOURCE_COLUMN',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'partition_spec', partition_spec::text))
    )::text;
end $$;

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

-- CANNOT_DROP_SESSION_REF: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_drop_session_ref(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot drop session ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'CANNOT_DROP_SESSION_REF',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- CANNOT_MERGE_PARTIAL_COMMIT: SQLSTATE 55000 · conflict · never. Optional: seq.
create or replace function @schema@.raise_cannot_merge_partial_commit(
  commit bigint,
  seq bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot merge partial commit <commit>[, seq <seq>]', jsonb_build_object(
      'commit', commit::text, 'seq', seq::text
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_MERGE_PARTIAL_COMMIT',
      'params', jsonb_strip_nulls(jsonb_build_object('commit', commit::text, 'seq', seq::text))
    )::text;
end $$;

-- CANNOT_MERGE_REF: SQLSTATE 55000 · usage · never. Optional: branch, parent, path. Subconditions, by `reason`:
-- NO_PARENT, PARENT_NOT_MERGEABLE, NOT_CHILD_BRANCH.
create or replace function @schema@.raise_cannot_merge_ref(
  ref text,
  branch text default null,
  parent text default null,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NO_PARENT' then 'cannot merge ref <ref> (no parent)[, branch <branch>][, parent <parent>][, path <path>]'
    when 'PARENT_NOT_MERGEABLE' then 'cannot merge ref <ref> (parent not mergeable)[, branch <branch>][, parent <parent>][, path <path>]'
    when 'NOT_CHILD_BRANCH' then 'cannot merge ref <ref> (not child branch)[, branch <branch>][, parent <parent>][, path <path>]'
    else 'cannot merge ref <ref>[, branch <branch>][, parent <parent>][, path <path>]'
  end;
begin
  if reason is not null and reason not in ('NO_PARENT', 'PARENT_NOT_MERGEABLE', 'NOT_CHILD_BRANCH') then
    raise exception 'CANNOT_MERGE_REF has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object(
      'ref', ref, 'branch', branch, 'parent', parent, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'CANNOT_MERGE_REF' else 'CANNOT_MERGE_REF.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'branch', branch, 'parent', parent, 'path', path))
    )::text;
end $$;

-- CANNOT_MOVE_TO_POINT_WITH_ENGINES: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_move_to_point_with_engines(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot move to point with engines: ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'CANNOT_MOVE_TO_POINT_WITH_ENGINES',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- CANNOT_REGISTER_REJECTED_FILES: SQLSTATE 55000 · usage · never. Optional: problems.
create or replace function @schema@.raise_cannot_register_rejected_files(
  file text,
  count bigint,
  problems text[] default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot register rejected files: count <count>, file <file>[, problems <problems>]', jsonb_build_object(
      'file', file, 'count', count::text, 'problems', array_to_string(problems, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_REGISTER_REJECTED_FILES',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'file', file, 'count', count::text, 'problems', to_jsonb(problems)::text
      ))
    )::text;
end $$;

-- CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES: SQLSTATE 28000 · failed · never.
create or replace function @schema@.raise_cannot_send_credential_to_unverified_postgres(credential text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '28000',
    message = @schema@.render('cannot send credential <credential> to unverified postgres', jsonb_build_object(
      'credential', credential
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_SEND_CREDENTIAL_TO_UNVERIFIED_POSTGRES',
      'params', jsonb_strip_nulls(jsonb_build_object('credential', credential))
    )::text;
end $$;

-- CANNOT_SEND_CREDENTIAL_UNENCRYPTED: SQLSTATE 55006 · usage · never. Optional: engine_type.
create or replace function @schema@.raise_cannot_send_credential_unencrypted(
  engine text,
  engine_type text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55006',
    message = @schema@.render('cannot send credential unencrypted: engine <engine>[, engine type <engine_type>]', jsonb_build_object(
      'engine', engine, 'engine_type', engine_type
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_SEND_CREDENTIAL_UNENCRYPTED',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'engine_type', engine_type))
    )::text;
end $$;

-- CANNOT_SET_COLUMN_NOT_NULL: SQLSTATE 23502 · usage · never.
create or replace function @schema@.raise_cannot_set_column_not_null("column" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '23502',
    message = @schema@.render('cannot set column <column> not null', jsonb_build_object('column', "column")),
    detail = jsonb_build_object(
      'condition', 'CANNOT_SET_COLUMN_NOT_NULL',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column"))
    )::text;
end $$;

-- CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_use_cloud_credential_on_local_postgres(lake text, credential text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot use cloud credential on local postgres: credential <credential>, lake <lake>', jsonb_build_object(
      'lake', lake, 'credential', credential
    )),
    detail = jsonb_build_object(
      'condition', 'CANNOT_USE_CLOUD_CREDENTIAL_ON_LOCAL_POSTGRES',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake, 'credential', credential))
    )::text;
end $$;

-- CANNOT_WRITE_PIPELINE_SOURCE: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_cannot_write_pipeline_source("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('cannot write pipeline source: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'CANNOT_WRITE_PIPELINE_SOURCE',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- CATALOG_ALREADY_EXISTS: SQLSTATE 42P04 · usage · never. Optional: ref.
create or replace function @schema@.raise_catalog_already_exists(
  catalog text,
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P04',
    message = @schema@.render('catalog <catalog> already exists[, ref <ref>]', jsonb_build_object(
      'catalog', catalog, 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'CATALOG_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog, 'ref', ref))
    )::text;
end $$;

-- CATALOG_NOT_EMPTY: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_catalog_not_empty(catalog text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('catalog <catalog> not empty', jsonb_build_object('catalog', catalog)),
    detail = jsonb_build_object(
      'condition', 'CATALOG_NOT_EMPTY',
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog))
    )::text;
end $$;

-- CATALOG_NOT_FOUND: SQLSTATE 3D000 · usage · never. Optional: ref.
create or replace function @schema@.raise_catalog_not_found(
  catalog text,
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '3D000',
    message = @schema@.render('catalog <catalog> not found[, ref <ref>]', jsonb_build_object(
      'catalog', catalog, 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'CATALOG_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog, 'ref', ref))
    )::text;
end $$;

-- CERTIFICATE_COPY_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_certificate_copy_failed(path text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('certificate copy failed: path <path>: <cause>', jsonb_build_object(
      'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'CERTIFICATE_COPY_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'cause', cause))
    )::text;
end $$;

-- CERTIFICATE_NOT_FOUND: SQLSTATE 08001 · failed · never. Optional: file, cause. Subconditions, by `reason`:
-- SYSTEM_ROOTS, ROOT_FILE, NO_CERTIFICATE.
create or replace function @schema@.raise_certificate_not_found(
  certificate text,
  file text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'SYSTEM_ROOTS' then 'certificate <certificate> not found (system roots)[, file <file>][: <cause>]'
    when 'ROOT_FILE' then 'certificate <certificate> not found (root file)[, file <file>][: <cause>]'
    when 'NO_CERTIFICATE' then 'certificate <certificate> not found (no certificate)[, file <file>][: <cause>]'
    else 'certificate <certificate> not found[, file <file>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('SYSTEM_ROOTS', 'ROOT_FILE', 'NO_CERTIFICATE') then
    raise exception 'CERTIFICATE_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '08001',
    message = @schema@.render(template, jsonb_build_object('certificate', certificate, 'file', file, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'CERTIFICATE_NOT_FOUND' else 'CERTIFICATE_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('certificate', certificate, 'file', file, 'cause', cause))
    )::text;
end $$;

-- CHANGE_FEED_ROWS_NOT_AVAILABLE: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_change_feed_rows_not_available("row" bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('change feed rows not available: row <row>', jsonb_build_object('row', "row"::text)),
    detail = jsonb_build_object(
      'condition', 'CHANGE_FEED_ROWS_NOT_AVAILABLE',
      'params', jsonb_strip_nulls(jsonb_build_object('row', "row"::text))
    )::text;
end $$;

-- CLI_OUTPUT_WRITE_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_cli_output_write_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('cli output write failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'CLI_OUTPUT_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- CLOUD_CREDENTIAL_FAILED: SQLSTATE 28000 · failed · call. Optional: provider, part, host, url, path, value, status,
-- variable, cause. Subconditions, by `reason`: LOCATION, MALFORMED_ANSWER, NOT_CONFIGURED, OWN_CREDENTIAL,
-- SERVICE_ACCOUNT_KEY, TOKEN_SERVICE_REFUSED, TOKEN_SERVICE_UNREACHABLE.
create or replace function @schema@.raise_cloud_credential_failed(
  provider text default null,
  part text default null,
  host text default null,
  url text default null,
  path text default null,
  value text default null,
  status bigint default null,
  variable text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'LOCATION' then 'cloud credential failed (location)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'MALFORMED_ANSWER' then 'cloud credential failed (malformed answer)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'NOT_CONFIGURED' then 'cloud credential failed (not configured)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'OWN_CREDENTIAL' then 'cloud credential failed (own credential)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'SERVICE_ACCOUNT_KEY' then 'cloud credential failed (service account key)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'TOKEN_SERVICE_REFUSED' then 'cloud credential failed (token service refused)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    when 'TOKEN_SERVICE_UNREACHABLE' then 'cloud credential failed (token service unreachable)[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
    else 'cloud credential failed[, provider <provider>][, part <part>][, host <host>][, url <url>][, path <path>][, value <value>][, status <status>][, variable <variable>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('LOCATION', 'MALFORMED_ANSWER', 'NOT_CONFIGURED', 'OWN_CREDENTIAL', 'SERVICE_ACCOUNT_KEY', 'TOKEN_SERVICE_REFUSED', 'TOKEN_SERVICE_UNREACHABLE') then
    raise exception 'CLOUD_CREDENTIAL_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '28000',
    message = @schema@.render(template, jsonb_build_object(
      'provider', provider, 'part', part, 'host', host, 'url', url, 'path', path, 'value', value,
      'status', status::text, 'variable', variable, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'CLOUD_CREDENTIAL_FAILED' else 'CLOUD_CREDENTIAL_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'provider', provider, 'part', part, 'host', host, 'url', url, 'path', path, 'value', value,
        'status', status::text, 'variable', variable, 'cause', cause
      ))
    )::text;
end $$;

-- COLUMN_ALREADY_EXISTS: SQLSTATE 42701 · usage · never. Optional: to.
create or replace function @schema@.raise_column_already_exists(
  "column" text,
  "table" text,
  "to" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42701',
    message = @schema@.render('column <column> already exists: table <table>[, to <to>]', jsonb_build_object(
      'column', "column", 'table', "table", 'to', "to"
    )),
    detail = jsonb_build_object(
      'condition', 'COLUMN_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'table', "table", 'to', "to"))
    )::text;
end $$;

-- COLUMN_NOT_FOUND: SQLSTATE 42703 · usage · never. Optional: table, usage, path. Subconditions, by `reason`: FIELD_ID.
create or replace function @schema@.raise_column_not_found(
  "column" text,
  "table" text default null,
  usage text default null,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'FIELD_ID' then 'column <column> not found (field id)[, table <table>][, usage <usage>][, path <path>]'
    else 'column <column> not found[, table <table>][, usage <usage>][, path <path>]'
  end;
begin
  if reason is not null and reason not in ('FIELD_ID') then
    raise exception 'COLUMN_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42703',
    message = @schema@.render(template, jsonb_build_object(
      'column', "column", 'table', "table", 'usage', usage, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'COLUMN_NOT_FOUND' else 'COLUMN_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'table', "table", 'usage', usage, 'path', path
      ))
    )::text;
end $$;

-- COLUMN_TYPE_MISMATCH: SQLSTATE 42804 · usage · never. Optional: cause.
create or replace function @schema@.raise_column_type_mismatch(
  "column" text,
  given_type text,
  expected_type text,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42804',
    message = @schema@.render('column <column> type mismatch: given type <given_type>, expected type <expected_type>[: <cause>]', jsonb_build_object(
      'column', "column", 'given_type', given_type, 'expected_type', expected_type, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'COLUMN_TYPE_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'given_type', given_type, 'expected_type', expected_type, 'cause', cause
      ))
    )::text;
end $$;

-- COMMIT_TIME_NOT_TRACKED: SQLSTATE 0A000 · failed · never. Optional: seq.
create or replace function @schema@.raise_commit_time_not_tracked(
  postgres text,
  seq bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('commit time not tracked: postgres <postgres>[, seq <seq>]', jsonb_build_object(
      'postgres', postgres, 'seq', seq::text
    )),
    detail = jsonb_build_object(
      'condition', 'COMMIT_TIME_NOT_TRACKED',
      'params', jsonb_strip_nulls(jsonb_build_object('postgres', postgres, 'seq', seq::text))
    )::text;
end $$;

-- CONCURRENT_FILE_ADD: SQLSTATE 40001 · conflict · transaction. Optional: path.
create or replace function @schema@.raise_concurrent_file_add(
  file text,
  path text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('concurrent file <file> add[, path <path>]', jsonb_build_object(
      'file', file, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', 'CONCURRENT_FILE_ADD',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'path', path))
    )::text;
end $$;

-- CONCURRENT_FILE_REMOVE: SQLSTATE 40001 · conflict · transaction. Optional: table.
create or replace function @schema@.raise_concurrent_file_remove(
  file text,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('concurrent file <file> remove[, table <table>]', jsonb_build_object(
      'file', file, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'CONCURRENT_FILE_REMOVE',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'table', "table"))
    )::text;
end $$;

-- CONCURRENT_RESULT_READ: SQLSTATE 40001 · conflict · transaction. Optional: row.
create or replace function @schema@.raise_concurrent_result_read(
  "row" bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('concurrent result read[, row <row>]', jsonb_build_object('row', "row"::text)),
    detail = jsonb_build_object(
      'condition', 'CONCURRENT_RESULT_READ',
      'params', jsonb_strip_nulls(jsonb_build_object('row', "row"::text))
    )::text;
end $$;

-- CONCURRENT_TABLE_DROP: SQLSTATE 40001 · conflict · transaction. Optional: ref.
create or replace function @schema@.raise_concurrent_table_drop(
  "table" text,
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('concurrent table <table> drop[, ref <ref>]', jsonb_build_object(
      'table', "table", 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'CONCURRENT_TABLE_DROP',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'ref', ref))
    )::text;
end $$;

-- CURSOR_FILE_READ_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_cursor_file_read_failed(file text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('cursor file read failed: file <file>: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'CURSOR_FILE_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- CURSOR_FILE_WRITE_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_cursor_file_write_failed(file text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('cursor file write failed: file <file>: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'CURSOR_FILE_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- DATAFUSION_ERROR: SQLSTATE XX000 · failed · never.
create or replace function @schema@.raise_datafusion_error(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX000',
    message = @schema@.render('datafusion error: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'DATAFUSION_ERROR',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- DELETION_VECTOR_CONFLICT: SQLSTATE 40001 · conflict · transaction.
create or replace function @schema@.raise_deletion_vector_conflict(file text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('deletion vector conflict: file <file>', jsonb_build_object('file', file)),
    detail = jsonb_build_object(
      'condition', 'DELETION_VECTOR_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file))
    )::text;
end $$;

-- DELETION_VECTOR_CORRUPTED: SQLSTATE XX001 · failed · never. Subconditions, by `reason`: MALFORMED_CONTENT.
create or replace function @schema@.raise_deletion_vector_corrupted(
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED_CONTENT' then 'deletion vector corrupted (malformed content)'
    else 'deletion vector corrupted'
  end;
begin
  if reason is null or reason not in ('MALFORMED_CONTENT') then
    raise exception 'DELETION_VECTOR_CORRUPTED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX001',
    message = @schema@.render(template, jsonb_build_object()),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'DELETION_VECTOR_CORRUPTED' else 'DELETION_VECTOR_CORRUPTED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object())
    )::text;
end $$;

-- DELETION_VECTOR_INTENT_EXPIRED: SQLSTATE 40001 · conflict · transaction.
create or replace function @schema@.raise_deletion_vector_intent_expired(deletion_vector text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('deletion vector <deletion_vector> intent expired', jsonb_build_object(
      'deletion_vector', deletion_vector
    )),
    detail = jsonb_build_object(
      'condition', 'DELETION_VECTOR_INTENT_EXPIRED',
      'params', jsonb_strip_nulls(jsonb_build_object('deletion_vector', deletion_vector))
    )::text;
end $$;

-- DEPENDENT_REF_NOT_FOUND: SQLSTATE 42704 · usage · call. Optional: table.
create or replace function @schema@.raise_dependent_ref_not_found(
  ref text,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('dependent ref <ref> not found[, table <table>]', jsonb_build_object(
      'ref', ref, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'DEPENDENT_REF_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'table', "table"))
    )::text;
end $$;

-- DUPLICATE_PARTITION_FIELD: SQLSTATE 42710 · usage · never. Optional: column.
create or replace function @schema@.raise_duplicate_partition_field(
  partition_field text,
  field text,
  "column" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42710',
    message = @schema@.render('duplicate partition field <partition_field>: field <field>[, column <column>]', jsonb_build_object(
      'partition_field', partition_field, 'field', field, 'column', "column"
    )),
    detail = jsonb_build_object(
      'condition', 'DUPLICATE_PARTITION_FIELD',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'field', field, 'column', "column"
      ))
    )::text;
end $$;

-- DUPLICATE_TIME_TRANSFORM: SQLSTATE 42P16 · usage · never. Optional: expected.
create or replace function @schema@.raise_duplicate_time_transform(
  partition_field text,
  "column" text,
  expected text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P16',
    message = @schema@.render('duplicate time transform: partition field <partition_field>, column <column>[, expected <expected>]', jsonb_build_object(
      'partition_field', partition_field, 'column', "column", 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'DUPLICATE_TIME_TRANSFORM',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'column', "column", 'expected', expected
      ))
    )::text;
end $$;

-- EMPTY_MERGE_SELECTION: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_empty_merge_selection() returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('empty merge selection', jsonb_build_object()),
    detail = jsonb_build_object(
      'condition', 'EMPTY_MERGE_SELECTION',
      'params', jsonb_strip_nulls(jsonb_build_object())
    )::text;
end $$;

-- ENGINE_ACCESS_DENIED: SQLSTATE 28000 · failed · never. Optional: engine_type, status, cause.
create or replace function @schema@.raise_engine_access_denied(
  engine text,
  url text,
  engine_type text default null,
  status bigint default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '28000',
    message = @schema@.render('engine <engine> access denied: url <url>[, engine type <engine_type>][, status <status>][: <cause>]', jsonb_build_object(
      'engine', engine, 'url', url, 'engine_type', engine_type, 'status', status::text, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_ACCESS_DENIED',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'url', url, 'engine_type', engine_type, 'status', status::text, 'cause', cause
      ))
    )::text;
end $$;

-- ENGINE_ALREADY_EXISTS: SQLSTATE 42710 · usage · never.
create or replace function @schema@.raise_engine_already_exists(engine text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42710',
    message = @schema@.render('engine <engine> already exists', jsonb_build_object('engine', engine)),
    detail = jsonb_build_object(
      'condition', 'ENGINE_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine))
    )::text;
end $$;

-- ENGINE_CHECK_FAILED: SQLSTATE 58M01 · failed · never. Optional: option, cause. Subconditions, by `reason`:
-- LAKE_NOT_CHECKED.
create or replace function @schema@.raise_engine_check_failed(
  engine text,
  option text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'LAKE_NOT_CHECKED' then 'engine <engine> check failed (lake not checked)[, option <option>][: <cause>]'
    else 'engine <engine> check failed[, option <option>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('LAKE_NOT_CHECKED') then
    raise exception 'ENGINE_CHECK_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58M01',
    message = @schema@.render(template, jsonb_build_object('engine', engine, 'option', option, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ENGINE_CHECK_FAILED' else 'ENGINE_CHECK_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'option', option, 'cause', cause))
    )::text;
end $$;

-- ENGINE_CREDENTIAL_NOT_FOUND: SQLSTATE F0000 · failed · never.
create or replace function @schema@.raise_engine_credential_not_found(engine text, variable text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('engine <engine> credential not found: variable <variable>', jsonb_build_object(
      'engine', engine, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_CREDENTIAL_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'variable', variable))
    )::text;
end $$;

-- ENGINE_LAKE_NOT_CONFIGURED: SQLSTATE F0000 · failed · never.
create or replace function @schema@.raise_engine_lake_not_configured(engine text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('engine <engine> lake not configured', jsonb_build_object('engine', engine)),
    detail = jsonb_build_object(
      'condition', 'ENGINE_LAKE_NOT_CONFIGURED',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine))
    )::text;
end $$;

-- ENGINE_NOT_FOUND: SQLSTATE 42704 · usage · never. Optional: engines. Subconditions, by `reason`: USING.
create or replace function @schema@.raise_engine_not_found(
  engine text,
  engines text[] default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'USING' then 'engine <engine> not found (using)[, engines <engines>]'
    else 'engine <engine> not found[, engines <engines>]'
  end;
begin
  if reason is not null and reason not in ('USING') then
    raise exception 'ENGINE_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42704',
    message = @schema@.render(template, jsonb_build_object(
      'engine', engine, 'engines', array_to_string(engines, ', ')
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ENGINE_NOT_FOUND' else 'ENGINE_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'engines', to_jsonb(engines)::text))
    )::text;
end $$;

-- ENGINE_REF_MISMATCH: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_engine_ref_mismatch(ref text, engine text, value text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('engine ref <ref> mismatch: engine <engine>, value <value>, expected <expected>', jsonb_build_object(
      'ref', ref, 'engine', engine, 'value', value, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_REF_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'ref', ref, 'engine', engine, 'value', value, 'expected', expected
      ))
    )::text;
end $$;

-- ENGINE_SESSION_EXPIRED: SQLSTATE 08003 · unknown · call. Optional: engine_type.
create or replace function @schema@.raise_engine_session_expired(
  engine text,
  url text,
  engine_type text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08003',
    message = @schema@.render('engine <engine> session expired: url <url>[, engine type <engine_type>]', jsonb_build_object(
      'engine', engine, 'url', url, 'engine_type', engine_type
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_SESSION_EXPIRED',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'url', url, 'engine_type', engine_type))
    )::text;
end $$;

-- ENGINE_STATEMENT_FAILED: SQLSTATE 58M01 · failed · never. Optional: engine, url, status, error_class,
-- engine_sqlstate.
create or replace function @schema@.raise_engine_statement_failed(
  cause text,
  engine text default null,
  url text default null,
  status bigint default null,
  error_class text default null,
  engine_sqlstate text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M01',
    message = @schema@.render('engine statement failed[, engine <engine>][, url <url>][, status <status>][, class <error_class>][, engine sqlstate <engine_sqlstate>]: <cause>', jsonb_build_object(
      'engine', engine, 'url', url, 'status', status::text, 'error_class', error_class,
      'engine_sqlstate', engine_sqlstate, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_STATEMENT_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'url', url, 'status', status::text, 'error_class', error_class,
        'engine_sqlstate', engine_sqlstate, 'cause', cause
      ))
    )::text;
end $$;

-- ENGINE_TLS_SETUP_FAILED: SQLSTATE 08006 · failed · never. Optional: url.
create or replace function @schema@.raise_engine_tls_setup_failed(
  cause text,
  url text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08006',
    message = @schema@.render('engine tls setup failed[, url <url>]: <cause>', jsonb_build_object(
      'url', url, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'ENGINE_TLS_SETUP_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('url', url, 'cause', cause))
    )::text;
end $$;

-- ENGINE_UNAVAILABLE: SQLSTATE 08006 · unknown · call. Optional: engine_type, count, cause. Subconditions, by `reason`:
-- CONNECTION_FAILED, BUSY, TIMEOUT, TRUNCATED_RESPONSE.
create or replace function @schema@.raise_engine_unavailable(
  engine text,
  url text,
  engine_type text default null,
  count bigint default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CONNECTION_FAILED' then 'engine <engine> unavailable (connection failed): url <url>[, engine type <engine_type>][, count <count>][: <cause>]'
    when 'BUSY' then 'engine <engine> unavailable (busy): url <url>[, engine type <engine_type>][, count <count>][: <cause>]'
    when 'TIMEOUT' then 'engine <engine> unavailable (timeout): url <url>[, engine type <engine_type>][, count <count>][: <cause>]'
    when 'TRUNCATED_RESPONSE' then 'engine <engine> unavailable (truncated response): url <url>[, engine type <engine_type>][, count <count>][: <cause>]'
    else 'engine <engine> unavailable: url <url>[, engine type <engine_type>][, count <count>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('CONNECTION_FAILED', 'BUSY', 'TIMEOUT', 'TRUNCATED_RESPONSE') then
    raise exception 'ENGINE_UNAVAILABLE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '08006',
    message = @schema@.render(template, jsonb_build_object(
      'engine', engine, 'url', url, 'engine_type', engine_type, 'count', count::text, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ENGINE_UNAVAILABLE' else 'ENGINE_UNAVAILABLE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'url', url, 'engine_type', engine_type, 'count', count::text, 'cause', cause
      ))
    )::text;
end $$;

-- EPOCH_FILE_NOT_FOUND: SQLSTATE 58P01 · failed · never.
create or replace function @schema@.raise_epoch_file_not_found(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('epoch file not found: path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'EPOCH_FILE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- FIELD_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: table. Subconditions, by `reason`:
-- NAME_ALREADY_EXISTS, NOT_VISIBLE.
create or replace function @schema@.raise_field_conflict(
  field text,
  "table" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NAME_ALREADY_EXISTS' then 'field <field> conflict (name already exists)[, table <table>]'
    when 'NOT_VISIBLE' then 'field <field> conflict (not visible)[, table <table>]'
    else 'field <field> conflict[, table <table>]'
  end;
begin
  if reason is not null and reason not in ('NAME_ALREADY_EXISTS', 'NOT_VISIBLE') then
    raise exception 'FIELD_CONFLICT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '40001',
    message = @schema@.render(template, jsonb_build_object('field', field, 'table', "table")),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'FIELD_CONFLICT' else 'FIELD_CONFLICT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('field', field, 'table', "table"))
    )::text;
end $$;

-- FIELD_PARENT_NOT_FOUND: SQLSTATE 42703 · usage · never. Optional: type, known.
create or replace function @schema@.raise_field_parent_not_found(
  field text,
  "table" text,
  type text default null,
  known text[] default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42703',
    message = @schema@.render('field <field> parent not found: table <table>[, type <type>][, known <known>]', jsonb_build_object(
      'field', field, 'table', "table", 'type', type, 'known', array_to_string(known, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'FIELD_PARENT_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'field', field, 'table', "table", 'type', type, 'known', to_jsonb(known)::text
      ))
    )::text;
end $$;

-- FIELD_TYPE_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: from, to.
create or replace function @schema@.raise_field_type_conflict(
  field text,
  type text,
  "from" text default null,
  "to" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('field <field> type conflict: type <type>[, from <from>][, to <to>]', jsonb_build_object(
      'field', field, 'type', type, 'from', "from", 'to', "to"
    )),
    detail = jsonb_build_object(
      'condition', 'FIELD_TYPE_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('field', field, 'type', type, 'from', "from", 'to', "to"))
    )::text;
end $$;

-- FILE_FORMAT_INVALID: SQLSTATE 22P04 · usage · never. Optional: path, cause.
create or replace function @schema@.raise_file_format_invalid(
  path text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22P04',
    message = @schema@.render('file format invalid[, path <path>][: <cause>]', jsonb_build_object(
      'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'FILE_FORMAT_INVALID',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'cause', cause))
    )::text;
end $$;

-- FILTER_VALUE_TYPE_MISMATCH: SQLSTATE 42804 · usage · never.
create or replace function @schema@.raise_filter_value_type_mismatch("column" text, value text, type text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42804',
    message = @schema@.render('filter value type mismatch: value <value>, column <column>, type <type>, expected <expected>', jsonb_build_object(
      'column', "column", 'value', value, 'type', type, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'FILTER_VALUE_TYPE_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'value', value, 'type', type, 'expected', expected
      ))
    )::text;
end $$;

-- FUNCTION_NOT_FOUND: SQLSTATE 42883 · usage · never. Optional: function, cause.
create or replace function @schema@.raise_function_not_found(
  function text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42883',
    message = @schema@.render('function not found[, function <function>][: <cause>]', jsonb_build_object(
      'function', function, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'FUNCTION_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('function', function, 'cause', cause))
    )::text;
end $$;

-- HISTORY_LIMIT_OUT_OF_RANGE: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_history_limit_out_of_range(value text, max bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('history limit out of range: value <value>, max <max>', jsonb_build_object(
      'value', value, 'max', max::text
    )),
    detail = jsonb_build_object(
      'condition', 'HISTORY_LIMIT_OUT_OF_RANGE',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'max', max::text))
    )::text;
end $$;

-- HOME_DIRECTORY_NOT_FOUND: SQLSTATE 42704 · failed · never. Subconditions, by `reason`: PIPELINE, BINARY.
create or replace function @schema@.raise_home_directory_not_found(
  variable text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PIPELINE' then 'home directory not found (pipeline): variable <variable>'
    when 'BINARY' then 'home directory not found (binary): variable <variable>'
    else 'home directory not found: variable <variable>'
  end;
begin
  if reason is not null and reason not in ('PIPELINE', 'BINARY') then
    raise exception 'HOME_DIRECTORY_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42704',
    message = @schema@.render(template, jsonb_build_object('variable', variable)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'HOME_DIRECTORY_NOT_FOUND' else 'HOME_DIRECTORY_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('variable', variable))
    )::text;
end $$;

-- ICEBERG_ACCESS_DENIED: SQLSTATE 42501 · usage · never. Subconditions, by `reason`: CREDENTIALS_REFUSED,
-- SESSION_REFUSED, UNKNOWN_TOKEN.
create or replace function @schema@.raise_iceberg_access_denied(
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CREDENTIALS_REFUSED' then 'iceberg access denied (credentials refused)'
    when 'SESSION_REFUSED' then 'iceberg access denied (session refused)'
    when 'UNKNOWN_TOKEN' then 'iceberg access denied (unknown token)'
    else 'iceberg access denied'
  end;
begin
  if reason is not null and reason not in ('CREDENTIALS_REFUSED', 'SESSION_REFUSED', 'UNKNOWN_TOKEN') then
    raise exception 'ICEBERG_ACCESS_DENIED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42501',
    message = @schema@.render(template, jsonb_build_object()),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ICEBERG_ACCESS_DENIED' else 'ICEBERG_ACCESS_DENIED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object())
    )::text;
end $$;

-- ICEBERG_COMMIT_CONFLICT: SQLSTATE 40001 · conflict · never.
create or replace function @schema@.raise_iceberg_commit_conflict(reason text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('iceberg commit conflict: <reason>', jsonb_build_object('reason', reason)),
    detail = jsonb_build_object(
      'condition', 'ICEBERG_COMMIT_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('reason', reason))
    )::text;
end $$;

-- ICEBERG_REF_READ_ONLY: SQLSTATE 25006 · usage · never.
create or replace function @schema@.raise_iceberg_ref_read_only(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '25006',
    message = @schema@.render('iceberg ref <ref> read only', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'ICEBERG_REF_READ_ONLY',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- ICEBERG_REQUEST_INVALID: SQLSTATE 22023 · usage · never. Optional: action, feature, part, property, column, field,
-- type, value, expected, partition_spec, format_version, path, cause. Subconditions, by `reason`: COLUMN_MOVED,
-- CREATE_REMOVES_FILES, DUPLICATE_COLUMN, EVOLUTION_WITH_SNAPSHOT, MADE_REQUIRED, MALFORMED, MANY_REFS, MISSING_PART,
-- NEW_COLUMN_NOT_LAST, NOT_ALONE, NOT_FOUND, NO_TABLE_CHANGE, ONLY_AT_CREATE, ONLY_THROUGH_METALAKE,
-- PARTITION_OVER_NEW_COLUMN, SENT_TWICE, SERVER_PROPERTY, SET_AND_REMOVED, SNAPSHOTS_NOT_CHAINED, UNASSERTED_REF,
-- UNSUPPORTED, WITHOUT_COMPANION, WRONG_TARGET.
create or replace function @schema@.raise_iceberg_request_invalid(
  action text default null,
  feature text default null,
  part text default null,
  property text default null,
  "column" text default null,
  field text default null,
  type text default null,
  value text default null,
  expected text default null,
  partition_spec bigint default null,
  format_version text default null,
  path text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'COLUMN_MOVED' then 'iceberg request invalid (column moved)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'CREATE_REMOVES_FILES' then 'iceberg request invalid (create removes files)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'DUPLICATE_COLUMN' then 'iceberg request invalid (duplicate column)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'EVOLUTION_WITH_SNAPSHOT' then 'iceberg request invalid (evolution with snapshot)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'MADE_REQUIRED' then 'iceberg request invalid (made required)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'MALFORMED' then 'iceberg request invalid (malformed)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'MANY_REFS' then 'iceberg request invalid (many refs)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'MISSING_PART' then 'iceberg request invalid (missing part)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'NEW_COLUMN_NOT_LAST' then 'iceberg request invalid (new column not last)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'NOT_ALONE' then 'iceberg request invalid (not alone)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'NOT_FOUND' then 'iceberg request invalid (not found)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'NO_TABLE_CHANGE' then 'iceberg request invalid (no table change)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'ONLY_AT_CREATE' then 'iceberg request invalid (only at create)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'ONLY_THROUGH_METALAKE' then 'iceberg request invalid (only through metalake)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'PARTITION_OVER_NEW_COLUMN' then 'iceberg request invalid (partition over new column)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'SENT_TWICE' then 'iceberg request invalid (sent twice)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'SERVER_PROPERTY' then 'iceberg request invalid (server property)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'SET_AND_REMOVED' then 'iceberg request invalid (set and removed)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'SNAPSHOTS_NOT_CHAINED' then 'iceberg request invalid (snapshots not chained)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'UNASSERTED_REF' then 'iceberg request invalid (unasserted ref)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'UNSUPPORTED' then 'iceberg request invalid (unsupported)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'WITHOUT_COMPANION' then 'iceberg request invalid (without companion)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    when 'WRONG_TARGET' then 'iceberg request invalid (wrong target)[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
    else 'iceberg request invalid[, action <action>][, feature <feature>][, part <part>][, property <property>][, column <column>][, field <field>][, type <type>][, value <value>][, expected <expected>][, partition spec <partition_spec>][, format version <format_version>][, path <path>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('COLUMN_MOVED', 'CREATE_REMOVES_FILES', 'DUPLICATE_COLUMN', 'EVOLUTION_WITH_SNAPSHOT', 'MADE_REQUIRED', 'MALFORMED', 'MANY_REFS', 'MISSING_PART', 'NEW_COLUMN_NOT_LAST', 'NOT_ALONE', 'NOT_FOUND', 'NO_TABLE_CHANGE', 'ONLY_AT_CREATE', 'ONLY_THROUGH_METALAKE', 'PARTITION_OVER_NEW_COLUMN', 'SENT_TWICE', 'SERVER_PROPERTY', 'SET_AND_REMOVED', 'SNAPSHOTS_NOT_CHAINED', 'UNASSERTED_REF', 'UNSUPPORTED', 'WITHOUT_COMPANION', 'WRONG_TARGET') then
    raise exception 'ICEBERG_REQUEST_INVALID has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'action', action, 'feature', feature, 'part', part, 'property', property, 'column', "column", 'field', field,
      'type', type, 'value', value, 'expected', expected, 'partition_spec', partition_spec::text,
      'format_version', format_version, 'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ICEBERG_REQUEST_INVALID' else 'ICEBERG_REQUEST_INVALID.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'action', action, 'feature', feature, 'part', part, 'property', property, 'column', "column", 'field', field,
        'type', type, 'value', value, 'expected', expected, 'partition_spec', partition_spec::text,
        'format_version', format_version, 'path', path, 'cause', cause
      ))
    )::text;
end $$;

-- ICEBERG_ROUTE_NOT_FOUND: SQLSTATE 58P01 · usage · never.
create or replace function @schema@.raise_iceberg_route_not_found(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('iceberg route not found: path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'ICEBERG_ROUTE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- ICEBERG_SERVER_NOT_STOPPED: SQLSTATE 55006 · usage · call. Optional: wait.
create or replace function @schema@.raise_iceberg_server_not_stopped(
  server text,
  url text,
  wait text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55006',
    message = @schema@.render('iceberg server <server> not stopped: url <url>[, wait <wait>]', jsonb_build_object(
      'server', server, 'url', url, 'wait', wait
    )),
    detail = jsonb_build_object(
      'condition', 'ICEBERG_SERVER_NOT_STOPPED',
      'params', jsonb_strip_nulls(jsonb_build_object('server', server, 'url', url, 'wait', wait))
    )::text;
end $$;

-- ICEBERG_SERVER_REF_UPDATE_FAILED: SQLSTATE 08006 · failed · never. Optional: session. Subconditions, by `reason`:
-- NO_RESPONSE.
create or replace function @schema@.raise_iceberg_server_ref_update_failed(
  ref text,
  status bigint,
  pipeline text,
  cause text,
  session text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NO_RESPONSE' then 'iceberg server ref update failed (no response): ref <ref>, status <status>, pipeline <pipeline>[, session <session>]: <cause>'
    else 'iceberg server ref update failed: ref <ref>, status <status>, pipeline <pipeline>[, session <session>]: <cause>'
  end;
begin
  if reason is not null and reason not in ('NO_RESPONSE') then
    raise exception 'ICEBERG_SERVER_REF_UPDATE_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '08006',
    message = @schema@.render(template, jsonb_build_object(
      'ref', ref, 'status', status::text, 'pipeline', pipeline, 'session', session, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ICEBERG_SERVER_REF_UPDATE_FAILED' else 'ICEBERG_SERVER_REF_UPDATE_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'ref', ref, 'status', status::text, 'pipeline', pipeline, 'session', session, 'cause', cause
      ))
    )::text;
end $$;

-- ICEBERG_SERVER_START_FAILED: SQLSTATE 08001 · failed · never. Optional: exit_code, log, wait, files. Subconditions,
-- by `reason`: SPAWN_FAILED, EXITED, TIMEOUT.
create or replace function @schema@.raise_iceberg_server_start_failed(
  cause text,
  exit_code bigint default null,
  log text default null,
  wait text default null,
  files text[] default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'SPAWN_FAILED' then 'iceberg server start failed (spawn failed)[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause>'
    when 'EXITED' then 'iceberg server start failed (exited)[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause>'
    when 'TIMEOUT' then 'iceberg server start failed (timeout)[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause>'
    else 'iceberg server start failed[, exit code <exit_code>][, log <log>][, wait <wait>][, files <files>]: <cause>'
  end;
begin
  if reason is not null and reason not in ('SPAWN_FAILED', 'EXITED', 'TIMEOUT') then
    raise exception 'ICEBERG_SERVER_START_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '08001',
    message = @schema@.render(template, jsonb_build_object(
      'exit_code', exit_code::text, 'log', log, 'wait', wait, 'files', array_to_string(files, ', '), 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ICEBERG_SERVER_START_FAILED' else 'ICEBERG_SERVER_START_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'exit_code', exit_code::text, 'log', log, 'wait', wait, 'files', to_jsonb(files)::text, 'cause', cause
      ))
    )::text;
end $$;

-- IDEMPOTENCY_KEY_TAKEN: SQLSTATE 40001 · conflict · never.
create or replace function @schema@.raise_idempotency_key_taken(key text[], "table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('idempotency key <key> taken: table <table>', jsonb_build_object(
      'key', array_to_string(key, ', '), 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'IDEMPOTENCY_KEY_TAKEN',
      'params', jsonb_strip_nulls(jsonb_build_object('key', to_jsonb(key)::text, 'table', "table"))
    )::text;
end $$;

-- IDEMPOTENCY_VERSION_MISMATCH: SQLSTATE 22023 · usage · never. Optional: expected. Subconditions, by `reason`:
-- MISSING_VERSION, UNEXPECTED_VERSION.
create or replace function @schema@.raise_idempotency_version_mismatch(
  value text,
  expected text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_VERSION' then 'idempotency version mismatch (missing version): value <value>[, expected <expected>]'
    when 'UNEXPECTED_VERSION' then 'idempotency version mismatch (unexpected version): value <value>[, expected <expected>]'
    else 'idempotency version mismatch: value <value>[, expected <expected>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_VERSION', 'UNEXPECTED_VERSION') then
    raise exception 'IDEMPOTENCY_VERSION_MISMATCH has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('value', value, 'expected', expected)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'IDEMPOTENCY_VERSION_MISMATCH' else 'IDEMPOTENCY_VERSION_MISMATCH.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'expected', expected))
    )::text;
end $$;

-- INGEST_INPUT_READ_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_ingest_input_read_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('ingest input read failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'INGEST_INPUT_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- INTERNAL_ERROR_CLIENT: SQLSTATE XX000 · failed · never. Optional: artifact, cause. Subconditions, by `reason`:
-- MISSING_ARTIFACT_CHECKSUM, INVALID_ICEBERG_SERVER_URL, STATE_FILE_SERIALIZE_FAILED, EMPTY_LAUNCH_COMMAND,
-- RUNTIME_START_FAILED, UNEXPECTED_WRITE_RESPONSE, JSON_OUTPUT_SERIALIZE_FAILED, ARROW_STREAM_WRITE_FAILED.
create or replace function @schema@.raise_internal_error_client(
  artifact text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_ARTIFACT_CHECKSUM' then 'internal error (client): missing artifact checksum: artifact <artifact>'
    when 'INVALID_ICEBERG_SERVER_URL' then 'internal error (client): invalid iceberg server url[: <cause>]'
    when 'STATE_FILE_SERIALIZE_FAILED' then 'internal error (client): state file serialize failed'
    when 'EMPTY_LAUNCH_COMMAND' then 'internal error (client): empty launch command'
    when 'RUNTIME_START_FAILED' then 'internal error (client): runtime start failed: <cause>'
    when 'UNEXPECTED_WRITE_RESPONSE' then 'internal error (client): unexpected write response'
    when 'JSON_OUTPUT_SERIALIZE_FAILED' then 'internal error (client): json output serialize failed: <cause>'
    when 'ARROW_STREAM_WRITE_FAILED' then 'internal error (client): arrow stream write failed: <cause>'
    else 'internal error (client)'
  end;
begin
  if reason is null or reason not in ('MISSING_ARTIFACT_CHECKSUM', 'INVALID_ICEBERG_SERVER_URL', 'STATE_FILE_SERIALIZE_FAILED', 'EMPTY_LAUNCH_COMMAND', 'RUNTIME_START_FAILED', 'UNEXPECTED_WRITE_RESPONSE', 'JSON_OUTPUT_SERIALIZE_FAILED', 'ARROW_STREAM_WRITE_FAILED') then
    raise exception 'INTERNAL_ERROR_CLIENT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object('artifact', artifact, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_CLIENT' else 'INTERNAL_ERROR_CLIENT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('artifact', artifact, 'cause', cause))
    )::text;
end $$;

-- INTERNAL_ERROR_COMMIT: SQLSTATE XX000 · failed · never. Optional: field, column, file, seq, footer, prefix, path,
-- kind. Subconditions, by `reason`: DUPLICATE_TABLE_ID, INVALID_FIELD_ID, INVALID_PARTITION_FIELD_ID,
-- INVALID_STATISTICS, PARTITION_VALUE_STATISTICS_MISMATCH, INVALID_INLINE_FILE, FOOTER_SIZE_MISMATCH,
-- INVALID_OWNED_PREFIX, DELETION_VECTOR_OUT_OF_RANGE, INVALID_ID_CLASS, TABLE_NOT_FOUND.
create or replace function @schema@.raise_internal_error_commit(
  field text default null,
  "column" text default null,
  file text default null,
  seq bigint default null,
  footer bigint default null,
  prefix text default null,
  path text default null,
  kind text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'DUPLICATE_TABLE_ID' then 'internal error (commit): duplicate table id'
    when 'INVALID_FIELD_ID' then 'internal error (commit): invalid field id: field <field>'
    when 'INVALID_PARTITION_FIELD_ID' then 'internal error (commit): invalid partition field id: field <field>'
    when 'INVALID_STATISTICS' then 'internal error (commit): invalid statistics[, field <field>][, column <column>][, file <file>]'
    when 'PARTITION_VALUE_STATISTICS_MISMATCH' then 'internal error (commit): partition value statistics mismatch[, file <file>][, seq <seq>]'
    when 'INVALID_INLINE_FILE' then 'internal error (commit): invalid inline file[, file <file>][, seq <seq>]'
    when 'FOOTER_SIZE_MISMATCH' then 'internal error (commit): footer size mismatch: seq <seq>, footer <footer>[, file <file>]'
    when 'INVALID_OWNED_PREFIX' then 'internal error (commit): invalid owned prefix[, prefix <prefix>]'
    when 'DELETION_VECTOR_OUT_OF_RANGE' then 'internal error (commit): deletion vector out of range: file <file>[, seq <seq>][, path <path>]'
    when 'INVALID_ID_CLASS' then 'internal error (commit): invalid id class: kind <kind>'
    when 'TABLE_NOT_FOUND' then 'internal error (commit): table not found'
    else 'internal error (commit)'
  end;
begin
  if reason is null or reason not in ('DUPLICATE_TABLE_ID', 'INVALID_FIELD_ID', 'INVALID_PARTITION_FIELD_ID', 'INVALID_STATISTICS', 'PARTITION_VALUE_STATISTICS_MISMATCH', 'INVALID_INLINE_FILE', 'FOOTER_SIZE_MISMATCH', 'INVALID_OWNED_PREFIX', 'DELETION_VECTOR_OUT_OF_RANGE', 'INVALID_ID_CLASS', 'TABLE_NOT_FOUND') then
    raise exception 'INTERNAL_ERROR_COMMIT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'field', field, 'column', "column", 'file', file, 'seq', seq::text, 'footer', footer::text, 'prefix', prefix,
      'path', path, 'kind', kind
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_COMMIT' else 'INTERNAL_ERROR_COMMIT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'field', field, 'column', "column", 'file', file, 'seq', seq::text, 'footer', footer::text, 'prefix', prefix,
        'path', path, 'kind', kind
      ))
    )::text;
end $$;

-- INTERNAL_ERROR_ENGINE: SQLSTATE XX000 · failed · never. Optional: url, cause. Subconditions, by `reason`:
-- MALFORMED_RESPONSE.
create or replace function @schema@.raise_internal_error_engine(
  url text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED_RESPONSE' then 'internal error (engine): malformed response[, url <url>][: <cause>]'
    else 'internal error (engine)'
  end;
begin
  if reason is null or reason not in ('MALFORMED_RESPONSE') then
    raise exception 'INTERNAL_ERROR_ENGINE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object('url', url, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_ENGINE' else 'INTERNAL_ERROR_ENGINE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('url', url, 'cause', cause))
    )::text;
end $$;

-- INTERNAL_ERROR_ICEBERG_SERVER: SQLSTATE XX000 · failed · never. Optional: cause, path, field, file, seq, pipeline,
-- ref, status. Subconditions, by `reason`: MALFORMED_MANIFEST, DELETE_FILE_WRITE_FAILED,
-- TABLE_METADATA_SERIALIZE_FAILED, PARTITION_SOURCE_NOT_FOUND, PARTITION_VALUE_TYPE_MISMATCH, MISSING_FILE_CONTENT,
-- SNAPSHOT_DEFINITION_NOT_FOUND, REF_UPDATE_FAILED.
create or replace function @schema@.raise_internal_error_iceberg_server(
  cause text default null,
  path text default null,
  field text default null,
  file text default null,
  seq bigint default null,
  pipeline text default null,
  ref text default null,
  status bigint default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED_MANIFEST' then 'internal error (iceberg server): malformed manifest[: <cause>]'
    when 'DELETE_FILE_WRITE_FAILED' then 'internal error (iceberg server): delete file write failed: <cause>'
    when 'TABLE_METADATA_SERIALIZE_FAILED' then 'internal error (iceberg server): table metadata serialize failed: path <path>: <cause>'
    when 'PARTITION_SOURCE_NOT_FOUND' then 'internal error (iceberg server): partition source not found: field <field>'
    when 'PARTITION_VALUE_TYPE_MISMATCH' then 'internal error (iceberg server): partition value type mismatch: file <file>'
    when 'MISSING_FILE_CONTENT' then 'internal error (iceberg server): missing file content: file <file>'
    when 'SNAPSHOT_DEFINITION_NOT_FOUND' then 'internal error (iceberg server): snapshot definition not found: seq <seq>'
    when 'REF_UPDATE_FAILED' then 'internal error (iceberg server): ref update failed: pipeline <pipeline>, ref <ref>, status <status>'
    else 'internal error (iceberg server)'
  end;
begin
  if reason is null or reason not in ('MALFORMED_MANIFEST', 'DELETE_FILE_WRITE_FAILED', 'TABLE_METADATA_SERIALIZE_FAILED', 'PARTITION_SOURCE_NOT_FOUND', 'PARTITION_VALUE_TYPE_MISMATCH', 'MISSING_FILE_CONTENT', 'SNAPSHOT_DEFINITION_NOT_FOUND', 'REF_UPDATE_FAILED') then
    raise exception 'INTERNAL_ERROR_ICEBERG_SERVER has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'cause', cause, 'path', path, 'field', field, 'file', file, 'seq', seq::text, 'pipeline', pipeline, 'ref', ref,
      'status', status::text
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_ICEBERG_SERVER' else 'INTERNAL_ERROR_ICEBERG_SERVER.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'cause', cause, 'path', path, 'field', field, 'file', file, 'seq', seq::text, 'pipeline', pipeline, 'ref', ref,
        'status', status::text
      ))
    )::text;
end $$;

-- INTERNAL_ERROR_LAKE: SQLSTATE XX000 · failed · never. Optional: value, field, engine_type, key, point, seq, table,
-- snapshot, part, cause. Subconditions, by `reason`: MALFORMED_PARTITION_FIELD, PARTITION_SOURCE_NOT_FOUND,
-- MISSING_NESTED_FIELD, MALFORMED_COMMIT_CHANGE, COMMIT_TIME_OUT_OF_RANGE, TABLE_SNAPSHOT_NOT_FOUND,
-- TABLE_DEFINITION_NOT_FOUND, NEW_REF_NOT_FOUND, MALFORMED_TABLE_DEFINITION.
create or replace function @schema@.raise_internal_error_lake(
  value text default null,
  field text default null,
  engine_type text default null,
  key text[] default null,
  point text default null,
  seq bigint default null,
  "table" text default null,
  snapshot bigint default null,
  part text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED_PARTITION_FIELD' then 'internal error (lake): malformed partition field[, value <value>][, field <field>]'
    when 'PARTITION_SOURCE_NOT_FOUND' then 'internal error (lake): partition source not found'
    when 'MISSING_NESTED_FIELD' then 'internal error (lake): missing nested field: engine type <engine_type>'
    when 'MALFORMED_COMMIT_CHANGE' then 'internal error (lake): malformed commit change[, value <value>][, key <key>][, point <point>]'
    when 'COMMIT_TIME_OUT_OF_RANGE' then 'internal error (lake): commit time out of range: seq <seq>'
    when 'TABLE_SNAPSHOT_NOT_FOUND' then 'internal error (lake): table snapshot not found: table <table>, snapshot <snapshot>'
    when 'TABLE_DEFINITION_NOT_FOUND' then 'internal error (lake): table definition not found'
    when 'NEW_REF_NOT_FOUND' then 'internal error (lake): new ref not found'
    when 'MALFORMED_TABLE_DEFINITION' then 'internal error (lake): malformed table definition[, part <part>][: <cause>]'
    else 'internal error (lake)'
  end;
begin
  if reason is null or reason not in ('MALFORMED_PARTITION_FIELD', 'PARTITION_SOURCE_NOT_FOUND', 'MISSING_NESTED_FIELD', 'MALFORMED_COMMIT_CHANGE', 'COMMIT_TIME_OUT_OF_RANGE', 'TABLE_SNAPSHOT_NOT_FOUND', 'TABLE_DEFINITION_NOT_FOUND', 'NEW_REF_NOT_FOUND', 'MALFORMED_TABLE_DEFINITION') then
    raise exception 'INTERNAL_ERROR_LAKE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'value', value, 'field', field, 'engine_type', engine_type, 'key', array_to_string(key, ', '), 'point', point,
      'seq', seq::text, 'table', "table", 'snapshot', snapshot::text, 'part', part, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_LAKE' else 'INTERNAL_ERROR_LAKE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'value', value, 'field', field, 'engine_type', engine_type, 'key', to_jsonb(key)::text, 'point', point,
        'seq', seq::text, 'table', "table", 'snapshot', snapshot::text, 'part', part, 'cause', cause
      ))
    )::text;
end $$;

-- INTERNAL_ERROR_PIPELINE: SQLSTATE XX000 · failed · never. Optional: part, value, expected, cause, table.
-- Subconditions, by `reason`: RECORD_SERIALIZE_FAILED, MALFORMED_RECORD, CONNECTOR_ROLE_MISMATCH.
create or replace function @schema@.raise_internal_error_pipeline(
  part text default null,
  value text default null,
  expected text default null,
  cause text default null,
  "table" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'RECORD_SERIALIZE_FAILED' then 'internal error (pipeline): record serialize failed'
    when 'MALFORMED_RECORD' then 'internal error (pipeline): malformed record[, part <part>][, value <value>][, expected <expected>][: <cause>]'
    when 'CONNECTOR_ROLE_MISMATCH' then 'internal error (pipeline): connector role mismatch: table <table>'
    else 'internal error (pipeline)'
  end;
begin
  if reason is null or reason not in ('RECORD_SERIALIZE_FAILED', 'MALFORMED_RECORD', 'CONNECTOR_ROLE_MISMATCH') then
    raise exception 'INTERNAL_ERROR_PIPELINE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'part', part, 'value', value, 'expected', expected, 'cause', cause, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_PIPELINE' else 'INTERNAL_ERROR_PIPELINE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'part', part, 'value', value, 'expected', expected, 'cause', cause, 'table', "table"
      ))
    )::text;
end $$;

-- INTERNAL_ERROR_PLAN: SQLSTATE XX000 · failed · never. Optional: cause, kind, found, path, file. Subconditions, by
-- `reason`: MALFORMED_GENERATED_NAME, DECODE_FAILED, ENCODE_FAILED, INVALID_NODE_INPUTS, MERGE_COLUMNS_ENCODE_FAILED,
-- UNEXPECTED_SCAN, MISSING_FILE_TASK, TABLE_COLUMNS_MISMATCH, MALFORMED_PARTITION_VALUE, GENERATED_STATEMENT_MISMATCH.
create or replace function @schema@.raise_internal_error_plan(
  cause text default null,
  kind text default null,
  found text default null,
  path text default null,
  file text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED_GENERATED_NAME' then 'internal error (plan): malformed generated name: <cause>'
    when 'DECODE_FAILED' then 'internal error (plan): decode failed[, kind <kind>][, found <found>][: <cause>]'
    when 'ENCODE_FAILED' then 'internal error (plan): encode failed: <cause>'
    when 'INVALID_NODE_INPUTS' then 'internal error (plan): invalid node inputs'
    when 'MERGE_COLUMNS_ENCODE_FAILED' then 'internal error (plan): merge columns encode failed: <cause>'
    when 'UNEXPECTED_SCAN' then 'internal error (plan): unexpected scan'
    when 'MISSING_FILE_TASK' then 'internal error (plan): missing file task: path <path>'
    when 'TABLE_COLUMNS_MISMATCH' then 'internal error (plan): table columns mismatch'
    when 'MALFORMED_PARTITION_VALUE' then 'internal error (plan): malformed partition value: file <file>: <cause>'
    when 'GENERATED_STATEMENT_MISMATCH' then 'internal error (plan): generated statement mismatch'
    else 'internal error (plan)'
  end;
begin
  if reason is null or reason not in ('MALFORMED_GENERATED_NAME', 'DECODE_FAILED', 'ENCODE_FAILED', 'INVALID_NODE_INPUTS', 'MERGE_COLUMNS_ENCODE_FAILED', 'UNEXPECTED_SCAN', 'MISSING_FILE_TASK', 'TABLE_COLUMNS_MISMATCH', 'MALFORMED_PARTITION_VALUE', 'GENERATED_STATEMENT_MISMATCH') then
    raise exception 'INTERNAL_ERROR_PLAN has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'cause', cause, 'kind', kind, 'found', found, 'path', path, 'file', file
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_PLAN' else 'INTERNAL_ERROR_PLAN.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'cause', cause, 'kind', kind, 'found', found, 'path', path, 'file', file
      ))
    )::text;
end $$;

-- INTERNAL_ERROR_READ: SQLSTATE XX000 · failed · never. Optional: file. Subconditions, by `reason`:
-- MISSING_ROW_POSITION_COLUMN, MISSING_DELETION_VECTOR_CONTENT, DELETION_VECTOR_SIZE_MISMATCH, MISSING_FILE_CONTENT,
-- MISSING_FILE_TASK.
create or replace function @schema@.raise_internal_error_read(
  file text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_ROW_POSITION_COLUMN' then 'internal error (read): missing row position column'
    when 'MISSING_DELETION_VECTOR_CONTENT' then 'internal error (read): missing deletion vector content: file <file>'
    when 'DELETION_VECTOR_SIZE_MISMATCH' then 'internal error (read): deletion vector size mismatch: file <file>'
    when 'MISSING_FILE_CONTENT' then 'internal error (read): missing file content: file <file>'
    when 'MISSING_FILE_TASK' then 'internal error (read): missing file task: file <file>'
    else 'internal error (read)'
  end;
begin
  if reason is null or reason not in ('MISSING_ROW_POSITION_COLUMN', 'MISSING_DELETION_VECTOR_CONTENT', 'DELETION_VECTOR_SIZE_MISMATCH', 'MISSING_FILE_CONTENT', 'MISSING_FILE_TASK') then
    raise exception 'INTERNAL_ERROR_READ has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object('file', file)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_READ' else 'INTERNAL_ERROR_READ.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('file', file))
    )::text;
end $$;

-- INTERNAL_ERROR_TASK: SQLSTATE XX000 · failed · never. Optional: engine, cause. Subconditions, by `reason`:
-- ENGINE_OR_PIPELINE, CLIENT, BACKGROUND.
create or replace function @schema@.raise_internal_error_task(
  engine text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'ENGINE_OR_PIPELINE' then 'internal error (task): engine or pipeline[, engine <engine>][: <cause>]'
    when 'CLIENT' then 'internal error (task): client'
    when 'BACKGROUND' then 'internal error (task): background'
    else 'internal error (task)'
  end;
begin
  if reason is null or reason not in ('ENGINE_OR_PIPELINE', 'CLIENT', 'BACKGROUND') then
    raise exception 'INTERNAL_ERROR_TASK has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object('engine', engine, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_TASK' else 'INTERNAL_ERROR_TASK.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'cause', cause))
    )::text;
end $$;

-- INTERNAL_ERROR_WRITE: SQLSTATE XX000 · failed · never. Optional: engine_type, column, value, url, cause.
-- Subconditions, by `reason`: COLUMN_TYPE_MISMATCH, PARTITION_TRANSFORM_TYPE_MISMATCH, MALFORMED_FOOTER,
-- MALFORMED_REGISTERED_FOOTER, INVALID_STATISTICS_VALUE.
create or replace function @schema@.raise_internal_error_write(
  engine_type text default null,
  "column" text default null,
  value text default null,
  url text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'COLUMN_TYPE_MISMATCH' then 'internal error (write): column type mismatch: engine type <engine_type>, column <column>'
    when 'PARTITION_TRANSFORM_TYPE_MISMATCH' then 'internal error (write): partition transform type mismatch: engine type <engine_type>, value <value>'
    when 'MALFORMED_FOOTER' then 'internal error (write): malformed footer'
    when 'MALFORMED_REGISTERED_FOOTER' then 'internal error (write): malformed registered footer: url <url>[: <cause>]'
    when 'INVALID_STATISTICS_VALUE' then 'internal error (write): invalid statistics value[, value <value>]'
    else 'internal error (write)'
  end;
begin
  if reason is null or reason not in ('COLUMN_TYPE_MISMATCH', 'PARTITION_TRANSFORM_TYPE_MISMATCH', 'MALFORMED_FOOTER', 'MALFORMED_REGISTERED_FOOTER', 'INVALID_STATISTICS_VALUE') then
    raise exception 'INTERNAL_ERROR_WRITE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX000',
    message = @schema@.render(template, jsonb_build_object(
      'engine_type', engine_type, 'column', "column", 'value', value, 'url', url, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INTERNAL_ERROR_WRITE' else 'INTERNAL_ERROR_WRITE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine_type', engine_type, 'column', "column", 'value', value, 'url', url, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_ARGUMENT_VALUE: SQLSTATE 22023 · usage · never. Optional: function, value, cause.
create or replace function @schema@.raise_invalid_argument_value(
  function text default null,
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid argument value[, function <function>][, value <value>][: <cause>]', jsonb_build_object(
      'function', function, 'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ARGUMENT_VALUE',
      'params', jsonb_strip_nulls(jsonb_build_object('function', function, 'value', value, 'cause', cause))
    )::text;
end $$;

-- INVALID_ARROW_MAP_TYPE: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_arrow_map_type(type text, "column" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid arrow map type <type>: column <column>', jsonb_build_object(
      'type', type, 'column', "column"
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ARROW_MAP_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('type', type, 'column', "column"))
    )::text;
end $$;

-- INVALID_ARTIFACT_PATH: SQLSTATE F0000 · failed · never.
create or replace function @schema@.raise_invalid_artifact_path(path text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('invalid artifact path <path>: <cause>', jsonb_build_object(
      'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ARTIFACT_PATH',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'cause', cause))
    )::text;
end $$;

-- INVALID_CATALOG_NAME: SQLSTATE 42602 · usage · never. Optional: namespace. Subconditions, by `reason`:
-- IN_SCHEMA_NAME.
create or replace function @schema@.raise_invalid_catalog_name(
  catalog text,
  namespace text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'IN_SCHEMA_NAME' then 'invalid catalog <catalog> name (in schema name)[, namespace <namespace>]'
    else 'invalid catalog <catalog> name[, namespace <namespace>]'
  end;
begin
  if reason is not null and reason not in ('IN_SCHEMA_NAME') then
    raise exception 'INVALID_CATALOG_NAME has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object('catalog', catalog, 'namespace', namespace)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CATALOG_NAME' else 'INVALID_CATALOG_NAME.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog, 'namespace', namespace))
    )::text;
end $$;

-- INVALID_CHANGE_FEED_ARGUMENTS: SQLSTATE 22023 · usage · never. Optional: function, argument, value, count, expected,
-- cause. Subconditions, by `reason`: NOT_LITERALS, NOT_A_SEQUENCE, ARGUMENT_COUNT, TABLE_NOT_STRING.
create or replace function @schema@.raise_invalid_change_feed_arguments(
  statement text,
  function text default null,
  argument text default null,
  value text default null,
  count bigint default null,
  expected text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_LITERALS' then 'invalid change feed arguments (not literals): statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]'
    when 'NOT_A_SEQUENCE' then 'invalid change feed arguments (not a sequence): statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]'
    when 'ARGUMENT_COUNT' then 'invalid change feed arguments (argument count): statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]'
    when 'TABLE_NOT_STRING' then 'invalid change feed arguments (table not string): statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]'
    else 'invalid change feed arguments: statement <statement>[, function <function>][, argument <argument>][, value <value>][, count <count>][, expected <expected>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('NOT_LITERALS', 'NOT_A_SEQUENCE', 'ARGUMENT_COUNT', 'TABLE_NOT_STRING') then
    raise exception 'INVALID_CHANGE_FEED_ARGUMENTS has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'statement', statement, 'function', function, 'argument', argument, 'value', value, 'count', count::text,
      'expected', expected, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CHANGE_FEED_ARGUMENTS' else 'INVALID_CHANGE_FEED_ARGUMENTS.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'statement', statement, 'function', function, 'argument', argument, 'value', value, 'count', count::text,
        'expected', expected, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_CHANGE_FEED_RANGE: SQLSTATE 22023 · usage · never. Optional: path. Subconditions, by `reason`: PYTHON.
create or replace function @schema@.raise_invalid_change_feed_range(
  "table" text,
  after bigint,
  until bigint,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PYTHON' then 'invalid change feed range (python): table <table>, after <after>, until <until>[, path <path>]'
    else 'invalid change feed range: table <table>, after <after>, until <until>[, path <path>]'
  end;
begin
  if reason is not null and reason not in ('PYTHON') then
    raise exception 'INVALID_CHANGE_FEED_RANGE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'table', "table", 'after', after::text, 'until', until::text, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CHANGE_FEED_RANGE' else 'INVALID_CHANGE_FEED_RANGE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'after', after::text, 'until', until::text, 'path', path
      ))
    )::text;
end $$;

-- INVALID_CHANGE_FEED_START: SQLSTATE 22023 · usage · never. Optional: value. Subconditions, by `reason`: AMBIGUOUS,
-- UNSUPPORTED_VALUE.
create or replace function @schema@.raise_invalid_change_feed_start(
  "table" text,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'AMBIGUOUS' then 'invalid change feed start (ambiguous): table <table>[, value <value>]'
    when 'UNSUPPORTED_VALUE' then 'invalid change feed start (unsupported value): table <table>[, value <value>]'
    else 'invalid change feed start: table <table>[, value <value>]'
  end;
begin
  if reason is not null and reason not in ('AMBIGUOUS', 'UNSUPPORTED_VALUE') then
    raise exception 'INVALID_CHANGE_FEED_START has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('table', "table", 'value', value)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CHANGE_FEED_START' else 'INVALID_CHANGE_FEED_START.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'value', value))
    )::text;
end $$;

-- INVALID_CLAUSE_SYNTAX: SQLSTATE 42601 · usage · never. Optional: clause, found, count, value, cause. Subconditions,
-- by `reason`: MISSING_NAME, EXPECTED_INTEGER, EXPECTED_STRING, TRAILING_TEXT.
create or replace function @schema@.raise_invalid_clause_syntax(
  statement text,
  clause text default null,
  found text default null,
  count bigint default null,
  value text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_NAME' then 'invalid clause syntax (missing name): statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]'
    when 'EXPECTED_INTEGER' then 'invalid clause syntax (expected integer): statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]'
    when 'EXPECTED_STRING' then 'invalid clause syntax (expected string): statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]'
    when 'TRAILING_TEXT' then 'invalid clause syntax (trailing text): statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]'
    else 'invalid clause syntax: statement <statement>[, clause <clause>][, found <found>][, count <count>][, value <value>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_NAME', 'EXPECTED_INTEGER', 'EXPECTED_STRING', 'TRAILING_TEXT') then
    raise exception 'INVALID_CLAUSE_SYNTAX has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42601',
    message = @schema@.render(template, jsonb_build_object(
      'statement', statement, 'clause', clause, 'found', found, 'count', count::text, 'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CLAUSE_SYNTAX' else 'INVALID_CLAUSE_SYNTAX.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'statement', statement, 'clause', clause, 'found', found, 'count', count::text, 'value', value, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_CLI_ARGUMENTS: SQLSTATE 22023 · usage · never. Optional: argument, cause.
create or replace function @schema@.raise_invalid_cli_arguments(
  argument text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid cli arguments[, argument <argument>][: <cause>]', jsonb_build_object(
      'argument', argument, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_CLI_ARGUMENTS',
      'params', jsonb_strip_nulls(jsonb_build_object('argument', argument, 'cause', cause))
    )::text;
end $$;

-- INVALID_CLUSTER_KEY: SQLSTATE 42P16 · usage · never.
create or replace function @schema@.raise_invalid_cluster_key(cluster_key text[]) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P16',
    message = @schema@.render('invalid cluster key <cluster_key>', jsonb_build_object(
      'cluster_key', array_to_string(cluster_key, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_CLUSTER_KEY',
      'params', jsonb_strip_nulls(jsonb_build_object('cluster_key', to_jsonb(cluster_key)::text))
    )::text;
end $$;

-- INVALID_COLUMN_DEFAULT: SQLSTATE 22023 · usage · never. Optional: type. Subconditions, by `reason`: NOT_CONSTANT,
-- UNSUPPORTED_TYPE.
create or replace function @schema@.raise_invalid_column_default(
  "column" text,
  type text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_CONSTANT' then 'invalid column <column> default (not constant)[, type <type>]'
    when 'UNSUPPORTED_TYPE' then 'invalid column <column> default (unsupported type)[, type <type>]'
    else 'invalid column <column> default[, type <type>]'
  end;
begin
  if reason is not null and reason not in ('NOT_CONSTANT', 'UNSUPPORTED_TYPE') then
    raise exception 'INVALID_COLUMN_DEFAULT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('column', "column", 'type', type)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_COLUMN_DEFAULT' else 'INVALID_COLUMN_DEFAULT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'type', type))
    )::text;
end $$;

-- INVALID_COMMIT_SUMMARY: SQLSTATE 22023 · usage · never. Optional: commit.
create or replace function @schema@.raise_invalid_commit_summary(
  commit bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid commit summary[, commit <commit>]', jsonb_build_object('commit', commit::text)),
    detail = jsonb_build_object(
      'condition', 'INVALID_COMMIT_SUMMARY',
      'params', jsonb_strip_nulls(jsonb_build_object('commit', commit::text))
    )::text;
end $$;

-- INVALID_CONFIGURATION: SQLSTATE 22023 · usage · never. Optional: option, value, cause.
create or replace function @schema@.raise_invalid_configuration(
  option text default null,
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid configuration[, option <option>][, value <value>][: <cause>]', jsonb_build_object(
      'option', option, 'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_CONFIGURATION',
      'params', jsonb_strip_nulls(jsonb_build_object('option', option, 'value', value, 'cause', cause))
    )::text;
end $$;

-- INVALID_CONNECTION_STRING: SQLSTATE F0000 · failed · never. Optional: part, value. Subconditions, by `reason`:
-- MISSING_PART, MALFORMED, INVALID_SSLMODE.
create or replace function @schema@.raise_invalid_connection_string(
  connection_string text,
  part text default null,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_PART' then 'invalid connection string <connection_string> (missing part)[, part <part>][, value <value>]'
    when 'MALFORMED' then 'invalid connection string <connection_string> (malformed)[, part <part>][, value <value>]'
    when 'INVALID_SSLMODE' then 'invalid connection string <connection_string> (invalid sslmode)[, part <part>][, value <value>]'
    else 'invalid connection string <connection_string>[, part <part>][, value <value>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_PART', 'MALFORMED', 'INVALID_SSLMODE') then
    raise exception 'INVALID_CONNECTION_STRING has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'F0000',
    message = @schema@.render(template, jsonb_build_object(
      'connection_string', connection_string, 'part', part, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CONNECTION_STRING' else 'INVALID_CONNECTION_STRING.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'connection_string', connection_string, 'part', part, 'value', value
      ))
    )::text;
end $$;

-- INVALID_CONNECTOR_COLUMNS: SQLSTATE 22023 · usage · never. Optional: column, table, cause. Subconditions, by
-- `reason`: MISSING_COLUMNS, UNEXPECTED_FORMAT, COLUMNS_MISMATCH.
create or replace function @schema@.raise_invalid_connector_columns(
  "column" text default null,
  "table" text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_COLUMNS' then 'invalid connector columns (missing columns)[, column <column>][, table <table>][: <cause>]'
    when 'UNEXPECTED_FORMAT' then 'invalid connector columns (unexpected format)[, column <column>][, table <table>][: <cause>]'
    when 'COLUMNS_MISMATCH' then 'invalid connector columns (columns mismatch)[, column <column>][, table <table>][: <cause>]'
    else 'invalid connector columns[, column <column>][, table <table>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_COLUMNS', 'UNEXPECTED_FORMAT', 'COLUMNS_MISMATCH') then
    raise exception 'INVALID_CONNECTOR_COLUMNS has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('column', "column", 'table', "table", 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CONNECTOR_COLUMNS' else 'INVALID_CONNECTOR_COLUMNS.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'table', "table", 'cause', cause))
    )::text;
end $$;

-- INVALID_CONNECTOR_OPTION: SQLSTATE 22023 · usage · never. Optional: value, expected, cause. Subconditions, by
-- `reason`: INVALID_ROLE, MALFORMED_TIME, INTENT_TTL_OUT_OF_RANGE, UNSUPPORTED_VALUE.
create or replace function @schema@.raise_invalid_connector_option(
  option text,
  value text default null,
  expected text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'INVALID_ROLE' then 'invalid connector option <option> (invalid role)[, value <value>][, expected <expected>][: <cause>]'
    when 'MALFORMED_TIME' then 'invalid connector option <option> (malformed time)[, value <value>][, expected <expected>][: <cause>]'
    when 'INTENT_TTL_OUT_OF_RANGE' then 'invalid connector option <option> (intent ttl out of range)[, value <value>][, expected <expected>][: <cause>]'
    when 'UNSUPPORTED_VALUE' then 'invalid connector option <option> (unsupported value)[, value <value>][, expected <expected>][: <cause>]'
    else 'invalid connector option <option>[, value <value>][, expected <expected>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('INVALID_ROLE', 'MALFORMED_TIME', 'INTENT_TTL_OUT_OF_RANGE', 'UNSUPPORTED_VALUE') then
    raise exception 'INVALID_CONNECTOR_OPTION has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'option', option, 'value', value, 'expected', expected, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_CONNECTOR_OPTION' else 'INVALID_CONNECTOR_OPTION.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'option', option, 'value', value, 'expected', expected, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_CREDENTIAL_METHOD: SQLSTATE 42602 · failed · never. Optional: known.
create or replace function @schema@.raise_invalid_credential_method(
  credential text,
  value text,
  known text[] default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid credential <credential> method: value <value>[, known <known>]', jsonb_build_object(
      'credential', credential, 'value', value, 'known', array_to_string(known, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_CREDENTIAL_METHOD',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'credential', credential, 'value', value, 'known', to_jsonb(known)::text
      ))
    )::text;
end $$;

-- INVALID_DELETE_FILTER: SQLSTATE 22023 · usage · never. Optional: value, cause. Subconditions, by `reason`: MALFORMED,
-- NOT_SINGLE_DELETE.
create or replace function @schema@.raise_invalid_delete_filter(
  statement text,
  value text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED' then 'invalid delete filter (malformed): statement <statement>[, value <value>][: <cause>]'
    when 'NOT_SINGLE_DELETE' then 'invalid delete filter (not single delete): statement <statement>[, value <value>][: <cause>]'
    else 'invalid delete filter: statement <statement>[, value <value>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('MALFORMED', 'NOT_SINGLE_DELETE') then
    raise exception 'INVALID_DELETE_FILTER has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('statement', statement, 'value', value, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_DELETE_FILTER' else 'INVALID_DELETE_FILTER.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement, 'value', value, 'cause', cause))
    )::text;
end $$;

-- INVALID_DURATION: SQLSTATE 22023 · usage · never. Optional: argument.
create or replace function @schema@.raise_invalid_duration(
  "table" text,
  argument text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid duration: table <table>[, argument <argument>]', jsonb_build_object(
      'table', "table", 'argument', argument
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_DURATION',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'argument', argument))
    )::text;
end $$;

-- INVALID_ENGINE_CATALOG_NAME: SQLSTATE 42602 · usage · never.
create or replace function @schema@.raise_invalid_engine_catalog_name(catalog text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid engine catalog <catalog> name', jsonb_build_object('catalog', catalog)),
    detail = jsonb_build_object(
      'condition', 'INVALID_ENGINE_CATALOG_NAME',
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog))
    )::text;
end $$;

-- INVALID_ENGINE_CREDENTIAL: SQLSTATE 22023 · usage · never. Optional: engine_type. Subconditions, by `reason`:
-- AMBIGUOUS, MISSING_USER.
create or replace function @schema@.raise_invalid_engine_credential(
  engine text,
  engine_type text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'AMBIGUOUS' then 'invalid engine <engine> credential (ambiguous)[, engine type <engine_type>]'
    when 'MISSING_USER' then 'invalid engine <engine> credential (missing user)[, engine type <engine_type>]'
    else 'invalid engine <engine> credential[, engine type <engine_type>]'
  end;
begin
  if reason is not null and reason not in ('AMBIGUOUS', 'MISSING_USER') then
    raise exception 'INVALID_ENGINE_CREDENTIAL has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('engine', engine, 'engine_type', engine_type)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_ENGINE_CREDENTIAL' else 'INVALID_ENGINE_CREDENTIAL.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'engine_type', engine_type))
    )::text;
end $$;

-- INVALID_ENGINE_HEADER_VALUE: SQLSTATE F0000 · failed · never. Optional: header, value, key.
create or replace function @schema@.raise_invalid_engine_header_value(
  engine text,
  header text default null,
  value text default null,
  key text[] default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('invalid engine <engine> header value[, header <header>][, value <value>][, key <key>]', jsonb_build_object(
      'engine', engine, 'header', header, 'value', value, 'key', array_to_string(key, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ENGINE_HEADER_VALUE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'header', header, 'value', value, 'key', to_jsonb(key)::text
      ))
    )::text;
end $$;

-- INVALID_ENGINE_ICEBERG_SERVER_URL: SQLSTATE 22P02 · usage · never. Optional: cause. Subconditions, by `reason`:
-- MALFORMED, UNSUPPORTED_SCHEME.
create or replace function @schema@.raise_invalid_engine_iceberg_server_url(
  server text,
  url text,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED' then 'invalid engine iceberg server <server> url (malformed): url <url>[: <cause>]'
    when 'UNSUPPORTED_SCHEME' then 'invalid engine iceberg server <server> url (unsupported scheme): url <url>[: <cause>]'
    else 'invalid engine iceberg server <server> url: url <url>[: <cause>]'
  end;
begin
  if reason is not null and reason not in ('MALFORMED', 'UNSUPPORTED_SCHEME') then
    raise exception 'INVALID_ENGINE_ICEBERG_SERVER_URL has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22P02',
    message = @schema@.render(template, jsonb_build_object('server', server, 'url', url, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_ENGINE_ICEBERG_SERVER_URL' else 'INVALID_ENGINE_ICEBERG_SERVER_URL.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('server', server, 'url', url, 'cause', cause))
    )::text;
end $$;

-- INVALID_ENGINE_NAME: SQLSTATE 42602 · usage · never. Subconditions, by `reason`: RESERVED, MALFORMED.
create or replace function @schema@.raise_invalid_engine_name(
  engine text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'RESERVED' then 'invalid engine <engine> name (reserved)'
    when 'MALFORMED' then 'invalid engine <engine> name (malformed)'
    else 'invalid engine <engine> name'
  end;
begin
  if reason is not null and reason not in ('RESERVED', 'MALFORMED') then
    raise exception 'INVALID_ENGINE_NAME has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object('engine', engine)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_ENGINE_NAME' else 'INVALID_ENGINE_NAME.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine))
    )::text;
end $$;

-- INVALID_ENGINE_OPTION_VALUE: SQLSTATE 42602 · usage · never. Optional: field, value, variable. Subconditions, by
-- `reason`: UNSUPPORTED_VALUE, INVALID_VARIABLE_NAME.
create or replace function @schema@.raise_invalid_engine_option_value(
  engine text,
  field text default null,
  value text default null,
  variable text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNSUPPORTED_VALUE' then 'invalid engine <engine> option value (unsupported value)[, field <field>][, value <value>][, variable <variable>]'
    when 'INVALID_VARIABLE_NAME' then 'invalid engine <engine> option value (invalid variable name)[, field <field>][, value <value>][, variable <variable>]'
    else 'invalid engine <engine> option value[, field <field>][, value <value>][, variable <variable>]'
  end;
begin
  if reason is not null and reason not in ('UNSUPPORTED_VALUE', 'INVALID_VARIABLE_NAME') then
    raise exception 'INVALID_ENGINE_OPTION_VALUE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object(
      'engine', engine, 'field', field, 'value', value, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_ENGINE_OPTION_VALUE' else 'INVALID_ENGINE_OPTION_VALUE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'field', field, 'value', value, 'variable', variable
      ))
    )::text;
end $$;

-- INVALID_ENGINE_TYPE: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_engine_type(engine_type text, known text[]) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid engine type <engine_type>: known <known>', jsonb_build_object(
      'engine_type', engine_type, 'known', array_to_string(known, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ENGINE_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('engine_type', engine_type, 'known', to_jsonb(known)::text))
    )::text;
end $$;

-- INVALID_ENGINE_URL: SQLSTATE 22P02 · usage · never. Optional: engine_type, url, value, part, cause. Subconditions, by
-- `reason`: MALFORMED, UNSUPPORTED_SCHEME, MISSING_HOST, UNSUPPORTED_PARAMETER.
create or replace function @schema@.raise_invalid_engine_url(
  engine text,
  engine_type text default null,
  url text default null,
  value text default null,
  part text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED' then 'invalid engine <engine> url (malformed)[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]'
    when 'UNSUPPORTED_SCHEME' then 'invalid engine <engine> url (unsupported scheme)[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]'
    when 'MISSING_HOST' then 'invalid engine <engine> url (missing host)[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]'
    when 'UNSUPPORTED_PARAMETER' then 'invalid engine <engine> url (unsupported parameter)[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]'
    else 'invalid engine <engine> url[, engine type <engine_type>][, url <url>][, value <value>][, part <part>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('MALFORMED', 'UNSUPPORTED_SCHEME', 'MISSING_HOST', 'UNSUPPORTED_PARAMETER') then
    raise exception 'INVALID_ENGINE_URL has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22P02',
    message = @schema@.render(template, jsonb_build_object(
      'engine', engine, 'engine_type', engine_type, 'url', url, 'value', value, 'part', part, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_ENGINE_URL' else 'INVALID_ENGINE_URL.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'engine_type', engine_type, 'url', url, 'value', value, 'part', part, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_ENGINE_VARIABLE: SQLSTATE F0000 · failed · never. Optional: variable, value, cause.
create or replace function @schema@.raise_invalid_engine_variable(
  engine text,
  variable text default null,
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('invalid engine <engine> variable[, variable <variable>][, value <value>][: <cause>]', jsonb_build_object(
      'engine', engine, 'variable', variable, 'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ENGINE_VARIABLE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'engine', engine, 'variable', variable, 'value', value, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_FIELD_TYPE: SQLSTATE 42P16 · usage · never.
create or replace function @schema@.raise_invalid_field_type(field text, type text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P16',
    message = @schema@.render('invalid field <field> type: type <type>', jsonb_build_object(
      'field', field, 'type', type
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_FIELD_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('field', field, 'type', type))
    )::text;
end $$;

-- INVALID_FUNCTION_ARGUMENTS: SQLSTATE 42883 · usage · never. Optional: function, cause.
create or replace function @schema@.raise_invalid_function_arguments(
  function text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42883',
    message = @schema@.render('invalid function arguments[, function <function>][: <cause>]', jsonb_build_object(
      'function', function, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_FUNCTION_ARGUMENTS',
      'params', jsonb_strip_nulls(jsonb_build_object('function', function, 'cause', cause))
    )::text;
end $$;

-- INVALID_ICEBERG_SERVER_URL: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_iceberg_server_url(server text, url text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid iceberg server <server> url: url <url>', jsonb_build_object(
      'server', server, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ICEBERG_SERVER_URL',
      'params', jsonb_strip_nulls(jsonb_build_object('server', server, 'url', url))
    )::text;
end $$;

-- INVALID_IDEMPOTENCY_VERSION: SQLSTATE 22023 · usage · never. Optional: commit, value.
create or replace function @schema@.raise_invalid_idempotency_version(
  commit bigint default null,
  value text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid idempotency version[, commit <commit>][, value <value>]', jsonb_build_object(
      'commit', commit::text, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_IDEMPOTENCY_VERSION',
      'params', jsonb_strip_nulls(jsonb_build_object('commit', commit::text, 'value', value))
    )::text;
end $$;

-- INVALID_IDEMPOTENCY_VERSION_COLUMN: SQLSTATE 22023 · usage · never. Subconditions, by `reason`: TYPE_MISMATCH, NULLS.
create or replace function @schema@.raise_invalid_idempotency_version_column(
  "column" text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TYPE_MISMATCH' then 'invalid idempotency version column <column> (type mismatch)'
    when 'NULLS' then 'invalid idempotency version column <column> (nulls)'
    else 'invalid idempotency version column <column>'
  end;
begin
  if reason is not null and reason not in ('TYPE_MISMATCH', 'NULLS') then
    raise exception 'INVALID_IDEMPOTENCY_VERSION_COLUMN has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('column', "column")),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_IDEMPOTENCY_VERSION_COLUMN' else 'INVALID_IDEMPOTENCY_VERSION_COLUMN.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column"))
    )::text;
end $$;

-- INVALID_LAKE_FILE: SQLSTATE F0000 · failed · never. Optional: file. Subconditions, by `reason`: AMBIGUOUS_POSTGRES,
-- MALFORMED_ENGINES.
create or replace function @schema@.raise_invalid_lake_file(
  lake_file text,
  file text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'AMBIGUOUS_POSTGRES' then 'invalid lake file <lake_file> (ambiguous postgres)[, file <file>]'
    when 'MALFORMED_ENGINES' then 'invalid lake file <lake_file> (malformed engines)[, file <file>]'
    else 'invalid lake file <lake_file>[, file <file>]'
  end;
begin
  if reason is not null and reason not in ('AMBIGUOUS_POSTGRES', 'MALFORMED_ENGINES') then
    raise exception 'INVALID_LAKE_FILE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'F0000',
    message = @schema@.render(template, jsonb_build_object('lake_file', lake_file, 'file', file)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_LAKE_FILE' else 'INVALID_LAKE_FILE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('lake_file', lake_file, 'file', file))
    )::text;
end $$;

-- INVALID_LAKE_PATH: SQLSTATE 42602 · usage · never. Optional: catalog.
create or replace function @schema@.raise_invalid_lake_path(
  path text,
  catalog text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid lake path <path>[, catalog <catalog>]', jsonb_build_object(
      'path', path, 'catalog', catalog
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_LAKE_PATH',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'catalog', catalog))
    )::text;
end $$;

-- INVALID_MAINTENANCE_SCOPE: SQLSTATE 22023 · usage · never. Optional: table. Subconditions, by `reason`:
-- UNSUPPORTED_TASK, MISSING_TABLE.
create or replace function @schema@.raise_invalid_maintenance_scope(
  "table" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNSUPPORTED_TASK' then 'invalid maintenance scope (unsupported task)[, table <table>]'
    when 'MISSING_TABLE' then 'invalid maintenance scope (missing table)[, table <table>]'
    else 'invalid maintenance scope[, table <table>]'
  end;
begin
  if reason is not null and reason not in ('UNSUPPORTED_TASK', 'MISSING_TABLE') then
    raise exception 'INVALID_MAINTENANCE_SCOPE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_MAINTENANCE_SCOPE' else 'INVALID_MAINTENANCE_SCOPE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- INVALID_MAINTENANCE_TASK: SQLSTATE 42602 · usage · never.
create or replace function @schema@.raise_invalid_maintenance_task(task text, known text[]) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid maintenance task <task>: known <known>', jsonb_build_object(
      'task', task, 'known', array_to_string(known, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_MAINTENANCE_TASK',
      'params', jsonb_strip_nulls(jsonb_build_object('task', task, 'known', to_jsonb(known)::text))
    )::text;
end $$;

-- INVALID_NAMESPACE: SQLSTATE 42602 · usage · never. Subconditions, by `reason`: DUPLICATE, EMPTY_PART, UNCLOSED_QUOTE,
-- TEXT_AFTER_QUOTE, QUOTE_IN_LEVEL.
create or replace function @schema@.raise_invalid_namespace(
  namespace text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'DUPLICATE' then 'invalid namespace <namespace> (duplicate)'
    when 'EMPTY_PART' then 'invalid namespace <namespace> (empty part)'
    when 'UNCLOSED_QUOTE' then 'invalid namespace <namespace> (unclosed quote)'
    when 'TEXT_AFTER_QUOTE' then 'invalid namespace <namespace> (text after quote)'
    when 'QUOTE_IN_LEVEL' then 'invalid namespace <namespace> (quote in level)'
    else 'invalid namespace <namespace>'
  end;
begin
  if reason is not null and reason not in ('DUPLICATE', 'EMPTY_PART', 'UNCLOSED_QUOTE', 'TEXT_AFTER_QUOTE', 'QUOTE_IN_LEVEL') then
    raise exception 'INVALID_NAMESPACE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object('namespace', namespace)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_NAMESPACE' else 'INVALID_NAMESPACE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('namespace', namespace))
    )::text;
end $$;

-- INVALID_NAME_MAPPING: SQLSTATE 42602 · usage · never.
create or replace function @schema@.raise_invalid_name_mapping("table" text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid name mapping: table <table>: <cause>', jsonb_build_object(
      'table', "table", 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_NAME_MAPPING',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'cause', cause))
    )::text;
end $$;

-- INVALID_NEW_TABLE_ID: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_new_table_id("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid new table <table> id', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'INVALID_NEW_TABLE_ID',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- INVALID_ORC_ARGUMENTS: SQLSTATE 42883 · usage · never.
create or replace function @schema@.raise_invalid_orc_arguments(statement text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42883',
    message = @schema@.render('invalid orc arguments: statement <statement>', jsonb_build_object(
      'statement', statement
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_ORC_ARGUMENTS',
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement))
    )::text;
end $$;

-- INVALID_PARQUET_FILE: SQLSTATE 22P04 · usage · never. Optional: size, footer, cause. Subconditions, by `reason`:
-- TOO_SMALL, NO_FOOTER, FOOTER_TOO_LARGE, MALFORMED_FOOTER, UNSUPPORTED_SCHEMA.
create or replace function @schema@.raise_invalid_parquet_file(
  path text,
  size bigint default null,
  footer bigint default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TOO_SMALL' then 'invalid parquet file (too small): path <path>[, size <size>][, footer <footer>][: <cause>]'
    when 'NO_FOOTER' then 'invalid parquet file (no footer): path <path>[, size <size>][, footer <footer>][: <cause>]'
    when 'FOOTER_TOO_LARGE' then 'invalid parquet file (footer too large): path <path>[, size <size>][, footer <footer>][: <cause>]'
    when 'MALFORMED_FOOTER' then 'invalid parquet file (malformed footer): path <path>[, size <size>][, footer <footer>][: <cause>]'
    when 'UNSUPPORTED_SCHEMA' then 'invalid parquet file (unsupported schema): path <path>[, size <size>][, footer <footer>][: <cause>]'
    else 'invalid parquet file: path <path>[, size <size>][, footer <footer>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('TOO_SMALL', 'NO_FOOTER', 'FOOTER_TOO_LARGE', 'MALFORMED_FOOTER', 'UNSUPPORTED_SCHEMA') then
    raise exception 'INVALID_PARQUET_FILE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22P04',
    message = @schema@.render(template, jsonb_build_object(
      'path', path, 'size', size::text, 'footer', footer::text, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_PARQUET_FILE' else 'INVALID_PARQUET_FILE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'path', path, 'size', size::text, 'footer', footer::text, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_PARTITION_FIELD: SQLSTATE 42P16 · usage · never. Optional: partition_field, column, type, partition_spec.
-- Subconditions, by `reason`: SOURCE_NOT_PRIMITIVE, TRANSFORM_TYPE_MISMATCH.
create or replace function @schema@.raise_invalid_partition_field(
  partition_field text default null,
  "column" text default null,
  type text default null,
  partition_spec bigint default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'SOURCE_NOT_PRIMITIVE' then 'invalid partition field (source not primitive)[, partition field <partition_field>][, column <column>][, type <type>][, partition spec <partition_spec>]'
    when 'TRANSFORM_TYPE_MISMATCH' then 'invalid partition field (transform type mismatch)[, partition field <partition_field>][, column <column>][, type <type>][, partition spec <partition_spec>]'
    else 'invalid partition field[, partition field <partition_field>][, column <column>][, type <type>][, partition spec <partition_spec>]'
  end;
begin
  if reason is not null and reason not in ('SOURCE_NOT_PRIMITIVE', 'TRANSFORM_TYPE_MISMATCH') then
    raise exception 'INVALID_PARTITION_FIELD has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42P16',
    message = @schema@.render(template, jsonb_build_object(
      'partition_field', partition_field, 'column', "column", 'type', type, 'partition_spec', partition_spec::text
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_PARTITION_FIELD' else 'INVALID_PARTITION_FIELD.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'column', "column", 'type', type, 'partition_spec', partition_spec::text
      ))
    )::text;
end $$;

-- INVALID_PARTITION_FIELD_SYNTAX: SQLSTATE 42602 · usage · never. Optional: partition_field, part, found, expected,
-- function, cause. Subconditions, by `reason`: EXPECTED_NAME.
create or replace function @schema@.raise_invalid_partition_field_syntax(
  partition_field text default null,
  part text default null,
  found text default null,
  expected text default null,
  function text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'EXPECTED_NAME' then 'invalid partition field syntax (expected name)[, partition field <partition_field>][, part <part>][, found <found>][, expected <expected>][, function <function>][: <cause>]'
    else 'invalid partition field syntax[, partition field <partition_field>][, part <part>][, found <found>][, expected <expected>][, function <function>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('EXPECTED_NAME') then
    raise exception 'INVALID_PARTITION_FIELD_SYNTAX has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object(
      'partition_field', partition_field, 'part', part, 'found', found, 'expected', expected, 'function', function,
      'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_PARTITION_FIELD_SYNTAX' else 'INVALID_PARTITION_FIELD_SYNTAX.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'part', part, 'found', found, 'expected', expected, 'function', function,
        'cause', cause
      ))
    )::text;
end $$;

-- INVALID_PARTITION_TRANSFORM: SQLSTATE 22023 · usage · never. Optional: value.
create or replace function @schema@.raise_invalid_partition_transform(
  partition_field text,
  value text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid partition transform: partition field <partition_field>[, value <value>]', jsonb_build_object(
      'partition_field', partition_field, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_PARTITION_TRANSFORM',
      'params', jsonb_strip_nulls(jsonb_build_object('partition_field', partition_field, 'value', value))
    )::text;
end $$;

-- INVALID_PIPELINE_NAME: SQLSTATE 42602 · usage · never.
create or replace function @schema@.raise_invalid_pipeline_name(pipeline text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42602',
    message = @schema@.render('invalid pipeline <pipeline> name', jsonb_build_object('pipeline', pipeline)),
    detail = jsonb_build_object(
      'condition', 'INVALID_PIPELINE_NAME',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline))
    )::text;
end $$;

-- INVALID_PIPELINE_OPTION: SQLSTATE 22023 · usage · never. Optional: option, value. Subconditions, by `reason`:
-- NOT_FOUND, INVALID_VALUE.
create or replace function @schema@.raise_invalid_pipeline_option(
  pipeline text,
  option text default null,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_FOUND' then 'invalid pipeline <pipeline> option (not found)[, option <option>][, value <value>]'
    when 'INVALID_VALUE' then 'invalid pipeline <pipeline> option (invalid value)[, option <option>][, value <value>]'
    else 'invalid pipeline <pipeline> option[, option <option>][, value <value>]'
  end;
begin
  if reason is not null and reason not in ('NOT_FOUND', 'INVALID_VALUE') then
    raise exception 'INVALID_PIPELINE_OPTION has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('pipeline', pipeline, 'option', option, 'value', value)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_PIPELINE_OPTION' else 'INVALID_PIPELINE_OPTION.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'option', option, 'value', value))
    )::text;
end $$;

-- INVALID_QUERY: SQLSTATE 42000 · usage · never. Optional: cause.
create or replace function @schema@.raise_invalid_query(
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42000',
    message = @schema@.render('invalid query[: <cause>]', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'INVALID_QUERY',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- INVALID_REF_NAME: SQLSTATE 42602 · usage · never. Subconditions, by `reason`: CORE.
create or replace function @schema@.raise_invalid_ref_name(
  ref text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CORE' then 'invalid ref <ref> name (core)'
    else 'invalid ref <ref> name'
  end;
begin
  if reason is not null and reason not in ('CORE') then
    raise exception 'INVALID_REF_NAME has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42602',
    message = @schema@.render(template, jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REF_NAME' else 'INVALID_REF_NAME.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- INVALID_REF_START: SQLSTATE 22023 · usage · never. Optional: point, from.
create or replace function @schema@.raise_invalid_ref_start(
  ref text,
  point text default null,
  "from" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid ref <ref> start[, point <point>][, from <from>]', jsonb_build_object(
      'ref', ref, 'point', point, 'from', "from"
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_REF_START',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'point', point, 'from', "from"))
    )::text;
end $$;

-- INVALID_REGISTER_FIELD_ID: SQLSTATE 22023 · usage · never. Optional: expected, path. Subconditions, by `reason`:
-- COLUMN_CONFLICT, ID_CONFLICT, NAME_MISMATCH.
create or replace function @schema@.raise_invalid_register_field_id(
  "column" text,
  value text,
  expected text default null,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'COLUMN_CONFLICT' then 'invalid register field id (column conflict): column <column>, value <value>[, expected <expected>][, path <path>]'
    when 'ID_CONFLICT' then 'invalid register field id (id conflict): column <column>, value <value>[, expected <expected>][, path <path>]'
    when 'NAME_MISMATCH' then 'invalid register field id (name mismatch): column <column>, value <value>[, expected <expected>][, path <path>]'
    else 'invalid register field id: column <column>, value <value>[, expected <expected>][, path <path>]'
  end;
begin
  if reason is not null and reason not in ('COLUMN_CONFLICT', 'ID_CONFLICT', 'NAME_MISMATCH') then
    raise exception 'INVALID_REGISTER_FIELD_ID has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'column', "column", 'value', value, 'expected', expected, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REGISTER_FIELD_ID' else 'INVALID_REGISTER_FIELD_ID.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'value', value, 'expected', expected, 'path', path
      ))
    )::text;
end $$;

-- INVALID_REGISTER_PARTITION_FIELD: SQLSTATE 22023 · usage · never. Optional: column, type, value. Subconditions, by
-- `reason`: MALFORMED, DEPTH_MISMATCH, UNSUPPORTED_TYPE.
create or replace function @schema@.raise_invalid_register_partition_field(
  partition_field text,
  "column" text default null,
  type text default null,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MALFORMED' then 'invalid register partition field <partition_field> (malformed)[, column <column>][, type <type>][, value <value>]'
    when 'DEPTH_MISMATCH' then 'invalid register partition field <partition_field> (depth mismatch)[, column <column>][, type <type>][, value <value>]'
    when 'UNSUPPORTED_TYPE' then 'invalid register partition field <partition_field> (unsupported type)[, column <column>][, type <type>][, value <value>]'
    else 'invalid register partition field <partition_field>[, column <column>][, type <type>][, value <value>]'
  end;
begin
  if reason is not null and reason not in ('MALFORMED', 'DEPTH_MISMATCH', 'UNSUPPORTED_TYPE') then
    raise exception 'INVALID_REGISTER_PARTITION_FIELD has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'partition_field', partition_field, 'column', "column", 'type', type, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REGISTER_PARTITION_FIELD' else 'INVALID_REGISTER_PARTITION_FIELD.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'column', "column", 'type', type, 'value', value
      ))
    )::text;
end $$;

-- INVALID_REGISTER_SCHEMA_SOURCE: SQLSTATE 22023 · usage · never. Optional: path, expected, cause. Subconditions, by
-- `reason`: FILES_AT_ROOT, PARTITIONED, HIVE_DATABASE.
create or replace function @schema@.raise_invalid_register_schema_source(
  schema text,
  value text,
  path text default null,
  expected text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'FILES_AT_ROOT' then 'invalid register schema <schema> source (files at root): value <value>[, path <path>][, expected <expected>][: <cause>]'
    when 'PARTITIONED' then 'invalid register schema <schema> source (partitioned): value <value>[, path <path>][, expected <expected>][: <cause>]'
    when 'HIVE_DATABASE' then 'invalid register schema <schema> source (hive database): value <value>[, path <path>][, expected <expected>][: <cause>]'
    else 'invalid register schema <schema> source: value <value>[, path <path>][, expected <expected>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('FILES_AT_ROOT', 'PARTITIONED', 'HIVE_DATABASE') then
    raise exception 'INVALID_REGISTER_SCHEMA_SOURCE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'schema', schema, 'value', value, 'path', path, 'expected', expected, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REGISTER_SCHEMA_SOURCE' else 'INVALID_REGISTER_SCHEMA_SOURCE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'schema', schema, 'value', value, 'path', path, 'expected', expected, 'cause', cause
      ))
    )::text;
end $$;

-- INVALID_REGISTER_SYNTAX: SQLSTATE 42601 · usage · never. Optional: clause. Subconditions, by `reason`:
-- UNEXPECTED_CLAUSE, DUPLICATE_CLAUSE, MISSING_FROM.
create or replace function @schema@.raise_invalid_register_syntax(
  statement text,
  clause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNEXPECTED_CLAUSE' then 'invalid register syntax (unexpected clause): statement <statement>[, clause <clause>]'
    when 'DUPLICATE_CLAUSE' then 'invalid register syntax (duplicate clause): statement <statement>[, clause <clause>]'
    when 'MISSING_FROM' then 'invalid register syntax (missing from): statement <statement>[, clause <clause>]'
    else 'invalid register syntax: statement <statement>[, clause <clause>]'
  end;
begin
  if reason is not null and reason not in ('UNEXPECTED_CLAUSE', 'DUPLICATE_CLAUSE', 'MISSING_FROM') then
    raise exception 'INVALID_REGISTER_SYNTAX has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42601',
    message = @schema@.render(template, jsonb_build_object('statement', statement, 'clause', clause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REGISTER_SYNTAX' else 'INVALID_REGISTER_SYNTAX.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement, 'clause', clause))
    )::text;
end $$;

-- INVALID_REMOTE_PATH_URL: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_remote_path_url(remote_path text, url text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid remote path <remote_path> url: url <url>', jsonb_build_object(
      'remote_path', remote_path, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_REMOTE_PATH_URL',
      'params', jsonb_strip_nulls(jsonb_build_object('remote_path', remote_path, 'url', url))
    )::text;
end $$;

-- INVALID_REPLACE_COMMIT: SQLSTATE 22023 · usage · never. Optional: commit, table, expected, value, problems.
-- Subconditions, by `reason`: UNEXPECTED_CHANGES, ROW_COUNT_MISMATCH.
create or replace function @schema@.raise_invalid_replace_commit(
  commit bigint default null,
  "table" text default null,
  expected text default null,
  value text default null,
  problems text[] default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNEXPECTED_CHANGES' then 'invalid replace commit (unexpected changes)[, commit <commit>][, table <table>][, expected <expected>][, value <value>][, problems <problems>]'
    when 'ROW_COUNT_MISMATCH' then 'invalid replace commit (row count mismatch)[, commit <commit>][, table <table>][, expected <expected>][, value <value>][, problems <problems>]'
    else 'invalid replace commit[, commit <commit>][, table <table>][, expected <expected>][, value <value>][, problems <problems>]'
  end;
begin
  if reason is not null and reason not in ('UNEXPECTED_CHANGES', 'ROW_COUNT_MISMATCH') then
    raise exception 'INVALID_REPLACE_COMMIT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'commit', commit::text, 'table', "table", 'expected', expected, 'value', value,
      'problems', array_to_string(problems, ', ')
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_REPLACE_COMMIT' else 'INVALID_REPLACE_COMMIT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'commit', commit::text, 'table', "table", 'expected', expected, 'value', value,
        'problems', to_jsonb(problems)::text
      ))
    )::text;
end $$;

-- INVALID_RETENTION_SCOPE: SQLSTATE 22023 · usage · never. Optional: retention. Subconditions, by `reason`:
-- MISSING_CRITERION, MISSING_REF.
create or replace function @schema@.raise_invalid_retention_scope(
  retention text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_CRITERION' then 'invalid retention scope (missing criterion)[, retention <retention>]'
    when 'MISSING_REF' then 'invalid retention scope (missing ref)[, retention <retention>]'
    else 'invalid retention scope[, retention <retention>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_CRITERION', 'MISSING_REF') then
    raise exception 'INVALID_RETENTION_SCOPE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('retention', retention)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_RETENTION_SCOPE' else 'INVALID_RETENTION_SCOPE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('retention', retention))
    )::text;
end $$;

-- INVALID_SESSION_OPTION_VALUE: SQLSTATE 22023 · usage · never. Optional: cause. Subconditions, by `reason`:
-- UNSUPPORTED_VALUE, VERSION_OUT_OF_RANGE.
create or replace function @schema@.raise_invalid_session_option_value(
  option text,
  value text,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNSUPPORTED_VALUE' then 'invalid session option <option> value (unsupported value): value <value>[: <cause>]'
    when 'VERSION_OUT_OF_RANGE' then 'invalid session option <option> value (version out of range): value <value>[: <cause>]'
    else 'invalid session option <option> value: value <value>[: <cause>]'
  end;
begin
  if reason is not null and reason not in ('UNSUPPORTED_VALUE', 'VERSION_OUT_OF_RANGE') then
    raise exception 'INVALID_SESSION_OPTION_VALUE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('option', option, 'value', value, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_SESSION_OPTION_VALUE' else 'INVALID_SESSION_OPTION_VALUE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('option', option, 'value', value, 'cause', cause))
    )::text;
end $$;

-- INVALID_SORT_ORDER: SQLSTATE 42P16 · usage · never. Optional: field.
create or replace function @schema@.raise_invalid_sort_order(
  sort_order bigint,
  field text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P16',
    message = @schema@.render('invalid sort order <sort_order>[, field <field>]', jsonb_build_object(
      'sort_order', sort_order::text, 'field', field
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_SORT_ORDER',
      'params', jsonb_strip_nulls(jsonb_build_object('sort_order', sort_order::text, 'field', field))
    )::text;
end $$;

-- INVALID_STATEMENT_PARAMETER: SQLSTATE 42P02 · usage · never. Optional: value, cause.
create or replace function @schema@.raise_invalid_statement_parameter(
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P02',
    message = @schema@.render('invalid statement parameter[, value <value>][: <cause>]', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_STATEMENT_PARAMETER',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- INVALID_STATEMENT_SYNTAX: SQLSTATE 42601 · usage · never. Optional: statement, clause, expected, kind, key, cause.
-- Subconditions, by `reason`: PIPELINE, PIPELINE_VERB, PIPELINE_OPTIONS, MISSING_OPTION_VALUE.
create or replace function @schema@.raise_invalid_statement_syntax(
  statement text default null,
  clause text default null,
  expected text default null,
  kind text default null,
  key text[] default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PIPELINE' then 'invalid statement syntax (pipeline)[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]'
    when 'PIPELINE_VERB' then 'invalid statement syntax (pipeline verb)[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]'
    when 'PIPELINE_OPTIONS' then 'invalid statement syntax (pipeline options)[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]'
    when 'MISSING_OPTION_VALUE' then 'invalid statement syntax (missing option value)[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]'
    else 'invalid statement syntax[, statement <statement>][, clause <clause>][, expected <expected>][, kind <kind>][, key <key>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('PIPELINE', 'PIPELINE_VERB', 'PIPELINE_OPTIONS', 'MISSING_OPTION_VALUE') then
    raise exception 'INVALID_STATEMENT_SYNTAX has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42601',
    message = @schema@.render(template, jsonb_build_object(
      'statement', statement, 'clause', clause, 'expected', expected, 'kind', kind, 'key', array_to_string(key, ', '),
      'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_STATEMENT_SYNTAX' else 'INVALID_STATEMENT_SYNTAX.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'statement', statement, 'clause', clause, 'expected', expected, 'kind', kind, 'key', to_jsonb(key)::text,
        'cause', cause
      ))
    )::text;
end $$;

-- INVALID_TABLE_PATH: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_table_path(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid table path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'INVALID_TABLE_PATH',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- INVALID_TYPE_PARAMETER: SQLSTATE 42804 · usage · never. Subconditions, by `reason`: DECIMAL_PRECISION, FIXED_LENGTH.
create or replace function @schema@.raise_invalid_type_parameter(
  type text,
  value text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'DECIMAL_PRECISION' then 'invalid type <type> parameter (decimal precision): value <value>'
    when 'FIXED_LENGTH' then 'invalid type <type> parameter (fixed length): value <value>'
    else 'invalid type <type> parameter: value <value>'
  end;
begin
  if reason is not null and reason not in ('DECIMAL_PRECISION', 'FIXED_LENGTH') then
    raise exception 'INVALID_TYPE_PARAMETER has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42804',
    message = @schema@.render(template, jsonb_build_object('type', type, 'value', value)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_TYPE_PARAMETER' else 'INVALID_TYPE_PARAMETER.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('type', type, 'value', value))
    )::text;
end $$;

-- INVALID_UI_TOKEN: SQLSTATE 22023 · usage · never. Optional: count. Subconditions, by `reason`: TOO_SHORT,
-- INVALID_CHARACTERS.
create or replace function @schema@.raise_invalid_ui_token(
  count bigint default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TOO_SHORT' then 'invalid ui token (too short)[, count <count>]'
    when 'INVALID_CHARACTERS' then 'invalid ui token (invalid characters)[, count <count>]'
    else 'invalid ui token[, count <count>]'
  end;
begin
  if reason is not null and reason not in ('TOO_SHORT', 'INVALID_CHARACTERS') then
    raise exception 'INVALID_UI_TOKEN has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('count', count::text)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'INVALID_UI_TOKEN' else 'INVALID_UI_TOKEN.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('count', count::text))
    )::text;
end $$;

-- INVALID_USING_SYNTAX: SQLSTATE 42601 · usage · never.
create or replace function @schema@.raise_invalid_using_syntax(statement text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42601',
    message = @schema@.render('invalid using syntax: statement <statement>', jsonb_build_object(
      'statement', statement
    )),
    detail = jsonb_build_object(
      'condition', 'INVALID_USING_SYNTAX',
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement))
    )::text;
end $$;

-- INVALID_WAREHOUSE_PATH: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_invalid_warehouse_path(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('invalid warehouse path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'INVALID_WAREHOUSE_PATH',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- LAKE_CORRUPTED: SQLSTATE XX001 · failed · never. Optional: seq. Subconditions, by `reason`: REF_PARENT_CYCLE.
create or replace function @schema@.raise_lake_corrupted(
  seq bigint default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'REF_PARENT_CYCLE' then 'lake corrupted (ref parent cycle): seq <seq>'
    else 'lake corrupted'
  end;
begin
  if reason is null or reason not in ('REF_PARENT_CYCLE') then
    raise exception 'LAKE_CORRUPTED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = 'XX001',
    message = @schema@.render(template, jsonb_build_object('seq', seq::text)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'LAKE_CORRUPTED' else 'LAKE_CORRUPTED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('seq', seq::text))
    )::text;
end $$;

-- LAKE_FILE_ALREADY_EXISTS: SQLSTATE 42710 · usage · never.
create or replace function @schema@.raise_lake_file_already_exists(lake_file text, file text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42710',
    message = @schema@.render('lake file <lake_file> already exists: file <file>', jsonb_build_object(
      'lake_file', lake_file, 'file', file
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_FILE_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('lake_file', lake_file, 'file', file))
    )::text;
end $$;

-- LAKE_FILE_NOT_FOUND: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_lake_file_not_found(lake_file text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('lake file <lake_file> not found', jsonb_build_object('lake_file', lake_file)),
    detail = jsonb_build_object(
      'condition', 'LAKE_FILE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('lake_file', lake_file))
    )::text;
end $$;

-- LAKE_FILE_PARSE_FAILED: SQLSTATE 58000 · failed · never.
create or replace function @schema@.raise_lake_file_parse_failed(file text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('lake file parse failed: file <file>: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_FILE_PARSE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- LAKE_FILE_READ_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_lake_file_read_failed(file text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('lake file read failed: file <file>: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_FILE_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- LAKE_FILE_WRITE_FAILED: SQLSTATE 58030 · failed · never. Optional: file.
create or replace function @schema@.raise_lake_file_write_failed(
  cause text,
  file text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('lake file write failed[, file <file>]: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_FILE_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- LAKE_NOT_FOUND: SQLSTATE 58P01 · failed · never. Optional: path. Subconditions, by `reason`: SEARCH, AT_PATH.
create or replace function @schema@.raise_lake_not_found(
  lake text,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'SEARCH' then 'lake <lake> not found (search)[, path <path>]'
    when 'AT_PATH' then 'lake <lake> not found (at path)[, path <path>]'
    else 'lake <lake> not found[, path <path>]'
  end;
begin
  if reason is not null and reason not in ('SEARCH', 'AT_PATH') then
    raise exception 'LAKE_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58P01',
    message = @schema@.render(template, jsonb_build_object('lake', lake, 'path', path)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'LAKE_NOT_FOUND' else 'LAKE_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake, 'path', path))
    )::text;
end $$;

-- LAKE_NOT_OPEN: SQLSTATE 55000 · usage · never. Optional: object.
create or replace function @schema@.raise_lake_not_open(
  lake text,
  object text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('lake <lake> not open[, object <object>]', jsonb_build_object(
      'lake', lake, 'object', object
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_NOT_OPEN',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake, 'object', object))
    )::text;
end $$;

-- LAKE_PROCESS_MISMATCH: SQLSTATE 55000 · usage · never. Optional: object.
create or replace function @schema@.raise_lake_process_mismatch(
  value text,
  expected text,
  object text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('lake process mismatch: value <value>, expected <expected>[, object <object>]', jsonb_build_object(
      'value', value, 'expected', expected, 'object', object
    )),
    detail = jsonb_build_object(
      'condition', 'LAKE_PROCESS_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'expected', expected, 'object', object))
    )::text;
end $$;

-- LOCAL_ENGINE_NOT_FOUND: SQLSTATE 42704 · failed · never. Subconditions, by `reason`: PYTHON_NOT_FOUND,
-- PACKAGE_NOT_FOUND.
create or replace function @schema@.raise_local_engine_not_found(
  engine text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PYTHON_NOT_FOUND' then 'local engine <engine> not found (python not found)'
    when 'PACKAGE_NOT_FOUND' then 'local engine <engine> not found (package not found)'
    else 'local engine <engine> not found'
  end;
begin
  if reason is not null and reason not in ('PYTHON_NOT_FOUND', 'PACKAGE_NOT_FOUND') then
    raise exception 'LOCAL_ENGINE_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42704',
    message = @schema@.render(template, jsonb_build_object('engine', engine)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'LOCAL_ENGINE_NOT_FOUND' else 'LOCAL_ENGINE_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine))
    )::text;
end $$;

-- LOCAL_ENGINE_PROCESS_FAILED: SQLSTATE 58M02 · failed · call.
create or replace function @schema@.raise_local_engine_process_failed(engine text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M02',
    message = @schema@.render('local engine <engine> process failed: <cause>', jsonb_build_object(
      'engine', engine, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'LOCAL_ENGINE_PROCESS_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'cause', cause))
    )::text;
end $$;

-- LOCAL_POSTGRES_NOT_FOUND: SQLSTATE 55000 · usage · never. Optional: lake.
create or replace function @schema@.raise_local_postgres_not_found(
  lake text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('local postgres not found[, lake <lake>]', jsonb_build_object('lake', lake)),
    detail = jsonb_build_object(
      'condition', 'LOCAL_POSTGRES_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake))
    )::text;
end $$;

-- LOCAL_POSTGRES_SETUP_FAILED: SQLSTATE 58030 · failed · never. Optional: lake.
create or replace function @schema@.raise_local_postgres_setup_failed(
  cause text,
  lake text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('local postgres setup failed[, lake <lake>]: <cause>', jsonb_build_object(
      'lake', lake, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'LOCAL_POSTGRES_SETUP_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake, 'cause', cause))
    )::text;
end $$;

-- MALFORMED_CONNECTION_STRING_TLS: SQLSTATE 22P02 · failed · never. Optional: value. Subconditions, by `reason`:
-- CATALOG.
create or replace function @schema@.raise_malformed_connection_string_tls(
  cause text,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CATALOG' then 'malformed connection string tls (catalog)[, value <value>]: <cause>'
    else 'malformed connection string tls[, value <value>]: <cause>'
  end;
begin
  if reason is not null and reason not in ('CATALOG') then
    raise exception 'MALFORMED_CONNECTION_STRING_TLS has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22P02',
    message = @schema@.render(template, jsonb_build_object('value', value, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MALFORMED_CONNECTION_STRING_TLS' else 'MALFORMED_CONNECTION_STRING_TLS.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- MALFORMED_CURSOR_FILE: SQLSTATE 22P02 · usage · never.
create or replace function @schema@.raise_malformed_cursor_file(path text, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22P02',
    message = @schema@.render('malformed cursor file: path <path>, value <value>', jsonb_build_object(
      'path', path, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'MALFORMED_CURSOR_FILE',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'value', value))
    )::text;
end $$;

-- MALFORMED_DURATION: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_malformed_duration(value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('malformed duration: value <value>', jsonb_build_object('value', value)),
    detail = jsonb_build_object(
      'condition', 'MALFORMED_DURATION',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value))
    )::text;
end $$;

-- MALFORMED_PIPELINE_STATEMENT: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_malformed_pipeline_statement(value text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('malformed pipeline statement: value <value>: <cause>', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'MALFORMED_PIPELINE_STATEMENT',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- MALFORMED_POINT: SQLSTATE 22007 · usage · never. Optional: point, cause. Subconditions, by `reason`: REF_POINT,
-- CHANGE_FEED_START.
create or replace function @schema@.raise_malformed_point(
  value text,
  point text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'REF_POINT' then 'malformed point (ref point): value <value>[, point <point>][: <cause>]'
    when 'CHANGE_FEED_START' then 'malformed point (change feed start): value <value>[, point <point>][: <cause>]'
    else 'malformed point: value <value>[, point <point>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('REF_POINT', 'CHANGE_FEED_START') then
    raise exception 'MALFORMED_POINT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22007',
    message = @schema@.render(template, jsonb_build_object('value', value, 'point', point, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MALFORMED_POINT' else 'MALFORMED_POINT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'point', point, 'cause', cause))
    )::text;
end $$;

-- MALFORMED_UI_REQUEST: SQLSTATE 22032 · usage · never.
create or replace function @schema@.raise_malformed_ui_request(value text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22032',
    message = @schema@.render('malformed ui request: value <value>: <cause>', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'MALFORMED_UI_REQUEST',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- MERGE_CARDINALITY_VIOLATION: SQLSTATE 40001 · conflict · transaction.
create or replace function @schema@.raise_merge_cardinality_violation("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge cardinality violation: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'MERGE_CARDINALITY_VIOLATION',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- MERGE_CHECK_REFUSED: SQLSTATE 40001 · conflict · never.
create or replace function @schema@.raise_merge_check_refused(rule text, reason text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge check refused: rule <rule>, reason <reason>', jsonb_build_object(
      'rule', rule, 'reason', reason
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_CHECK_REFUSED',
      'params', jsonb_strip_nulls(jsonb_build_object('rule', rule, 'reason', reason))
    )::text;
end $$;

-- MERGE_DELETION_VECTOR_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: scope. Subconditions, by `reason`:
-- MISSING_MERGED_VECTOR, INCOMPLETE_MERGED_VECTOR, RETRIES_EXHAUSTED.
create or replace function @schema@.raise_merge_deletion_vector_conflict(
  deletion_vector text,
  scope text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING_MERGED_VECTOR' then 'merge deletion vector <deletion_vector> conflict (missing merged vector)[, scope <scope>]'
    when 'INCOMPLETE_MERGED_VECTOR' then 'merge deletion vector <deletion_vector> conflict (incomplete merged vector)[, scope <scope>]'
    when 'RETRIES_EXHAUSTED' then 'merge deletion vector <deletion_vector> conflict (retries exhausted)[, scope <scope>]'
    else 'merge deletion vector <deletion_vector> conflict[, scope <scope>]'
  end;
begin
  if reason is not null and reason not in ('MISSING_MERGED_VECTOR', 'INCOMPLETE_MERGED_VECTOR', 'RETRIES_EXHAUSTED') then
    raise exception 'MERGE_DELETION_VECTOR_CONFLICT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '40001',
    message = @schema@.render(template, jsonb_build_object('deletion_vector', deletion_vector, 'scope', scope)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MERGE_DELETION_VECTOR_CONFLICT' else 'MERGE_DELETION_VECTOR_CONFLICT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('deletion_vector', deletion_vector, 'scope', scope))
    )::text;
end $$;

-- MERGE_FILE_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: scope. Subconditions, by `reason`:
-- REMOVED_ON_BOTH_SIDES, REMOVED_AND_DELETED.
create or replace function @schema@.raise_merge_file_conflict(
  file text,
  scope text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'REMOVED_ON_BOTH_SIDES' then 'merge file <file> conflict (removed on both sides)[, scope <scope>]'
    when 'REMOVED_AND_DELETED' then 'merge file <file> conflict (removed and deleted)[, scope <scope>]'
    else 'merge file <file> conflict[, scope <scope>]'
  end;
begin
  if reason is not null and reason not in ('REMOVED_ON_BOTH_SIDES', 'REMOVED_AND_DELETED') then
    raise exception 'MERGE_FILE_CONFLICT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '40001',
    message = @schema@.render(template, jsonb_build_object('file', file, 'scope', scope)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MERGE_FILE_CONFLICT' else 'MERGE_FILE_CONFLICT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'scope', scope))
    )::text;
end $$;

-- MERGE_NAMESPACE_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: scope.
create or replace function @schema@.raise_merge_namespace_conflict(
  schema text,
  scope text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge namespace conflict: schema <schema>[, scope <scope>]', jsonb_build_object(
      'schema', schema, 'scope', scope
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_NAMESPACE_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('schema', schema, 'scope', scope))
    )::text;
end $$;

-- MERGE_NAMESPACE_VIOLATION: SQLSTATE 23000 · usage · never. Optional: problems, scope, seq, table.
create or replace function @schema@.raise_merge_namespace_violation(
  schema text,
  problems text[] default null,
  scope text default null,
  seq bigint default null,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '23000',
    message = @schema@.render('merge namespace violation: schema <schema>[, problems <problems>][, scope <scope>][, seq <seq>][, table <table>]', jsonb_build_object(
      'schema', schema, 'problems', array_to_string(problems, ', '), 'scope', scope, 'seq', seq::text, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_NAMESPACE_VIOLATION',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'schema', schema, 'problems', to_jsonb(problems)::text, 'scope', scope, 'seq', seq::text, 'table', "table"
      ))
    )::text;
end $$;

-- MERGE_TABLE_DEFINITION_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: part, scope.
create or replace function @schema@.raise_merge_table_definition_conflict(
  "table" text,
  part text default null,
  scope text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge table <table> definition conflict[, part <part>][, scope <scope>]', jsonb_build_object(
      'table', "table", 'part', part, 'scope', scope
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_TABLE_DEFINITION_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'part', part, 'scope', scope))
    )::text;
end $$;

-- MERGE_TABLE_DROP_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: path, parent.
create or replace function @schema@.raise_merge_table_drop_conflict(
  "table" text,
  path text default null,
  parent text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge table <table> drop conflict[, path <path>][, parent <parent>]', jsonb_build_object(
      'table', "table", 'path', path, 'parent', parent
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_TABLE_DROP_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'path', path, 'parent', parent))
    )::text;
end $$;

-- MERGE_TABLE_NAME_CONFLICT: SQLSTATE 40001 · conflict · transaction. Optional: scope.
create or replace function @schema@.raise_merge_table_name_conflict(
  "table" text,
  scope text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge table <table> name conflict[, scope <scope>]', jsonb_build_object(
      'table', "table", 'scope', scope
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_TABLE_NAME_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'scope', scope))
    )::text;
end $$;

-- MERGE_TABLE_VIOLATION: SQLSTATE 40001 · conflict · transaction. Optional: scope.
create or replace function @schema@.raise_merge_table_violation(
  "table" text,
  problems text[],
  scope text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('merge table <table> violation: problems <problems>[, scope <scope>]', jsonb_build_object(
      'table', "table", 'problems', array_to_string(problems, ', '), 'scope', scope
    )),
    detail = jsonb_build_object(
      'condition', 'MERGE_TABLE_VIOLATION',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'problems', to_jsonb(problems)::text, 'scope', scope
      ))
    )::text;
end $$;

-- MISSING_COLUMN_DEFAULT: SQLSTATE 23502 · usage · never. Optional: column, type.
create or replace function @schema@.raise_missing_column_default(
  "table" text,
  "column" text default null,
  type text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '23502',
    message = @schema@.render('missing column default: table <table>[, column <column>][, type <type>]', jsonb_build_object(
      'column', "column", 'table', "table", 'type', type
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_COLUMN_DEFAULT',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'table', "table", 'type', type))
    )::text;
end $$;

-- MISSING_CSV_HEADER: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_missing_csv_header("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing csv header: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'MISSING_CSV_HEADER',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- MISSING_ENGINE_VARIABLE: SQLSTATE F0000 · failed · never. Optional: variable, usage.
create or replace function @schema@.raise_missing_engine_variable(
  engine text,
  variable text default null,
  usage text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('missing engine <engine> variable[, variable <variable>][, usage <usage>]', jsonb_build_object(
      'engine', engine, 'variable', variable, 'usage', usage
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_ENGINE_VARIABLE',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'variable', variable, 'usage', usage))
    )::text;
end $$;

-- MISSING_ICEBERG_SERVER_STOP_CREDENTIAL: SQLSTATE F0000 · failed · never. Optional: variable.
create or replace function @schema@.raise_missing_iceberg_server_stop_credential(
  server text,
  variable text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('missing iceberg server <server> stop credential[, variable <variable>]', jsonb_build_object(
      'server', server, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_ICEBERG_SERVER_STOP_CREDENTIAL',
      'params', jsonb_strip_nulls(jsonb_build_object('server', server, 'variable', variable))
    )::text;
end $$;

-- MISSING_PIPELINE_STATEMENT: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_missing_pipeline_statement(pipeline text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing pipeline <pipeline> statement', jsonb_build_object('pipeline', pipeline)),
    detail = jsonb_build_object(
      'condition', 'MISSING_PIPELINE_STATEMENT',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline))
    )::text;
end $$;

-- MISSING_REGISTER_SOURCE: SQLSTATE 22023 · usage · never. Subconditions, by `reason`: TABLE_NOT_FOUND, NO_SOURCE.
create or replace function @schema@.raise_missing_register_source(
  "table" text,
  ref text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TABLE_NOT_FOUND' then 'missing register source (table not found): table <table>, ref <ref>'
    when 'NO_SOURCE' then 'missing register source (no source): table <table>, ref <ref>'
    else 'missing register source: table <table>, ref <ref>'
  end;
begin
  if reason is not null and reason not in ('TABLE_NOT_FOUND', 'NO_SOURCE') then
    raise exception 'MISSING_REGISTER_SOURCE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('table', "table", 'ref', ref)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MISSING_REGISTER_SOURCE' else 'MISSING_REGISTER_SOURCE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'ref', ref))
    )::text;
end $$;

-- MISSING_REGISTER_TABLE: SQLSTATE 22023 · usage · never. Optional: ref.
create or replace function @schema@.raise_missing_register_table(
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing register table[, ref <ref>]', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'MISSING_REGISTER_TABLE',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- MISSING_RETENTION_CRITERION: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_missing_retention_criterion(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing retention criterion: ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'MISSING_RETENTION_CRITERION',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- MISSING_ROW_KEY: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_missing_row_key("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing row key: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'MISSING_ROW_KEY',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- MISSING_ROW_POSITION_COLUMNS: SQLSTATE 42704 · usage · never. Optional: column.
create or replace function @schema@.raise_missing_row_position_columns(
  "table" text,
  "column" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('missing row position columns: table <table>[, column <column>]', jsonb_build_object(
      'table', "table", 'column', "column"
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_ROW_POSITION_COLUMNS',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'column', "column"))
    )::text;
end $$;

-- MISSING_STATEMENT: SQLSTATE 22023 · usage · never. Subconditions, by `reason`: EMPTY_TEXT, NO_SOURCE.
create or replace function @schema@.raise_missing_statement(
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'EMPTY_TEXT' then 'missing statement (empty text)'
    when 'NO_SOURCE' then 'missing statement (no source)'
    else 'missing statement'
  end;
begin
  if reason is not null and reason not in ('EMPTY_TEXT', 'NO_SOURCE') then
    raise exception 'MISSING_STATEMENT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object()),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'MISSING_STATEMENT' else 'MISSING_STATEMENT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object())
    )::text;
end $$;

-- MISSING_TABLE_LIST: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_missing_table_list(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing table list: ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'MISSING_TABLE_LIST',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- MISSING_TABLE_LOCATION: SQLSTATE 55000 · usage · never. Optional: table.
create or replace function @schema@.raise_missing_table_location(
  ref text,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('missing table location: ref <ref>[, table <table>]', jsonb_build_object(
      'ref', ref, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_TABLE_LOCATION',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'table', "table"))
    )::text;
end $$;

-- MISSING_VIEWFS_FALLBACK: SQLSTATE F0000 · failed · never.
create or replace function @schema@.raise_missing_viewfs_fallback(storage text, path text, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('missing viewfs fallback: path <path>, value <value>, storage <storage>', jsonb_build_object(
      'storage', storage, 'path', path, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'MISSING_VIEWFS_FALLBACK',
      'params', jsonb_strip_nulls(jsonb_build_object('storage', storage, 'path', path, 'value', value))
    )::text;
end $$;

-- MISSING_WAREHOUSE: SQLSTATE 22023 · usage · never. Optional: lake.
create or replace function @schema@.raise_missing_warehouse(
  lake text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('missing warehouse[, lake <lake>]', jsonb_build_object('lake', lake)),
    detail = jsonb_build_object(
      'condition', 'MISSING_WAREHOUSE',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake))
    )::text;
end $$;

-- NAMESPACE_NOT_EMPTY: SQLSTATE 2BP01 · usage · never.
create or replace function @schema@.raise_namespace_not_empty(schema text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '2BP01',
    message = @schema@.render('namespace not empty: schema <schema>', jsonb_build_object('schema', schema)),
    detail = jsonb_build_object(
      'condition', 'NAMESPACE_NOT_EMPTY',
      'params', jsonb_strip_nulls(jsonb_build_object('schema', schema))
    )::text;
end $$;

-- NAMESPACE_STATE_MISMATCH: SQLSTATE 55000 · usage · never. Optional: table. Subconditions, by `reason`:
-- ALREADY_EXISTS, NOT_FOUND, DROPPED.
create or replace function @schema@.raise_namespace_state_mismatch(
  namespace text,
  value text,
  expected text,
  "table" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'ALREADY_EXISTS' then 'namespace <namespace> state mismatch (already exists): value <value>, expected <expected>[, table <table>]'
    when 'NOT_FOUND' then 'namespace <namespace> state mismatch (not found): value <value>, expected <expected>[, table <table>]'
    when 'DROPPED' then 'namespace <namespace> state mismatch (dropped): value <value>, expected <expected>[, table <table>]'
    else 'namespace <namespace> state mismatch: value <value>, expected <expected>[, table <table>]'
  end;
begin
  if reason is not null and reason not in ('ALREADY_EXISTS', 'NOT_FOUND', 'DROPPED') then
    raise exception 'NAMESPACE_STATE_MISMATCH has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object(
      'namespace', namespace, 'value', value, 'expected', expected, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'NAMESPACE_STATE_MISMATCH' else 'NAMESPACE_STATE_MISMATCH.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'namespace', namespace, 'value', value, 'expected', expected, 'table', "table"
      ))
    )::text;
end $$;

-- NAME_MAPPING_NOT_FOUND: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_name_mapping_not_found("table" text, ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('name mapping not found: table <table>, ref <ref>', jsonb_build_object(
      'table', "table", 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'NAME_MAPPING_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'ref', ref))
    )::text;
end $$;

-- NOTEBOOK_START_FAILED: SQLSTATE 58000 · failed · never. Optional: exit_code, wait, path, cause. Subconditions, by
-- `reason`: PYTHON_NOT_FOUND, SPAWN_FAILED, UI_ENDING, EXITED, TIMEOUT.
create or replace function @schema@.raise_notebook_start_failed(
  exit_code bigint default null,
  wait text default null,
  path text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PYTHON_NOT_FOUND' then 'notebook start failed (python not found)[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
    when 'SPAWN_FAILED' then 'notebook start failed (spawn failed)[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
    when 'UI_ENDING' then 'notebook start failed (ui ending)[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
    when 'EXITED' then 'notebook start failed (exited)[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
    when 'TIMEOUT' then 'notebook start failed (timeout)[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
    else 'notebook start failed[, exit code <exit_code>][, wait <wait>][, path <path>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('PYTHON_NOT_FOUND', 'SPAWN_FAILED', 'UI_ENDING', 'EXITED', 'TIMEOUT') then
    raise exception 'NOTEBOOK_START_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58000',
    message = @schema@.render(template, jsonb_build_object(
      'exit_code', exit_code::text, 'wait', wait, 'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'NOTEBOOK_START_FAILED' else 'NOTEBOOK_START_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'exit_code', exit_code::text, 'wait', wait, 'path', path, 'cause', cause
      ))
    )::text;
end $$;

-- NOTEBOOK_UNAVAILABLE: SQLSTATE 08001 · unknown · call. Optional: cause. Subconditions, by `reason`: NOT_RUNNING,
-- CONNECTION_FAILED, NO_RESPONSE.
create or replace function @schema@.raise_notebook_unavailable(
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_RUNNING' then 'notebook unavailable (not running)[: <cause>]'
    when 'CONNECTION_FAILED' then 'notebook unavailable (connection failed)[: <cause>]'
    when 'NO_RESPONSE' then 'notebook unavailable (no response)[: <cause>]'
    else 'notebook unavailable[: <cause>]'
  end;
begin
  if reason is not null and reason not in ('NOT_RUNNING', 'CONNECTION_FAILED', 'NO_RESPONSE') then
    raise exception 'NOTEBOOK_UNAVAILABLE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '08001',
    message = @schema@.render(template, jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'NOTEBOOK_UNAVAILABLE' else 'NOTEBOOK_UNAVAILABLE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- NOT_NULL_VIOLATION: SQLSTATE 23502 · usage · never.
create or replace function @schema@.raise_not_null_violation("column" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '23502',
    message = @schema@.render('not null violation: column <column>', jsonb_build_object('column', "column")),
    detail = jsonb_build_object(
      'condition', 'NOT_NULL_VIOLATION',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column"))
    )::text;
end $$;

-- NUMERIC_OVERFLOW: SQLSTATE 22003 · usage · never. Optional: value, type, cause.
create or replace function @schema@.raise_numeric_overflow(
  value text default null,
  type text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22003',
    message = @schema@.render('numeric overflow[, value <value>][, type <type>][: <cause>]', jsonb_build_object(
      'value', value, 'type', type, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'NUMERIC_OVERFLOW',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'type', type, 'cause', cause))
    )::text;
end $$;

-- PARENT_REF_NOT_FOUND: SQLSTATE 42704 · usage · never.
create or replace function @schema@.raise_parent_ref_not_found(ref text, parent text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('parent ref <ref> not found: parent <parent>', jsonb_build_object(
      'ref', ref, 'parent', parent
    )),
    detail = jsonb_build_object(
      'condition', 'PARENT_REF_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'parent', parent))
    )::text;
end $$;

-- PARQUET_READ_FAILED: SQLSTATE XX001 · failed · never.
create or replace function @schema@.raise_parquet_read_failed(value text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX001',
    message = @schema@.render('parquet read failed: value <value>: <cause>', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PARQUET_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- PARQUET_WRITE_FAILED: SQLSTATE XX001 · failed · never. Optional: value.
create or replace function @schema@.raise_parquet_write_failed(
  cause text,
  value text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'XX001',
    message = @schema@.render('parquet write failed[, value <value>]: <cause>', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PARQUET_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- PARTITION_FIELD_ALREADY_EXISTS: SQLSTATE 42710 · usage · never. Subconditions, by `reason`: PARTITION_FIELD,
-- COLUMN_NAME.
create or replace function @schema@.raise_partition_field_already_exists(
  partition_field text,
  "table" text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PARTITION_FIELD' then 'partition field <partition_field> already exists (partition field): table <table>'
    when 'COLUMN_NAME' then 'partition field <partition_field> already exists (column name): table <table>'
    else 'partition field <partition_field> already exists: table <table>'
  end;
begin
  if reason is not null and reason not in ('PARTITION_FIELD', 'COLUMN_NAME') then
    raise exception 'PARTITION_FIELD_ALREADY_EXISTS has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42710',
    message = @schema@.render(template, jsonb_build_object('partition_field', partition_field, 'table', "table")),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'PARTITION_FIELD_ALREADY_EXISTS' else 'PARTITION_FIELD_ALREADY_EXISTS.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('partition_field', partition_field, 'table', "table"))
    )::text;
end $$;

-- PARTITION_FIELD_NOT_FOUND: SQLSTATE 42704 · usage · never. Optional: column, field, cause.
create or replace function @schema@.raise_partition_field_not_found(
  partition_field text,
  "table" text,
  "column" text default null,
  field text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('partition field <partition_field> not found: table <table>[, column <column>][, field <field>][: <cause>]', jsonb_build_object(
      'partition_field', partition_field, 'table', "table", 'column', "column", 'field', field, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PARTITION_FIELD_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'table', "table", 'column', "column", 'field', field, 'cause', cause
      ))
    )::text;
end $$;

-- PERMISSION_DENIED: SQLSTATE 42501 · usage · never. Optional: cause.
create or replace function @schema@.raise_permission_denied(
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42501',
    message = @schema@.render('permission denied[: <cause>]', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'PERMISSION_DENIED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- PIPELINE_ALREADY_EXISTS: SQLSTATE 42710 · usage · never.
create or replace function @schema@.raise_pipeline_already_exists(pipeline text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42710',
    message = @schema@.render('pipeline <pipeline> already exists', jsonb_build_object('pipeline', pipeline)),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline))
    )::text;
end $$;

-- PIPELINE_ENGINE_FAILED: SQLSTATE 58M05 · failed · never. Optional: part, column, type, cause. Subconditions, by
-- `reason`: CONTROLLER_GONE, MISSING_COLUMN, NO_START_TIME, UNEXPECTED_SCHEMA.
create or replace function @schema@.raise_pipeline_engine_failed(
  part text default null,
  "column" text default null,
  type text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CONTROLLER_GONE' then 'pipeline engine failed (controller gone)[, part <part>][, column <column>][, type <type>][: <cause>]'
    when 'MISSING_COLUMN' then 'pipeline engine failed (missing column)[, part <part>][, column <column>][, type <type>][: <cause>]'
    when 'NO_START_TIME' then 'pipeline engine failed (no start time)[, part <part>][, column <column>][, type <type>][: <cause>]'
    when 'UNEXPECTED_SCHEMA' then 'pipeline engine failed (unexpected schema)[, part <part>][, column <column>][, type <type>][: <cause>]'
    else 'pipeline engine failed[, part <part>][, column <column>][, type <type>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('CONTROLLER_GONE', 'MISSING_COLUMN', 'NO_START_TIME', 'UNEXPECTED_SCHEMA') then
    raise exception 'PIPELINE_ENGINE_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58M05',
    message = @schema@.render(template, jsonb_build_object(
      'part', part, 'column', "column", 'type', type, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'PIPELINE_ENGINE_FAILED' else 'PIPELINE_ENGINE_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('part', part, 'column', "column", 'type', type, 'cause', cause))
    )::text;
end $$;

-- PIPELINE_HOST_MISMATCH: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_pipeline_host_mismatch(pipeline text, host text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('pipeline <pipeline> host mismatch: host <host>, expected <expected>', jsonb_build_object(
      'pipeline', pipeline, 'host', host, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_HOST_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'host', host, 'expected', expected))
    )::text;
end $$;

-- PIPELINE_LOCK_NOT_AVAILABLE: SQLSTATE 55P03 · usage · call. Optional: host, cause.
create or replace function @schema@.raise_pipeline_lock_not_available(
  pipeline text,
  host text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55P03',
    message = @schema@.render('pipeline <pipeline> lock not available[, host <host>][: <cause>]', jsonb_build_object(
      'pipeline', pipeline, 'host', host, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_LOCK_NOT_AVAILABLE',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'host', host, 'cause', cause))
    )::text;
end $$;

-- PIPELINE_NOT_FOUND: SQLSTATE 42704 · usage · never.
create or replace function @schema@.raise_pipeline_not_found(pipeline text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('pipeline <pipeline> not found', jsonb_build_object('pipeline', pipeline)),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline))
    )::text;
end $$;

-- PIPELINE_RECORD_WRITE_FAILED: SQLSTATE 58030 · failed · call.
create or replace function @schema@.raise_pipeline_record_write_failed(pipeline text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('pipeline <pipeline> record write failed: <cause>', jsonb_build_object(
      'pipeline', pipeline, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_RECORD_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'cause', cause))
    )::text;
end $$;

-- PIPELINE_RUNNER_COMMAND_FAILED: SQLSTATE 58030 · failed · never. Optional: action.
create or replace function @schema@.raise_pipeline_runner_command_failed(
  cause text,
  action text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('pipeline runner command failed[, action <action>]: <cause>', jsonb_build_object(
      'action', action, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_RUNNER_COMMAND_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('action', action, 'cause', cause))
    )::text;
end $$;

-- PIPELINE_RUNNER_NOT_FOUND: SQLSTATE 42704 · failed · never. Optional: variable.
create or replace function @schema@.raise_pipeline_runner_not_found(
  pipeline text,
  variable text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('pipeline <pipeline> runner not found[, variable <variable>]', jsonb_build_object(
      'pipeline', pipeline, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_RUNNER_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'variable', variable))
    )::text;
end $$;

-- PIPELINE_RUNNER_START_FAILED: SQLSTATE 58M03 · failed · never. Optional: binary, operation. Subconditions, by
-- `reason`: PROCESS, CONTAINER, CONTAINER_COMMAND, CONTAINER_EXITED.
create or replace function @schema@.raise_pipeline_runner_start_failed(
  cause text,
  "binary" text default null,
  operation text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'PROCESS' then 'pipeline runner start failed (process)[, binary <binary>]: <cause>'
    when 'CONTAINER' then 'pipeline runner start failed (container)[, binary <binary>][, operation <operation>]: <cause>'
    when 'CONTAINER_COMMAND' then 'pipeline runner start failed (container command)[, binary <binary>]: <cause>'
    when 'CONTAINER_EXITED' then 'pipeline runner start failed (container exited)[, binary <binary>]: <cause>'
    else 'pipeline runner start failed[, binary <binary>]: <cause>'
  end;
begin
  if reason is not null and reason not in ('PROCESS', 'CONTAINER', 'CONTAINER_COMMAND', 'CONTAINER_EXITED') then
    raise exception 'PIPELINE_RUNNER_START_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58M03',
    message = @schema@.render(template, jsonb_build_object('binary', "binary", 'cause', cause, 'operation', operation)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'PIPELINE_RUNNER_START_FAILED' else 'PIPELINE_RUNNER_START_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('binary', "binary", 'cause', cause, 'operation', operation))
    )::text;
end $$;

-- PIPELINE_RUNNER_STOP_FAILED: SQLSTATE 58M03 · failed · never.
create or replace function @schema@.raise_pipeline_runner_stop_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M03',
    message = @schema@.render('pipeline runner stop failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_RUNNER_STOP_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- PIPELINE_TARGET_NOT_EMPTY: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_pipeline_target_not_empty("table" text, path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('pipeline target not empty: table <table>, path <path>', jsonb_build_object(
      'table', "table", 'path', path
    )),
    detail = jsonb_build_object(
      'condition', 'PIPELINE_TARGET_NOT_EMPTY',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'path', path))
    )::text;
end $$;

-- PLAN_VERSION_MISMATCH: SQLSTATE 0A000 · failed · never.
create or replace function @schema@.raise_plan_version_mismatch(value text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('plan version mismatch: value <value>, expected <expected>', jsonb_build_object(
      'value', value, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'PLAN_VERSION_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'expected', expected))
    )::text;
end $$;

-- POINT_EXPIRED: SQLSTATE 55000 · usage · never. Optional: point, table, position, expected, after, until, seq.
-- Subconditions, by `reason`: TIME_TRAVEL, CURSOR, CHANGE_FEED_RANGE.
create or replace function @schema@.raise_point_expired(
  ref text,
  point text default null,
  "table" text default null,
  "position" bigint default null,
  expected text default null,
  after bigint default null,
  until bigint default null,
  seq bigint default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TIME_TRAVEL' then 'point expired (time travel): ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>]'
    when 'CURSOR' then 'point expired (cursor): ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>]'
    when 'CHANGE_FEED_RANGE' then 'point expired (change feed range): ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>]'
    else 'point expired: ref <ref>[, point <point>][, table <table>][, position <position>][, expected <expected>][, after <after>][, until <until>][, seq <seq>]'
  end;
begin
  if reason is not null and reason not in ('TIME_TRAVEL', 'CURSOR', 'CHANGE_FEED_RANGE') then
    raise exception 'POINT_EXPIRED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object(
      'ref', ref, 'point', point, 'table', "table", 'position', "position"::text, 'expected', expected,
      'after', after::text, 'until', until::text, 'seq', seq::text
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'POINT_EXPIRED' else 'POINT_EXPIRED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'ref', ref, 'point', point, 'table', "table", 'position', "position"::text, 'expected', expected,
        'after', after::text, 'until', until::text, 'seq', seq::text
      ))
    )::text;
end $$;

-- POSTGRES_BINARY_RUN_FAILED: SQLSTATE 58030 · failed · never. Optional: exit_code, wait, cause. Subconditions, by
-- `reason`: TIMEOUT, EXITED, MALFORMED_PID_FILE.
create or replace function @schema@.raise_postgres_binary_run_failed(
  exit_code bigint default null,
  wait text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TIMEOUT' then 'postgres binary run failed (timeout)[, exit code <exit_code>][, wait <wait>][: <cause>]'
    when 'EXITED' then 'postgres binary run failed (exited)[, exit code <exit_code>][, wait <wait>][: <cause>]'
    when 'MALFORMED_PID_FILE' then 'postgres binary run failed (malformed pid file)[, exit code <exit_code>][, wait <wait>][: <cause>]'
    else 'postgres binary run failed[, exit code <exit_code>][, wait <wait>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('TIMEOUT', 'EXITED', 'MALFORMED_PID_FILE') then
    raise exception 'POSTGRES_BINARY_RUN_FAILED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '58030',
    message = @schema@.render(template, jsonb_build_object('exit_code', exit_code::text, 'wait', wait, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'POSTGRES_BINARY_RUN_FAILED' else 'POSTGRES_BINARY_RUN_FAILED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('exit_code', exit_code::text, 'wait', wait, 'cause', cause))
    )::text;
end $$;

-- POSTGRES_BINARY_VERSION_MISMATCH: SQLSTATE 0A000 · failed · never. Subconditions, by `reason`: OTHER_MAJOR,
-- UNREADABLE.
create or replace function @schema@.raise_postgres_binary_version_mismatch(
  path text,
  found text,
  expected text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'OTHER_MAJOR' then 'postgres binary version mismatch (other major): path <path>, found <found>, expected <expected>'
    when 'UNREADABLE' then 'postgres binary version mismatch (unreadable): path <path>, found <found>, expected <expected>'
    else 'postgres binary version mismatch: path <path>, found <found>, expected <expected>'
  end;
begin
  if reason is not null and reason not in ('OTHER_MAJOR', 'UNREADABLE') then
    raise exception 'POSTGRES_BINARY_VERSION_MISMATCH has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object('path', path, 'found', found, 'expected', expected)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'POSTGRES_BINARY_VERSION_MISMATCH' else 'POSTGRES_BINARY_VERSION_MISMATCH.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'found', found, 'expected', expected))
    )::text;
end $$;

-- POSTGRES_CONNECTION_LOST: SQLSTATE 08006 · unknown · never.
create or replace function @schema@.raise_postgres_connection_lost(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08006',
    message = @schema@.render('postgres connection lost: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_CONNECTION_LOST',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- POSTGRES_CONNECTION_STRING_PARSE_FAILED: SQLSTATE F0000 · failed · never.
create or replace function @schema@.raise_postgres_connection_string_parse_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = 'F0000',
    message = @schema@.render('postgres connection string parse failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_CONNECTION_STRING_PARSE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- POSTGRES_CONNECT_FAILED: SQLSTATE 08006 · failed · never.
create or replace function @schema@.raise_postgres_connect_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08006',
    message = @schema@.render('postgres connect failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_CONNECT_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- POSTGRES_ERROR: SQLSTATE 58M06 · failed · never. Optional: rule.
create or replace function @schema@.raise_postgres_error(
  postgres_sqlstate text,
  cause text,
  rule text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M06',
    message = @schema@.render('postgres error <postgres_sqlstate>[, rule <rule>]: <cause>', jsonb_build_object(
      'postgres_sqlstate', postgres_sqlstate, 'rule', rule, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_ERROR',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'postgres_sqlstate', postgres_sqlstate, 'rule', rule, 'cause', cause
      ))
    )::text;
end $$;

-- POSTGRES_POOL_TIMEOUT: SQLSTATE 08006 · unknown · call.
create or replace function @schema@.raise_postgres_pool_timeout(postgres text, max bigint, wait text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08006',
    message = @schema@.render('postgres <postgres> pool timeout: max <max>, wait <wait>', jsonb_build_object(
      'postgres', postgres, 'max', max::text, 'wait', wait
    )),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_POOL_TIMEOUT',
      'params', jsonb_strip_nulls(jsonb_build_object('postgres', postgres, 'max', max::text, 'wait', wait))
    )::text;
end $$;

-- POSTGRES_SERIALIZATION_FAILED: SQLSTATE 40001 · conflict · transaction. Optional: rule.
create or replace function @schema@.raise_postgres_serialization_failed(
  postgres_sqlstate text,
  cause text,
  rule text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('postgres serialization failed <postgres_sqlstate>[, rule <rule>]: <cause>', jsonb_build_object(
      'postgres_sqlstate', postgres_sqlstate, 'rule', rule, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_SERIALIZATION_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'postgres_sqlstate', postgres_sqlstate, 'rule', rule, 'cause', cause
      ))
    )::text;
end $$;

-- POSTGRES_TLS_SETUP_FAILED: SQLSTATE 08006 · failed · never.
create or replace function @schema@.raise_postgres_tls_setup_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '08006',
    message = @schema@.render('postgres tls setup failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'POSTGRES_TLS_SETUP_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- PREPARED_STATEMENT_NOT_FOUND: SQLSTATE 26000 · usage · never. Optional: value, cause.
create or replace function @schema@.raise_prepared_statement_not_found(
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '26000',
    message = @schema@.render('prepared statement not found[, value <value>][: <cause>]', jsonb_build_object(
      'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'PREPARED_STATEMENT_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'cause', cause))
    )::text;
end $$;

-- PROTOCOL_VERSION_MISMATCH: SQLSTATE 0A000 · failed · never. Optional: protocol_version.
create or replace function @schema@.raise_protocol_version_mismatch(
  action text,
  value text,
  protocol_version text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('protocol version mismatch: action <action>, value <value>[, protocol version <protocol_version>]', jsonb_build_object(
      'action', action, 'value', value, 'protocol_version', protocol_version
    )),
    detail = jsonb_build_object(
      'condition', 'PROTOCOL_VERSION_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'action', action, 'value', value, 'protocol_version', protocol_version
      ))
    )::text;
end $$;

-- PYTHON_EXCEPTION_BUILD_FAILED: SQLSTATE 58000 · failed · never.
create or replace function @schema@.raise_python_exception_build_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('python exception build failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'PYTHON_EXCEPTION_BUILD_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- PYTHON_LIBRARY_NOT_INSTALLED: SQLSTATE 0A000 · failed · never. Optional: operation, extra, expected, value.
-- Subconditions, by `reason`: MISSING, TOO_OLD.
create or replace function @schema@.raise_python_library_not_installed(
  library text,
  operation text default null,
  extra text default null,
  expected text default null,
  value text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'MISSING' then 'python library <library> not installed (missing)[, operation <operation>][, extra <extra>][, expected <expected>][, value <value>]'
    when 'TOO_OLD' then 'python library <library> not installed (too old)[, operation <operation>][, extra <extra>][, expected <expected>][, value <value>]'
    else 'python library <library> not installed[, operation <operation>][, extra <extra>][, expected <expected>][, value <value>]'
  end;
begin
  if reason is not null and reason not in ('MISSING', 'TOO_OLD') then
    raise exception 'PYTHON_LIBRARY_NOT_INSTALLED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object(
      'library', library, 'operation', operation, 'extra', extra, 'expected', expected, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'PYTHON_LIBRARY_NOT_INSTALLED' else 'PYTHON_LIBRARY_NOT_INSTALLED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'library', library, 'operation', operation, 'extra', extra, 'expected', expected, 'value', value
      ))
    )::text;
end $$;

-- REF_ALREADY_EXISTS: SQLSTATE 42710 · usage · never. Optional: ref, kind, cause. Subconditions, by `reason`: DELETED.
create or replace function @schema@.raise_ref_already_exists(
  ref text default null,
  kind text default null,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'DELETED' then 'ref[ <ref>] was deleted, and a ref''s name is never reused[, kind <kind>][: <cause>]'
    else 'ref already exists[, ref <ref>][, kind <kind>][: <cause>]'
  end;
begin
  if reason is not null and reason not in ('DELETED') then
    raise exception 'REF_ALREADY_EXISTS has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42710',
    message = @schema@.render(template, jsonb_build_object('ref', ref, 'kind', kind, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REF_ALREADY_EXISTS' else 'REF_ALREADY_EXISTS.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'kind', kind, 'cause', cause))
    )::text;
end $$;

-- REF_DROP_NOT_CONFIRMED: SQLSTATE 55000 · usage · never. Optional: kind. Subconditions, by `reason`: SQL, CLI.
create or replace function @schema@.raise_ref_drop_not_confirmed(
  ref text,
  kind text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'SQL' then 'ref <ref> drop not confirmed (sql)[, kind <kind>]'
    when 'CLI' then 'ref <ref> drop not confirmed (cli)[, kind <kind>]'
    else 'ref <ref> drop not confirmed[, kind <kind>]'
  end;
begin
  if reason is not null and reason not in ('SQL', 'CLI') then
    raise exception 'REF_DROP_NOT_CONFIRMED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object('ref', ref, 'kind', kind)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REF_DROP_NOT_CONFIRMED' else 'REF_DROP_NOT_CONFIRMED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'kind', kind))
    )::text;
end $$;

-- REF_NOT_FOUND: SQLSTATE 42704 · usage · never. Optional: kind, from. Subconditions, by `reason`: ICEBERG_SERVER,
-- SESSION.
create or replace function @schema@.raise_ref_not_found(
  ref text,
  kind text default null,
  "from" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'ICEBERG_SERVER' then 'ref <ref> not found (iceberg server)[, kind <kind>][, from <from>]'
    when 'SESSION' then 'ref <ref> not found (session)[, kind <kind>][, from <from>]'
    else 'ref <ref> not found[, kind <kind>][, from <from>]'
  end;
begin
  if reason is not null and reason not in ('ICEBERG_SERVER', 'SESSION') then
    raise exception 'REF_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '42704',
    message = @schema@.render(template, jsonb_build_object('ref', ref, 'kind', kind, 'from', "from")),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REF_NOT_FOUND' else 'REF_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'kind', kind, 'from', "from"))
    )::text;
end $$;

-- REF_READ_ONLY: SQLSTATE 55000 · usage · never. Optional: kind. Subconditions, by `reason`: TAG, PAST_POINT.
create or replace function @schema@.raise_ref_read_only(
  ref text,
  kind text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'TAG' then 'ref <ref> read only (tag)[, kind <kind>]'
    when 'PAST_POINT' then 'ref <ref> read only (past point)[, kind <kind>]'
    else 'ref <ref> read only[, kind <kind>]'
  end;
begin
  if reason is not null and reason not in ('TAG', 'PAST_POINT') then
    raise exception 'REF_READ_ONLY has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object('ref', ref, 'kind', kind)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REF_READ_ONLY' else 'REF_READ_ONLY.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'kind', kind))
    )::text;
end $$;

-- REF_START_NOT_RETAINED: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_ref_start_not_retained(ref text, point text, parent text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('ref <ref> start not retained: point <point>, parent <parent>', jsonb_build_object(
      'ref', ref, 'point', point, 'parent', parent
    )),
    detail = jsonb_build_object(
      'condition', 'REF_START_NOT_RETAINED',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'point', point, 'parent', parent))
    )::text;
end $$;

-- REGISTER_FILES_NOT_FOUND: SQLSTATE 58P01 · failed · never.
create or replace function @schema@.raise_register_files_not_found(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('register files not found: path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'REGISTER_FILES_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- REGISTER_PARTITION_CONFLICT: SQLSTATE 40001 · conflict · transaction.
create or replace function @schema@.raise_register_partition_conflict(partition_field text, "table" text, expected text, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '40001',
    message = @schema@.render('register partition conflict: table <table>, expected <expected>, value <value>, partition field <partition_field>', jsonb_build_object(
      'partition_field', partition_field, 'table', "table", 'expected', expected, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'REGISTER_PARTITION_CONFLICT',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'table', "table", 'expected', expected, 'value', value
      ))
    )::text;
end $$;

-- REMOTE_PATH_ALREADY_EXISTS: SQLSTATE 42710 · usage · never. Optional: url.
create or replace function @schema@.raise_remote_path_already_exists(
  remote_path text,
  url text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42710',
    message = @schema@.render('remote path <remote_path> already exists[, url <url>]', jsonb_build_object(
      'remote_path', remote_path, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', 'REMOTE_PATH_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('remote_path', remote_path, 'url', url))
    )::text;
end $$;

-- REMOTE_PATH_CREDENTIAL_UNRESOLVED: SQLSTATE 28000 · failed · never. Optional: cause. Subconditions, by `reason`:
-- NOT_FOUND, FAILED.
create or replace function @schema@.raise_remote_path_credential_unresolved(
  credential text,
  url text,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_FOUND' then 'remote path credential <credential> unresolved (not found): url <url>[: <cause>]'
    when 'FAILED' then 'remote path credential <credential> unresolved (failed): url <url>[: <cause>]'
    else 'remote path credential <credential> unresolved: url <url>[: <cause>]'
  end;
begin
  if reason is not null and reason not in ('NOT_FOUND', 'FAILED') then
    raise exception 'REMOTE_PATH_CREDENTIAL_UNRESOLVED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '28000',
    message = @schema@.render(template, jsonb_build_object('credential', credential, 'url', url, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REMOTE_PATH_CREDENTIAL_UNRESOLVED' else 'REMOTE_PATH_CREDENTIAL_UNRESOLVED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('credential', credential, 'url', url, 'cause', cause))
    )::text;
end $$;

-- REMOTE_PATH_IN_USE: SQLSTATE 2BP01 · usage · never. Optional: path.
create or replace function @schema@.raise_remote_path_in_use(
  remote_path text,
  url text,
  path text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '2BP01',
    message = @schema@.render('remote path <remote_path> in use: url <url>[, path <path>]', jsonb_build_object(
      'remote_path', remote_path, 'url', url, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', 'REMOTE_PATH_IN_USE',
      'params', jsonb_strip_nulls(jsonb_build_object('remote_path', remote_path, 'url', url, 'path', path))
    )::text;
end $$;

-- REMOTE_PATH_NOT_FOUND: SQLSTATE 42704 · usage · never.
create or replace function @schema@.raise_remote_path_not_found(remote_path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('remote path <remote_path> not found', jsonb_build_object('remote_path', remote_path)),
    detail = jsonb_build_object(
      'condition', 'REMOTE_PATH_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('remote_path', remote_path))
    )::text;
end $$;

-- REMOTE_PATH_OVERLAP: SQLSTATE 22023 · usage · never. Subconditions, by `reason`: REMOTE_PATH, WAREHOUSE,
-- TABLE_LOCATION.
create or replace function @schema@.raise_remote_path_overlap(
  remote_path text,
  url text,
  prefix text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'REMOTE_PATH' then 'remote path <remote_path> overlap (remote path): url <url>, prefix <prefix>'
    when 'WAREHOUSE' then 'remote path <remote_path> overlap (warehouse): url <url>, prefix <prefix>'
    when 'TABLE_LOCATION' then 'remote path <remote_path> overlap (table location): url <url>, prefix <prefix>'
    else 'remote path <remote_path> overlap: url <url>, prefix <prefix>'
  end;
begin
  if reason is not null and reason not in ('REMOTE_PATH', 'WAREHOUSE', 'TABLE_LOCATION') then
    raise exception 'REMOTE_PATH_OVERLAP has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object('remote_path', remote_path, 'url', url, 'prefix', prefix)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'REMOTE_PATH_OVERLAP' else 'REMOTE_PATH_OVERLAP.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('remote_path', remote_path, 'url', url, 'prefix', prefix))
    )::text;
end $$;

-- REMOTE_PATH_READ_ONLY: SQLSTATE 25006 · usage · never.
create or replace function @schema@.raise_remote_path_read_only(url text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '25006',
    message = @schema@.render('remote path read only: url <url>', jsonb_build_object('url', url)),
    detail = jsonb_build_object(
      'condition', 'REMOTE_PATH_READ_ONLY',
      'params', jsonb_strip_nulls(jsonb_build_object('url', url))
    )::text;
end $$;

-- RESOURCES_EXHAUSTED: SQLSTATE 53000 · failed · call. Optional: cause.
create or replace function @schema@.raise_resources_exhausted(
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '53000',
    message = @schema@.render('resources exhausted[: <cause>]', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'RESOURCES_EXHAUSTED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- RETENTION_OUT_OF_RANGE: SQLSTATE 22023 · usage · never. Optional: kind.
create or replace function @schema@.raise_retention_out_of_range(
  value text,
  expected text,
  count bigint,
  kind text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('retention out of range: value <value>, expected <expected>, count <count>[, kind <kind>]', jsonb_build_object(
      'value', value, 'expected', expected, 'count', count::text, 'kind', kind
    )),
    detail = jsonb_build_object(
      'condition', 'RETENTION_OUT_OF_RANGE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'value', value, 'expected', expected, 'count', count::text, 'kind', kind
      ))
    )::text;
end $$;

-- ROW_KEY_VIOLATION: SQLSTATE 23000 · usage · never. Optional: key, ref. Subconditions, by `reason`: NULLS, DUPLICATES.
create or replace function @schema@.raise_row_key_violation(
  "row" bigint,
  key text[] default null,
  ref text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NULLS' then 'row <row> key violation (nulls)[, key <key>][, ref <ref>]'
    when 'DUPLICATES' then 'row <row> key violation (duplicates)[, key <key>][, ref <ref>]'
    else 'row <row> key violation[, key <key>][, ref <ref>]'
  end;
begin
  if reason is not null and reason not in ('NULLS', 'DUPLICATES') then
    raise exception 'ROW_KEY_VIOLATION has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '23000',
    message = @schema@.render(template, jsonb_build_object(
      'row', "row"::text, 'key', array_to_string(key, ', '), 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ROW_KEY_VIOLATION' else 'ROW_KEY_VIOLATION.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('row', "row"::text, 'key', to_jsonb(key)::text, 'ref', ref))
    )::text;
end $$;

-- ROW_POSITION_OUT_OF_RANGE: SQLSTATE 22023 · usage · never. Optional: file, path. Subconditions, by `reason`:
-- NEGATIVE.
create or replace function @schema@.raise_row_position_out_of_range(
  max bigint,
  row_position bigint,
  file text default null,
  path text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NEGATIVE' then 'row position out of range (negative): max <max>, row position <row_position>[, file <file>][, path <path>]'
    else 'row position out of range: max <max>, row position <row_position>[, file <file>][, path <path>]'
  end;
begin
  if reason is not null and reason not in ('NEGATIVE') then
    raise exception 'ROW_POSITION_OUT_OF_RANGE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '22023',
    message = @schema@.render(template, jsonb_build_object(
      'file', file, 'max', max::text, 'row_position', row_position::text, 'path', path
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'ROW_POSITION_OUT_OF_RANGE' else 'ROW_POSITION_OUT_OF_RANGE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'file', file, 'max', max::text, 'row_position', row_position::text, 'path', path
      ))
    )::text;
end $$;

-- SCHEMA_NOT_FOUND: SQLSTATE 3F000 · usage · never. Optional: ref.
create or replace function @schema@.raise_schema_not_found(
  schema text,
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '3F000',
    message = @schema@.render('schema <schema> not found[, ref <ref>]', jsonb_build_object(
      'schema', schema, 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'SCHEMA_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('schema', schema, 'ref', ref))
    )::text;
end $$;

-- SCHEMA_TABLES_NOT_REGISTERED: SQLSTATE 55000 · usage · never. Optional: total.
create or replace function @schema@.raise_schema_tables_not_registered(
  schema text,
  count bigint,
  tables text[],
  total bigint default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('schema <schema> tables not registered: count <count>, tables <tables>[, total <total>]', jsonb_build_object(
      'schema', schema, 'count', count::text, 'tables', array_to_string(tables, ', '), 'total', total::text
    )),
    detail = jsonb_build_object(
      'condition', 'SCHEMA_TABLES_NOT_REGISTERED',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'schema', schema, 'count', count::text, 'tables', to_jsonb(tables)::text, 'total', total::text
      ))
    )::text;
end $$;

-- SEQUENCE_OUT_OF_RANGE: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_sequence_out_of_range("table" text, seq bigint, stable bigint, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('sequence out of range: table <table>, seq <seq>, stable <stable>, value <value>', jsonb_build_object(
      'table', "table", 'seq', seq::text, 'stable', stable::text, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'SEQUENCE_OUT_OF_RANGE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'seq', seq::text, 'stable', stable::text, 'value', value
      ))
    )::text;
end $$;

-- SESSION_OPTION_NOT_FOUND: SQLSTATE 42704 · usage · never.
create or replace function @schema@.raise_session_option_not_found(option text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42704',
    message = @schema@.render('session option <option> not found', jsonb_build_object('option', option)),
    detail = jsonb_build_object(
      'condition', 'SESSION_OPTION_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('option', option))
    )::text;
end $$;

-- SESSION_POINT_READ_ONLY: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_session_point_read_only(session text, operation text, ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('session <session> point read only: operation <operation>, ref <ref>', jsonb_build_object(
      'session', session, 'operation', operation, 'ref', ref
    )),
    detail = jsonb_build_object(
      'condition', 'SESSION_POINT_READ_ONLY',
      'params', jsonb_strip_nulls(jsonb_build_object('session', session, 'operation', operation, 'ref', ref))
    )::text;
end $$;

-- STALE_COMMIT_FILE: SQLSTATE 55000 · usage · never. Optional: path, value, expected, expires_at. Subconditions, by
-- `reason`: INTENT_EXPIRED, QUEUED_FOR_DELETION.
create or replace function @schema@.raise_stale_commit_file(
  path text default null,
  value text default null,
  expected text default null,
  expires_at text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'INTENT_EXPIRED' then 'stale commit file (intent expired)[, value <value>][, expected <expected>][, path <path>][, expires at <expires_at>]'
    when 'QUEUED_FOR_DELETION' then 'stale commit file (queued for deletion)[, value <value>][, expected <expected>][, path <path>][, expires at <expires_at>]'
    else 'stale commit file[, value <value>][, expected <expected>][, path <path>][, expires at <expires_at>]'
  end;
begin
  if reason is not null and reason not in ('INTENT_EXPIRED', 'QUEUED_FOR_DELETION') then
    raise exception 'STALE_COMMIT_FILE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object(
      'path', path, 'value', value, 'expected', expected, 'expires_at', expires_at
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'STALE_COMMIT_FILE' else 'STALE_COMMIT_FILE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'path', path, 'value', value, 'expected', expected, 'expires_at', expires_at
      ))
    )::text;
end $$;

-- STALE_IDEMPOTENCY_VERSION: SQLSTATE 22023 · usage · never. Optional: column.
create or replace function @schema@.raise_stale_idempotency_version(
  value text,
  highest text,
  "column" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('stale idempotency version: value <value>, highest <highest>[, column <column>]', jsonb_build_object(
      'value', value, 'highest', highest, 'column', "column"
    )),
    detail = jsonb_build_object(
      'condition', 'STALE_IDEMPOTENCY_VERSION',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'highest', highest, 'column', "column"))
    )::text;
end $$;

-- STATEMENT_FILE_READ_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_statement_file_read_failed(file text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('statement file read failed: file <file>: <cause>', jsonb_build_object(
      'file', file, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'STATEMENT_FILE_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('file', file, 'cause', cause))
    )::text;
end $$;

-- STORAGE_LISTING_FILE_NOT_FOUND: SQLSTATE 58P01 · failed · never.
create or replace function @schema@.raise_storage_listing_file_not_found(path text, prefixes text[]) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('storage listing file not found: path <path>, prefixes <prefixes>', jsonb_build_object(
      'path', path, 'prefixes', array_to_string(prefixes, ', ')
    )),
    detail = jsonb_build_object(
      'condition', 'STORAGE_LISTING_FILE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'prefixes', to_jsonb(prefixes)::text))
    )::text;
end $$;

-- STORAGE_LIST_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_storage_list_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('storage list failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'STORAGE_LIST_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- STORAGE_OBJECT_NOT_FOUND: SQLSTATE 58P01 · failed · never.
create or replace function @schema@.raise_storage_object_not_found(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('storage object not found: path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'STORAGE_OBJECT_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- STORAGE_PATH_PARSE_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_storage_path_parse_failed(url text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('storage path parse failed: url <url>: <cause>', jsonb_build_object(
      'url', url, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'STORAGE_PATH_PARSE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('url', url, 'cause', cause))
    )::text;
end $$;

-- STORAGE_READ_FAILED: SQLSTATE 58030 · failed · call. Optional: path.
create or replace function @schema@.raise_storage_read_failed(
  cause text,
  path text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('storage read failed[, path <path>]: <cause>', jsonb_build_object(
      'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'STORAGE_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'cause', cause))
    )::text;
end $$;

-- STORAGE_WRITE_FAILED: SQLSTATE 58030 · failed · call. Optional: path.
create or replace function @schema@.raise_storage_write_failed(
  cause text,
  path text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('storage write failed[, path <path>]: <cause>', jsonb_build_object(
      'path', path, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'STORAGE_WRITE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'cause', cause))
    )::text;
end $$;

-- TABLE_ALREADY_EXISTS: SQLSTATE 42P07 · usage · never. Optional: ref, operation.
create or replace function @schema@.raise_table_already_exists(
  "table" text,
  ref text default null,
  operation text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42P07',
    message = @schema@.render('table <table> already exists[, ref <ref>][, operation <operation>]', jsonb_build_object(
      'table', "table", 'ref', ref, 'operation', operation
    )),
    detail = jsonb_build_object(
      'condition', 'TABLE_ALREADY_EXISTS',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'ref', ref, 'operation', operation))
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

-- TABLE_SNAPSHOT_NOT_FOUND: SQLSTATE 55000 · usage · never. Optional: point, seq, time. Subconditions, by `reason`:
-- NO_SNAPSHOT, BEFORE_CREATION.
create or replace function @schema@.raise_table_snapshot_not_found(
  "table" text,
  ref text,
  point text default null,
  seq bigint default null,
  "time" text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NO_SNAPSHOT' then 'table <table> snapshot not found (no snapshot): ref <ref>[, point <point>][, seq <seq>][, time <time>]'
    when 'BEFORE_CREATION' then 'table <table> snapshot not found (before creation): ref <ref>[, point <point>][, seq <seq>][, time <time>]'
    else 'table <table> snapshot not found: ref <ref>[, point <point>][, seq <seq>][, time <time>]'
  end;
begin
  if reason is not null and reason not in ('NO_SNAPSHOT', 'BEFORE_CREATION') then
    raise exception 'TABLE_SNAPSHOT_NOT_FOUND has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object(
      'table', "table", 'ref', ref, 'point', point, 'seq', seq::text, 'time', "time"
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'TABLE_SNAPSHOT_NOT_FOUND' else 'TABLE_SNAPSHOT_NOT_FOUND.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'ref', ref, 'point', point, 'seq', seq::text, 'time', "time"
      ))
    )::text;
end $$;

-- TIMESTAMP_OUT_OF_RANGE: SQLSTATE 22008 · usage · never.
create or replace function @schema@.raise_timestamp_out_of_range(seq bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22008',
    message = @schema@.render('timestamp out of range: seq <seq>', jsonb_build_object('seq', seq::text)),
    detail = jsonb_build_object(
      'condition', 'TIMESTAMP_OUT_OF_RANGE',
      'params', jsonb_strip_nulls(jsonb_build_object('seq', seq::text))
    )::text;
end $$;

-- TIME_NOT_STABLE: SQLSTATE 55M01 · usage · call. Optional: ref.
create or replace function @schema@.raise_time_not_stable(
  "time" text,
  ref text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55M01',
    message = @schema@.render('time <time> not stable[, ref <ref>]', jsonb_build_object('time', "time", 'ref', ref)),
    detail = jsonb_build_object(
      'condition', 'TIME_NOT_STABLE',
      'params', jsonb_strip_nulls(jsonb_build_object('time', "time", 'ref', ref))
    )::text;
end $$;

-- UI_ACCESS_DENIED: SQLSTATE 28000 · usage · never. Optional: host. Subconditions, by `reason`: UNEXPECTED_HOST,
-- MISSING_CREDENTIAL, ORIGIN.
create or replace function @schema@.raise_ui_access_denied(
  ui text,
  host text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'UNEXPECTED_HOST' then 'ui <ui> access denied (unexpected host)[, host <host>]'
    when 'MISSING_CREDENTIAL' then 'ui <ui> access denied (missing credential)[, host <host>]'
    when 'ORIGIN' then 'ui <ui> access denied (origin)[, host <host>]'
    else 'ui <ui> access denied[, host <host>]'
  end;
begin
  if reason is not null and reason not in ('UNEXPECTED_HOST', 'MISSING_CREDENTIAL', 'ORIGIN') then
    raise exception 'UI_ACCESS_DENIED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '28000',
    message = @schema@.render(template, jsonb_build_object('ui', ui, 'host', host)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'UI_ACCESS_DENIED' else 'UI_ACCESS_DENIED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('ui', ui, 'host', host))
    )::text;
end $$;

-- UI_CREDENTIAL_READ_FAILED: SQLSTATE 58000 · failed · never.
create or replace function @schema@.raise_ui_credential_read_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('ui credential read failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'UI_CREDENTIAL_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- UI_LAKE_NOT_CONFIGURED: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_ui_lake_not_configured(lake text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('ui lake <lake> not configured', jsonb_build_object('lake', lake)),
    detail = jsonb_build_object(
      'condition', 'UI_LAKE_NOT_CONFIGURED',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake))
    )::text;
end $$;

-- UI_PORT_IN_USE: SQLSTATE 55006 · usage · never.
create or replace function @schema@.raise_ui_port_in_use(ui text, port bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55006',
    message = @schema@.render('ui <ui> port in use: port <port>', jsonb_build_object('ui', ui, 'port', port::text)),
    detail = jsonb_build_object(
      'condition', 'UI_PORT_IN_USE',
      'params', jsonb_strip_nulls(jsonb_build_object('ui', ui, 'port', port::text))
    )::text;
end $$;

-- UI_QUERY_PARSE_FAILED: SQLSTATE 58000 · usage · never.
create or replace function @schema@.raise_ui_query_parse_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('ui query parse failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'UI_QUERY_PARSE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- UI_ROUTE_NOT_FOUND: SQLSTATE 58P01 · usage · never.
create or replace function @schema@.raise_ui_route_not_found(path text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58P01',
    message = @schema@.render('ui route not found: path <path>', jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', 'UI_ROUTE_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- UI_START_FAILED: SQLSTATE 58030 · failed · never.
create or replace function @schema@.raise_ui_start_failed(cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58030',
    message = @schema@.render('ui start failed: <cause>', jsonb_build_object('cause', cause)),
    detail = jsonb_build_object(
      'condition', 'UI_START_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('cause', cause))
    )::text;
end $$;

-- UNEXPECTED_CONNECTION_STRING_CREDENTIAL: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_unexpected_connection_string_credential(value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('unexpected connection string credential: value <value>', jsonb_build_object(
      'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'UNEXPECTED_CONNECTION_STRING_CREDENTIAL',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value))
    )::text;
end $$;

-- UNEXPECTED_ENGINE_OPTION: SQLSTATE 22023 · usage · never. Optional: engine_type, field.
create or replace function @schema@.raise_unexpected_engine_option(
  value text,
  engine_type text default null,
  field text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('unexpected engine option: value <value>[, engine type <engine_type>][, field <field>]', jsonb_build_object(
      'value', value, 'engine_type', engine_type, 'field', field
    )),
    detail = jsonb_build_object(
      'condition', 'UNEXPECTED_ENGINE_OPTION',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'engine_type', engine_type, 'field', field))
    )::text;
end $$;

-- UNEXPECTED_ENGINE_URL_PART: SQLSTATE 22023 · usage · never. Optional: engine_type.
create or replace function @schema@.raise_unexpected_engine_url_part(
  value text,
  engine_type text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('unexpected engine url part: value <value>[, engine type <engine_type>]', jsonb_build_object(
      'value', value, 'engine_type', engine_type
    )),
    detail = jsonb_build_object(
      'condition', 'UNEXPECTED_ENGINE_URL_PART',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'engine_type', engine_type))
    )::text;
end $$;

-- UNKNOWN_CONDITION: SQLSTATE 58M07 · failed · never. Optional: cause.
create or replace function @schema@.raise_unknown_condition(
  condition_name text,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58M07',
    message = @schema@.render('unknown condition <condition_name>[: <cause>]', jsonb_build_object(
      'condition_name', condition_name, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'UNKNOWN_CONDITION',
      'params', jsonb_strip_nulls(jsonb_build_object('condition_name', condition_name, 'cause', cause))
    )::text;
end $$;

-- UNSUPPORTED_ARROW_TYPE: SQLSTATE 0A000 · usage · never. Optional: column, value, cause.
create or replace function @schema@.raise_unsupported_arrow_type(
  type text,
  "column" text default null,
  value text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported arrow type <type>[, column <column>][, value <value>][: <cause>]', jsonb_build_object(
      'type', type, 'column', "column", 'value', value, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_ARROW_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('type', type, 'column', "column", 'value', value, 'cause', cause))
    )::text;
end $$;

-- UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE: SQLSTATE 0A000 · usage · never. Optional: seq, path, position, problems.
-- Subconditions, by `reason`: CSV_OUTPUT, NOT_ADDITIVE.
create or replace function @schema@.raise_unsupported_change_feed_column_change(
  "table" text,
  seq bigint default null,
  path text default null,
  "position" bigint default null,
  problems text[] default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'CSV_OUTPUT' then 'unsupported change feed column change (csv output): table <table>[, seq <seq>][, path <path>][, position <position>][, problems <problems>]'
    when 'NOT_ADDITIVE' then 'unsupported change feed column change (not additive): table <table>[, seq <seq>][, path <path>][, position <position>][, problems <problems>]'
    else 'unsupported change feed column change: table <table>[, seq <seq>][, path <path>][, position <position>][, problems <problems>]'
  end;
begin
  if reason is not null and reason not in ('CSV_OUTPUT', 'NOT_ADDITIVE') then
    raise exception 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object(
      'table', "table", 'seq', seq::text, 'path', path, 'position', "position"::text,
      'problems', array_to_string(problems, ', ')
    )),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE' else 'UNSUPPORTED_CHANGE_FEED_COLUMN_CHANGE.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object(
        'table', "table", 'seq', seq::text, 'path', path, 'position', "position"::text,
        'problems', to_jsonb(problems)::text
      ))
    )::text;
end $$;

-- UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_change_feed_on_child_branch(ref text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported change feed on child branch: ref <ref>', jsonb_build_object('ref', ref)),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_CHANGE_FEED_ON_CHILD_BRANCH',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref))
    )::text;
end $$;

-- UNSUPPORTED_CREATE_CATALOG: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_create_catalog(catalog text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported create catalog <catalog>', jsonb_build_object('catalog', catalog)),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_CREATE_CATALOG',
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog))
    )::text;
end $$;

-- UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS: SQLSTATE 0A000 · usage · never. Optional: statement.
create or replace function @schema@.raise_unsupported_distributed_row_positions(
  statement text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported distributed row positions[, statement <statement>]', jsonb_build_object(
      'statement', statement
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_DISTRIBUTED_ROW_POSITIONS',
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement))
    )::text;
end $$;

-- UNSUPPORTED_ENGINE_POINT: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_engine_point(ref text, engine text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported engine point: engine <engine>, ref <ref>', jsonb_build_object(
      'ref', ref, 'engine', engine
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_ENGINE_POINT',
      'params', jsonb_strip_nulls(jsonb_build_object('ref', ref, 'engine', engine))
    )::text;
end $$;

-- UNSUPPORTED_ENGINE_STORAGE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_engine_storage(engine text, warehouse text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported engine <engine> storage: warehouse <warehouse>', jsonb_build_object(
      'engine', engine, 'warehouse', warehouse
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_ENGINE_STORAGE',
      'params', jsonb_strip_nulls(jsonb_build_object('engine', engine, 'warehouse', warehouse))
    )::text;
end $$;

-- UNSUPPORTED_FORK: SQLSTATE 0A000 · usage · never. Optional: lake.
create or replace function @schema@.raise_unsupported_fork(
  lake text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported fork[, lake <lake>]', jsonb_build_object('lake', lake)),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_FORK',
      'params', jsonb_strip_nulls(jsonb_build_object('lake', lake))
    )::text;
end $$;

-- UNSUPPORTED_FORMAT_VERSION: SQLSTATE 0A000 · failed · never. Optional: format_version, known, value.
create or replace function @schema@.raise_unsupported_format_version(
  catalog text,
  format_version text default null,
  known text[] default null,
  value text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported format version: catalog <catalog>[, format version <format_version>][, known <known>][, value <value>]', jsonb_build_object(
      'catalog', catalog, 'format_version', format_version, 'known', array_to_string(known, ', '), 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_FORMAT_VERSION',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'catalog', catalog, 'format_version', format_version, 'known', to_jsonb(known)::text, 'value', value
      ))
    )::text;
end $$;

-- UNSUPPORTED_INSERT_REPLACE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_insert_replace("table" text, operation text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported insert replace: operation <operation>, table <table>', jsonb_build_object(
      'table', "table", 'operation', operation
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_INSERT_REPLACE',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'operation', operation))
    )::text;
end $$;

-- UNSUPPORTED_MULTIPLE_STATEMENTS: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_multiple_statements(count bigint) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported multiple statements: count <count>', jsonb_build_object(
      'count', count::text
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_MULTIPLE_STATEMENTS',
      'params', jsonb_strip_nulls(jsonb_build_object('count', count::text))
    )::text;
end $$;

-- UNSUPPORTED_ORC_LAYOUT: SQLSTATE 0A000 · usage · never. Subconditions, by `reason`: HIVE_ACID, SUBDIRECTORIES.
create or replace function @schema@.raise_unsupported_orc_layout(
  path text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'HIVE_ACID' then 'unsupported orc layout (hive acid): path <path>'
    when 'SUBDIRECTORIES' then 'unsupported orc layout (subdirectories): path <path>'
    else 'unsupported orc layout: path <path>'
  end;
begin
  if reason is not null and reason not in ('HIVE_ACID', 'SUBDIRECTORIES') then
    raise exception 'UNSUPPORTED_ORC_LAYOUT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object('path', path)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'UNSUPPORTED_ORC_LAYOUT' else 'UNSUPPORTED_ORC_LAYOUT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('path', path))
    )::text;
end $$;

-- UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_partitioned_write_on_create("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported partitioned write on create: table <table>', jsonb_build_object(
      'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PARTITIONED_WRITE_ON_CREATE',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- UNSUPPORTED_PARTITION_SOURCE_TYPE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_partition_source_type(partition_field text, "column" text, type text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported partition source type: partition field <partition_field>, column <column>, type <type>', jsonb_build_object(
      'partition_field', partition_field, 'column', "column", 'type', type
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PARTITION_SOURCE_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'column', "column", 'type', type
      ))
    )::text;
end $$;

-- UNSUPPORTED_PIPELINE_COLUMN_TYPE: SQLSTATE 0A000 · usage · never. Optional: table.
create or replace function @schema@.raise_unsupported_pipeline_column_type(
  "column" text,
  path text,
  cause text,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported pipeline column <column> type: path <path>[, table <table>]: <cause>', jsonb_build_object(
      'column', "column", 'path', path, 'table', "table", 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PIPELINE_COLUMN_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'column', "column", 'path', path, 'table', "table", 'cause', cause
      ))
    )::text;
end $$;

-- UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES: SQLSTATE 0A000 · failed · never. Optional: variable.
create or replace function @schema@.raise_unsupported_pipeline_on_local_postgres(
  pipeline text,
  variable text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported pipeline <pipeline> on local postgres[, variable <variable>]', jsonb_build_object(
      'pipeline', pipeline, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PIPELINE_ON_LOCAL_POSTGRES',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'variable', variable))
    )::text;
end $$;

-- UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_pipeline_parallelism_change("table" text, value text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported pipeline parallelism change: table <table>, value <value>, expected <expected>', jsonb_build_object(
      'table', "table", 'value', value, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PIPELINE_PARALLELISM_CHANGE',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'value', value, 'expected', expected))
    )::text;
end $$;

-- UNSUPPORTED_PIPELINE_RUNNER_PLATFORM: SQLSTATE 0A000 · failed · never. Optional: variable.
create or replace function @schema@.raise_unsupported_pipeline_runner_platform(
  pipeline text,
  variable text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported pipeline <pipeline> runner platform[, variable <variable>]', jsonb_build_object(
      'pipeline', pipeline, 'variable', variable
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PIPELINE_RUNNER_PLATFORM',
      'params', jsonb_strip_nulls(jsonb_build_object('pipeline', pipeline, 'variable', variable))
    )::text;
end $$;

-- UNSUPPORTED_PIPELINE_STATEMENT: SQLSTATE 0A000 · usage · never. Optional: cause. Subconditions, by `reason`:
-- NOT_INSERT, TABLE_DECLARATION, MISSING_TARGET_TABLE.
create or replace function @schema@.raise_unsupported_pipeline_statement(
  statement text,
  cause text default null,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'NOT_INSERT' then 'unsupported pipeline statement <statement> (not insert)[: <cause>]'
    when 'TABLE_DECLARATION' then 'unsupported pipeline statement <statement> (table declaration)[: <cause>]'
    when 'MISSING_TARGET_TABLE' then 'unsupported pipeline statement <statement> (missing target table)[: <cause>]'
    else 'unsupported pipeline statement <statement>[: <cause>]'
  end;
begin
  if reason is not null and reason not in ('NOT_INSERT', 'TABLE_DECLARATION', 'MISSING_TARGET_TABLE') then
    raise exception 'UNSUPPORTED_PIPELINE_STATEMENT has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '0A000',
    message = @schema@.render(template, jsonb_build_object('statement', statement, 'cause', cause)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'UNSUPPORTED_PIPELINE_STATEMENT' else 'UNSUPPORTED_PIPELINE_STATEMENT.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement, 'cause', cause))
    )::text;
end $$;

-- UNSUPPORTED_PROJECTED_PARTITION_TYPE: SQLSTATE 0A000 · usage · never. Optional: type.
create or replace function @schema@.raise_unsupported_projected_partition_type(
  partition_field text,
  value text,
  type text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported projected partition type: partition field <partition_field>, value <value>[, type <type>]', jsonb_build_object(
      'partition_field', partition_field, 'value', value, 'type', type
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_PROJECTED_PARTITION_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('partition_field', partition_field, 'value', value, 'type', type))
    )::text;
end $$;

-- UNSUPPORTED_REGISTER_PARTITION: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_register_partition(partition_field text, "table" text, field text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported register partition: table <table>, field <field>, partition field <partition_field>', jsonb_build_object(
      'partition_field', partition_field, 'table', "table", 'field', field
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_REGISTER_PARTITION',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'partition_field', partition_field, 'table', "table", 'field', field
      ))
    )::text;
end $$;

-- UNSUPPORTED_SQL_FEATURE: SQLSTATE 0A000 · usage · never. Optional: feature, cause.
create or replace function @schema@.raise_unsupported_sql_feature(
  feature text default null,
  cause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported sql feature[, feature <feature>][: <cause>]', jsonb_build_object(
      'feature', feature, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_SQL_FEATURE',
      'params', jsonb_strip_nulls(jsonb_build_object('feature', feature, 'cause', cause))
    )::text;
end $$;

-- UNSUPPORTED_STREAMING_SELECT: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_streaming_select(statement text, url text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported streaming select: url <url>, statement <statement>', jsonb_build_object(
      'statement', statement, 'url', url
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_STREAMING_SELECT',
      'params', jsonb_strip_nulls(jsonb_build_object('statement', statement, 'url', url))
    )::text;
end $$;

-- UNSUPPORTED_TABLE_CLAUSE: SQLSTATE 0A000 · usage · never. Optional: clause.
create or replace function @schema@.raise_unsupported_table_clause(
  "table" text,
  clause text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported table <table> clause[, clause <clause>]', jsonb_build_object(
      'table', "table", 'clause', clause
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_TABLE_CLAUSE',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table", 'clause', clause))
    )::text;
end $$;

-- UNSUPPORTED_TYPE: SQLSTATE 0A000 · usage · never.
create or replace function @schema@.raise_unsupported_type(type text, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported type <type>: value <value>', jsonb_build_object(
      'type', type, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_TYPE',
      'params', jsonb_strip_nulls(jsonb_build_object('type', type, 'value', value))
    )::text;
end $$;

-- UNSUPPORTED_WAREHOUSE_SCHEME: SQLSTATE 0A000 · failed · never.
create or replace function @schema@.raise_unsupported_warehouse_scheme(warehouse text, value text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported warehouse <warehouse> scheme: value <value>', jsonb_build_object(
      'warehouse', warehouse, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_WAREHOUSE_SCHEME',
      'params', jsonb_strip_nulls(jsonb_build_object('warehouse', warehouse, 'value', value))
    )::text;
end $$;

-- UNSUPPORTED_WRITER_VERSION: SQLSTATE 0A000 · failed · never. Optional: writer_version, value.
create or replace function @schema@.raise_unsupported_writer_version(
  catalog text,
  writer_version text default null,
  value text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '0A000',
    message = @schema@.render('unsupported writer version: catalog <catalog>[, writer version <writer_version>][, value <value>]', jsonb_build_object(
      'catalog', catalog, 'writer_version', writer_version, 'value', value
    )),
    detail = jsonb_build_object(
      'condition', 'UNSUPPORTED_WRITER_VERSION',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'catalog', catalog, 'writer_version', writer_version, 'value', value
      ))
    )::text;
end $$;

-- URL_PARSE_FAILED: SQLSTATE 58000 · failed · never. Optional: path, url, warehouse.
create or replace function @schema@.raise_url_parse_failed(
  cause text,
  path text default null,
  url text default null,
  warehouse text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '58000',
    message = @schema@.render('url parse failed[, path <path>][, url <url>][, warehouse <warehouse>]: <cause>', jsonb_build_object(
      'path', path, 'url', url, 'warehouse', warehouse, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'URL_PARSE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('path', path, 'url', url, 'warehouse', warehouse, 'cause', cause))
    )::text;
end $$;

-- WAREHOUSE_NOT_CONFIGURED: SQLSTATE 55000 · failed · never. Subconditions, by `reason`: DISTRIBUTED_ENGINE.
create or replace function @schema@.raise_warehouse_not_configured(
  catalog text,
  reason text default null
) returns void
language plpgsql as $$
declare
  template text := case reason
    when 'DISTRIBUTED_ENGINE' then 'warehouse not configured (distributed engine): catalog <catalog>'
    else 'warehouse not configured: catalog <catalog>'
  end;
begin
  if reason is not null and reason not in ('DISTRIBUTED_ENGINE') then
    raise exception 'WAREHOUSE_NOT_CONFIGURED has no subcondition %', reason using errcode = 'XX000';
  end if;
  raise exception using
    errcode = '55000',
    message = @schema@.render(template, jsonb_build_object('catalog', catalog)),
    detail = jsonb_build_object(
      'condition', case when reason is null then 'WAREHOUSE_NOT_CONFIGURED' else 'WAREHOUSE_NOT_CONFIGURED.' || reason end,
      'params', jsonb_strip_nulls(jsonb_build_object('catalog', catalog))
    )::text;
end $$;

-- WAREHOUSE_PATH_MISMATCH: SQLSTATE 22023 · usage · never. Optional: url, warehouse.
create or replace function @schema@.raise_warehouse_path_mismatch(
  value text,
  expected text,
  url text default null,
  warehouse text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('warehouse path mismatch: value <value>, expected <expected>[, url <url>][, warehouse <warehouse>]', jsonb_build_object(
      'value', value, 'expected', expected, 'url', url, 'warehouse', warehouse
    )),
    detail = jsonb_build_object(
      'condition', 'WAREHOUSE_PATH_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object(
        'value', value, 'expected', expected, 'url', url, 'warehouse', warehouse
      ))
    )::text;
end $$;

-- WAREHOUSE_PROBE_FAILED: SQLSTATE 28000 · failed · never.
create or replace function @schema@.raise_warehouse_probe_failed(warehouse text, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '28000',
    message = @schema@.render('warehouse <warehouse> probe failed: <cause>', jsonb_build_object(
      'warehouse', warehouse, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'WAREHOUSE_PROBE_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('warehouse', warehouse, 'cause', cause))
    )::text;
end $$;

-- WRITER_COLUMNS_MISMATCH: SQLSTATE 22023 · usage · never.
create or replace function @schema@.raise_writer_columns_mismatch(value text, expected text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('writer columns mismatch: value <value>, expected <expected>', jsonb_build_object(
      'value', value, 'expected', expected
    )),
    detail = jsonb_build_object(
      'condition', 'WRITER_COLUMNS_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'expected', expected))
    )::text;
end $$;

-- WRITER_COLUMN_NOT_FOUND: SQLSTATE 42703 · usage · never.
create or replace function @schema@.raise_writer_column_not_found("column" text, "table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '42703',
    message = @schema@.render('writer column <column> not found: table <table>', jsonb_build_object(
      'column', "column", 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'WRITER_COLUMN_NOT_FOUND',
      'params', jsonb_strip_nulls(jsonb_build_object('column', "column", 'table', "table"))
    )::text;
end $$;

-- WRITER_INPUT_READ_FAILED: SQLSTATE 38000 · usage · never.
create or replace function @schema@.raise_writer_input_read_failed(count bigint, cause text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '38000',
    message = @schema@.render('writer input read failed: count <count>: <cause>', jsonb_build_object(
      'count', count::text, 'cause', cause
    )),
    detail = jsonb_build_object(
      'condition', 'WRITER_INPUT_READ_FAILED',
      'params', jsonb_strip_nulls(jsonb_build_object('count', count::text, 'cause', cause))
    )::text;
end $$;

-- WRITER_NOT_OPEN: SQLSTATE 55000 · usage · never.
create or replace function @schema@.raise_writer_not_open("table" text) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '55000',
    message = @schema@.render('writer not open: table <table>', jsonb_build_object('table', "table")),
    detail = jsonb_build_object(
      'condition', 'WRITER_NOT_OPEN',
      'params', jsonb_strip_nulls(jsonb_build_object('table', "table"))
    )::text;
end $$;

-- WRITE_COLUMNS_MISMATCH: SQLSTATE 22023 · usage · never. Optional: table.
create or replace function @schema@.raise_write_columns_mismatch(
  value text,
  expected text,
  "table" text default null
) returns void
language plpgsql as $$
begin
  raise exception using
    errcode = '22023',
    message = @schema@.render('write columns mismatch: value <value>, expected <expected>[, table <table>]', jsonb_build_object(
      'value', value, 'expected', expected, 'table', "table"
    )),
    detail = jsonb_build_object(
      'condition', 'WRITE_COLUMNS_MISMATCH',
      'params', jsonb_strip_nulls(jsonb_build_object('value', value, 'expected', expected, 'table', "table"))
    )::text;
end $$;
