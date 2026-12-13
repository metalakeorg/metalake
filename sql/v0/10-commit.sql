-- MetaLake v0 · protocol · commit (§9 of the text; ADR 0003 §2.4, §2.5).
--
-- One call writes the data and definitions of one or several tables in one transaction. Data is set-based: no loop
-- runs over files. Definitions are rare and small, travel as JSON in the reference's shape, and keep the
-- reference's logic. The checks are those of the reference, except what only the data shows (PAR-3, the positions
-- inside a vector), which the writer is trusted with.

-- The definition changes of one table, before the commit draws its sequence: what conflicts or is invalid.
create function @schema@.check_definition(r int, t uuid, e jsonb) returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  latest constant bigint := 9223372036854775806;
  x jsonb;
  old field;
  fid bigint;
begin
  if e ? 'create' then
    if exists (select 1 from tbl where table_id = t) then
      perform refuse_invalid('ID-3', format('table id %s exists', t),
        'INTERNAL_ERROR_COMMIT.DUPLICATE_TABLE_ID', '{}');
    end if;
    if table_id_named(r, array(select jsonb_array_elements_text(e -> 'create' -> 'namespace')), e -> 'create' ->> 'name',
                     latest) is not null then
      perform refuse_conflict('TBL-1', format('the name %s is taken', e -> 'create'), 'TABLE_ALREADY_EXISTS',
        jsonb_build_object('table', array_to_string(array(select jsonb_array_elements_text(e -> 'create' -> 'namespace')) || (e -> 'create' ->> 'name'), '.'), 'ref', ref_label(r), 'operation', 'create'));
    end if;
    return;
  end if;
  if e ? 'rename' and coalesce(table_id_named(r, array(select jsonb_array_elements_text(e -> 'rename' -> 'namespace')),
                                             e -> 'rename' ->> 'name', latest), t) <> t then
    perform refuse_conflict('TBL-1', format('the name %s is taken', e -> 'rename'), 'TABLE_ALREADY_EXISTS',
      jsonb_build_object('table', array_to_string(array(select jsonb_array_elements_text(e -> 'rename' -> 'namespace')) || (e -> 'rename' ->> 'name'), '.'), 'ref', ref_label(r), 'operation', 'rename'));
  end if;
  for x in select * from jsonb_array_elements(coalesce(e -> 'fields', '[]')) loop
    if coalesce((x ->> 'new')::boolean, false) then
      if exists (select 1 from visible_fields(r, t, latest) v
                  where v.parent_field_id is not distinct from (x ->> 'parent_field_id')::int and v.name = x ->> 'name') then
        perform refuse_conflict('CMT-7', format('a field named %s exists', x ->> 'name'),
          'FIELD_CONFLICT.NAME_ALREADY_EXISTS', jsonb_build_object('field', x ->> 'name', 'table', t::text));
      end if;
    else
      select * into old from visible_fields(r, t, latest) v where v.field_id = (x ->> 'field_id')::int;
      if old.field_id is null then
        perform refuse_conflict('CMT-7', format('field %s is not visible', x ->> 'field_id'),
          'FIELD_CONFLICT.NOT_VISIBLE', jsonb_build_object('field', x ->> 'field_id', 'table', t::text));
      end if;
      if not field_type_change_allowed(t, old.field_id, old.type, x ->> 'type') then
        perform refuse_conflict('TYP-3', format('field %s cannot change from %s to %s', old.field_id, old.type, x ->> 'type'),
          'FIELD_TYPE_CONFLICT',
          jsonb_build_object('field', old.field_id::text, 'type', x ->> 'type', 'from', old.type::text, 'to', x ->> 'type'));
      end if;
    end if;
  end loop;
  for fid in select jsonb_array_elements_text(coalesce(e -> 'drop_fields', '[]'))::bigint loop
    if not exists (select 1 from visible_fields(r, t, latest) v where v.field_id = fid) then
      perform refuse_conflict('CMT-7', format('field %s is not visible', fid), 'FIELD_CONFLICT.NOT_VISIBLE',
        jsonb_build_object('field', fid::text, 'table', table_label(r, t, latest)));
    end if;
  end loop;
end $$;

-- The definition changes of one table, written at seq.
create function @schema@.apply_definition(r int, t uuid, seq bigint, e jsonb) returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  open constant bigint := 9223372036854775807;
  x jsonb;
  fid bigint;
begin
  if e ? 'create' then
    insert into tbl values (t, e -> 'create' ->> 'location', seq);
    insert into table_counter values (t,
      coalesce((select max((y ->> 'field_id')::int) from jsonb_array_elements(e -> 'fields') y), 0),
      0,
      greatest(999, coalesce((select max((y ->> 'field_id')::int) from jsonb_array_elements(e -> 'partition_spec') y), 999)),
      case when e ? 'sort_order' then 1 else 0 end);
    insert into table_name values (t, array(select jsonb_array_elements_text(e -> 'create' -> 'namespace')),
                                   e -> 'create' ->> 'name', false, r, seq);
    insert into partition_spec values (t, 0, coalesce(e -> 'partition_spec', '[]'), r, seq);
    if e ? 'sort_order' then
      insert into sort_order values (t, 1, e -> 'sort_order', r, seq);
    end if;
  end if;

  if e ? 'rename' or coalesce((e ->> 'drop')::boolean, false) then
    update table_name set end_seq = seq where table_id = t and ref_id = r and end_seq = open;
    insert into table_name
      select t, coalesce(array(select jsonb_array_elements_text(e -> 'rename' -> 'namespace')), v.namespace),
             coalesce(e -> 'rename' ->> 'name', v.name), coalesce((e ->> 'drop')::boolean, false), r, seq
        from visible_table_names(r, seq - 1) v where v.table_id = t;
  end if;

  for x in select * from jsonb_array_elements(coalesce(e -> 'fields', '[]')) loop
    if coalesce((x ->> 'new')::boolean, false) and not e ? 'create' and (
         (x ->> 'field_id')::int > (select last_field_id from table_counter where table_id = t)
         or exists (select 1 from field f where f.table_id = t and f.field_id = (x ->> 'field_id')::int)) then
      perform refuse_invalid('ID-5', format('field id %s was not drawn for a new field', x ->> 'field_id'),
        'INTERNAL_ERROR_COMMIT.INVALID_FIELD_ID', jsonb_build_object('field', x ->> 'field_id'));
    end if;
    update field set end_seq = seq
     where table_id = t and field_id = (x ->> 'field_id')::int and ref_id = r and end_seq = open;
    insert into field (table_id, field_id, parent_field_id, position, name, type, required, initial_default,
                       write_default, doc, dropped, ref_id, begin_seq)
    values (t, (x ->> 'field_id')::int, (x ->> 'parent_field_id')::int, (x ->> 'position')::int, x ->> 'name',
            x ->> 'type', coalesce((x ->> 'required')::boolean, false), x -> 'initial_default',
            x -> 'write_default', x ->> 'doc', false, r, seq);
  end loop;
  -- JSON null defaults are SQL NULL.
  update field set initial_default = nullif(initial_default, 'null'), write_default = nullif(write_default, 'null')
   where table_id = t and ref_id = r and begin_seq = seq;

  for fid in select jsonb_array_elements_text(coalesce(e -> 'drop_fields', '[]'))::bigint loop
    update field set end_seq = seq where table_id = t and field_id = fid and ref_id = r and end_seq = open;
    insert into field (table_id, field_id, parent_field_id, position, name, type, required, initial_default,
                       write_default, doc, dropped, ref_id, begin_seq)
      select t, v.field_id, v.parent_field_id, v.position, v.name, v.type, v.required, v.initial_default,
             v.write_default, v.doc, true, r, seq
        from visible_fields(r, t, seq - 1) v where v.field_id = fid;
  end loop;

  for x in select jsonb_build_object('k', k, 'v', v) from jsonb_each(coalesce(e -> 'properties', '{}')) p(k, v) loop
    update table_property set end_seq = seq where table_id = t and key = x ->> 'k' and ref_id = r and end_seq = open;
    insert into table_property values (t, x ->> 'k', x ->> 'v', jsonb_typeof(x -> 'v') = 'null', r, seq);
  end loop;
  -- §18, 0.5: a name mapping (ENG-4) makes the catalog one whose files may be read by name, which readers of 0.4
  -- refuse rather than misread.
  if jsonb_typeof(e -> 'properties' -> 'schema.name-mapping.default') = 'string' then
    update meta set value = '1' where key = 'format_version';
  end if;

  -- OWN-2: prefixes the table adopts, checked with the commit's files (commit_problem); nothing removes one.
  insert into owned_prefix
  select t, rtrim(y #>> '{}', '/'), seq from jsonb_array_elements(coalesce(e -> 'own', '[]')) y
  on conflict do nothing;

  if e ? 'partition_spec' and not e ? 'create' then
    -- ID-5: a partition field id of a new spec was drawn from the table's counter, appears once, and names the source and
    -- transform it names in every spec of the table.
    for x in select * from jsonb_array_elements(e -> 'partition_spec') loop
      if (x ->> 'field_id')::int > (select last_partition_field_id from table_counter where table_id = t)
         or (select count(*) from jsonb_array_elements(e -> 'partition_spec') y where y -> 'field_id' = x -> 'field_id') > 1
         or exists (select 1 from partition_spec p, jsonb_array_elements(p.fields) y
                     where p.table_id = t and y -> 'field_id' = x -> 'field_id'
                       and (y -> 'source_ids' <> x -> 'source_ids' or y -> 'transform' <> x -> 'transform')) then
        perform refuse_invalid('ID-5', format('partition field id %s was not drawn for its field', x -> 'field_id'),
          'INTERNAL_ERROR_COMMIT.INVALID_PARTITION_FIELD_ID', jsonb_build_object('field', x ->> 'field_id'));
      end if;
    end loop;
    update partition_spec set end_seq = seq where table_id = t and ref_id = r and end_seq = open;
    insert into partition_spec values (t, next_id(t, 'spec'), e -> 'partition_spec', r, seq);
  end if;
  if e ? 'sort_order' and not e ? 'create' then
    update sort_order set end_seq = seq where table_id = t and ref_id = r and end_seq = open;
    insert into sort_order values (t, next_id(t, 'sort_order'), e -> 'sort_order', r, seq);
  end if;
  if e ? 'cluster_key' then
    update cluster_key set end_seq = seq where table_id = t and ref_id = r and end_seq = open;
    insert into cluster_key values (t, array(select y::int from jsonb_array_elements_text(e -> 'cluster_key') y), r, seq);
  end if;
end $$;

-- The first rule a commit's own rows break, or NULL (CMT-9): only what the commit wrote is checked.
-- PAR-3: whether a file's partition value `pv`, of transform `tr` over a field of type `t`, contradicts the field's
-- statistics in the file: its bounds, current under STA-7, and its null count. The same branches, in the same order,
-- as the reference's partition_errors, whose functions it reuses for the transforms themselves.
create function @schema@.partition_contradicts(t text, tr text, pv jsonb, lo bytea, hi bytea, nulls bigint)
returns boolean language sql immutable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select case
    when pv is null or pv = 'null' then lo is not null or hi is not null
    when nulls > 0 then true
    when lo is null or hi is null then false
    when tr like 'bucket[%' then
      lo = hi and base_type(t) not in ('string', 'binary')
      and compare_partition_values(t, tr, transform_value(t, tr, decode_bound(t, lo)), pv) <> 0
    when base_type(t) in ('string', 'binary') then
      compare_partition_values(t, tr, transform_value(t, tr, decode_bound(t, lo)), pv) > 0
      or compare_partition_values(t, tr, pv, transform_value(t, tr, decode_bound(t, hi))) > 0
    else
      compare_partition_values(t, tr, transform_value(t, tr, decode_bound(t, lo)), pv) <> 0
      or compare_partition_values(t, tr, transform_value(t, tr, decode_bound(t, hi)), pv) <> 0
  end;
$$;

create function @schema@.commit_problem(r int, seq bigint, adds file_add[], ids bigint[], vecs vector_set[],
                                         defined uuid[]) returns text language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  latest constant bigint := 9223372036854775806;
  problem text;
begin
  -- §6, §7: the definitions of the tables whose definition changed.
  select format('%s', e) into problem from unnest(defined) t, table_errors(r, t, latest) e limit 1;
  if problem is not null then return problem; end if;

  -- The files with their ids, in order. Subscripting adds would walk the array from its start at each file, a
  -- file_add being of variable length: two set-returning calls in the select list read both arrays once, in step.
  with a as (select unnest(adds) as f, unnest(ids) as fid),
  -- Each table's cluster key, once.
  ck as (select t, k.field_ids from (select distinct (f).table_id as t from a) x,
                lateral visible_cluster_key(r, x.t, latest) k)
  select p into problem from (
    -- STA-2: distinct statistics fields, NaN counts only for float and double.
    select problem(format('STA-2: file %s repeats a statistics field', a.fid), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text)) as p from a
     where (select count(distinct i) from unnest((a.f).stat_field_ids) i) < cardinality((a.f).stat_field_ids)
    union all
    select problem(format('STA-2: file %s has a NaN count for field %s', a.fid, x.field), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text, 'field', (x.field)::text)) from a,
           unnest((a.f).stat_field_ids, (a.f).nan_count) x(field, n)
     where x.n is not null
       and coalesce((select base_type(y.type) from visible_fields(r, (a.f).table_id, latest) y
                      where y.field_id = x.field), '') not in ('float', 'double')
    -- STA-4: the file's spec, with the arity of its partition, and its sort order exist.
    union all
    select problem(format('STA-4: file %s has partition %s for spec %s', a.fid, (a.f).partition, (a.f).spec_id), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text)) from a
     where not exists (select 1 from partition_spec p
                        where p.table_id = (a.f).table_id and p.spec_id = coalesce((a.f).spec_id, 0)
                          and jsonb_array_length(p.fields) = jsonb_array_length(coalesce((a.f).partition, '[]')))
    union all
    select problem(format('STA-4: file %s has sort order %s', a.fid, (a.f).sort_order_id), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text)) from a
     where (a.f).sort_order_id <> 0
       and not exists (select 1 from sort_order o
                        where o.table_id = (a.f).table_id and o.sort_order_id = (a.f).sort_order_id)
    -- PAR-3: no partition value that the statistics of its source field contradict; a field without statistics in
    -- the file, or of transform void, is not checked.
    union all
    select problem(format('PAR-3: file %s has partition %s = %s, which its statistics contradict', a.fid, x.name, x.pv), 'INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH', jsonb_build_object('file', (a.fid)::text))
      from a
     cross join lateral (select p.fields from partition_spec p
                          where p.table_id = (a.f).table_id and p.spec_id = coalesce((a.f).spec_id, 0) limit 1) s
     cross join lateral jsonb_array_elements(s.fields) with ordinality pf(f, n)
     cross join lateral (select pf.f ->> 'name' as name, pf.f ->> 'transform' as tr,
                                (a.f).partition -> (pf.n::int - 1) as pv,
                                array_position((a.f).stat_field_ids, (pf.f -> 'source_ids' ->> 0)::int) as i,
                                (select y.type from visible_fields(r, (a.f).table_id, latest) y
                                  where y.field_id = (pf.f -> 'source_ids' ->> 0)::int) as t) x
     where x.tr <> 'void' and x.i is not null and x.t is not null
       and partition_contradicts(x.t, x.tr, x.pv, current_bound(x.t, (a.f).lower[x.i]),
                                 current_bound(x.t, (a.f).upper[x.i]), (a.f).null_count[x.i])
    -- STA-3: bounds for every field of the cluster key.
    union all
    select problem(format('STA-3: file %s has no statistics for cluster key field %s', a.fid, k), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text, 'field', (k)::text)) from a
      join ck on ck.t = (a.f).table_id, unnest(ck.field_ids) k
     where not k = any (coalesce((a.f).stat_field_ids, '{}'))
    -- INL-1: a path or inline bytes, of the declared size, under the table's limit.
    union all
    select problem(format('INL-1: file %s has no path and no inline content, or both', a.fid), 'INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE', jsonb_build_object('file', (a.fid)::text)) from a
     where ((a.f).path is null) <> ((a.f).content is not null)
    union all
    select problem(format('INL-1: inline file %s has file_size %s for %s bytes', a.fid, (a.f).file_size, length((a.f).content)), 'INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE', jsonb_build_object('file', (a.fid)::text))
      from a
     where (a.f).content is not null
       and ((a.f).file_size <> length((a.f).content)
            or length((a.f).content) > int_property(r, (a.f).table_id, latest, 'inline.max-bytes', 65536))
    -- STA-1: an inline file knows its footer_size.
    union all
    select problem(format('STA-1: inline file %s has no footer_size', a.fid), 'INTERNAL_ERROR_COMMIT.INVALID_STATISTICS', jsonb_build_object('file', (a.fid)::text)) from a
     where (a.f).content is not null and (a.f).footer_size = 0
    -- FTR-1: a stored footer is the footer, of footer_size bytes unless that is not known.
    union all
    select problem(format('FTR-1: the footer of file %s has %s bytes, not %s', a.fid, length((a.f).footer), (a.f).footer_size), 'INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH', jsonb_build_object('seq', seq::text, 'footer', (length((a.f).footer))::text, 'file', (a.fid)::text))
      from a
     where (a.f).footer is not null and (a.f).footer_size > 0 and length((a.f).footer) <> (a.f).footer_size
    -- RET-7: no file whose intent expired.
    union all
    select problem(format('RET-7: the intent of %s expired at %s', i.path, i.expires_at), 'STALE_COMMIT_FILE.INTENT_EXPIRED',
           jsonb_build_object('path', i.path, 'expires_at', i.expires_at::text)) from a
      join intent i on i.path = (a.f).path
     where i.expires_at < now()
    union all
    select problem(format('RET-7: the intent of %s expired at %s', i.path, i.expires_at), 'STALE_COMMIT_FILE.INTENT_EXPIRED',
           jsonb_build_object('path', i.path, 'expires_at', i.expires_at::text)) from unnest(vecs) v
      join intent i on i.path = v.path
     where i.expires_at < now()
    -- RET-8: no path in the deletion queue, files or Puffin files.
    union all
    select problem(format('RET-8: %s is queued for deletion', q.path), 'STALE_COMMIT_FILE.QUEUED_FOR_DELETION',
           jsonb_build_object('path', q.path)) from a join deletion_queue q on q.path = (a.f).path
    union all
    select problem(format('RET-8: %s is queued for deletion', q.path), 'STALE_COMMIT_FILE.QUEUED_FOR_DELETION',
           jsonb_build_object('path', q.path)) from unnest(vecs) v join deletion_queue q on q.path = v.path
    -- CMT-9: a path the table already sees on the ref, or twice in the commit. From each path to the few files of
    -- the table that bear it (data_file_path), then whether the ref sees them (visible_file reads that file's rows
    -- only): the check grows with the files added, not with the table.
    union all
    select problem(format('CMT-9: %s is already file %s of the table', (a.f).path, d.file_id), 'CONCURRENT_FILE_ADD', jsonb_build_object('file', ((a.f).path)::text)) from a
      join data_file d on d.path = (a.f).path and d.table_id = (a.f).table_id and d.file_id <> a.fid
     where file_visible(r, d.table_id, latest, d.file_id)
    -- OWN-2: a prefix of a store the table holds files on, with no query or fragment.
    union all
    select problem(format('OWN-2: %s is no prefix of a store the table holds files on', o.prefix), 'INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX', jsonb_build_object('prefix', (o.prefix)::text)) from owned_prefix o
     where o.adopted_seq = seq
       and (o.prefix ~ '[?#]' or authority(o.prefix) is null
            or not (exists (select 1 from tbl b where b.table_id = o.table_id
                             and authority(b.location) = authority(o.prefix))
                    or exists (select 1 from data_file d where d.table_id = o.table_id
                                and authority(d.path) = authority(o.prefix))))
    -- RP-4: no table owns a path under a remote path: a new table's location, or an adopted prefix, overlapping one.
    union all
    select problem(format('RP-4: %s overlaps remote path %s', b.location, p.name), 'REMOTE_PATH_READ_ONLY',
                   jsonb_build_object('url', (b.location)::text)) from tbl b, remote_path p
     where b.created_seq = seq and (under(p.url, b.location) or under(b.location, p.url))
    union all
    select problem(format('RP-4: %s overlaps remote path %s', o.prefix, p.name), 'REMOTE_PATH_READ_ONLY',
                   jsonb_build_object('url', (o.prefix)::text)) from owned_prefix o, remote_path p
     where o.adopted_seq = seq and (under(p.url, o.prefix) or under(o.prefix, p.url))
  ) z limit 1;
  if problem is not null then return problem; end if;

  -- DV-2 and DV-4, on the vectors set now that apply: no more rows than the file has, no fewer than they replace.
  select p into problem from (
    select problem(format('DV-2: the vector of file %s deletes more rows than it has', v.file_id), 'INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE', jsonb_build_object('file', (v.file_id)::text)) as p
      from unnest(vecs) v
     where (file_dv(r, v.table_id, latest, v.file_id)).begin_seq = seq
       and v.cardinality > (visible_file(r, v.table_id, latest, v.file_id)).record_count
    union all
    select problem(format('DV-4: the vector of file %s drops positions of the one it replaces', v.file_id),
                   'DELETION_VECTOR_CONFLICT', jsonb_build_object('file', coalesce(v.path, v.file_id::text)))
      from unnest(vecs) v
     where (file_dv(r, v.table_id, latest, v.file_id)).begin_seq = seq
       and v.cardinality < (file_dv(r, v.table_id, seq - 1, v.file_id)).cardinality
  ) z limit 1;
  return problem;
end $$;

create function @schema@.commit(
  ref_id int,
  operation text,
  files @schema@.file_add[] default '{}',
  removed @schema@.file_ref[] default '{}',
  vectors @schema@.vector_set[] default '{}',
  expected @schema@.table_expect[] default '{}',
  changes jsonb default null,
  author text default null,
  actor text default null,
  app_id text default null,
  app_version bigint default null,
  message text default null,
  definition text default null,
  namespaces jsonb default null,
  summaries jsonb default null)
returns @schema@.commit_result language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
#variable_conflict use_column
declare
  latest constant bigint := 9223372036854775806;
  open constant bigint := 9223372036854775807;
  -- The parameters, by position: their names are the API and match the columns they fill.
  r int := $1;
  op text := $2;
  adds file_add[] := coalesce($3, '{}');
  rems file_ref[] := coalesce($4, '{}');
  vecs vector_set[] := coalesce($5, '{}');
  exps table_expect[] := coalesce($6, '{}');
  defs jsonb := coalesce($7, '{}');
  who text := coalesce($8, session_user);
  via text := coalesce($9, coalesce($8, session_user));
  app text := $10;
  ver bigint := $11;
  spaces jsonb := coalesce($14, '[]');
  notes jsonb := coalesce($15, '{}');
  sp jsonb;
  ns text[];
  nv namespace;
  st text;
  tables uuid[];
  created uuid[];
  defined uuid[];
  rf ref;
  stored idempotency;
  culprit text;
  culprit_table text;
  seq bigint;
  ids bigint[];
  t uuid;
  problem text;
begin
  -- LAY-5: a writer of revision 0.9 commits to writer_version 5 only.
  perform writable();

  -- CMT-5: idempotency.
  if app is not null then
    if ver is null or ver < 1 then
      perform refuse_invalid('CMT-5', 'app_version must be positive', 'INVALID_IDEMPOTENCY_VERSION',
        jsonb_build_object('value', coalesce(ver::text, 'null')));
    end if;
    insert into idempotency values (r, app, 0, 0) on conflict do nothing;
    select * into stored from idempotency x where x.ref_id = r and x.app_id = app for update;
    if ver <= stored.version then
      return row(stored.commit_seq, false)::commit_result;
    end if;
  end if;

  -- CMT-12: what the commit adds to the summaries.
  if jsonb_typeof(notes) <> 'object' or exists (
       select 1 from jsonb_each(notes) n(k, s)
        where jsonb_typeof(s) <> 'object' or octet_length(s::text) > 65536
           or exists (select 1 from jsonb_each(s) y(a, b) where jsonb_typeof(b) <> 'string')) then
    perform refuse_invalid('CMT-12', 'a summary is an object of strings of at most 65536 bytes', 'INVALID_COMMIT_SUMMARY', '{}');
  end if;

  tables := array(select distinct x from (
      select (f).table_id from unnest(adds) f union all select (x).table_id from unnest(rems) x
      union all select (v).table_id from unnest(vecs) v union all select (e).table_id from unnest(exps) e
      union all select k::uuid from jsonb_object_keys(defs) k
      union all select k::uuid from jsonb_object_keys(notes) k) y(x) order by 1);
  created := array(select k::uuid from jsonb_each(defs) d(k, e) where e ? 'create');
  defined := array(select k::uuid from jsonb_object_keys(defs) k);

  -- CMT-4: the ref, shared; the names the commit gives, in their lock's order; then the heads of the existing tables,
  -- in table_id order.
  perform lock_ref_shared(r);
  -- NS-2, NS-3: the namespaces the commit changes, exclusively; those its new names and new namespaces live in,
  -- shared; in one order, exclusive first where both.
  perform lock_namespace(r, y.ns, y.exclusive)
     from (select z.ns, bool_or(z.exclusive) as exclusive from (
             select array(select jsonb_array_elements_text(e -> 'namespace')) as ns, true as exclusive
               from jsonb_array_elements(spaces) e
             union all
             select array(select jsonb_array_elements_text(n -> 'namespace')), false
               from jsonb_each(defs) d(k, e), lateral (select coalesce(e -> 'create', e -> 'rename') as n) w
              where n is not null
             union all
             select a.ns[1:cardinality(a.ns) - 1], false
               from (select array(select jsonb_array_elements_text(e -> 'namespace')) as ns
                       from jsonb_array_elements(spaces) e) a
              where cardinality(a.ns) > 1) z
            group by z.ns) y
    order by hashtext(r || ' ' || array_to_string(y.ns, '.'));
  perform lock_name(r, x.ns, x.name)
     from (select array(select jsonb_array_elements_text(n -> 'namespace')) as ns, n ->> 'name' as name
             from jsonb_each(defs) d(k, e), lateral (select coalesce(e -> 'create', e -> 'rename') as n) y
            where n is not null) x
    order by hashtext(r || ' ' || array_to_string(x.ns, '.') || ' ' || x.name);
  select * into rf from ref x where x.ref_id = r;
  if rf.ref_id is null or rf.deleted or rf.kind <> 'branch' then
    perform refuse_invalid('CMT-4', format('ref %s does not take commits', r), 'CANNOT_COMMIT_TO_REF',
      jsonb_build_object('ref', coalesce(rf.name, r::text)));
  end if;
  foreach t in array tables loop
    continue when t = any (created);
    if not table_visible(r, t, latest) then
      perform refuse_conflict('CMT-7', format('table %s is not visible on ref %s', t, r), 'CONCURRENT_TABLE_DROP',
        jsonb_build_object('table', table_label(r, t, latest), 'ref', ref_label(r)));
    end if;
    -- A ref's first commit to a table it inherits starts its head from what it sees.
    perform 1 from head h where h.ref_id = r and h.table_id = t for update;
    if not found then
      insert into head values (r, t, snapshot_at(r, t, latest)) on conflict do nothing;
      perform 1 from head h where h.ref_id = r and h.table_id = t for update;
    end if;
  end loop;

  -- CMT-6, CMT-7, DV-4: requirements and conflicts, against the current state under the locks.
  foreach t in array defined loop
    perform check_definition(r, t, defs -> t::text);
  end loop;
  select table_label(r, e.table_id, latest) into culprit
    from unnest(exps) e join head h on h.ref_id = r and h.table_id = e.table_id
   where not e.table_id = any (created) and e.snapshot_id is distinct from h.snapshot_id
   order by e.table_id limit 1;
  if found then
    perform refuse_conflict('CMT-6', 'a table is no longer at its expected snapshot',
      'TABLE_SNAPSHOT_CONFLICT', jsonb_build_object('table', culprit));
  end if;
  select file_label(x.table_id, x.file_id), table_label(r, x.table_id, latest) into culprit, culprit_table
    from unnest(rems) x where not file_visible(r, x.table_id, latest, x.file_id)
   order by x.table_id, x.file_id limit 1;
  if found then
    perform refuse_conflict('CMT-7', 'a removed file is not visible',
      'CONCURRENT_FILE_REMOVE', jsonb_build_object('file', culprit, 'table', culprit_table));
  end if;
  select file_label(v.table_id, v.file_id), table_label(r, v.table_id, latest) into culprit, culprit_table
    from unnest(vecs) v
   where not (v.base_seq is null and exists (select 1 from unnest(adds) f where (f).file_id = v.file_id))
     and not file_visible(r, v.table_id, latest, v.file_id)
   order by v.table_id, v.file_id limit 1;
  if found then
    perform refuse_conflict('CMT-7', 'a file whose vector is set is not visible',
      'CONCURRENT_FILE_REMOVE', jsonb_build_object('file', culprit, 'table', culprit_table));
  end if;
  select file_label(v.table_id, v.file_id) into culprit
    from unnest(vecs) v
   where not (v.base_seq is null and exists (select 1 from unnest(adds) f where (f).file_id = v.file_id))
     and (file_dv(r, v.table_id, latest, v.file_id)).begin_seq is distinct from v.base_seq
   order by v.table_id, v.file_id limit 1;
  if found then
    perform refuse_conflict('DV-4', 'a vector is not the one the commit started from',
      'DELETION_VECTOR_CONFLICT', jsonb_build_object('file', culprit));
  end if;
  if op = 'replace' and (cardinality(vecs) > 0 or defs <> '{}') then
    perform refuse_invalid('CMT-11', 'a replace commit only removes and adds files',
      'INVALID_REPLACE_COMMIT.UNEXPECTED_CHANGES', '{}');
  end if;

  -- CMT-11: a replace keeps the live rows of every table it touches.
  if op = 'replace' then
    select format('table %s: removes %s live rows and adds %s', t, removed, added) into problem
      from (select t, coalesce((select sum((visible_file(r, t, latest, x.id)).record_count
                                           - coalesce((file_dv(r, t, latest, x.id)).cardinality, 0))
                                  from (select distinct (y).file_id from unnest(rems) y where (y).table_id = t) x(id)), 0)
                      as removed,
                   coalesce((select sum((f).record_count) from unnest(adds) f where (f).table_id = t), 0) as added
              from unnest(tables) t) z
     where removed <> added limit 1;
    if problem is not null then
      perform refuse_invalid('CMT-11', 'a replace ' || problem, 'INVALID_REPLACE_COMMIT.ROW_COUNT_MISMATCH', '{}');
    end if;
  end if;

  -- NS-1 to NS-3: the namespaces the commit changes, each once, against the current state under their locks.
  select array_to_string(array(select jsonb_array_elements_text(d.ns)), '.') into culprit
    from (select y -> 'namespace' as ns from jsonb_array_elements(spaces) y
           group by 1 having count(*) > 1 order by 1 limit 1) d;
  if found then
    perform refuse_invalid('NS-1', 'a commit names a namespace twice',
      'INVALID_NAMESPACE.DUPLICATE', jsonb_build_object('namespace', culprit));
  end if;
  for sp in select * from jsonb_array_elements(spaces) loop
    ns := array(select jsonb_array_elements_text(sp -> 'namespace'));
    if cardinality(ns) = 0 or array_position(ns, '') is not null then
      perform refuse_invalid('NS-1', format('%s is not a namespace', sp -> 'namespace'),
        'INVALID_NAMESPACE.EMPTY_PART', jsonb_build_object('namespace', (sp -> 'namespace')::text));
    end if;
    nv := namespace_version(r, ns, latest);
    if coalesce((sp ->> 'create')::boolean, false) then
      if nv.namespace is not null and not nv.dropped then
        perform refuse_conflict('NS-2', format('namespace %s exists', ns), 'NAMESPACE_STATE_MISMATCH.ALREADY_EXISTS',
          jsonb_build_object('namespace', array_to_string(ns, '.'), 'value', 'exists', 'expected', 'absent'));
      end if;
    elsif nv.namespace is null then
      perform refuse_invalid('NS-2', format('namespace %s does not exist', ns), 'NAMESPACE_STATE_MISMATCH.NOT_FOUND',
        jsonb_build_object('namespace', array_to_string(ns, '.'), 'value', 'absent', 'expected', 'exists'));
    elsif nv.dropped then
      perform refuse_conflict('NS-2', format('namespace %s is dropped', ns), 'NAMESPACE_STATE_MISMATCH.DROPPED',
        jsonb_build_object('namespace', array_to_string(ns, '.'), 'value', 'dropped', 'expected', 'exists'));
    end if;
  end loop;

  -- CMT-3: the commit.
  -- VIS-11: an id before a sequence, which the advisory locks above do not give.
  perform pg_current_xact_id();
  seq := nextval('commit_seq_gen');
  insert into commit values (seq, r, pg_current_xact_id(), null, who, via, op, app, ver, $13, $12);

  -- CMT-8: namespaces first, so that tables of the same commit may go into them.
  for sp in select * from jsonb_array_elements(spaces) loop
    ns := array(select jsonb_array_elements_text(sp -> 'namespace'));
    if coalesce((sp ->> 'create')::boolean, false) or coalesce((sp ->> 'drop')::boolean, false) then
      update namespace n set end_seq = seq where n.namespace = ns and n.ref_id = r and n.end_seq = open;
      insert into namespace values (ns, coalesce((sp ->> 'drop')::boolean, false), r, seq);
    end if;
    update namespace_property n set end_seq = seq
      from jsonb_each(coalesce(sp -> 'properties', '{}')) p(k, v)
     where n.namespace = ns and n.key = p.k and n.ref_id = r and n.end_seq = open;
    insert into namespace_property
    select ns, p.k, p.v #>> '{}', jsonb_typeof(p.v) = 'null', r, seq
      from jsonb_each(coalesce(sp -> 'properties', '{}')) p(k, v);
  end loop;

  -- CMT-8: the rows. Definitions first, so that the tables they create exist for their files.
  foreach t in array defined loop
    perform apply_definition(r, t, seq, defs -> t::text);
  end loop;

  ids := array(select coalesce(a.file_id, nextval('file_id_gen')) from unnest(adds) with ordinality a order by a.ordinality);
  insert into data_file (table_id, file_id, ref_id, begin_seq, path, spec_id, partition, sort_order_id, record_count,
                         file_size, footer_size, first_row_id, stat_field_ids, lower, upper, null_count, nan_count,
                         value_count)
  select (f).table_id, fid, r, seq, (f).path, coalesce((f).spec_id, 0), coalesce((f).partition, '[]'),
         (f).sort_order_id, (f).record_count, (f).file_size, (f).footer_size, (f).first_row_id,
         coalesce((f).stat_field_ids, '{}'), coalesce((f).lower, '{}'), coalesce((f).upper, '{}'),
         coalesce((f).null_count, '{}'), coalesce((f).nan_count, '{}'), (f).value_count
    from (select unnest(adds) as f, unnest(ids) as fid) u;
  insert into inline_file select (f).table_id, fid, (f).content from (select unnest(adds) as f, unnest(ids) as fid) u where (f).content is not null;
  insert into file_footer select (f).table_id, fid, (f).footer from (select unnest(adds) as f, unnest(ids) as fid) u where (f).footer is not null;

  with closed as (
    update data_file d set end_seq = seq from unnest(rems) x
     where d.table_id = x.table_id and d.file_id = x.file_id and d.ref_id = r and d.end_seq = open
    returning d.table_id, d.file_id)
  insert into tombstone (table_id, file_id, ref_id, begin_seq)
  select distinct x.table_id, x.file_id, r, seq from unnest(rems) x
   where not exists (select 1 from closed c where c.table_id = x.table_id and c.file_id = x.file_id);
  update deletion_vector d set end_seq = seq from unnest(rems) x
   where d.table_id = x.table_id and d.file_id = x.file_id and d.ref_id = r and d.end_seq = open;

  update deletion_vector d set end_seq = seq from unnest(vecs) v
   where d.table_id = v.table_id and d.file_id = v.file_id and d.ref_id = r and d.end_seq = open;
  insert into deletion_vector (table_id, file_id, path, content_offset, content_size, cardinality, inline, ref_id,
                               begin_seq)
  select v.table_id, v.file_id, v.path, v.content_offset, coalesce(v.content_size, length(v.inline)), v.cardinality,
         v.inline, r, seq
    from unnest(vecs) v;

  -- CMT-9: what the commit wrote is valid.
  -- RET-5: the paths it adds, held against expiring before RET-8 looks at the queue.
  perform pg_advisory_xact_lock_shared(hashtext(current_schema() || ' paths'), z.b)
     from (select distinct hashtext(y.path) & 1023 as b
             from (select (f).path from unnest(adds) f union select v.path from unnest(vecs) v) y
            where y.path is not null) z
    order by z.b;
  -- TYP-5: the fields new to tables that exist.
  select format('%s', x) into problem
    from jsonb_each(defs) d(k, e),
         lateral added_field_errors(r, k::uuid, latest, array(
           select (y ->> 'field_id')::int from jsonb_array_elements(coalesce(e -> 'fields', '[]')) y
            where coalesce((y ->> 'new')::boolean, false))) x
   where not e ? 'create' limit 1;
  if problem is null then
    problem := commit_problem(r, seq, adds, ids, vecs, defined);
  end if;
  if problem is not null then
    perform refuse_problem(false, problem);
  end if;
  -- NS-2, NS-3: the tables it created or renamed, and the namespaces it changed, once applied.
  if cardinality(created) > 0 or jsonb_array_length(spaces) > 0
     or exists (select 1 from jsonb_each(defs) d(k, e) where e ? 'rename') then
    select z.state, z.problem into st, problem from namespace_errors(r, latest,
      array(select k::uuid from jsonb_each(defs) d(k, e) where e ? 'create' or e ? 'rename'),
      (select coalesce(jsonb_agg(e -> 'namespace'), '[]') from jsonb_array_elements(spaces) e)) z
     order by z.state desc limit 1;
    if problem is not null then
      perform refuse_problem(st = '40001', problem);
    end if;
  end if;

  -- CMT-1: a snapshot per table, and its head.
  insert into snapshot
  select t, seq, r, h.snapshot_id,
         case when t = any (defined) and (defs -> t::text ? 'fields' or defs -> t::text ? 'drop_fields'
                                          or defs -> t::text ? 'create') then seq
              else ps.schema_seq end,
         -- The defaults change only with the definition: otherwise they are the previous snapshot's.
         case when t = any (defined) or ps.snapshot_id is null then (select spec_id from default_spec(r, t, latest))
              else ps.spec_id end,
         case when t = any (defined) or ps.snapshot_id is null
              then coalesce((select sort_order_id from default_sort_order(r, t, latest)), 0)
              else ps.sort_order_id end,
         coalesce(notes -> t::text, '{}') || jsonb_build_object('operation', op,
           'added-data-files', (select count(*) from unnest(adds) f where (f).table_id = t),
           'deleted-data-files', (select count(*) from unnest(rems) x where (x).table_id = t),
           'changed-vectors', (select count(*) from unnest(vecs) v where (v).table_id = t),
           'added-records', coalesce((select sum((f).record_count) from unnest(adds) f where (f).table_id = t), 0),
           'deleted-records', case when cardinality(rems) = 0 then 0 else coalesce((select sum(d.record_count) from data_file d
                                         where d.table_id = t
                                           and d.file_id in (select (x).file_id from unnest(rems) x where (x).table_id = t)
                                           and d.begin_seq < seq and d.end_seq >= seq
                                           and d.ref_id in (select ch.ref_id from chain(r, seq - 1) ch)), 0) end)
    from unnest(tables) t left join head h on h.ref_id = r and h.table_id = t
    left join snapshot ps on ps.table_id = t and ps.snapshot_id = h.snapshot_id;
  insert into head select r, t, seq from unnest(tables) t
    on conflict (ref_id, table_id) do update set snapshot_id = excluded.snapshot_id;

  -- CMT-10 and CMT-5: intents, idempotency.
  delete from intent where path in (select (f).path from unnest(adds) f union select v.path from unnest(vecs) v);
  if app is not null then
    update idempotency x set version = ver, commit_seq = seq where x.ref_id = r and x.app_id = app;
  end if;
  return row(seq, true)::commit_result;
end $$;
