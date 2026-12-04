-- v0 reference · migration from earlier revisions (§18). Correct, not fast.

-- one transaction, revision by revision:
--   0 → 0.1: commit `migrate`; namespaces of existing tables on main and on each live branch
--   0.1 → 0.2: 04.6-collection.sql objects, collect_grace
--   0.2 → 0.3: writer_version
--   0.3 → 0.5: owned_prefix (empty), writer_version 4
-- Returns the 0.1 commit's seq, or NULL if already at 0.1+.

create function migrate() returns bigint language plpgsql as $$
declare
  latest constant bigint := 9223372036854775806;
  v text;
  m bigint;
  r ref;
begin
  perform 1 from ref where ref_id = 1 for update;
  v := coalesce((select value from meta where key = 'writer_version'), '0');
  if v not in ('0', '1', '2', '3', '4') then
    raise exception 'metalake unsupported: writer_version %', v using errcode = '0A000';
  end if;
  if v = '4' then
    return null;
  end if;
  if v = '0' then
    m := nextval('commit_seq_gen');
    insert into commit values (m, 1, pg_current_xact_id(), null, 'metalake', 'metalake', 'migrate', null, null, null, null);
    for r in select * from ref where not deleted and kind = 'branch' order by ref_id loop
      insert into namespace (namespace, dropped, ref_id, begin_seq)
      select distinct t.namespace[1:n], false, r.ref_id, m
        from visible_table_names(r.ref_id, latest) t, generate_series(1, cardinality(t.namespace)) n
       where not namespace_exists(r.ref_id, t.namespace[1:n], latest);
    end loop;
  end if;
  -- 0.2
  create table if not exists deletion_queue (
    path text primary key,
    kind text not null check (kind in ('data', 'puffin')),
    expired_at timestamptz not null);
  create index if not exists deletion_queue_due on deletion_queue (expired_at);
  create index if not exists data_file_closed on data_file (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists tombstone_closed on tombstone (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists deletion_vector_closed on deletion_vector (ref_id, end_seq)
    where end_seq <> 9223372036854775807;
  create index if not exists ref_base_closed on ref_base (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists table_name_closed on table_name (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists table_property_closed on table_property (ref_id, end_seq)
    where end_seq <> 9223372036854775807;
  create index if not exists field_closed on field (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists partition_spec_closed on partition_spec (ref_id, end_seq)
    where end_seq <> 9223372036854775807;
  create index if not exists sort_order_closed on sort_order (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists cluster_key_closed on cluster_key (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists namespace_closed on namespace (ref_id, end_seq) where end_seq <> 9223372036854775807;
  create index if not exists namespace_property_closed on namespace_property (ref_id, end_seq)
    where end_seq <> 9223372036854775807;
  create index if not exists data_file_path on data_file (path);
  create index if not exists deletion_vector_path on deletion_vector (path) where path is not null;
  insert into meta values ('collect_grace', '1 day') on conflict (key) do nothing;
  -- 0.3: no row changes. 0.5: existing paths stay owned under their location (OWN-1).
  create table if not exists owned_prefix (
    table_id uuid not null references tbl,
    prefix text not null,
    adopted_seq bigint not null,
    primary key (table_id, prefix));
  insert into meta values ('writer_version', '4') on conflict (key) do update set value = '4';
  return m;
end $$;
