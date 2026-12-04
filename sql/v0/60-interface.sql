-- v0 protocol · metadata views (ADR 0003 §2.8). Add-only per protocol_version; search_path pinned via functions.

create function @schema@.latest_namespaces()
returns table (ref_id int, namespace text[], properties jsonb) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select r.ref_id, n.namespace,
         (select coalesce(jsonb_object_agg(x.key, x.value), '{}')
            from visible_namespace_properties(r.ref_id, n.namespace, 9223372036854775806) x where not x.dropped)
    from ref r, visible_namespaces(r.ref_id, 9223372036854775806) n
   where not r.deleted and not n.dropped;
$$;

create function @schema@.latest_tables()
returns table (ref_id int, table_id uuid, namespace text[], name text, snapshot_id bigint) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select r.ref_id, t.table_id, t.namespace, t.name, snapshot_at(r.ref_id, t.table_id, 9223372036854775806)
    from ref r, visible_table_names(r.ref_id, 9223372036854775806) t
   where not r.deleted and not t.dropped;
$$;

create function @schema@.latest_columns()
returns table (ref_id int, table_id uuid, field_id int, parent_field_id int, "position" int, name text, type text,
               required boolean, doc text) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select t.ref_id, t.table_id, f.field_id, f.parent_field_id, f.position, f.name, f.type, f.required, f.doc
    from latest_tables() t, visible_fields(t.ref_id, t.table_id, 9223372036854775806) f
   where not f.dropped;
$$;

create function @schema@.commit_time(seq bigint) returns timestamptz language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select committed_time(seq);
$$;

create view @schema@.refs as
  select r.ref_id, r.name, r.kind, r.protected, p.name as parent, b.fork_seq, r.created_seq,
         @schema@.commit_time(r.created_seq) as created_at
    from @schema@.ref r
    left join @schema@.ref_base b on b.ref_id = r.ref_id and b.end_seq = 9223372036854775807
    left join @schema@.ref p on p.ref_id = b.parent_ref_id
   where not r.deleted;

create view @schema@.namespaces as
  select r.name as ref, n.namespace, n.properties
    from @schema@.latest_namespaces() n join @schema@.ref r on r.ref_id = n.ref_id;

create view @schema@.tables as
  select r.name as ref, t.namespace, t.name, t.table_id, t.snapshot_id
    from @schema@.latest_tables() t join @schema@.ref r on r.ref_id = t.ref_id;

create view @schema@.columns as
  select r.name as ref, t.namespace, t.name as table_name, c.table_id, c.field_id, c.parent_field_id, c."position",
         c.name, c.type, c.required, c.doc
    from @schema@.latest_columns() c
    join @schema@.latest_tables() t on t.ref_id = c.ref_id and t.table_id = c.table_id
    join @schema@.ref r on r.ref_id = c.ref_id;

create view @schema@.snapshots as
  select s.table_id, r.name as ref, s.snapshot_id, s.parent_snapshot_id, s.schema_seq, s.summary ->> 'operation'
         as operation, @schema@.commit_time(s.snapshot_id) as committed_at, s.summary
    from @schema@.snapshot s join @schema@.ref r on r.ref_id = s.ref_id;

-- inline committed_at: commit_time per snapshot costs 17x (TT-1)
create function @schema@.ancestors(table_id uuid, heads bigint[], keep int, max_age_ms bigint default null)
returns table (snapshot_id bigint, parent_snapshot_id bigint, ref text, schema_seq bigint, summary jsonb,
               committed_at timestamptz)
language sql stable as $$
  with recursive a (snapshot_id, parent_snapshot_id, kept) as (
    select s.snapshot_id, s.parent_snapshot_id, 1
      from @schema@.snapshot s where s.table_id = $1 and s.snapshot_id = any ($2) and $3 > 0
    union
    select s.snapshot_id, s.parent_snapshot_id, a.kept + 1
      from a join @schema@.snapshot s on s.table_id = $1 and s.snapshot_id = a.parent_snapshot_id
      join @schema@.commit c on c.commit_seq = s.snapshot_id
     where a.kept < $3
        or coalesce(c.committed_at, pg_xact_commit_timestamp(@schema@.xid32(c.xid)), @schema@.commit_time(c.commit_seq))
           >= now() - $4::double precision * interval '1 millisecond')
  select s.snapshot_id, s.parent_snapshot_id, r.name, s.schema_seq, s.summary,
         coalesce(c.committed_at, pg_xact_commit_timestamp(@schema@.xid32(c.xid)), @schema@.commit_time(c.commit_seq))
    from (select distinct x.snapshot_id from a x) d
    join @schema@.snapshot s on s.table_id = $1 and s.snapshot_id = d.snapshot_id
    join @schema@.commit c on c.commit_seq = s.snapshot_id
    join @schema@.ref r on r.ref_id = s.ref_id
   order by 1;
$$;

create view @schema@.history as
  select c.commit_seq, r.name as ref, @schema@.commit_time(c.commit_seq) as committed_at, c.author, c.actor,
         c.operation, c.app_id, c.app_version, c.message
    from @schema@.commit c join @schema@.ref r on r.ref_id = c.ref_id;

create function @schema@.files(ref text, table_id uuid, at bigint default 9223372036854775806)
returns setof @schema@.planned_file language sql stable as $$
  select f.* from @schema@.ref r, @schema@.plan(r.ref_id, $2, $3) f where r.name = $1 and not r.deleted;
$$;

-- ID-3: pinned search_path
alter function @schema@.next_id(uuid, text) set search_path = @schema@, pg_catalog, pg_temp;

-- CMT-2
alter function @schema@.chain(int, bigint) set search_path = @schema@, pg_catalog, pg_temp;
-- VIS-11
alter function @schema@.stable_point() set search_path = @schema@, pg_catalog, pg_temp;
alter function @schema@.stream_point() set search_path = @schema@, pg_catalog, pg_temp;

-- TBL-1, VIS-9, §6, §7: specs and sort_orders hold every version (files name their own)
create function @schema@.tables_at(ref_id int, at bigint default 9223372036854775806)
returns table (table_id uuid, namespace text[], name text) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select x.table_id, x.namespace, x.name from visible_table_names($1, $2) x order by x.namespace, x.name;
$$;

create function @schema@.describe(ref_id int, table_id uuid, at bigint default 9223372036854775806)
returns jsonb language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select jsonb_build_object(
    'table_id', n.table_id,
    'namespace', to_jsonb(n.namespace),
    'name', n.name,
    'location', (select t.location from tbl t where t.table_id = $2),
    'snapshot_id', snapshot_at($1, $2, $3),
    'fields', (select coalesce(jsonb_agg(jsonb_build_object(
                 'field_id', f.field_id, 'parent_field_id', f.parent_field_id, 'position', f.position,
                 'name', f.name, 'type', f.type, 'required', f.required, 'initial_default', f.initial_default,
                 'write_default', f.write_default, 'doc', f.doc)
               order by f.parent_field_id nulls first, f.position), '[]')
                 from visible_fields($1, $2, $3) f),
    'spec_id', (select s.spec_id from default_spec($1, $2, $3) s),
    'specs', (select coalesce(jsonb_object_agg(s.spec_id::text, s.fields), '{}')
                from (select distinct spec_id, fields from partition_spec where partition_spec.table_id = $2) s),
    'sort_order_id', (select o.sort_order_id from default_sort_order($1, $2, $3) o),
    'sort_orders', (select coalesce(jsonb_object_agg(o.sort_order_id::text, o.fields), '{}')
                      from (select distinct sort_order_id, fields from sort_order where sort_order.table_id = $2) o),
    'cluster_key', (select to_jsonb(k.field_ids) from visible_cluster_key($1, $2, $3) k),
    'last_field_id', (select c.last_field_id from table_counter c where c.table_id = $2),
    'last_partition_field_id', (select c.last_partition_field_id from table_counter c where c.table_id = $2),
    'properties', (select coalesce(jsonb_object_agg(p.key, p.value), '{}') from visible_properties($1, $2, $3) p))
    from visible_table_names($1, $3) n
   where n.table_id = $2;
$$;

-- VIS-11, CMT-4: stable read seq per table in one statement
create function @schema@.tables_latest(ref_ids int[])
returns table (ref_id int, table_id uuid, namespace text[], name text, seq bigint) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select r.id, x.table_id, x.namespace, x.name,
         greatest(snapshot_at(r.id, x.table_id, 9223372036854775806),
                  (select b.begin_seq from ref_base b
                    where b.ref_id = r.id and b.end_seq = 9223372036854775807))
    from unnest($1) r(id)
   cross join lateral visible_table_names(r.id, 9223372036854775806) x
   order by r.id, x.namespace, x.name;
$$;

-- TBL-1, VIS-9: via name index, cost independent of ref size
create function @schema@.table_id_named(ref_id int, namespace text[], name text, at bigint) returns uuid
language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select s.table_id from (
    select distinct on (x.table_id) x.table_id, x.namespace, x.name, x.dropped
      from (select distinct n.table_id from table_name n where n.namespace = $2 and n.name = $3) k
      join table_name x on x.table_id = k.table_id
      join chain($1, $4) c on x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.table_id, c.level) s
   where not s.dropped and s.namespace = $2 and s.name = $3;
$$;

create function @schema@.table_named(ref_id int, namespace text[], name text, at bigint default 9223372036854775806)
returns table (table_id uuid, seq bigint) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select t,
         case when $4 = 9223372036854775806
              then greatest(snapshot_at($1, t, $4),
                            (select b.begin_seq from ref_base b
                              where b.ref_id = $1 and b.end_seq = 9223372036854775807))
              else $4 end
    from table_id_named($1, $2, $3, $4) t
   where t is not null;
$$;

-- CHG-1
create function @schema@.commit_tables(seqs bigint[])
returns table (commit_seq bigint, ref_id int, table_id uuid) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select s.snapshot_id, s.ref_id, s.table_id from snapshot s where s.snapshot_id = any ($1)
   order by s.snapshot_id, s.table_id;
$$;

create index if not exists table_property_by_value on @schema@.table_property (key, value);

-- TBL-2, VIS-9: via value index, cost proportional to matches
create function @schema@.tables_with_property(key text, value text)
returns table (ref_id int, table_id uuid) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select r.ref_id, k.table_id
    from (select distinct p.table_id from table_property p where p.key = $1 and p.value = $2) k
   cross join ref r
   where not r.deleted
     and exists (select 1 from (
                   select distinct on (x.table_id) x.value, x.dropped
                     from chain(r.ref_id, 9223372036854775806) c
                     join table_property x on x.table_id = k.table_id and x.key = $1 and x.ref_id = c.ref_id
                      and x.begin_seq <= c.seq and c.seq < x.end_seq
                    order by x.table_id, c.level) v
                  where not v.dropped and v.value = $2)
     and exists (select 1 from (
                   select distinct on (x.table_id) x.dropped
                     from chain(r.ref_id, 9223372036854775806) c
                     join table_name x on x.table_id = k.table_id and x.ref_id = c.ref_id
                      and x.begin_seq <= c.seq and c.seq < x.end_seq
                    order by x.table_id, c.level) n
                  where not n.dropped)
   order by r.ref_id, k.table_id;
$$;

-- TT-3, TBL-1
create function @schema@.tables_as_of(ref_id int, at timestamptz)
returns table (table_id uuid, namespace text[], name text, seq bigint) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select n.table_id, n.namespace, n.name, s.seq
    from (select distinct x.table_id
            from chain($1, 9223372036854775806) c join table_name x on x.ref_id = c.ref_id) t
   cross join lateral (select as_of_time($1, t.table_id, $2) as seq) s
   cross join lateral (select x.*
                         from chain($1, s.seq) c join table_name x
                           on x.table_id = t.table_id and x.ref_id = c.ref_id
                          and x.begin_seq <= c.seq and c.seq < x.end_seq
                        order by c.level limit 1) n
   where not n.dropped
   order by n.namespace, n.name;
$$;

-- NS-1, NS-4
create function @schema@.namespaces_at(ref_id int, at bigint default 9223372036854775806)
returns table (namespace text[], properties jsonb) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select n.namespace,
         (select coalesce(jsonb_object_agg(x.key, x.value), '{}')
            from visible_namespace_properties($1, n.namespace, $2) x where not x.dropped)
    from visible_namespaces($1, $2) n
   order by n.namespace;
$$;

-- TT-3, NS-1
create function @schema@.namespaces_as_of(ref_id int, at timestamptz)
returns table (namespace text[], properties jsonb) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select k.namespace,
         (select coalesce(jsonb_object_agg(x.key, x.value), '{}')
            from visible_namespace_properties($1, k.namespace, s.seq) x where not x.dropped)
    from (select distinct x.namespace
            from chain($1, 9223372036854775806) c join namespace x on x.ref_id = c.ref_id) k
   cross join lateral (select namespace_as_of_time($1, k.namespace, $2) as seq) s
   where namespace_exists($1, k.namespace, s.seq)
   order by k.namespace;
$$;

-- OWN-1, RET-7b
create function @schema@.owned_prefixes(table_id uuid) returns setof text language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select o.prefix from owned_prefix o where o.table_id = $1 order by o.prefix;
$$;
