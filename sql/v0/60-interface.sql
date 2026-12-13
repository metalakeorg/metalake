-- MetaLake v0 · protocol · metadata as SQL (ADR 0003 §2.8).
--
-- Stable views over the tables, for any Postgres client: every live ref at its latest state, the ref a column of
-- each. Within one protocol_version they change only by adding columns. The functions of the reference they rest on
-- resolve through a search_path, so the views reach them through functions that pin it: a client's search_path
-- does not matter.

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

-- The snapshots of table $1 reached from each of the snapshots $2 that remain, back through the last $3 of each and those
-- committed within $4 milliseconds: a reader of a long history pays for what it reads. A commit's time is taken from its
-- row, as a call of commit_time per snapshot costs seventeen times the rest, and that call stays for what has no time (TT-1).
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

-- The files a read of `table_id` on ref `ref` at `at` opens: plan, by name.
create function @schema@.files(ref text, table_id uuid, at bigint default 9223372036854775806)
returns setof @schema@.planned_file language sql stable as $$
  select f.* from @schema@.ref r, @schema@.plan(r.ref_id, $2, $3) f where r.name = $1 and not r.deleted;
$$;

-- ID-3: writers draw ids before a commit, from outside the catalog's search_path. The reference's function finds its
-- tables through the caller's; the protocol pins it.
alter function @schema@.next_id(uuid, text) set search_path = @schema@, pg_catalog, pg_temp;

-- CMT-2: `snapshot_at` and `table_visible` are called from outside too, and reach the chain of a read through the
-- reference's `chain`, which finds `ref_base` the same way.
alter function @schema@.chain(int, bigint) set search_path = @schema@, pg_catalog, pg_temp;
-- VIS-11: so is `stable_point`, which reads the commit sequence.
alter function @schema@.stable_point() set search_path = @schema@, pg_catalog, pg_temp;
alter function @schema@.stream_point() set search_path = @schema@, pg_catalog, pg_temp;

-- A table as a read sees it (TBL-1, VIS-9, §6, §7), for the core, which needs the definition at a ref and a
-- sequence and not only at LATEST: the tables visible at (ref_id, at), and one table's definition there, or null if
-- it is not visible. `specs` and `sort_orders` hold every one the table has had, since each file names its own.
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

-- VIS-11, CMT-4: the tables of each ref now, each with the sequence to read it at, in one statement. A table's own
-- commits land in sequence order, so no commit of it is in flight below its latest snapshot, and that sequence is stable
-- with nothing to wait for. One statement sees one state, so a commit that wrote several tables is in the sequence of
-- each or of none, and the reads agree as one point would. A branch does not read below its base, so a table it
-- inherits and has not touched is read at the start of the base, where it is the same.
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

-- TBL-1, VIS-9: the table that ref_id sees as `namespace.name` at `at`, or NULL: what visible_table_names holds of that
-- name. It reads the names, version by version, of the tables that ever had that one, through its index, so that
-- finding a table costs the same whatever the ref holds.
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

-- The table that ref_id sees as `namespace.name` at `at`, or at its latest, with the sequence to read it at: what
-- tables_latest, or tables_at at a sequence, answers of that name, at the cost of that table alone.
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

-- The tables each of the commits `seqs` made a snapshot of, and on which ref: what a follower of the feed (CHG-1)
-- needs to know of a step of it, in one statement, through the index of snapshots by id.
create function @schema@.commit_tables(seqs bigint[])
returns table (commit_seq bigint, ref_id int, table_id uuid) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select s.snapshot_id, s.ref_id, s.table_id from snapshot s where s.snapshot_id = any ($1)
   order by s.snapshot_id, s.table_id;
$$;

-- The protocol's index for the tables that ever had a property's value, which tables_with_property starts from.
create index if not exists table_property_by_value on @schema@.table_property (key, value);

-- TBL-2, VIS-9: each live ref and table it sees whose property `key` is `value` at its latest: the visible version of
-- that property and of the table's name, of the tables that ever had that value, so that finding the tables marked
-- costs what they are, whatever the catalog holds. A branch sees what its base sees until it sets its own.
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

-- TT-3, TBL-1: the tables ref_id saw as of time `at`, each with the sequence to read it at (as_of_time) and its name
-- then: none that was dropped by then or created after. A commit that wrote several tables has one time, so it is in
-- each one's sequence or in none, and the reads agree as one point would. Every table that has been on the ref's
-- chain is a candidate; as_of_time refuses a time less than one second ago or older than the ref keeps.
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

-- NS-1, NS-4: the namespaces visible at (ref_id, at), each with its properties there: a namespace with no table yet
-- too, as at LATEST (latest_namespaces).
create function @schema@.namespaces_at(ref_id int, at bigint default 9223372036854775806)
returns table (namespace text[], properties jsonb) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select n.namespace,
         (select coalesce(jsonb_object_agg(x.key, x.value), '{}')
            from visible_namespace_properties($1, n.namespace, $2) x where not x.dropped)
    from visible_namespaces($1, $2) n
   order by n.namespace;
$$;

-- TT-3, NS-1: the namespaces ref_id saw as of time `at`, each read at its own sequence (namespace_as_of_time), with
-- its properties then: none that was dropped by then or created after.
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

-- OWN-1, RET-7b: the prefixes a table owns besides its location, for a collector that lists them.
create function @schema@.owned_prefixes(table_id uuid) returns setof text language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select o.prefix from owned_prefix o where o.table_id = $1 order by o.prefix;
$$;

-- RP-1, RP-2, RP-5: creates a remote path by a commit on main, whose sequence it keeps. Answers its id.
create function @schema@.create_remote_path(name text, url text, credential text, author text default 'metalake')
returns uuid language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  given constant text := create_remote_path.url;
  warehouse constant text := (select m.value from meta m where m.key = 'warehouse');
  id uuid := gen_random_uuid();
  seq bigint;
  other text;
begin
  perform writable();
  perform lock_ref(1);
  if not (given ~ '^[a-z][a-z0-9+.-]*://[^/?#]*/[^?#]*$' and given like '%/') then
    perform refuse_invalid('RP-1', format('%s is no scheme, authority and prefix ending in /', given),
      'INVALID_REMOTE_PATH_URL', jsonb_build_object('remote_path', create_remote_path.name, 'url', given));
  end if;
  select p.url into other from remote_path p where p.name = create_remote_path.name;
  if other is not null then
    perform refuse_invalid('RP-1', format('a remote path is named %s', create_remote_path.name),
      'REMOTE_PATH_ALREADY_EXISTS', jsonb_build_object('remote_path', create_remote_path.name, 'url', other));
  end if;
  -- RP-2: no overlap with another remote path, the warehouse or a table's location; the first found is said.
  select p.url into other from remote_path p where under(p.url, given) or under(given, p.url) order by p.url limit 1;
  if other is not null then
    perform refuse_invalid('RP-2', format('%s overlaps remote path %s', given, other), 'REMOTE_PATH_OVERLAP.REMOTE_PATH',
      jsonb_build_object('remote_path', create_remote_path.name, 'url', given, 'prefix', other));
  end if;
  if warehouse is not null and (under(warehouse, given) or under(given, warehouse)) then
    perform refuse_invalid('RP-2', format('%s overlaps the warehouse %s', given, warehouse), 'REMOTE_PATH_OVERLAP.WAREHOUSE',
      jsonb_build_object('remote_path', create_remote_path.name, 'url', given, 'prefix', warehouse));
  end if;
  select t.location into other from tbl t where under(t.location, given) or under(given, t.location)
   order by t.location limit 1;
  if other is not null then
    perform refuse_invalid('RP-2', format('%s overlaps the location %s', given, other), 'REMOTE_PATH_OVERLAP.TABLE_LOCATION',
      jsonb_build_object('remote_path', create_remote_path.name, 'url', given, 'prefix', other));
  end if;
  seq := nextval('commit_seq_gen');
  insert into commit values (seq, 1, pg_current_xact_id(), null, author, author, 'create_remote_path', null, null, null,
                             create_remote_path.name);
  insert into remote_path values (id, create_remote_path.name, given, create_remote_path.credential, seq);
  return id;
end $$;

-- RP-5: drops a remote path by a commit on main, refused while a row holds a path under it. Answers the commit's
-- sequence.
create function @schema@.drop_remote_path(name text, author text default 'metalake') returns bigint language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  p remote_path;
  seq bigint;
  held text;
begin
  perform writable();
  perform lock_ref(1);
  select * into p from remote_path x where x.name = drop_remote_path.name;
  if p.id is null then
    perform refuse_invalid('RP-5', format('no remote path is named %s', drop_remote_path.name),
      'REMOTE_PATH_NOT_FOUND', jsonb_build_object('remote_path', drop_remote_path.name));
  end if;
  select x.path into held from (
    select d.path from data_file d where under(p.url, d.path)
    union all
    select v.path from deletion_vector v where v.path is not null and under(p.url, v.path)) x limit 1;
  if held is not null then
    perform refuse_invalid('RP-5', format('a row holds %s, under %s', held, p.url), 'REMOTE_PATH_IN_USE',
      jsonb_build_object('remote_path', p.name, 'url', p.url, 'path', held));
  end if;
  seq := nextval('commit_seq_gen');
  insert into commit values (seq, 1, pg_current_xact_id(), null, author, author, 'drop_remote_path', null, null, null,
                             p.name);
  delete from remote_path x where x.id = p.id;
  return seq;
end $$;

-- RP-3: the remote paths, by name, with the credential each keeps for its reader to resolve.
create function @schema@.remote_paths()
returns table (id uuid, name text, url text, credential text, created_seq bigint) language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select p.id, p.name, p.url, p.credential, p.created_seq from remote_path p order by p.name;
$$;
