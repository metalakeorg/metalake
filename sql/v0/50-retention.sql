-- v0 protocol · retention, collection (§13). Reuses 13-retention.sql; swaps its row locks for advisory ones.

-- RET-5, RET-6
create or replace function @schema@.lock_for_collection() returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
begin
  perform lock_ref_shared(r.ref_id) from ref r order by r.ref_id;
end $$;

-- RET-1, RET-5
create or replace function @schema@.set_retention(r int, min_seq bigint default null, max_age interval default null,
    min_snapshots int default null) returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
begin
  perform lock_ref(r);
  insert into retention values (r, min_seq, max_age, min_snapshots)
    on conflict (ref_id) do update set min_seq = excluded.min_seq, max_age = excluded.max_age,
                                       min_snapshots = excluded.min_snapshots;
end $$;

-- RET-9
create function @schema@.set_collect_grace(grace interval) returns void language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  insert into meta (key, value) values ('collect_grace', grace::text)
    on conflict (key) do update set value = excluded.value;
$$;

-- RET-9
create function @schema@.collect_grace_seconds() returns float8 language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select extract(epoch from collect_grace())::float8;
$$;

-- RET-5 (0.2): path buckets, one statement, ascending
create function @schema@.path_lock(path text, exclusive boolean) returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
begin
  if exclusive then
    perform pg_advisory_xact_lock(hashtext(current_schema() || ' paths'), hashtext(path) & 1023);
  else
    perform pg_advisory_xact_lock_shared(hashtext(current_schema() || ' paths'), hashtext(path) & 1023);
  end if;
end $$;

-- RET-9
alter function @schema@.sweep_done(text[]) set search_path = @schema@, pg_catalog, pg_temp;
-- INL-2
alter function @schema@.inline_flush_due(int, uuid) set search_path = @schema@, pg_catalog, pg_temp;

-- RET-1, CHG-2, CHG-3: floor from what is kept, not ref history
create or replace function @schema@.retention_floor(r int) returns bigint language plpgsql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  open constant bigint := 9223372036854775807;
  pol retention;
  aged bigint;
  counted bigint;
begin
  select * into pol from retention x where x.ref_id = r;
  if not found then
    return 0;
  end if;
  if pol.max_age is not null then
    select s.snapshot_id into aged from snapshot s join commit c on c.commit_seq = s.snapshot_id
     where s.ref_id = r
       and coalesce(c.committed_at, pg_xact_commit_timestamp(xid32(c.xid)), no_time(c.commit_seq, c.xid))
           >= now() - pol.max_age
     order by s.ref_id, s.snapshot_id limit 1;
    if not found then
      aged := open;
    end if;
  end if;
  if pol.min_snapshots is not null then
    if pol.min_snapshots <= 0 then
      counted := open;
    else
      with recursive w (s, n) as (
        select (select max(x.snapshot_id) from snapshot x where x.ref_id = r), 1
        union all
        select (select max(x.snapshot_id) from snapshot x where x.ref_id = r and x.snapshot_id < w.s), w.n + 1
          from w where w.s is not null and w.n < pol.min_snapshots)
      select coalesce((select w.s from w where w.n = pol.min_snapshots), 0) into counted;
    end if;
  end if;
  return coalesce(least(pol.min_seq, aged, counted), 0);
end $$;

-- RET-3
create index if not exists snapshot_by_ref on @schema@.snapshot (ref_id, snapshot_id);
create index if not exists snapshot_by_id on @schema@.snapshot (snapshot_id);
create index if not exists commit_by_ref on @schema@.commit (ref_id, commit_seq);

-- RET-2..RET-5: candidates via the closed-row index, not every row. Batches of 1,000; loop until 0.
drop function @schema@.expire();
create function @schema@.expire(lim int default 1000) returns bigint language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  open constant bigint := 9223372036854775807;
  budget bigint := coalesce(lim, open);
  n bigint := 0;
  k bigint;
  tab text;
  live text;
begin
  perform lock_for_collection();
  create temp table if not exists x_ranges (ref_id int, lo bigint, hi bigint) on commit drop;
  truncate x_ranges;
  insert into x_ranges select * from reach_ranges();
  create temp table if not exists x_bound (ref_id int primary key, m bigint, deleted boolean) on commit drop;
  truncate x_bound;
  insert into x_bound
  select r.ref_id, case when r.deleted then open
                        else (select min(g.lo) from x_ranges g where g.ref_id = r.ref_id and g.hi = open - 1) end,
         r.deleted
    from ref r;
  create temp table if not exists x_touched (path text, kind text, table_id uuid, file_id bigint) on commit drop;
  truncate x_touched;

  for tab in select * from ranged_tables() loop
    foreach live in array array['not b.deleted and x.end_seq <> 9223372036854775807 and x.end_seq <= b.m',
                                'b.deleted'] loop
      exit when budget <= 0;
      execute format($q$
        with c as (
          select x.ctid as id from x_bound b join %1$I x on x.ref_id = b.ref_id
           where %2$s
             and not exists (select 1 from x_ranges g
                              where g.ref_id = x.ref_id and x.begin_seq <= g.hi and g.lo < x.end_seq)
           limit $1),
        d as (delete from %1$I x using c where x.ctid = c.id returning x.*),
        t as (insert into x_touched select %3$s from d where %4$s)
        select count(*) from d$q$,
        tab, live,
        case tab when 'data_file' then $s$d.path, 'data', d.table_id, d.file_id$s$
                 when 'deletion_vector' then $s$d.path, 'puffin', d.table_id, d.file_id$s$
                 else 'null, null, null::uuid, null::bigint' end,
        case when tab in ('data_file', 'deletion_vector') then 'true' else 'false' end)
        into k using budget;
      n := n + k;
      budget := budget - k;
    end loop;
  end loop;

  -- RET-4
  delete from inline_file i using (select distinct table_id, file_id from x_touched where kind = 'data') t
   where i.table_id = t.table_id and i.file_id = t.file_id
     and not exists (select 1 from data_file d where d.table_id = i.table_id and d.file_id = i.file_id);
  get diagnostics k = row_count; n := n + k;
  delete from file_footer f using (select distinct table_id, file_id from x_touched where kind = 'data') t
   where f.table_id = t.table_id and f.file_id = t.file_id
     and not exists (select 1 from data_file d where d.table_id = f.table_id and d.file_id = f.file_id);
  get diagnostics k = row_count; n := n + k;

  -- RET-4, RET-5
  perform pg_advisory_xact_lock(hashtext(current_schema() || ' paths'), z.b)
     from (select distinct hashtext(path) & 1023 as b from x_touched where path is not null) z
    order by z.b;
  insert into deletion_queue
  select distinct on (t.path) t.path, t.kind, now() from x_touched t
   where t.path is not null
     and not exists (select 1 from data_file d where d.path = t.path)
     and not exists (select 1 from deletion_vector v where v.path = t.path)
     -- OWN-1
     and (exists (select 1 from tbl o where under(o.location, t.path))
          or exists (select 1 from owned_prefix o where under(o.prefix, t.path)))
   order by t.path
  on conflict (path) do nothing;

  -- RET-3
  if budget > 0 then
    with c as (
      select s.ctid as id from x_bound b join snapshot s on s.ref_id = b.ref_id
       where (b.deleted or s.snapshot_id < b.m)
         and not exists (select 1 from x_bound l
                          where not l.deleted and snapshot_at(l.ref_id, s.table_id, l.m) = s.snapshot_id)
       limit budget)
    delete from snapshot s using c where s.ctid = c.id;
    get diagnostics k = row_count; n := n + k; budget := budget - k;
  end if;
  delete from head h using ref r where r.ref_id = h.ref_id and r.deleted;
  get diagnostics k = row_count; n := n + k;
  delete from idempotency i using ref r where r.ref_id = i.ref_id and r.deleted;
  get diagnostics k = row_count; n := n + k;
  -- RET-3: Iceberg keys last a retry window; native app_ids may live for years
  delete from idempotency i using x_bound b
   where b.ref_id = i.ref_id and not b.deleted and i.app_id like 'iceberg:%' and i.commit_seq < b.m;
  get diagnostics k = row_count; n := n + k;
  -- RET-3 (0.2)
  if budget > 0 then
    with c as (
      select x.ctid as id from x_bound b join commit x on x.ref_id = b.ref_id
       where (b.deleted or x.commit_seq < b.m)
         and not exists (select 1 from snapshot s where s.snapshot_id = x.commit_seq)
         and not exists (select 1 from ref r where r.created_seq = x.commit_seq)
         and not exists (select 1 from idempotency i where i.commit_seq = x.commit_seq)
       limit budget)
    delete from commit x using c where x.ctid = c.id;
    get diagnostics k = row_count; n := n + k;
  end if;
  return n;
end $$;

-- RET-9: parallel sweepers skip each other
create or replace function @schema@.sweep_due(lim int default null) returns setof text language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  select path from deletion_queue where expired_at < now() - collect_grace()
   order by expired_at, path limit lim for update skip locked;
$$;

-- RET-7
create or replace function @schema@.orphans(at timestamptz default now()) returns setof text language sql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
  select i.path from intent i
   where i.expires_at < at
     and not exists (select 1 from data_file d where d.path = i.path)
     and not exists (select 1 from deletion_vector x where x.path = i.path)
     and not exists (select 1 from deletion_queue q where q.path = i.path);
$$;

-- RET-7
create function @schema@.forget_intents(paths text[]) returns bigint language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  with gone as (delete from intent i where i.path = any (paths) and i.path in (select o from orphans() o) returning 1)
  select count(*) from gone;
$$;
