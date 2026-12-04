-- v0 protocol · planning (ADR 0003 §2.6). plan is stable SQL with no SET, fully qualified: Postgres inlines it
-- (rows stream, plan cached with the caller's statement). Positional params: names clash with columns.

-- recreated by migrate
create index if not exists data_file_first_field on @schema@.data_file (table_id, ref_id, (stat_field_ids[1]));

-- VIS-1..VIS-10, DV-1, STA-10: visible files pruned to field $4 in [$5, $6]; else all visible files
create function @schema@.plan(ref_id int, table_id uuid, at bigint default 9223372036854775806,
                              field_id int default null, lo bytea default null, hi bytea default null)
returns setof @schema@.planned_file language sql stable as $$
  with recursive c (level, ref_id, seq) as (
    select 0, $1, $3
    union all
    select c.level + 1, b.parent_ref_id, b.fork_seq
      from c join @schema@.ref_base b on b.ref_id = c.ref_id and b.begin_seq <= c.seq and c.seq < b.end_seq
  ) cycle ref_id set looped using walked,
  -- §6 field version, STA-10 prunability, STA-7 date→timestamp factor. Built-ins only: inlined code cannot set search_path.
  fv as (
    select distinct on (x.field_id) regexp_replace(x.type, '[\[(].*$', '') as base, x.dropped
      from c join @schema@.field x
        on x.table_id = $2 and x.field_id = $4 and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.field_id, c.level),
  ft as (
    select base not in ('geometry', 'geography', 'variant') as prunes,
           case when base in ('timestamp', 'timestamptz') then 86400000000
                when base in ('timestamp_ns', 'timestamptz_ns') then 86400000000000 end as day
      from fv where not dropped),
  q as (select coalesce((select prunes from ft), false) as prunes, coalesce((select day is not null from ft), false) as dated),
  hidden as (
    select x.file_id, min(c.level) as level
      from @schema@.tombstone x join c on x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     where x.table_id = $2
     group by x.file_id),
  candidate as (
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4
       and @schema@.bound_range(f.lower[1], f.upper[1]) && @schema@.bound_range($5, $6)
     where q.prunes and not (q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false)))
    union all
    -- STA-7: 4-byte bounds the range does not order
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4
     where q.prunes and q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false))
    union all
    -- other leading field or none: three ranges, so single-field tables read none here
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and (f.stat_field_ids[1] < $4 or f.stat_field_ids[1] > $4 or f.stat_field_ids[1] is null)
     where q.prunes
    union all
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
     where not q.prunes)
  select f.file_id, f.path, f.spec_id, f.partition, f.record_count, f.file_size, f.footer_size, f.first_row_id,
         i.content, ff.footer, d.begin_seq, d.path, d.content_offset, d.content_size, d.cardinality, d.inline, f.begin_seq
    from candidate f
    left join hidden h on h.file_id = f.file_id and h.level < f.level
    left join lateral (
      select x.begin_seq, x.path, x.content_offset, x.content_size, x.cardinality, x.inline
        from c join @schema@.deletion_vector x
          on x.table_id = $2 and x.file_id = f.file_id and x.ref_id = c.ref_id
         and x.begin_seq <= c.seq and c.seq < x.end_seq
       order by c.level limit 1) d on true
    left join @schema@.inline_file i on i.table_id = $2 and i.file_id = f.file_id
    left join @schema@.file_footer ff on ff.table_id = $2 and ff.file_id = f.file_id
   where h.file_id is null
     -- STA-10
     and not coalesce((
       select (($5 is not null and b.upper < $5) or ($6 is not null and b.lower > $6))
         from ft, array_position(f.stat_field_ids, $4) p,
              lateral (select case when length(f.lower[p]) = 4 and ft.day is not null
                                   then int8send((((('x' || encode(f.lower[p], 'hex'))::bit(32)::int # (-2147483648)::int)::bigint
                                                  * ft.day) # (-9223372036854775808)::bigint))
                                   else f.lower[p] end as lower,
                              case when length(f.upper[p]) = 4 and ft.day is not null
                                   then int8send((((('x' || encode(f.upper[p], 'hex'))::bit(32)::int # (-2147483648)::int)::bigint
                                                  * ft.day) # (-9223372036854775808)::bigint))
                                   else f.upper[p] end as upper) b
        where ft.prunes), false);
$$;

-- ICE-2, ICE-3: plan with statistics; begin_seq names the adding commit
create function @schema@.listed_files(ref_id int, table_id uuid, at bigint default 9223372036854775806)
returns setof @schema@.listed_file language sql stable as $$
  select p.file_id, p.begin_seq, p.path, p.spec_id, p.partition, p.record_count, p.file_size, p.footer_size,
         f.sort_order_id, f.stat_field_ids, f.lower, f.upper, f.null_count, f.nan_count, f.value_count,
         p.content, p.vector_begin_seq, p.vector_path, p.vector_offset, p.vector_size, p.vector_cardinality,
         p.vector_inline
    from @schema@.plan($1, $2, $3) p
    join @schema@.data_file f on f.table_id = $2 and f.file_id = p.file_id and f.begin_seq = p.begin_seq;
$$;

-- ICE-6: reads every file of the table so plan stays the one visibility definition
create function @schema@.files_at_paths(ref_id int, table_id uuid, paths text[], file_ids bigint[])
returns table (path text, file_id bigint) language sql stable as $$
  select p.path, p.file_id from @schema@.plan($1, $2) p where p.path = any ($3) or p.file_id = any ($4);
$$;

-- vectors not read: callers ask commits that set none (CMT-1)
create function @schema@.added_files(ref_id int, table_id uuid, at bigint)
returns setof @schema@.listed_file language sql stable as $$
  select f.file_id, f.begin_seq, f.path, f.spec_id, f.partition, f.record_count, f.file_size, f.footer_size,
         f.sort_order_id, f.stat_field_ids, f.lower, f.upper, f.null_count, f.nan_count, f.value_count,
         i.content, null::bigint, null::text, null::bigint, null::bigint, null::bigint, null::bytea
    from @schema@.data_file f
    left join @schema@.inline_file i on i.table_id = $2 and i.file_id = f.file_id
   where f.table_id = $2 and f.ref_id = $1 and f.begin_seq = $3
   order by f.file_id;
$$;

-- REST-6: one statement per snapshot chain
create function @schema@.added_files_of(ref_id int, table_id uuid, ats bigint[])
returns setof @schema@.listed_file language sql stable as $$
  select f.file_id, f.begin_seq, f.path, f.spec_id, f.partition, f.record_count, f.file_size, f.footer_size,
         f.sort_order_id, f.stat_field_ids, f.lower, f.upper, f.null_count, f.nan_count, f.value_count,
         i.content, null::bigint, null::text, null::bigint, null::bigint, null::bigint, null::bytea
    from @schema@.data_file f
    left join @schema@.inline_file i on i.table_id = $2 and i.file_id = f.file_id
   where f.table_id = $2 and f.ref_id = $1 and f.begin_seq = any ($3)
   order by f.begin_seq, f.file_id;
$$;

-- CMT-5
create function @schema@.key_version(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.version from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;

-- CMT-5
create function @schema@.commit_of_key(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.commit_seq from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;
