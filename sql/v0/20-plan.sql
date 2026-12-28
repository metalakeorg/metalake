create index if not exists data_file_first_field on @schema@.data_file (table_id, ref_id, (stat_field_ids[1]));

create function @schema@.plan(ref_id int, table_id uuid, at bigint default 9223372036854775806,
                              field_ids int[] default null, lower bytea[] default null, upper bytea[] default null)
returns setof @schema@.planned_file language sql stable as $$
  with recursive c (level, ref_id, seq) as (
    select 0, $1, $3
    union all
    select c.level + 1, b.parent_ref_id, b.fork_seq
      from c join @schema@.ref_base b on b.ref_id = c.ref_id and b.begin_seq <= c.seq and c.seq < b.end_seq
  ) cycle ref_id set looped using walked,
  ranges as materialized (
    select r.place, r.field_id, r.lo, r.hi,
           case when v.base in ('timestamp', 'timestamptz') then 86400000000
                when v.base in ('timestamp_ns', 'timestamptz_ns') then 86400000000000 end as day
      from unnest($4, $5, $6) with ordinality r (field_id, lo, hi, place)
      cross join lateral (
        select regexp_replace(x.type, '[\[(].*$', '') as base, x.dropped
          from c join @schema@.field x
            on x.table_id = $2 and x.field_id = r.field_id and x.ref_id = c.ref_id
           and x.begin_seq <= c.seq and c.seq < x.end_seq
         order by c.level limit 1) v
     where not v.dropped and v.base not in ('geometry', 'geography', 'variant')),
  q as (select exists (select from ranges where place = 1) as prunes,
               exists (select from ranges where place = 1 and day is not null) as dated),
  hidden as (
    select x.file_id, min(c.level) as level
      from @schema@.tombstone x join c on x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     where x.table_id = $2
     group by x.file_id),
  candidate as (
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4[1]
       and @schema@.bound_range(f.lower[1], f.upper[1]) && @schema@.bound_range($5[1], $6[1])
     where q.prunes and not (q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false)))
    union all
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4[1]
     where q.prunes and q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false))
    union all
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and (f.stat_field_ids[1] < $4[1] or f.stat_field_ids[1] > $4[1] or f.stat_field_ids[1] is null)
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
     and not exists (
       select from ranges r, array_position(f.stat_field_ids, r.field_id) p,
              lateral (select case when length(f.lower[p]) = 4 and r.day is not null
                                   then int8send((((('x' || encode(f.lower[p], 'hex'))::bit(32)::int # (-2147483648)::int)::bigint
                                                  * r.day) # (-9223372036854775808)::bigint))
                                   else f.lower[p] end as lower,
                              case when length(f.upper[p]) = 4 and r.day is not null
                                   then int8send((((('x' || encode(f.upper[p], 'hex'))::bit(32)::int # (-2147483648)::int)::bigint
                                                  * r.day) # (-9223372036854775808)::bigint))
                                   else f.upper[p] end as upper) b
        where b.upper < r.lo or b.lower > r.hi);
$$;

create function @schema@.listed_files(ref_id int, table_id uuid, at bigint default 9223372036854775806)
returns setof @schema@.listed_file language sql stable as $$
  select p.file_id, p.begin_seq, p.path, p.spec_id, p.partition, p.record_count, p.file_size, p.footer_size,
         f.sort_order_id, f.stat_field_ids, f.lower, f.upper, f.null_count, f.nan_count, f.value_count,
         p.content, p.vector_begin_seq, p.vector_path, p.vector_offset, p.vector_size, p.vector_cardinality,
         p.vector_inline
    from @schema@.plan($1, $2, $3) p
    join @schema@.data_file f on f.table_id = $2 and f.file_id = p.file_id and f.begin_seq = p.begin_seq;
$$;

create function @schema@.files_at_paths(ref_id int, table_id uuid, paths text[], file_ids bigint[])
returns table (path text, file_id bigint) language sql stable as $$
  select p.path, p.file_id from @schema@.plan($1, $2) p where p.path = any ($3) or p.file_id = any ($4);
$$;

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

create function @schema@.key_version(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.version from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;

create function @schema@.commit_of_key(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.commit_seq from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;
