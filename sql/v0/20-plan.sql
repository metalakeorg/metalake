-- MetaLake v0 · protocol · planning (ADR 0003 §2.6).
--
-- plan is LANGUAGE sql, stable, without SET and qualified throughout, so that Postgres inlines it into the caller's
-- query: its rows stream, and its plan is cached with the caller's prepared statement. Its parameters are read by
-- position, since their names are those of columns.

-- The files of a table by the field their statistics lead with: plan reads those led by another field through it, in
-- ranges, as data_file_bound serves those led by the predicate's. Created again by migrate, so a catalog made before it
-- has it once migrated.
create index if not exists data_file_first_field on @schema@.data_file (table_id, ref_id, (stat_field_ids[1]));

-- VIS-1 to VIS-10, DV-1, STA-10: the files of table $2 a read of ref $1 at sequence $3 opens, with their vectors,
-- pruned to those that may hold, for each field of $4, a value of it in [$5, $6] at its place in the lists: a null end is
-- open. The files are found by the first range, whose field the files should lead with, through an index; each of the
-- others leaves out more of them. A field that is not visible or whose bounds are not ordered values prunes nothing, and
-- without fields it is every visible file.
create function @schema@.plan(ref_id int, table_id uuid, at bigint default 9223372036854775806,
                              field_ids int[] default null, lower bytea[] default null, upper bytea[] default null)
returns setof @schema@.planned_file language sql stable as $$
  with recursive c (level, ref_id, seq) as (
    select 0, $1, $3
    union all
    select c.level + 1, b.parent_ref_id, b.fork_seq
      from c join @schema@.ref_base b on b.ref_id = c.ref_id and b.begin_seq <= c.seq and c.seq < b.end_seq
  ) cycle ref_id set looped using walked,
  -- The ranges that prune (STA-10), each with the factor that turns the days of a bound of 4 bytes into its field's
  -- timestamp, when it was promoted from date (STA-7), by the field's visible version (§6). Found once, not for each
  -- file. Built-ins only: the reference's functions resolve through a search_path, which an inlined function cannot set.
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
    -- Files whose first statistics field is the first range's, through the index over their bound range.
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4[1]
       and @schema@.bound_range(f.lower[1], f.upper[1]) && @schema@.bound_range($5[1], $6[1])
     where q.prunes and not (q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false)))
    union all
    -- The same files with bounds of 4 bytes under a field promoted from date, which the range does not order.
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and f.stat_field_ids[1] = $4[1]
     where q.prunes and q.dated and (coalesce(length(f.lower[1]) = 4 or length(f.upper[1]) = 4, false))
    union all
    -- Files whose first statistics field is another, or that have none: below the range's, above it, or none,
    -- three ranges of data_file_first_field, so that a table whose files all lead with it reads none of them here.
    select c.level, f.*
      from q, c join @schema@.data_file f
        on f.table_id = $2 and f.ref_id = c.ref_id and f.begin_seq <= c.seq and c.seq < f.end_seq
       and (f.stat_field_ids[1] < $4[1] or f.stat_field_ids[1] > $4[1] or f.stat_field_ids[1] is null)
     where q.prunes
    union all
    -- No first range, or one that does not prune: every file.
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
     -- The bounds themselves, as STA-10 reads them: no range rules the file out.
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

-- The files plan answers at (ref_id, table_id, at), each with its statistics, for who lists them and does not read them
-- (ICE-2, ICE-3). plan stays the one definition of what a read sees, and a row of data_file is named by its key. A file or
-- a vector with `begin_seq` S was added by commit S, since a commit's sequence is unique in the catalog.
create function @schema@.listed_files(ref_id int, table_id uuid, at bigint default 9223372036854775806)
returns setof @schema@.listed_file language sql stable as $$
  select p.file_id, p.begin_seq, p.path, p.spec_id, p.partition, p.record_count, p.file_size, p.footer_size,
         f.sort_order_id, f.stat_field_ids, f.lower, f.upper, f.null_count, f.nan_count, f.value_count,
         p.content, p.vector_begin_seq, p.vector_path, p.vector_offset, p.vector_size, p.vector_cardinality,
         p.vector_inline
    from @schema@.plan($1, $2, $3) p
    join @schema@.data_file f on f.table_id = $2 and f.file_id = p.file_id and f.begin_seq = p.begin_seq;
$$;

-- The visible files of a table among `paths`, or among `file_ids` for those with no path: what an Iceberg commit names
-- by its served path (ICE-6). plan stays the one definition of what is visible, so this reads every file of the table.
create function @schema@.files_at_paths(ref_id int, table_id uuid, paths text[], file_ids bigint[])
returns table (path text, file_id bigint) language sql stable as $$
  select p.path, p.file_id from @schema@.plan($1, $2) p where p.path = any ($3) or p.file_id = any ($4);
$$;

-- The files commit $3 added to table $2 on ref $1, with what listed_files gives of them: a row's owner and its begin_seq
-- find them in the index, whatever the table holds. Their vectors, if any, are not read: a caller that serves them asks
-- a commit that set none (CMT-1).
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

-- What added_files gives for each of the commits `ats`, in one statement: a chain of snapshots generated at once asks
-- once, not once a snapshot (REST-6). Each row's begin_seq names its commit; the index finds each, whatever the table
-- holds.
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

-- The version an idempotency key reached on a ref, if any (CMT-5). A key whose commit rolled back is not there.
create function @schema@.key_version(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.version from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;

-- The commit an idempotency key applied on a ref, if any (CMT-5). A key whose commit rolled back is not there.
create function @schema@.commit_of_key(ref_id int, app_id text) returns bigint language sql stable as $$
  select i.commit_seq from @schema@.idempotency i where i.ref_id = $1 and i.app_id = $2 and i.version > 0;
$$;
