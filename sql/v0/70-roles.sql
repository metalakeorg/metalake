-- v0 protocol · roles (ADR 0003 §2.7). Readers read all; writers run SECURITY DEFINER functions only,
-- never write tables directly.

-- CMT-10
create function @schema@.register_intents(ref_id int, table_id uuid, paths text[], ttl interval)
returns void language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  insert into intent (path, table_id, ref_id, expires_at)
  select p, $2, $1, now() + $4 from unnest($3) p
  on conflict (path) do update set expires_at = excluded.expires_at;
$$;

-- ID-4, DV-4
create function @schema@.next_file_id() returns bigint language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  select nextval('file_id_gen');
$$;

-- FTR-1: idempotent; returns count stored
create function @schema@.add_footers(table_id uuid, paths text[], footers bytea[])
returns bigint language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  with given as (
    select distinct on (d.file_id) d.file_id, g.footer
      from unnest($2, $3) g (path, footer)
      join data_file d on d.path = g.path and d.table_id = $1 and d.end_seq = 9223372036854775807
     where d.footer_size in (0, length(g.footer))
     order by d.file_id),
  stored as (
    insert into file_footer (table_id, file_id, footer)
    select $1, file_id, footer from given
    on conflict (table_id, file_id) do nothing
    returning 1)
  select count(*) from stored;
$$;

-- RET-7b
create function @schema@.adopt_orphans(ref_id int, table_id uuid, paths text[])
returns bigint language sql
set search_path = @schema@, pg_catalog, pg_temp as $$
  with adopted as (
    insert into intent (path, table_id, ref_id, expires_at)
    select p, $2, $1, now() from unnest($3) p
     where not exists (select 1 from data_file d where d.path = p)
       and not exists (select 1 from deletion_vector v where v.path = p)
       and not exists (select 1 from deletion_queue q where q.path = p)
    on conflict (path) do nothing
    returning 1)
  select count(*) from adopted;
$$;

create function @schema@.writing_functions() returns setof regprocedure language sql stable as $$
  select p.oid::regprocedure from pg_proc p
   where p.pronamespace = '@schema@'::regnamespace
     and p.proname in ('commit', 'merge', 'merge_report', 'create_ref', 'delete_ref', 'set_retention',
                       'set_collect_grace',
                       'expire', 'sweep_done', 'forget_intents', 'fill_committed_at', 'next_id', 'next_file_id', 'add_footers',
                       'register_intents', 'adopt_orphans');
$$;

-- rerun by migrate: replacing functions drops their grants
create function @schema@.grant_roles(owner text, writer text, reader text) returns void language plpgsql
set search_path = @schema@, pg_catalog, pg_temp as $$
declare
  o record;
  f regprocedure;
begin
  execute format('alter schema @schema@ owner to %I', owner);
  for o in select c.oid::regclass as name, c.relkind from pg_class c
            where c.relnamespace = '@schema@'::regnamespace and c.relkind in ('r', 'v', 'S', 'p') loop
    execute format('alter %s %s owner to %I', case o.relkind when 'v' then 'view' when 'S' then 'sequence'
                                                                 else 'table' end, o.name, owner);
  end loop;
  for o in select p.oid::regprocedure as name from pg_proc p where p.pronamespace = '@schema@'::regnamespace loop
    execute format('alter function %s owner to %I', o.name, owner);
  end loop;
  for o in select t.oid::regtype as name from pg_type t join pg_class c on c.oid = t.typrelid
            where t.typnamespace = '@schema@'::regnamespace and c.relkind = 'c' loop
    execute format('alter type %s owner to %I', o.name, owner);
  end loop;

  revoke all on all tables in schema @schema@ from public;
  revoke all on all sequences in schema @schema@ from public;
  revoke all on all functions in schema @schema@ from public;
  execute format('grant usage on schema @schema@ to %I, %I', writer, reader);
  execute format('grant select on all tables in schema @schema@ to %I', reader);
  execute format('grant execute on all functions in schema @schema@ to %I', reader);
  execute format('grant %I to %I', reader, writer);
  for f in select * from writing_functions() loop
    execute format('alter function %s security definer', f);
    execute format('revoke execute on function %s from %I', f, reader);
    execute format('grant execute on function %s to %I', f, writer);
  end loop;

  insert into meta values ('owner_role', owner), ('writer_role', writer), ('reader_role', reader)
    on conflict (key) do update set value = excluded.value;
end $$;
