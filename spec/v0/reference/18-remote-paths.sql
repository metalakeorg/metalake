-- MetaLake v0 · reference behaviour · remote paths (§13.5), revision 0.9.
--
-- It defines the right answer, not the fast one.

-- RP-1: a scheme, an authority and a prefix ending in `/`, with no query or fragment.
create function remote_path_url(url text) returns boolean language sql immutable as $$
  select url ~ '^[a-z][a-z0-9+.-]*://[^/?#]*/[^?#]*$' and url like '%/';
$$;

-- RP-1, RP-2, RP-5: creates a remote path by a commit on main, whose sequence it keeps. Answers its id.
create function create_remote_path(name text, url text, credential text, author text default 'metalake',
                                   actor text default 'metalake') returns uuid language plpgsql as $$
declare
  given constant text := create_remote_path.url;
  seq bigint;
  id uuid := gen_random_uuid();
  warehouse text := (select value from meta where key = 'warehouse');
begin
  perform writable();
  perform 1 from ref where ref_id = 1 for update;
  if not remote_path_url(given) then
    perform invalid(format('RP-1: %s is no scheme, authority and prefix ending in /', given));
  end if;
  if exists (select 1 from remote_path p where p.name = create_remote_path.name) then
    perform invalid(format('RP-1: a remote path is named %s', create_remote_path.name));
  end if;
  -- RP-2: no overlap with another remote path, the warehouse or a table's location.
  if exists (select 1 from remote_path p where under(p.url, given) or under(given, p.url))
     or (warehouse is not null and (under(warehouse, given) or under(given, warehouse)))
     or exists (select 1 from tbl t where under(t.location, given) or under(given, t.location)) then
    perform invalid(format('RP-2: %s overlaps a remote path, the warehouse or a table''s location', given));
  end if;
  seq := nextval('commit_seq_gen');
  insert into commit values (seq, 1, pg_current_xact_id(), null, author, actor, 'create_remote_path', null, null, null,
                             create_remote_path.name);
  insert into remote_path values (id, create_remote_path.name, given, create_remote_path.credential, seq);
  return id;
end $$;

-- RP-5: drops a remote path by a commit on main, refused while a row holds a path under it. Answers the commit's
-- sequence.
create function drop_remote_path(name text, author text default 'metalake', actor text default 'metalake')
returns bigint language plpgsql as $$
declare
  seq bigint;
  p remote_path;
begin
  perform writable();
  perform 1 from ref where ref_id = 1 for update;
  select * into p from remote_path r where r.name = drop_remote_path.name;
  if not found then
    perform invalid(format('RP-5: no remote path is named %s', drop_remote_path.name));
  end if;
  if exists (select 1 from data_file d where under(p.url, d.path))
     or exists (select 1 from deletion_vector v where v.path is not null and under(p.url, v.path)) then
    perform invalid(format('RP-5: a row holds a path under %s', p.url));
  end if;
  seq := nextval('commit_seq_gen');
  insert into commit values (seq, 1, pg_current_xact_id(), null, author, actor, 'drop_remote_path', null, null, null,
                             p.name);
  delete from remote_path r where r.id = p.id;
  return seq;
end $$;

-- The remote paths, by name.
create function remote_paths()
returns table (id uuid, name text, url text, credential text, created_seq bigint) language sql stable as $$
  select p.id, p.name, p.url, p.credential, p.created_seq from remote_path p order by p.name;
$$;
