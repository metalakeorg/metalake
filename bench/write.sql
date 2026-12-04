-- Study 2.3 prototype: commit end to end (on schema.sql + merge.sql).
-- Intents first, so a never-committed upload is a named orphan. Retry with the same (app, version) is safe.

create table if not exists idempotency (
  ref int not null, app text not null, version bigint not null, commit_id bigint not null, primary key (ref, app));
create table if not exists intent (
  path text primary key, tbl int not null, ref int not null, expires_at timestamptz not null);

create or replace function register_intent(t int, r int, paths text[], ttl interval) returns void language sql as $$
  insert into intent select x, t, r, now() + ttl from unnest(paths) x on conflict (path) do nothing;
$$;

-- > 0 applied now; < 0 already applied
create or replace function commit_write(t int, r int, a text, ver bigint, files jsonb) returns bigint
language plpgsql as $$
declare v bigint; c bigint; s bigint;
begin
  insert into idempotency values (r, a, 0, 0) on conflict do nothing;
  select version, commit_id into v, c from idempotency where ref = r and app = a for update;
  if v >= ver then return -c; end if;
  s := begin_commit(t, r);
  insert into o1_file (tbl, id, ref, begin_seq, row_count, min_k, max_k, path)
    select t, nextval('fid'), r, s, (f ->> 'row_count')::bigint, (f ->> 'min')::bigint, (f ->> 'max')::bigint, f ->> 'path'
      from jsonb_array_elements(files) f;
  delete from intent where path in (select f ->> 'path' from jsonb_array_elements(files) f);
  update idempotency set version = ver, commit_id = s where ref = r and app = a;
  return s;
end $$;

create or replace function orphans(at_ts timestamptz) returns setof text language sql stable as $$
  select i.path from intent i
   where i.expires_at < at_ts and not exists (select 1 from o1_file f where f.tbl = i.tbl and f.path = i.path);
$$;
