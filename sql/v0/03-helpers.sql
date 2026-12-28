create function @schema@.refuse_conflict(rule text, what text) returns void language plpgsql as $$
begin
  raise exception 'metalake conflict: %', what using errcode = '40001', detail = rule;
end $$;

create function @schema@.writable() returns void language plpgsql stable
set search_path = @schema@, pg_catalog, pg_temp as $$
declare v text := coalesce((select m.value from meta m where m.key = 'writer_version'), '0');
begin
  if v <> '5' then
    raise exception 'metalake unsupported: writer_version %', v using errcode = '0A000',
      detail = jsonb_build_object('condition', 'UNSUPPORTED_WRITER_VERSION',
                                  'params', jsonb_build_object('catalog', current_schema(), 'value', v))::text;
  end if;
end $$;

create function @schema@.refuse_invalid(rule text, what text) returns void language plpgsql as $$
begin
  raise exception 'metalake invalid: %', what using errcode = '22023', detail = rule;
end $$;

create function @schema@.refuse_conflict(rule text, what text, condition text, params jsonb) returns void
language plpgsql as $$
begin
  raise exception 'metalake conflict: %',
    case when @schema@.condition_template(condition) is null then what
         else @schema@.render(@schema@.condition_template(condition), jsonb_strip_nulls(params)) end
    using errcode = '40001',
    detail = jsonb_build_object('condition', condition, 'params', jsonb_strip_nulls(params), 'rule', rule)::text;
end $$;

create function @schema@.refuse_problem(conflict boolean, p text) returns void language plpgsql as $$
declare
  what constant text := problem_text(p);
  c constant jsonb := nullif(split_part(p, chr(30), 2), '')::jsonb;
begin
  if c is null and conflict then
    perform refuse_conflict(split_part(what, ':', 1), what);
  elsif c is null then
    perform refuse_invalid(split_part(what, ':', 1), what);
  elsif conflict then
    perform refuse_conflict(split_part(what, ':', 1), what, c ->> 'condition', c -> 'params');
  else
    perform refuse_invalid(split_part(what, ':', 1), what, c ->> 'condition', c -> 'params');
  end if;
end $$;

create function @schema@.refuse_invalid(rule text, what text, condition text, params jsonb) returns void
language plpgsql as $$
begin
  raise exception 'metalake invalid: %',
    case when @schema@.condition_template(condition) is null then what
         else @schema@.render(@schema@.condition_template(condition), jsonb_strip_nulls(params)) end
    using errcode = '22023',
    detail = jsonb_build_object('condition', condition, 'params', jsonb_strip_nulls(params), 'rule', rule)::text;
end $$;

create function @schema@.table_visible(r int, t uuid, s bigint) returns boolean language sql stable as $$
  select coalesce((select not x.dropped
                     from @schema@.chain(r, s) c
                     join @schema@.table_name x
                       on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
                    order by c.level limit 1), false);
$$;

create function @schema@.snapshot_at(r int, t uuid, s bigint) returns bigint language sql stable as $$
  select x.id from @schema@.chain(r, s) c
    cross join lateral (select max(snapshot_id) as id from @schema@.snapshot
                         where table_id = t and ref_id = c.ref_id and snapshot_id between c.since and c.seq) x
   where x.id is not null
   order by c.level limit 1;
$$;

create function @schema@.lock_ref_shared(r int) returns void language sql as $$
  select pg_advisory_xact_lock_shared(hashtext('@schema@'), r);
$$;

create function @schema@.lock_ref(r int) returns void language sql as $$
  select pg_advisory_xact_lock(hashtext('@schema@'), r);
$$;

create function @schema@.lock_name(r int, ns text[], name text) returns void language sql as $$
  select pg_advisory_xact_lock(hashtext('@schema@ names'), hashtext(r || ' ' || array_to_string(ns, '.') || ' ' || name));
$$;

create function @schema@.lock_namespace(r int, ns text[], exclusive boolean) returns void language plpgsql as $$
begin
  if exclusive then
    perform pg_advisory_xact_lock(hashtext('@schema@ namespaces'), hashtext(r || ' ' || array_to_string(ns, '.')));
  else
    perform pg_advisory_xact_lock_shared(hashtext('@schema@ namespaces'), hashtext(r || ' ' || array_to_string(ns, '.')));
  end if;
end $$;

create function @schema@.file_label(t uuid, fid bigint) returns text language plpgsql stable as $$
begin
  return coalesce((select f.path from data_file f where f.table_id = t and f.file_id = fid and f.path is not null
                    order by f.begin_seq desc limit 1), fid::text);
end $$;
