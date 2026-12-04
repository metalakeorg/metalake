-- v0 protocol · refusals and shared lookups

-- spec SQLSTATE; rule id in DETAIL (ADR 0003 §2.2)
create function @schema@.refuse_conflict(rule text, what text) returns void language plpgsql as $$
begin
  raise exception 'metalake conflict: %', what using errcode = '40001', detail = rule;
end $$;

create function @schema@.refuse_invalid(rule text, what text) returns void language plpgsql as $$
begin
  raise exception 'metalake invalid: %', what using errcode = '22023', detail = rule;
end $$;

-- TBL-1
create function @schema@.table_visible(r int, t uuid, s bigint) returns boolean language sql stable as $$
  select coalesce((select not x.dropped
                     from @schema@.chain(r, s) c
                     join @schema@.table_name x
                       on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
                    order by c.level limit 1), false);
$$;

-- CMT-2
create function @schema@.snapshot_at(r int, t uuid, s bigint) returns bigint language sql stable as $$
  select x.id from @schema@.chain(r, s) c
    cross join lateral (select max(snapshot_id) as id from @schema@.snapshot
                         where table_id = t and ref_id = c.ref_id and snapshot_id between c.since and c.seq) x
   where x.id is not null
   order by c.level limit 1;
$$;

-- ADR 0002 §21.4: commits share the ref, merge/create/delete take it exclusive.
-- Advisory locks queue fairly; row locks would starve the exclusive waiter. Keyed per catalog.
create function @schema@.lock_ref_shared(r int) returns void language sql as $$
  select pg_advisory_xact_lock_shared(hashtext('@schema@'), r);
$$;

create function @schema@.lock_ref(r int) returns void language sql as $$
  select pg_advisory_xact_lock(hashtext('@schema@'), r);
$$;

-- TBL-1: lock the name, not the ref
create function @schema@.lock_name(r int, ns text[], name text) returns void language sql as $$
  select pg_advisory_xact_lock(hashtext('@schema@ names'), hashtext(r || ' ' || array_to_string(ns, '.') || ' ' || name));
$$;

-- NS-2, NS-3: changed namespace exclusive, container shared
create function @schema@.lock_namespace(r int, ns text[], exclusive boolean) returns void language plpgsql as $$
begin
  if exclusive then
    perform pg_advisory_xact_lock(hashtext('@schema@ namespaces'), hashtext(r || ' ' || array_to_string(ns, '.')));
  else
    perform pg_advisory_xact_lock_shared(hashtext('@schema@ namespaces'), hashtext(r || ' ' || array_to_string(ns, '.')));
  end if;
end $$;
