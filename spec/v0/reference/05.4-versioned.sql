create function visible_table_names(r int, s bigint) returns setof table_name language sql stable as $$
  select (v).* from (
    select distinct on (x.table_id) x as v
      from chain(r, s) c join table_name x on x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.table_id, c.level) y
   where not (v).dropped;
$$;

create function table_label(r int, t uuid, s bigint) returns text language plpgsql stable as $$
begin
  return coalesce((select array_to_string(v.namespace || v.name, '.') from visible_table_names(r, s) v
                    where v.table_id = t), t::text);
end $$;

create function ref_label(r int) returns text language plpgsql stable as $$
begin
  return coalesce((select x.name from ref x where x.ref_id = r), r::text);
end $$;

create function visible_properties(r int, t uuid, s bigint) returns setof table_property language sql stable as $$
  select (v).* from (
    select distinct on (x.key) x as v
      from chain(r, s) c join table_property x
        on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.key, c.level) y
   where not (v).dropped;
$$;

create function visible_fields(r int, t uuid, s bigint) returns setof field language sql stable as $$
  select (v).* from (
    select distinct on (x.field_id) x as v
      from chain(r, s) c join field x
        on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.field_id, c.level) y
   where not (v).dropped;
$$;

create function default_spec(r int, t uuid, s bigint) returns setof partition_spec language sql stable as $$
  select x.* from chain(r, s) c join partition_spec x
    on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
   order by c.level limit 1;
$$;

create function default_sort_order(r int, t uuid, s bigint) returns setof sort_order language sql stable as $$
  select x.* from chain(r, s) c join sort_order x
    on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
   order by c.level limit 1;
$$;

create function visible_cluster_key(r int, t uuid, s bigint) returns setof cluster_key language sql stable as $$
  select x.* from chain(r, s) c join cluster_key x
    on x.table_id = t and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
   order by c.level limit 1;
$$;

create function table_by_name(r int, ns text[], n text, s bigint) returns uuid language sql stable as $$
  select table_id from visible_table_names(r, s) where namespace = ns and name = n;
$$;

create function namespace_version(r int, ns text[], s bigint) returns namespace language sql stable as $$
  select x.* from chain(r, s) c
    join namespace x on x.namespace = ns and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
   order by c.level limit 1;
$$;

create function namespace_exists(r int, ns text[], s bigint) returns boolean language sql stable as $$
  select coalesce(not (namespace_version(r, ns, s)).dropped, false);
$$;

create function visible_namespaces(r int, s bigint) returns setof namespace language sql stable as $$
  select (v).* from (
    select distinct on (x.namespace) x as v
      from chain(r, s) c join namespace x on x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.namespace, c.level) y
   where not (v).dropped;
$$;

create function namespace_property_version(r int, ns text[], k text, s bigint) returns namespace_property
language sql stable as $$
  select x.* from chain(r, s) c
    join namespace_property x
      on x.namespace = ns and x.key = k and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
   order by c.level limit 1;
$$;

create function visible_namespace_properties(r int, ns text[], s bigint) returns setof namespace_property
language sql stable as $$
  select (v).* from (
    select distinct on (x.key) x as v
      from chain(r, s) c join namespace_property x
        on x.namespace = ns and x.ref_id = c.ref_id and x.begin_seq <= c.seq and c.seq < x.end_seq
     order by x.key, c.level) y
   where not (v).dropped;
$$;

create function missing_namespace(r int, ns text[], s bigint, out prefix text[], out dropped boolean)
language sql stable as $$
  select ns[1:k], coalesce(v.dropped, false)
    from generate_series(1, cardinality(ns)) k
    left join lateral (select (namespace_version(r, ns[1:k], s)).*) v on true
   where v.namespace is null or v.dropped
   order by k limit 1;
$$;

create function namespace_problem(r int, s bigint, what text, ns text[], t uuid, scope text)
returns table (state text, problem text) language plpgsql stable as $$
declare
  m record := missing_namespace(r, ns, s);
  at text[] := coalesce(m.prefix, ns);
  label text := case when t is null then null else table_label(r, t, s) end;
begin
  state := case when m.dropped then '40001' else '22023' end;
  if scope is not null then
    problem := problem(what, 'MERGE_NAMESPACE_VIOLATION', jsonb_build_object(
      'schema', array_to_string(ns, '.'), 'table', label, 'scope', scope));
  elsif m.dropped then
    problem := problem(what, 'NAMESPACE_STATE_MISMATCH.DROPPED', jsonb_build_object(
      'namespace', array_to_string(at, '.'), 'value', 'dropped', 'expected', 'exists', 'table', label));
  elsif cardinality(at) = 1 then
    problem := problem(what, 'CATALOG_NOT_FOUND', jsonb_build_object('catalog', at[1], 'ref', ref_label(r)));
  else
    problem := problem(what, 'SCHEMA_NOT_FOUND', jsonb_build_object('schema', array_to_string(at, '.'), 'ref', ref_label(r)));
  end if;
  return next;
end $$;

create function namespace_errors(r int, s bigint, tables uuid[], spaces jsonb, scope text default null)
returns table (state text, problem text) language sql stable as $$
  select p.state, p.problem
    from visible_table_names(r, s) t
    left join lateral (select (namespace_version(r, t.namespace, s)).*) v on true
    cross join lateral namespace_problem(r, s,
      format('NS-2: table %s is in namespace %s, which %s', array_to_string(t.namespace || t.name, '.'),
             array_to_string(t.namespace, '.'), case when v.namespace is null then 'does not exist' else 'is dropped' end),
      t.namespace, t.table_id, scope) p
   where t.table_id = any (tables) and (v.namespace is null or v.dropped)
  union all
  select p.state, p.problem
    from (select array(select jsonb_array_elements_text(j)) as ns from jsonb_array_elements(spaces) j) n
    left join lateral (select (namespace_version(r, n.ns[1:cardinality(n.ns) - 1], s)).*) pv on true
    cross join lateral namespace_problem(r, s,
      format('NS-2: the parent of namespace %s %s', array_to_string(n.ns, '.'),
             case when pv.namespace is null then 'does not exist' else 'is dropped' end),
      n.ns[1:cardinality(n.ns) - 1], null, scope) p
   where cardinality(n.ns) > 1 and namespace_exists(r, n.ns, s) and (pv.namespace is null or pv.dropped)
  union all
  select '40001', problem(format('NS-3: namespace %s is dropped with tables or namespaces under it', array_to_string(n.ns, '.')),
                          'NAMESPACE_NOT_EMPTY', jsonb_build_object('schema', array_to_string(n.ns, '.')))
    from (select array(select jsonb_array_elements_text(j)) as ns from jsonb_array_elements(spaces) j) n
   where (namespace_version(r, n.ns, s)).dropped
     and (exists (select 1 from visible_table_names(r, s) t where t.namespace[1:cardinality(n.ns)] = n.ns)
          or exists (select 1 from visible_namespaces(r, s) x
                      where cardinality(x.namespace) > cardinality(n.ns) and x.namespace[1:cardinality(n.ns)] = n.ns));
$$;
