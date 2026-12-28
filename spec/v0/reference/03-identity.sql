create function problem(what text, condition text, params jsonb) returns text language sql immutable as $$
  select what || chr(30) || jsonb_build_object('condition', condition, 'params', jsonb_strip_nulls(params))::text
$$;

create function problem_text(p text) returns text language sql immutable as $$
  select split_part(p, chr(30), 1)
$$;

create function new_table(location text, created_seq bigint) returns uuid language sql as $$
  with t as (insert into tbl values (gen_random_uuid(), location, created_seq) returning table_id)
  insert into table_counter (table_id) select table_id from t returning table_id;
$$;

create function next_id(t uuid, kind text) returns int language plpgsql as $$
declare id int;
begin
  if kind not in ('field', 'spec', 'partition_field', 'sort_order') then
    raise exception 'metalake: unknown id kind %', kind
      using detail = jsonb_build_object('condition', 'INTERNAL_ERROR_COMMIT.INVALID_ID_CLASS', 'params', jsonb_build_object('kind', kind::text))::text;
  end if;
  update table_counter set
      last_field_id = last_field_id + (kind = 'field')::int,
      last_spec_id = last_spec_id + (kind = 'spec')::int,
      last_partition_field_id = last_partition_field_id + (kind = 'partition_field')::int,
      last_sort_order_id = last_sort_order_id + (kind = 'sort_order')::int
    where table_id = t
    returning case kind
      when 'field' then last_field_id when 'spec' then last_spec_id
      when 'partition_field' then last_partition_field_id else last_sort_order_id end
    into id;
  if id is null then
    raise exception 'metalake: unknown table %', t
      using detail = jsonb_build_object('condition', 'INTERNAL_ERROR_COMMIT.TABLE_NOT_FOUND', 'params', '{}'::jsonb)::text;
  end if;
  return id;
end $$;
