create function open_catalog() returns uuid language plpgsql stable as $$
declare v text := (select value from meta where key = 'format_version');
begin
  if v is null or v not in ('0', '1') then
    raise exception 'metalake unsupported: format_version %', coalesce(v, 'missing') using errcode = '0A000';
  end if;
  return (select value::uuid from meta where key = 'catalog_uuid');
end $$;

create function writable() returns void language plpgsql stable as $$
declare v text := coalesce((select value from meta where key = 'writer_version'), '0');
begin
  if v is distinct from '5' then
    raise exception 'metalake unsupported: writer_version %', v using errcode = '0A000';
  end if;
end $$;
