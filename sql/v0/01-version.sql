insert into @schema@.meta values ('protocol_version', '4')
  on conflict (key) do update set value = excluded.value;

create function @schema@.versions(out format_version text, out writer_version text, out protocol_version text)
language sql stable as $$
  select (select value from @schema@.meta where key = 'format_version'),
         coalesce((select value from @schema@.meta where key = 'writer_version'), '0'),
         (select value from @schema@.meta where key = 'protocol_version');
$$;
