-- v0 protocol · version (ADR 0003 §2.1). `@schema@` renders to the catalog's schema; reinstalling is a no-op.

insert into @schema@.meta values ('protocol_version', '2')
  on conflict (key) do update set value = excluded.value;

-- LAY-3, LAY-5: read on connect to refuse unknown catalogs
create function @schema@.versions(out format_version text, out writer_version text, out protocol_version text)
language sql stable as $$
  select (select value from @schema@.meta where key = 'format_version'),
         coalesce((select value from @schema@.meta where key = 'writer_version'), '0'),
         (select value from @schema@.meta where key = 'protocol_version');
$$;
