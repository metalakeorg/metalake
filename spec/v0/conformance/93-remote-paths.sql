-- Remote paths (§13.5), and what they bind: a table's location and its owned prefixes (RP-4), the version (§18).

create function cm(tables jsonb, r int default 1, op text default 'append') returns bigint language sql as $$
  select commit(jsonb_build_object('ref', r, 'author', 'ana', 'actor', 'test', 'operation', op, 'tables', tables));
$$;
create function tj(t uuid, entry jsonb) returns jsonb language sql as $$
  select jsonb_build_array(jsonb_build_object('table_id', t) || entry);
$$;
create function fp(id bigint, path text) returns jsonb language sql as $$
  select jsonb_build_object('file_id', id, 'path', path, 'record_count', 10, 'file_size', 1000, 'footer_size', 100);
$$;
create function adds(t uuid, files jsonb, r int default 1) returns bigint language sql as $$
  select cm(tj(t, jsonb_build_object('add', files)), r);
$$;
-- A table at `location`.
create function mk(name text, location text default null) returns uuid language plpgsql as $$
declare t uuid := gen_random_uuid();
begin
  perform cm(jsonb_build_array(jsonb_build_object('table_id', t,
    'create', jsonb_build_object('namespace', '["db"]'::jsonb, 'name', name,
                                 'location', coalesce(location, 'gs://lake/' || name)),
    'fields', '[{"field_id": 1, "new": true, "position": 1, "name": "id", "type": "long", "required": true}]'::jsonb)));
  return t;
end $$;

-- case: a remote path is a scheme, an authority and a prefix ending in /, under a name of its own
-- rules: RP-1
select create_remote_path('acme', 's3://acme/datos/', 'acme-key') as id \gset
select expect((select (name, url, credential) from remote_path where id = :'id') = ('acme'::text, 's3://acme/datos/'::text, 'acme-key'::text),
  'its row');
select create_remote_path('whole', 's3://bucket-entero/', 'k');
select expect_error($$select create_remote_path('a', 's3://acme/otros', 'k')$$, '22023', 'no / at its end');
select expect_error($$select create_remote_path('a', 's3://acme/otros/?x=1', 'k')$$, '22023', 'a query');
select expect_error($$select create_remote_path('a', 'acme/otros/', 'k')$$, '22023', 'no scheme');
select expect_error($$select create_remote_path('acme', 's3://other/x/', 'k')$$, '22023', 'a name taken');

-- case: remote paths overlap neither one another, nor the warehouse, nor a table's location
-- rules: RP-2
insert into meta values ('warehouse', 'gs://lake/wh') on conflict (key) do update set value = excluded.value;
select mk('t', 'gs://other/t');
select create_remote_path('acme', 's3://acme/datos/', 'k');
select expect_error($$select create_remote_path('a', 's3://acme/datos/ventas/', 'k')$$, '22023', 'under another');
select expect_error($$select create_remote_path('a', 's3://acme/', 'k')$$, '22023', 'holding another');
select expect_error($$select create_remote_path('a', 'gs://lake/wh/raw/', 'k')$$, '22023', 'under the warehouse');
select expect_error($$select create_remote_path('a', 'gs://lake/', 'k')$$, '22023', 'holding the warehouse');
select expect_error($$select create_remote_path('a', 'gs://other/t/x/', 'k')$$, '22023', 'under a table''s location');
select expect_error($$select create_remote_path('a', 'gs://other/', 'k')$$, '22023', 'holding a table''s location');
select create_remote_path('sibling', 's3://acme/datos2/', 'k');
select expect((select count(*) from remote_path) = 2, 'a sibling that shares its text does not overlap');

-- case: the catalog keeps a credential as given, and a reader is the one that resolves it
-- rules: RP-3
select create_remote_path('acme', 's3://acme/datos/', 'projects/p/secrets/acme') as id \gset
select expect((select credential from remote_paths() where id = :'id') = 'projects/p/secrets/acme',
  'kept and answered as given');

-- case: no table owns a path under a remote path: its location, and its prefixes, never lie under one or hold one
-- rules: RP-4, OWN-1, OWN-2
select create_remote_path('acme', 's3://acme/datos/', 'k');
select expect_error($$select mk('a', 's3://acme/datos/a')$$, '22023', 'a location under it');
select expect_error($$select mk('b', 's3://acme')$$, '22023', 'a location holding it');
select mk('t') as t \gset
select adds(:'t', jsonb_build_array(fp(1, 's3://acme/datos/ventas/a.parquet')));
select expect(not owns(:'t', 's3://acme/datos/ventas/a.parquet'), 'its file is referenced');
select expect_error(format($$select cm(tj(%L, '{"own": ["s3://acme/datos/ventas"]}'::jsonb))$$, :'t'), '22023',
  'adopting under it');
select expect_error(format($$select cm(tj(%L, '{"own": ["s3://acme/"]}'::jsonb))$$, :'t'), '22023', 'adopting over it');

-- case: a remote path is created and dropped by a commit on main, and not while a row holds a path under it
-- rules: RP-5
select create_remote_path('acme', 's3://acme/datos/', 'k', 'ana', 'test') as id \gset
select expect((select (c.ref_id, c.operation, c.author, c.message) from commit c
                 join remote_path p on p.created_seq = c.commit_seq where p.id = :'id') = (1, 'create_remote_path'::text, 'ana'::text, 'acme'::text),
  'a commit on main, whose sequence it keeps');
select mk('t') as t \gset
select adds(:'t', jsonb_build_array(fp(1, 's3://acme/datos/ventas/a.parquet')));
select expect_error($$select drop_remote_path('acme')$$, '22023', 'a row holds a path under it');
select cm(tj(:'t', '{"remove": [1]}'::jsonb), 1, 'delete');
select expect_error($$select drop_remote_path('acme')$$, '22023', 'a row of an earlier snapshot still holds it');
select set_retention(1, min_snapshots => 0);
select expire();
select drop_remote_path('acme') as s \gset
select expect((select operation from commit where commit_seq = :s) = 'drop_remote_path'
              and not exists (select 1 from remote_path), 'dropped by a commit');
select expect_error($$select drop_remote_path('acme')$$, '22023', 'no such remote path');

-- case: migrating a catalog of revision 0.8 creates remote_path, empty, and changes no row
-- rules: LAY-5
select mk('t') as t \gset
drop table remote_path;
update meta set value = '4' where key = 'writer_version';
select expect_error(format($$select cm(tj(%L, '{"properties": {"x": "y"}}'::jsonb))$$, :'t'), '0A000', 'not migrated');
create temp table rows_before as select (select count(*) from data_file) f, (select count(*) from commit) c;
select expect(migrate() is null, 'no commit');
select expect((select value from meta where key = 'writer_version') = '5', 'writer_version 5');
select expect(to_regclass('remote_path') is not null and (select count(*) from remote_path) = 0, 'remote_path, empty');
select expect((select (f, c) from rows_before) = ((select count(*) from data_file), (select count(*) from commit)),
  'no row changed');
