-- v0 DDL · rev 0.5 · ownership (§13.4)

-- OWN-1, OWN-2: extra owned prefixes, add-only. Unversioned: deletability is a storage fact.
create table owned_prefix (
  table_id uuid not null references tbl,
  prefix text not null,
  adopted_seq bigint not null,
  primary key (table_id, prefix));
