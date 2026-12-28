create table owned_prefix (
  table_id uuid not null references tbl,
  prefix text not null,
  adopted_seq bigint not null,
  primary key (table_id, prefix));
