create table remote_path (
  id uuid primary key,
  name text not null unique,
  url text not null,
  credential text not null,
  created_seq bigint not null);
