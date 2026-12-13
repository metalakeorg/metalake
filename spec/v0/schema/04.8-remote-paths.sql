-- MetaLake v0 · reference DDL · revision 0.9: remote paths (§13.5).

-- RP-1 to RP-5: prefixes of stores outside the warehouse whose files tables reference and never write. Not versioned,
-- as owned_prefix: whether MetaLake may write or delete under a prefix is a fact of storage, the same on every ref.
create table remote_path (
  id uuid primary key,
  name text not null unique,
  url text not null,
  credential text not null,
  created_seq bigint not null);
