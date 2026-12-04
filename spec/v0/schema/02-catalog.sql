-- v0 DDL · catalog: meta, sequences (§2, §3)

-- LAY-1: one schema per catalog, loaded in file-name order. LAY-4: 9223372036854775807 is OPEN.

create table meta (
  key text primary key,
  value text not null);

create sequence commit_seq_gen as bigint start 1 no cycle;
create sequence ref_id_gen as int start 2 no cycle;
create sequence file_id_gen as bigint start 1 no cycle;
