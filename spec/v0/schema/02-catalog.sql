create table meta (
  key text primary key,
  value text not null);

create sequence commit_seq_gen as bigint start 1 no cycle;
create sequence ref_id_gen as int start 2 no cycle;
create sequence file_id_gen as bigint start 1 no cycle;
