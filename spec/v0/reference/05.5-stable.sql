create function stable_point(out seq bigint, out horizon xid8) language plpgsql volatile as $$
begin
  seq := (select last_value from commit_seq_gen);
  horizon := pg_current_xact_id();
end $$;

create function stream_point(out at timestamptz, out seq bigint, out horizon xid8) language plpgsql volatile as $$
begin
  at := clock_timestamp();
  seq := (select last_value from commit_seq_gen);
  horizon := pg_current_xact_id();
end $$;

create function is_stable(horizon xid8) returns boolean language sql volatile as $$
  select pg_snapshot_xmin(pg_current_snapshot()) >= horizon;
$$;
