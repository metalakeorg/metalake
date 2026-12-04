-- v0 reference · stable sequences (§5.5). Correct, not fast.

-- VIS-11
create function stable_point(out seq bigint, out horizon xid8) language plpgsql volatile as $$
begin
  -- order matters: ids drawn after L exceed every in-flight commit's; pg_snapshot_xmax may equal one
  seq := (select last_value from commit_seq_gen);
  horizon := pg_current_xact_id();
end $$;

-- CHG-4: time before sequence before horizon
create function stream_point(out at timestamptz, out seq bigint, out horizon xid8) language plpgsql volatile as $$
begin
  at := clock_timestamp();
  seq := (select last_value from commit_seq_gen);
  horizon := pg_current_xact_id();
end $$;

create function is_stable(horizon xid8) returns boolean language sql volatile as $$
  select pg_snapshot_xmin(pg_current_snapshot()) >= horizon;
$$;
