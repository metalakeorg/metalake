-- v0 reference · commit time (TT-1); loaded before §12, §13. Correct, not fast.

-- 32-bit xid for pg_xact_commit_timestamp
create function xid32(x xid8) returns xid language sql immutable as $$
  select (x::text::numeric % 4294967296)::text::xid;
$$;

-- TT-1 (0.2): visible commit without time = damaged catalog; the current one has none yet
create function no_time(seq bigint, x xid8) returns timestamptz language plpgsql stable as $$
begin
  if x = pg_current_xact_id_if_assigned() then
    return null;
  end if;
  raise exception 'metalake unsupported: commit % has no time (TT-1)', seq using errcode = '0A000';
end $$;

-- TT-1: committed_at, else the xact commit timestamp
create function committed_time(seq bigint) returns timestamptz language sql stable as $$
  select coalesce(committed_at, pg_xact_commit_timestamp(xid32(xid)), no_time(commit_seq, xid))
    from commit where commit_seq = seq;
$$;
