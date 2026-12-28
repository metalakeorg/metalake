import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { refDetails, refs, type Table, tables } from "./client";
import { CATALOG } from "./live";

export const MAIN = "main";

export interface Picked {
  ref: string;
  branch: string;
  tag: string | null;
  pickBranch: (branch: string) => void;
  pickTag: (tag: string | null) => void;
  follow: (ref: string) => void;
  branches: string[];
  tags: string[];
  tagged: boolean;
  tables: Table[] | undefined;
  schemas: string[][] | undefined;
  failure: Error | null;
}

export function usePicked(): Picked {
  const [branch, setBranch] = useState(MAIN);
  const [tag, setTag] = useState<string | null>(null);
  const [pending, setPending] = useState<{ ref: string; since: number } | null>(null);
  const ref = tag ?? branch;
  const client = useQueryClient();
  const known = useQuery({ queryKey: [...CATALOG, "refs"], queryFn: () => refs() });
  const branches = known.data?.filter((r) => r.kind === "branch").map((r) => r.name) ?? [MAIN];
  const allTags = known.data?.filter((r) => r.kind === "tag") ?? [];
  const tags = allTags.filter((r) => r.parent === branch).map((r) => r.name);
  const listed = useQuery({ queryKey: [...CATALOG, "tables", ref], queryFn: () => tables(ref) });
  const details = useQuery({ queryKey: [...CATALOG, "ref", ref], queryFn: () => refDetails(ref) });
  const branchGone = known.data !== undefined && !branches.includes(branch);
  const tagGone = known.data !== undefined && tag !== null && !tags.includes(tag);
  useEffect(() => {
    if (branchGone) setBranch(MAIN);
  }, [branchGone]);
  useEffect(() => {
    if (tagGone) setTag(null);
  }, [tagGone]);
  useEffect(() => {
    if (pending === null || known.data === undefined) return;
    const found = known.data.find((r) => r.name === pending.ref);
    if (found?.kind === "branch") {
      setBranch(found.name);
      setTag(null);
    } else if (found?.kind === "tag") {
      setBranch(found.parent ?? MAIN);
      setTag(found.name);
    } else if (known.dataUpdatedAt < pending.since) {
      return;
    }
    setPending(null);
  }, [pending, known.data, known.dataUpdatedAt]);
  return {
    ref,
    branch,
    tag,
    pickBranch: (next) => {
      setBranch(next);
      setTag(null);
    },
    pickTag: setTag,
    follow: (next) => {
      if (next === ref) return;
      setPending({ ref: next, since: Date.now() });
      void client.invalidateQueries({ queryKey: [...CATALOG, "refs"] });
    },
    branches,
    tags,
    tagged: tag !== null,
    tables: listed.data,
    schemas: details.data?.schemas.map((s) => s.namespace),
    failure: listed.error ?? known.error,
  };
}
