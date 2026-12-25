// The ref a page shows, a branch or a tag, and what the lake says of its refs and of the tables on it, kept as it is
// (ADR 0007): the Query and Catalog pages pick one each, `main` at first, and no tag, and keep it while the UI is open.

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect } from "react";
import { refDetails, refs, type Table, tables } from "./client";
import { useKept } from "./kept";
import { CATALOG } from "./live";

/** The branch every lake has, which a page opens on. */
export const MAIN = "main";

export interface Picked {
  /** The ref shown: the tag picked, or else the branch. */
  ref: string;
  /** The branch picked, whose tags may be picked. */
  branch: string;
  /** The tag picked, of the branch's; none at first. */
  tag: string | null;
  /** Picks a branch, and no tag. */
  pickBranch: (branch: string) => void;
  /** Picks a tag of the branch, or none: the branch again. */
  pickTag: (tag: string | null) => void;
  /**
   * Picks the ref a run ended on, which `USE BRANCH` or `USE TAG` moved it to: a branch, or a tag and its branch. A ref
   * the page does not know yet, made by the same run, is picked once the refs are read again (I5).
   */
  follow: (ref: string) => void;
  branches: string[];
  /** The tags made from the branch picked: each the branch as it was at a commit of it. */
  tags: string[];
  /** Whether the ref shown is a tag: the lake as it was when tagged, read only. */
  tagged: boolean;
  /** The tables on the ref shown; absent while they are read. */
  tables: Table[] | undefined;
  /** The schemas on the ref shown, by their levels, those without tables too; absent while they are read. */
  schemas: string[][] | undefined;
  failure: Error | null;
}

/** The ref picked on `page`, apart from any other page's. */
export function usePicked(page: "query" | "catalog"): Picked {
  const [branch, setBranch] = useKept(`${page}.branch`, MAIN);
  const [tag, setTag] = useKept<string | null>(`${page}.tag`, null);
  // A ref to follow, and when it was asked for: picked once the refs read since say what it is. Kept too, or leaving
  // the page before they are read would lose the move.
  const [pending, setPending] = useKept<{ ref: string; since: number } | null>(`${page}.pending`, null);
  const ref = tag ?? branch;
  const client = useQueryClient();
  const known = useQuery({ queryKey: [...CATALOG, "refs"], queryFn: () => refs() });
  // Until the refs are read, the ones picked: a selector without its value shows its first option, another ref.
  const branches = known.data?.filter((r) => r.kind === "branch").map((r) => r.name) ?? [branch];
  const tags =
    known.data?.filter((r) => r.kind === "tag" && r.parent === branch).map((r) => r.name) ??
    (tag === null ? [] : [tag]);
  const listed = useQuery({ queryKey: [...CATALOG, "tables", ref], queryFn: () => tables(ref) });
  // The ref's details, which the Catalog's view of it reads by the same key: they name every schema, an empty one too.
  const details = useQuery({ queryKey: [...CATALOG, "ref", ref], queryFn: () => refDetails(ref) });
  // A ref deleted while it was picked: back to the branch, or to the one every lake has.
  const branchGone = known.data !== undefined && !branches.includes(branch);
  const tagGone = known.data !== undefined && tag !== null && !tags.includes(tag);
  useEffect(() => {
    if (branchGone) setBranch(MAIN);
  }, [branchGone, setBranch]);
  useEffect(() => {
    if (tagGone) setTag(null);
  }, [tagGone, setTag]);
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
      // Not known yet: the refs read again will say.
      return;
    }
    setPending(null);
  }, [pending, known.data, known.dataUpdatedAt, setBranch, setTag, setPending]);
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
