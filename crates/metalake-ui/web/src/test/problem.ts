import type { Fault } from "../client";

/** A failure as the API answers it, for a test: the problem (RFC 9457) of `condition`, `detail` its message. */
export function problem(condition: string, kind: string, detail: string): Fault {
  return {
    type: `urn:metalake:condition:${condition}`,
    detail,
    instance: "",
    condition,
    params: {},
    sqlstate: "",
    kind,
    retry: "never",
    class: "condition",
    frames: [],
    site: "",
    causes: [],
  };
}
