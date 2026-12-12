import { Failure, said } from "./client";
import { Details } from "./Details";
import { Notice } from "./Frame";

/** A request that failed, said as the command line says it. */
export function Failed({ title, error }: { title: string; error: Error }) {
  const kind = error instanceof Failure ? error.fault.kind : "failed";
  return (
    <Notice title={`${title} (${kind})`}>
      <code className="text-red-700 dark:text-red-400">metalake: {said(error)}</code>
      {error instanceof Failure && <Details fault={error.fault} />}
    </Notice>
  );
}
