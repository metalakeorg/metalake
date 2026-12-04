import { Failure } from "./client";
import { Notice } from "./Frame";

export function Failed({ title, error }: { title: string; error: Error }) {
  const kind = error instanceof Failure ? error.fault.kind : "failed";
  return (
    <Notice title={`${title} (${kind})`}>
      <code>metalake: {error.message}</code>
    </Notice>
  );
}
