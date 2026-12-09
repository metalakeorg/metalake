// Escrito a mano (CT2): la consola decodifica el problem+json de la API en un error tipado. Lo generado
// (conditions.ts) da la unión discriminada; esto la lee.

import { type Class, type Condition, CONDITIONS, type Kind, type Retry } from './conditions.ts';

/** What a layer attached to a condition on its way up. */
export type Frame =
  | { object: string; value: string; site: string }
  | { operation: string; site: string }
  | { span: { line: number; column: number }; site: string };

/** A problem of the API: its condition and parameters (discriminated by `condition`), and the rest of the capsule. */
export type Problem = Condition & {
  type: string;
  detail: string;
  instance: string;
  sqlstate: string;
  kind: Kind;
  retry: Retry;
  class: Class;
  frames: Frame[];
  site: string;
  causes: Problem[];
};

/** The error the console throws for a problem: `message` is the condition's, `cause` the problem below. */
export class LakeProblem extends Error {
  readonly status: number;
  readonly problem: Problem;

  constructor(status: number, problem: Problem) {
    const below = problem.causes[0];
    super(problem.detail, below ? { cause: new LakeProblem(status, below) } : undefined);
    this.name = 'LakeProblem';
    this.status = status;
    this.problem = problem;
  }

  /** Whether repeating may help: what the condition says, not a guess from the status. */
  get retryable(): boolean {
    return this.problem.retry !== 'never';
  }
}

const KINDS: ReadonlySet<string> = new Set(['usage', 'conflict', 'failed', 'unknown']);
const RETRIES: ReadonlySet<string> = new Set(['never', 'call', 'transaction']);
const CLASSES: ReadonlySet<string> = new Set(['condition', 'internal', 'boundary']);

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function isProblem(v: unknown): v is Problem {
  if (!isObject(v)) return false;
  const text = (k: string) => typeof v[k] === 'string';
  return (
    ['type', 'detail', 'instance', 'condition', 'sqlstate', 'site'].every(text) &&
    CONDITIONS.has(String(v.condition).split('.')[0] ?? '') &&
    KINDS.has(String(v.kind)) &&
    RETRIES.has(String(v.retry)) &&
    CLASSES.has(String(v.class)) &&
    isObject(v.params) &&
    Object.values(v.params).every((p) => typeof p === 'string') &&
    Array.isArray(v.frames) &&
    Array.isArray(v.causes) &&
    v.causes.every(isProblem)
  );
}

/** The error of a non-2xx answer: a `LakeProblem` when the body is a problem of a known condition, `null` otherwise. */
export function decode(status: number, body: unknown): LakeProblem | null {
  return isProblem(body) ? new LakeProblem(status, body) : null;
}
