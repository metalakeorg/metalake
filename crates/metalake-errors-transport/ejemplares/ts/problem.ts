import { type Class, type Condition, CONDITIONS, type Kind, type Retry } from './conditions.ts';

export type Frame =
  | { object: string; value: string; site: string }
  | { operation: string; site: string }
  | { span: { line: number; column: number }; site: string };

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

export function decode(status: number, body: unknown): LakeProblem | null {
  return isProblem(body) ? new LakeProblem(status, body) : null;
}
