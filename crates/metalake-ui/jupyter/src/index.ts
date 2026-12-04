// ADR 0008 §6: per-notebook ref selector. State lives in the kernel's `lake`; the ref is kept in
// metadata.metalake.ref and reapplied on open, kernel restart and change.

import type { JupyterFrontEnd, JupyterFrontEndPlugin } from "@jupyterlab/application";
import { Notification } from "@jupyterlab/apputils";
import type { DocumentRegistry } from "@jupyterlab/docregistry";
import { type INotebookModel, NotebookActions, type NotebookPanel } from "@jupyterlab/notebook";
import type { Kernel, KernelMessage } from "@jupyterlab/services";
import { DisposableDelegate, type IDisposable } from "@lumino/disposable";
import { Widget } from "@lumino/widgets";

const KEY = "metalake";
const GONE = "the kernel did not answer: ";
const MAIN = "main";

interface State {
  ref: string;
  refs?: [string, "branch" | "tag"][];
}

type Answer = { state: State } | { error: { name: string; value: string } };

function expression(all: boolean): string {
  const refs = all ? ', "refs": [[r.name, r.kind] for r in lake.refs()]' : "";
  return `__import__("IPython.display", fromlist=["JSON"]).JSON({"ref": lake.ref${refs}})`;
}

async function ask(kernel: Kernel.IKernelConnection, code: string, all: boolean): Promise<Answer> {
  let reply: KernelMessage.IExecuteReplyMsg;
  try {
    const future = kernel.requestExecute({
      code,
      silent: true,
      store_history: false,
      allow_stdin: false,
      stop_on_error: false,
      user_expressions: { state: expression(all) },
    });
    reply = (await future.done) as KernelMessage.IExecuteReplyMsg;
  } catch (e) {
    // kernel died before answering: ask the next one
    return { error: { name: "KernelGone", value: `${GONE}${String(e)}` } };
  }
  const content = reply.content;
  if (content.status === "error") {
    return { error: { name: content.ename, value: content.evalue } };
  }
  if (content.status !== "ok") {
    return { error: { name: content.status, value: "the kernel did not run it" } };
  }
  const evaluated = content.user_expressions.state as {
    status: string;
    data?: Record<string, unknown>;
    ename?: string;
    evalue?: string;
  };
  if (evaluated?.status !== "ok") {
    return { error: { name: evaluated?.ename ?? "error", value: evaluated?.evalue ?? "" } };
  }
  return { state: evaluated.data?.["application/json"] as State };
}

export class RefSelector extends Widget {
  private readonly select: HTMLSelectElement;
  private fresh = false;
  // after a restart: apply only while lake is on main (a cell may reach the new kernel first)
  private renewed = false;
  private warned = "";
  private missing: string | null = null;
  private on = "";
  private listed: [string, "branch" | "tag"][] = [[MAIN, "branch"]];

  constructor(private readonly panel: NotebookPanel) {
    super();
    this.addClass("jp-MetaLakeRef");
    const label = document.createElement("label");
    label.className = "jp-MetaLakeRef-label";
    label.textContent = "Ref";
    this.select = document.createElement("select");
    this.select.className = "jp-MetaLakeRef-select";
    this.select.setAttribute("aria-label", "Ref");
    label.append(this.select);
    this.node.append(label);
    this.show_(this.stored());
    this.select.addEventListener("change", () => void this.choose(this.select.value));
    this.select.addEventListener("focus", () => void this.look(true));
    const session = panel.sessionContext;
    session.kernelChanged.connect(this.restarted, this);
    session.statusChanged.connect(this.status, this);
    NotebookActions.executionScheduled.connect(this.scheduled, this);
    NotebookActions.executed.connect(this.executed, this);
    void Promise.all([panel.context.ready, session.ready]).then(() => this.apply(this.stored()));
  }

  dispose(): void {
    if (this.isDisposed) {
      return;
    }
    NotebookActions.executionScheduled.disconnect(this.scheduled, this);
    NotebookActions.executed.disconnect(this.executed, this);
    super.dispose();
  }

  stored(): string {
    const kept = this.panel.model?.getMetadata(KEY) as { ref?: unknown } | undefined;
    return typeof kept?.ref === "string" && kept.ref !== "" ? kept.ref : MAIN;
  }

  private keep(ref: string): void {
    const model = this.panel.model;
    if (!model || ref === this.stored()) {
      return;
    }
    if (ref === MAIN) {
      model.deleteMetadata(KEY);
    } else {
      model.setMetadata(KEY, { ref });
    }
  }

  private get kernel(): Kernel.IKernelConnection | null {
    return this.panel.sessionContext.session?.kernel ?? null;
  }

  private async choose(ref: string): Promise<void> {
    this.keep(ref);
    await this.apply(ref);
  }

  async apply(ref: string, guarded = false): Promise<void> {
    const kernel = this.kernel;
    if (!kernel) {
      return;
    }
    // applied once sent, not answered: an idle before the answer would resend after a cell moved lake
    this.fresh = false;
    // across a restart a cell may reach the kernel first; its lake.on is not undone (seen on Windows)
    const on = `lake.on(${JSON.stringify(ref)})`;
    const code = guarded ? `${on} if lake.ref == ${JSON.stringify(MAIN)} else None` : on;
    const answer = await ask(kernel, code, true);
    if ("state" in answer) {
      this.renewed = false;
      this.shown(answer.state);
      return;
    }
    if (answer.error.name === "KernelGone") {
      this.fresh = true;
      return;
    }
    if (answer.error.name === "UsageError") {
      this.renewed = false;
      this.missing = ref;
      const now = await ask(kernel, "", true);
      if ("state" in now) {
        this.shown(now.state, false);
      } else {
        this.show_(MAIN);
      }
      const on = "state" in now ? now.state.ref : MAIN;
      this.select.title = `The notebook's ref ${ref} does not exist: its cells run on ${on}`;
      if (this.warned !== ref) {
        this.warned = ref;
        Notification.warning(`This notebook's ref ${ref} does not exist: its cells run on ${on}.`, {
          autoClose: false,
        });
      }
      return;
    }
    this.unreachable(answer.error.value);
  }

  private async look(all: boolean): Promise<void> {
    const kernel = this.kernel;
    if (!kernel) {
      return;
    }
    const answer = await ask(kernel, "", all);
    if ("state" in answer) {
      this.shown(answer.state, this.missing === null || answer.state.ref !== this.on);
    } else {
      this.unreachable(answer.error.value);
    }
  }

  private shown(state: State, kept = true): void {
    this.select.disabled = false;
    this.on = state.ref;
    if (state.refs) {
      this.listed = state.refs;
    }
    if (kept) {
      this.missing = null;
      this.select.title = "";
      this.warned = "";
      this.keep(state.ref);
    }
    this.show_(state.ref);
  }

  private unreachable(why: string): void {
    if (why.startsWith(GONE)) {
      return;
    }
    this.select.disabled = true;
    this.select.title = why;
  }

  private show_(ref: string): void {
    const refs = this.listed.some(([name]) => name === ref) ? this.listed : [...this.listed, [ref, "branch"] as const];
    this.select.replaceChildren();
    this.select.classList.toggle("jp-mod-missing", this.missing !== null);
    if (this.missing !== null) {
      const option = document.createElement("option");
      option.value = this.missing;
      option.textContent = `${this.missing} (missing)`;
      this.select.append(option);
    }
    for (const [kind, title] of [
      ["branch", "Branches"],
      ["tag", "Tags"],
    ] as const) {
      const of = refs.filter(([, k]) => k === kind);
      if (of.length === 0) {
        continue;
      }
      const group = document.createElement("optgroup");
      group.label = title;
      for (const [name] of of) {
        const option = document.createElement("option");
        option.value = name;
        option.textContent = kind === "tag" ? `${name} (tag, read-only)` : name;
        group.append(option);
      }
      this.select.append(group);
    }
    this.select.value = this.missing ?? ref;
  }

  private restarted(): void {
    this.fresh = true;
  }

  private status(_: unknown, status: string): void {
    if (status === "starting" || status === "restarting" || status === "autorestarting") {
      this.fresh = true;
      this.on = MAIN;
    }
    if (status === "restarting" || status === "autorestarting") {
      this.renewed = true;
    }
    if (status === "autorestarting" || (status === "starting" && this.fresh)) {
      // ask now: a kernel restarted after dying may never report idle (JupyterLab 4.6, Windows)
      void this.apply(this.stored(), this.renewed);
    } else if (status === "idle" && this.fresh) {
      void this.apply(this.stored(), this.renewed);
    }
  }

  // send the ref before the cell: kernels run in order (restart race, seen on Windows)
  private scheduled(_: unknown, ran: { notebook: unknown }): void {
    if (ran.notebook === this.panel.content && this.fresh) {
      void this.apply(this.stored(), this.renewed);
    }
  }

  private executed(_: unknown, ran: { notebook: unknown }): void {
    if (ran.notebook === this.panel.content) {
      void this.look(false);
    }
  }
}

class RefExtension implements DocumentRegistry.IWidgetExtension<NotebookPanel, INotebookModel> {
  createNew(panel: NotebookPanel): IDisposable {
    const selector = new RefSelector(panel);
    panel.toolbar.insertItem(10, "metalakeRef", selector);
    return new DisposableDelegate(() => selector.dispose());
  }
}

const plugin: JupyterFrontEndPlugin<void> = {
  id: "@metalake/jupyterlab-ref:plugin",
  description: "The ref a notebook reads and writes on, kept in it",
  autoStart: true,
  activate: (app: JupyterFrontEnd) => {
    app.docRegistry.addWidgetExtension("Notebook", new RefExtension());
  },
};

export default plugin;
