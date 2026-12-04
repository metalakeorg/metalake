// CodeMirror 6, minimal (ADR 0007 §5.2); tok-* classes styled in index.css to follow the theme

import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { PostgreSQL, SQLDialect, sql } from "@codemirror/lang-sql";
import { bracketMatching, indentOnInput, syntaxHighlighting } from "@codemirror/language";
import { EditorState } from "@codemirror/state";
import {
  drawSelection,
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder,
} from "@codemirror/view";
import { classHighlighter } from "@lezer/highlight";
import { type RefObject, useEffect, useRef } from "react";

const look = EditorView.theme({
  "&": { height: "100%", fontSize: "13px", backgroundColor: "transparent", color: "inherit" },
  "&.cm-focused": { outline: "none" },
  ".cm-scroller": { fontFamily: "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace", lineHeight: "1.6" },
  ".cm-gutters": { backgroundColor: "transparent", border: "none", color: "var(--gutter)" },
  ".cm-activeLine, .cm-activeLineGutter": { backgroundColor: "var(--active-line)" },
  ".cm-content": { caretColor: "currentColor" },
  ".cm-placeholder": { color: "var(--gutter)" },
});

// MetaLake verbs parsed before DataFusion: refs_sql, pipeline/sql, catalogs_sql, register_sql, using
export const VERBS =
  "branch branches tag tags merge show use log retain grace lake dry run force message author split snapshot " +
  "snapshots day days pipeline pipelines describe suspend resume using catalog catalogs register partitioned " +
  "location adopt check";

export const dialect = SQLDialect.define({ ...PostgreSQL.spec, keywords: `${PostgreSQL.spec.keywords} ${VERBS}` });

export type Insert = (text: string) => void;

export function Editor({
  value,
  onChange,
  onRun,
  insert,
}: {
  value: string;
  onChange: (value: string) => void;
  onRun: (statement: string) => void;
  insert?: RefObject<Insert | null>;
}) {
  const box = useRef<HTMLDivElement>(null);
  // latest handlers: the editor is created once
  const handlers = useRef({ onChange, onRun });
  handlers.current = { onChange, onRun };

  // biome-ignore lint/correctness/useExhaustiveDependencies: the editor is made once; `value` is its initial text.
  useEffect(() => {
    if (!box.current) return;
    const run = (view: EditorView) => {
      const { from, to } = view.state.selection.main;
      handlers.current.onRun(from === to ? view.state.doc.toString() : view.state.sliceDoc(from, to));
      return true;
    };
    const view = new EditorView({
      parent: box.current,
      state: EditorState.create({
        doc: value,
        extensions: [
          lineNumbers(),
          highlightActiveLineGutter(),
          highlightActiveLine(),
          history(),
          drawSelection(),
          indentOnInput(),
          bracketMatching(),
          sql({ dialect }),
          syntaxHighlighting(classHighlighter),
          placeholder("select * from …"),
          keymap.of([
            { key: "Mod-Enter", run, preventDefault: true },
            ...defaultKeymap,
            ...historyKeymap,
            indentWithTab,
          ]),
          EditorView.updateListener.of((update) => {
            if (update.docChanged) handlers.current.onChange(update.state.doc.toString());
          }),
          EditorView.contentAttributes.of({ "aria-label": "SQL" }),
          look,
        ],
      }),
    });
    if (insert) {
      insert.current = (text) => {
        const { from, to } = view.state.selection.main;
        const before = from > 0 ? view.state.sliceDoc(from - 1, from) : "";
        const put = /[\w"]/.test(before) ? ` ${text}` : text;
        view.dispatch({ changes: { from, to, insert: put }, selection: { anchor: from + put.length } });
        view.focus();
      };
    }
    return () => {
      if (insert) insert.current = null;
      view.destroy();
    };
  }, []);

  return <div ref={box} className="h-full min-h-0" />;
}
