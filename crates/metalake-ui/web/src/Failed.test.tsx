import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Failure } from "./client";
import { Failed } from "./Failed";
import { problem } from "./test/problem";

describe("Failed", () => {
  it("says the failure as the command line does", () => {
    const error = new Failure(problem("LAKE_FILE_READ_FAILED", "failed", "the catalog said no"));
    render(<Failed title="The lake could not be read" error={error} />);
    expect(screen.getByRole("alert")).toHaveTextContent("The lake could not be read (failed)");
    expect(screen.getByRole("alert")).toHaveTextContent("metalake: [LAKE_FILE_READ_FAILED] the catalog said no");
  });

  it("folds the fault's details under its message: sqlstate, retry, instance, and its parameters under params", () => {
    const fault = {
      ...problem("TABLE_NOT_FOUND", "usage", "table ventas.x not found"),
      sqlstate: "42P01",
      instance: "urn:uuid:1",
      params: { table: "ventas.x" },
    };
    render(<Failed title="It failed" error={new Failure(fault)} />);
    const details = screen.getByText("details").closest("details");
    expect(details).not.toHaveAttribute("open");
    for (const text of ["sqlstate", "42P01", "retry", "never", "instance", "urn:uuid:1"]) {
      expect(details).toHaveTextContent(text);
    }
    const params = screen.getByText("params").nextElementSibling;
    expect(params).toHaveTextContent("table");
    expect(params).toHaveTextContent("ventas.x");
  });

  it("has no params when its condition gives none", () => {
    render(<Failed title="It failed" error={new Failure(problem("LAKE_FILE_READ_FAILED", "failed", "no"))} />);
    expect(screen.getByText("details")).toBeInTheDocument();
    expect(screen.queryByText("params")).toBeNull();
  });
});
