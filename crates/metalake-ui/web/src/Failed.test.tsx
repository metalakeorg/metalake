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
});
