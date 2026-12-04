import { expect, test } from "@playwright/test";
import { TOKEN } from "../playwright.config";

test("the editor takes SQL, highlights it, and runs it on Ctrl-Enter", async ({ page }) => {
  const errors: string[] = [];
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  await page.goto(`/#token=${TOKEN}`);
  const editor = page.getByRole("textbox", { name: "SQL" });
  await editor.click();
  await page.keyboard.type("select 1 as one -- a comment");
  await expect(page.locator(".tok-keyword").first()).toHaveText("select");
  await expect(page.locator(".tok-comment")).toHaveText("-- a comment");
  await page.keyboard.press("Control+Enter");
  await expect(page.getByRole("region", { name: "Results" })).not.toContainText("Run a statement");
  const gutter = await page.locator(".cm-gutters").boundingBox();
  const content = await page.locator(".cm-content").boundingBox();
  expect(gutter && content && gutter.x + gutter.width <= content.x).toBe(true);
  expect(errors.filter((error) => !error.startsWith("Failed to load resource"))).toEqual([]);
});

test("beside the editor, the assets of a branch, picked above them", async ({ page }) => {
  await page.goto(`/#token=${TOKEN}`);
  const assets = page.getByRole("complementary", { name: "Assets" });
  await expect(assets.getByRole("combobox", { name: "Branch" })).toHaveValue("main");
  await expect(assets.locator("summary").first()).toContainText("main");
  const panel = await assets.boundingBox();
  const editor = await page.getByRole("textbox", { name: "SQL" }).boundingBox();
  expect(panel && editor && panel.x + panel.width <= editor.x).toBe(true);
});

test("Run with nothing written says so", async ({ page }) => {
  await page.goto(`/#token=${TOKEN}`);
  await page.getByRole("button", { name: "Run" }).click();
  await expect(page.getByRole("region", { name: "Results" })).toContainText("nothing to run");
});
