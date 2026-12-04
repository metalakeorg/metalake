import { execSync } from "node:child_process";
import { expect, test } from "@playwright/test";
import { TOKEN } from "../playwright.config";

// METALAKE: the command reaching the served lake, set by the e2e job
const lake = process.env.METALAKE;

test("a table's view: its columns, rows, sample and snapshots, and a commit seen without a reload", async ({
  page,
}) => {
  test.skip(!lake, "METALAKE names no lake");
  const name = `cat_${Date.now()}`;
  execSync(
    `${lake} sql "create schema ${name}; create table ${name}.t (k bigint not null, v varchar); insert into ${name}.t values (1, 'a'), (2, 'b')"`,
  );
  await page.goto(`/catalog#token=${TOKEN}`);

  const catalog = page.getByRole("region", { name: "Branch main" });
  await expect(catalog.getByRole("table", { name: "Schemas" })).toContainText(name);

  const assets = page.getByRole("complementary", { name: "Assets" });
  await assets.getByRole("button", { name, exact: true }).click();
  await expect(
    page.getByRole("region", { name: `Schema default.${name}` }).getByRole("table", { name: "Tables" }),
  ).toContainText("t");
  await assets
    .getByRole("list", { name: `default.${name}` })
    .getByRole("button", { name: "t", exact: true })
    .click();
  const table = page.getByRole("region", { name: `Table default.${name}.t` });
  await expect(table.getByRole("table", { name: "Columns" })).toContainText("k");

  await table.getByRole("tab", { name: "Sample data" }).click();
  await expect(table.getByRole("table", { name: "Rows" })).toContainText("b");

  await table.getByRole("tab", { name: "History" }).click();
  const snapshots = table.getByRole("table", { name: "Snapshots" }).locator("tbody tr");
  await expect(snapshots).not.toHaveCount(0);
  const before = await snapshots.count();

  execSync(`${lake} sql "insert into ${name}.t values (3, 'c')"`);
  await expect(snapshots).toHaveCount(before + 1, { timeout: 15_000 });
  await table.getByRole("tab", { name: "Details" }).click();
  await expect(table.getByRole("tabpanel")).toContainText("3");
});
