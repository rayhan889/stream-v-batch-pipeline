import { readdir, readFile } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_DATA_DIR = resolve(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "data",
);

const findNdjsonFiles = async (dir) => {
  const entries = await readdir(dir, { withFileTypes: true });
  const nested = await Promise.all(
    entries.map((entry) => {
      const path = join(dir, entry.name);
      if (entry.isDirectory()) return findNdjsonFiles(path);
      return entry.name.endsWith(".ndjson") ? [path] : [];
    }),
  );
  return nested.flat().sort();
};

const readRecords = async (file) => {
  const content = await readFile(file, "utf8");
  return content
    .split("\n")
    .map((text, index) => ({ text: text.trim(), line: index + 1 }))
    .filter(({ text }) => text !== "")
    .map(({ text, line }) => {
      try {
        return { file, line, id: String(JSON.parse(text).id) };
      } catch (err) {
        throw new Error(`${file}:${line} invalid JSON (${err.message})`);
      }
    });
};

const groupById = (records) =>
  records.reduce((acc, { id, file, line }) => {
    acc.set(id, [...(acc.get(id) ?? []), { file, line }]);
    return acc;
  }, new Map());

const main = async () => {
  const dataDir = resolve(process.argv[2] ?? DEFAULT_DATA_DIR);
  const files = await findNdjsonFiles(dataDir);

  if (files.length === 0) {
    console.error(`No .ndjson files found under ${dataDir}`);
    process.exit(1);
  }

  const records = (await Promise.all(files.map(readRecords))).flat();
  const duplicates = [...groupById(records)].filter(
    ([, locations]) => locations.length > 1,
  );

  if (duplicates.length > 0) {
    console.error(`Found ${duplicates.length} duplicated id(s):`);
    duplicates.forEach(([id, locations]) => {
      const where = locations
        .map(({ file, line }) => `${relative(dataDir, file)}:${line}`)
        .join(", ");
      console.error(`  ${id} -> ${where}`);
    });
    process.exit(1);
  }

  console.log(
    `OK: ${records.length} records across ${files.length} file(s), all ids unique.`,
  );
};

main().catch((err) => {
  console.error(err.message);
  process.exit(1);
});
