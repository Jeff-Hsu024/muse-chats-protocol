// test-settings.mjs — settings.example.json loads and resolves.
//
// Verifies the shipped example matches src/core/settings.mjs
// (DEFAULT_PLACE structure, place syntax): loadSettings() accepts
// it, resolveSettings() resolves defaults / dms / the example
// channel place correctly, and missing/invalid files fail safe to
// the built-in defaults. Run: node tests/test-settings.mjs (from
// the repo root). Scratch temp dirs only, no network.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const s = await import("../src/core/settings.mjs");

const EXAMPLE = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
  "settings.example.json",
);
// Fake-but-valid snowflakes used by the example file as its channel
// place key (the example must stay a loadable file, so its place
// keys are digit ids — just not anyone's real ones).
const GUILD = "100000000000000001";
const CHANNEL = "100000000000000002";

let pass = 0;
let fail = 0;
function check(name, ok, detail = "") {
  if (ok) {
    pass += 1;
    console.log(`PASS ${name}`);
  } else {
    fail += 1;
    console.log(`FAIL ${name} ${detail}`);
  }
}
const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);

// 1. The example file exists and is valid JSON with defaults + dms.
let raw = null;
try {
  raw = JSON.parse(fs.readFileSync(EXAMPLE, "utf-8"));
} catch (err) {
  raw = null;
}
check(
  "1 example file parses, has defaults + dms",
  raw !== null &&
    typeof raw.defaults === "object" &&
    typeof raw.dms === "object",
  raw === null ? "unreadable" : JSON.stringify(Object.keys(raw)),
);

// 2. loadSettings() loads the example, no error.
const loaded = s.loadSettings(EXAMPLE);
check(
  "2 loadSettings(example) loads",
  loaded.loaded === true && loaded.error === null,
  JSON.stringify({ loaded: loaded.loaded, error: loaded.error }),
);

// 3. Example defaults resolve to exactly DEFAULT_PLACE.
check(
  "3 example defaults resolve to DEFAULT_PLACE",
  eq(s.resolveSettings("defaults", loaded), s.DEFAULT_PLACE),
  JSON.stringify(s.resolveSettings("defaults", loaded)),
);

// 4. DMs resolve to the example override (owners) with everything
// else inherited from defaults.
{
  const dms = s.resolveSettings("dms", loaded);
  check(
    "4 dms override applies, rest inherited",
    dms.who.dms_from === "owners" &&
      dms.who.replies === "conversational" &&
      dms.style.length === "normal" &&
      dms.limits.per_day === 200,
    JSON.stringify(dms.who),
  );
}

// 5. The example channel place resolves its override (when-addressed)
// with everything else inherited from defaults.
{
  const ch = s.resolveSettings(`channel:${GUILD}:${CHANNEL}`, loaded);
  check(
    "5 example channel override applies, rest inherited",
    ch.who.replies === "when-addressed" &&
      ch.who.dms_from === "shared-servers" &&
      ch.style.length === "normal",
    JSON.stringify(ch.who),
  );
}

// 6. A place with no entry in the example falls back to defaults.
{
  const srv = s.resolveSettings(`server:${GUILD}`, loaded);
  check(
    "6 unlisted server place falls back to defaults",
    eq(srv, s.DEFAULT_PLACE),
    JSON.stringify(srv),
  );
}

// 7. resolveSettings() also accepts a record-like place descriptor.
{
  const byRecord = s.resolveSettings(
    { is_dm: false, guild_id: GUILD, channel_id: CHANNEL },
    loaded,
  );
  check(
    "7 record descriptor resolves to the channel place",
    byRecord.who.replies === "when-addressed",
    JSON.stringify(byRecord.who),
  );
}

// 8. Unknown places throw instead of silently resolving.
{
  let threw = false;
  try {
    s.resolveSettings("nowhere", loaded);
  } catch {
    threw = true;
  }
  check("8 unknown place throws", threw, "no throw");
}

// 9. Missing file fails safe: loaded:false, defaults intact.
{
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-settings-"));
  const missing = s.loadSettings(path.join(home, "settings.json"));
  check(
    "9 missing file fails safe to defaults",
    missing.loaded === false &&
      missing.error !== null &&
      eq(s.resolveSettings("defaults", missing), s.DEFAULT_PLACE),
    JSON.stringify({ loaded: missing.loaded, error: missing.error }),
  );
}

// 10. An invalid entry in the file is dropped; the rest still apply.
{
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-settings-"));
  const file = path.join(home, "settings.json");
  fs.writeFileSync(
    file,
    JSON.stringify({
      defaults: { who: { replies: "off", dms_from: "nobody" } },
      dms: { who: { dms_from: "anyone" } },
    }),
    "utf-8",
  );
  const bad = s.loadSettings(file);
  const dflt = s.resolveSettings("defaults", bad);
  const dms = s.resolveSettings("dms", bad);
  check(
    "10 invalid entry dropped, valid entries apply",
    bad.loaded === true &&
      dflt.who.replies === "off" &&
      dflt.who.dms_from === "shared-servers" &&
      dms.who.dms_from === "anyone",
    JSON.stringify({ dflt: dflt.who, dms: dms.who }),
  );
}

console.log(`\ntest-settings: ${pass}/10 PASS, ${fail} FAIL`);
process.exit(fail ? 1 : 0);
