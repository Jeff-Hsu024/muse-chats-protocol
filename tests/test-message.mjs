// test-message.mjs — canonical Message / Place helpers.
// Run: node tests/test-message.mjs  (from the repo root)
import {
  placeForMessage,
  isDm,
  isMentioned,
  idStr,
  safeIdEqual,
  normalizeMessage,
} from "../src/core/message.mjs";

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

const GUILD = "1354053893012848691";
const CHANNEL = "1354053893012848694";
const DM_CHANNEL = "1577875344449605793";
const SENDER = "607091249920475157";
const BOT_ID = "1577877116727590912";
const BIG = "1577935859003424850"; // > Number.MAX_SAFE_INTEGER

// 1. placeForMessage: guild message.
{
  const p = placeForMessage({
    platform: "discord",
    channel_id: CHANNEL,
    server_id: GUILD,
    is_dm: false,
    text: "hi",
  });
  check(
    "1 placeForMessage guild",
    p.kind === "guild" && p.server_id === GUILD && p.channel_id === CHANNEL,
    JSON.stringify(p),
  );
}

// 2. placeForMessage: channel-only (no server id known).
{
  const p = placeForMessage({ channel_id: CHANNEL, is_dm: false });
  check(
    "2 placeForMessage channel-only",
    p.kind === "channel" && p.server_id === null && p.channel_id === CHANNEL,
    JSON.stringify(p),
  );
}

// 3. placeForMessage: DM.
{
  const p = placeForMessage({ channel_id: DM_CHANNEL, is_dm: true });
  check(
    "3 placeForMessage DM",
    p.kind === "dm" && p.server_id === null && p.channel_id === DM_CHANNEL,
    JSON.stringify(p),
  );
}

// 4. placeForMessage accepts guild_id as the server id.
{
  const p = placeForMessage({ channel_id: CHANNEL, guild_id: GUILD, is_dm: false });
  check(
    "4 placeForMessage guild_id alias",
    p.kind === "guild" && p.server_id === GUILD,
    JSON.stringify(p),
  );
}

// 5. isDm.
check(
  "5 isDm",
  isDm({ is_dm: true }) === true &&
    isDm({ kind: "dm" }) === true &&
    isDm({ is_dm: false, channel_id: CHANNEL }) === false &&
    isDm({}) === false &&
    isDm(null) === false,
);

// 6. Large snowflake stays exact through String(); Number() loses it.
{
  const asString = String(BIG);
  const viaNumber = String(Number(BIG));
  check(
    "6 snowflake exact via String, lost via Number",
    asString === "1577935859003424850" && viaNumber !== BIG,
    `String=${asString} Number->String=${viaNumber}`,
  );
}

// 7. idStr keeps the snowflake exact; throws on null/undefined.
{
  let threwNull = false;
  let threwUndef = false;
  try {
    idStr(null);
  } catch {
    threwNull = true;
  }
  try {
    idStr(undefined);
  } catch {
    threwUndef = true;
  }
  check(
    "7 idStr exact + throws on null/undefined",
    idStr(BIG) === BIG && idStr(42) === "42" && threwNull && threwUndef,
  );
}

// 8. safeIdEqual compares digit strings, never numbers.
check(
  "8 safeIdEqual",
  safeIdEqual(BIG, "1577935859003424850") === true &&
    safeIdEqual(BIG, Number(BIG)) === false && // Number() already lost it
    safeIdEqual("123", "124") === false &&
    safeIdEqual(null, "123") === false &&
    safeIdEqual(undefined, undefined) === false,
);

// 9. normalizeMessage defaults.
{
  const m = normalizeMessage({ channel_id: CHANNEL, text: "hello" });
  check(
    "9 normalizeMessage defaults",
    m.platform === "discord" &&
      m.platform_message_id === null &&
      m.channel_id === CHANNEL &&
      m.server_id === null &&
      m.is_dm === false &&
      m.sender_id === null &&
      m.sender_name === null &&
      m.sender_display_name === null &&
      m.text === "hello" &&
      m.mentioned === false &&
      m.reply_to === null &&
      Array.isArray(m.attachments) &&
      m.attachments.length === 0 &&
      m.timestamp === null,
    JSON.stringify(m),
  );
}

// 10. normalizeMessage keeps ids as strings and maps aliases.
{
  const m = normalizeMessage({
    platform: "discord",
    message_id: BIG,
    guild_id: GUILD,
    sender_id: SENDER,
    mentioned_bot: true,
    reply_to: { message_id: "1577885684600143995", sender_id: BOT_ID, sender_name: "Twelve", text: "hi" },
    attachments: [{ id: "1", filename: "a.png", url: "https://example.invalid/a.png" }],
  });
  check(
    "10 normalizeMessage ids/aliases",
    m.platform_message_id === BIG &&
      m.server_id === GUILD &&
      m.sender_id === SENDER &&
      m.mentioned === true &&
      m.reply_to?.message_id === "1577885684600143995" &&
      m.reply_to?.sender_id === BOT_ID &&
      m.attachments.length === 1 &&
      m.attachments[0].downloaded === false &&
      m.attachments[0].local_path === null,
    JSON.stringify(m),
  );
}

// 11. isMentioned: mentioned / mentioned_bot / literal <@botId> in text.
check(
  "11 isMentioned",
  isMentioned({ mentioned: true }) === true &&
    isMentioned({ mentioned_bot: true }) === true &&
    isMentioned({ text: `hey <@${BOT_ID}> look` }, BOT_ID) === true &&
    isMentioned({ text: `hey <@!${BOT_ID}> look` }, BOT_ID) === true &&
    isMentioned({ text: "hello", mentioned: false }) === false &&
    isMentioned({ text: "hello" }, BOT_ID) === false &&
    isMentioned(null) === false,
);

// 12. placeForMessage on a null/empty message fails safe.
{
  const p = placeForMessage(null);
  check(
    "12 placeForMessage null fails safe",
    p.kind === "channel" && p.server_id === null && p.channel_id === null,
    JSON.stringify(p),
  );
}

// 13. isMentioned / normalizeMessage: a bot sender's @ never counts
// as addressed (item 2), and the bot flag survives normalization.
check(
  "13 bot sender @ does not count as mentioned",
  isMentioned({ mentioned: true, sender_is_bot: true }) === false &&
    isMentioned({ text: `hey <@${BOT_ID}> look`, sender_is_bot: true }, BOT_ID) === false &&
    isMentioned({ text: `hey <@${BOT_ID}> look` }, BOT_ID) === true &&
    normalizeMessage({
      sender_id: SENDER,
      sender_is_bot: true,
      text: "hi",
    }).sender_is_bot === true &&
    normalizeMessage({ sender_id: SENDER, text: "hi" }).sender_is_bot === false,
);

// 14. normalizeMessage carries explicit mentions / @everyone, defaults empty.
{
  const m = normalizeMessage({
    sender_id: SENDER,
    text: "hi",
    mentioned_user_ids: ["1466464950602957036", "1466464950602957036"],
    mention_everyone: true,
  });
  check(
    "14 normalizeMessage carries mentioned_user_ids / mention_everyone",
    Array.isArray(m.mentioned_user_ids) &&
      m.mentioned_user_ids.length === 1 &&
      m.mentioned_user_ids[0] === "1466464950602957036" &&
      m.mention_everyone === true,
    JSON.stringify(m),
  );
  const d = normalizeMessage({ sender_id: SENDER, text: "hi" });
  check(
    "14b normalizeMessage defaults mentions empty",
    Array.isArray(d.mentioned_user_ids) &&
      d.mentioned_user_ids.length === 0 &&
      d.mention_everyone === false,
    JSON.stringify(d),
  );
}

console.log(`\ntest-message: ${pass}/15 PASS, ${fail} FAIL`);
process.exit(fail ? 1 : 0);
