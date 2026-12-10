/**
 * Transport tests for Twelve — Node stdlib only (node:test).
 *
 * Covers: Discord MESSAGE_CREATE -> canonical mapping, canonical ->
 * Discord send payload, Discord send/reply/openDm over a mock fetch,
 * the memory transport round-trip, Telegram/LINE/WeChat sample
 * mappings, stub not-implemented errors, and — when the core
 * transport registry (src/core/transport.mjs) exists — registry
 * create/list. The registry is built by a parallel workstream; if
 * its file does not exist yet, the registry checks are SKIPPED
 * (printed, not failed) and the factories are tested directly.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { access } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  createDiscordTransport,
  mapDiscordMessageToCanonical,
  mapCanonicalToDiscordSend,
  buildReplyPayload,
} from "../src/transports/discord/adapter.mjs";
import {
  createTelegramTransport,
  mapTelegramMessageToCanonical,
} from "../src/transports/telegram/adapter.mjs";
import {
  decideEnqueue as decideEnqueueCore,
  isGreetingOnly,
} from "../src/core/settings.mjs";
import {
  createLineTransport,
  mapLineEventToCanonical,
} from "../src/transports/line/adapter.mjs";
import {
  createWechatTransport,
  mapWechatMessageToCanonical,
} from "../src/transports/wechat/adapter.mjs";
import { createMemoryTransport } from "../src/transports/memory/adapter.mjs";

const BOT_ID = "1577877116727590912"; // Twelve (string snowflake, never Number())

function guildMessage(overrides = {}) {
  return {
    id: "1577907410948071536",
    channel_id: "1354053893012848694",
    guild_id: "1354053893012848691",
    author: {
      id: "607091249920475157",
      username: "jokernov",
      global_name: "Joker",
    },
    content: "hello Twelve",
    mentions: [],
    referenced_message: null,
    attachments: [],
    timestamp: "2026-12-03T05:00:00.000Z",
    ...overrides,
  };
}

// ---------------------------------------------------------------- Discord mapping

test("discord: guild message -> canonical", () => {
  const c = mapDiscordMessageToCanonical(guildMessage(), BOT_ID);
  assert.equal(c.platform, "discord");
  assert.equal(c.platform_message_id, "1577907410948071536");
  assert.equal(typeof c.platform_message_id, "string");
  assert.equal(c.channel_id, "1354053893012848694");
  assert.equal(c.server_id, "1354053893012848691");
  assert.equal(c.is_dm, false);
  assert.equal(c.sender_id, "607091249920475157");
  assert.equal(typeof c.sender_id, "string");
  assert.equal(c.sender_name, "jokernov");
  assert.equal(c.sender_display_name, "Joker");
  assert.equal(c.text, "hello Twelve");
  assert.equal(c.mentioned, false);
  assert.equal(c.reply_to, null);
  assert.deepEqual(c.attachments, []);
  assert.equal(c.timestamp, "2026-12-03T05:00:00.000Z");
});

test("discord: DM message (guild_id null) -> canonical is_dm", () => {
  const c = mapDiscordMessageToCanonical(
    guildMessage({ guild_id: null, channel_id: "1577875344449605793" }),
    BOT_ID,
  );
  assert.equal(c.is_dm, true);
  assert.equal(c.server_id, null);
  assert.equal(c.channel_id, "1577875344449605793");
});

test("discord: mentioned via <@botId> and <@!botId>", () => {
  const plain = mapDiscordMessageToCanonical(
    guildMessage({ content: `hey <@${BOT_ID}> seen?` }),
    BOT_ID,
  );
  assert.equal(plain.mentioned, true);
  const nick = mapDiscordMessageToCanonical(
    guildMessage({ content: `hey <@!${BOT_ID}> seen?` }),
    BOT_ID,
  );
  assert.equal(nick.mentioned, true);
  const other = mapDiscordMessageToCanonical(
    guildMessage({ content: "hey <@123> seen?" }),
    BOT_ID,
  );
  assert.equal(other.mentioned, false);
});

test("discord: mentioned via reply to a bot message", () => {
  const c = mapDiscordMessageToCanonical(
    guildMessage({
      content: "saw it?",
      referenced_message: {
        id: "1577885684600143995",
        author: { id: BOT_ID, username: "Twelve" },
        content: "嗨，我是 Twelve",
      },
    }),
    BOT_ID,
  );
  assert.equal(c.mentioned, true);
  assert.deepEqual(c.reply_to, {
    message_id: "1577885684600143995",
    sender_id: BOT_ID,
    sender_name: "Twelve",
    text: "嗨，我是 Twelve",
  });
});

test("discord: a bot author's @ does not count as mentioned (item 2)", () => {
  const botPing = mapDiscordMessageToCanonical(
    guildMessage({
      author: { id: "1577952098929348719", username: "Ruler", bot: true },
      content: `hey <@${BOT_ID}> seen?`,
    }),
    BOT_ID,
  );
  assert.equal(botPing.mentioned, false);
  assert.equal(botPing.sender_is_bot, true);
  const botReply = mapDiscordMessageToCanonical(
    guildMessage({
      author: { id: "1577952098929348719", username: "Ruler", bot: true },
      content: "saw it?",
      referenced_message: {
        id: "1577885684600143995",
        author: { id: BOT_ID, username: "Twelve" },
        content: "嗨，我是 Twelve",
      },
    }),
    BOT_ID,
  );
  assert.equal(botReply.mentioned, false);
  assert.equal(botReply.sender_is_bot, true);
  // A human author pinging the bot still counts, and is not a bot.
  const human = mapDiscordMessageToCanonical(
    guildMessage({ content: `hey <@${BOT_ID}> seen?` }),
    BOT_ID,
  );
  assert.equal(human.mentioned, true);
  assert.equal(human.sender_is_bot, false);
});

test("discord: explicit mentions are carried (mentioned_user_ids, @everyone)", () => {
  const OTHER_BOT = "1466464950602957036"; // Zero
  // @ another bot only: mentioned_user_ids lists them, mentioned stays false.
  const other = mapDiscordMessageToCanonical(
    guildMessage({
      content: `hey <@${OTHER_BOT}> what do you think?`,
      mentions: [{ id: OTHER_BOT, username: "Zero", bot: true }],
    }),
    BOT_ID,
  );
  assert.deepEqual(other.mentioned_user_ids, [OTHER_BOT]);
  assert.equal(other.mention_everyone, false);
  assert.equal(other.mentioned, false);
  // @ self + @ another bot: both ids carried, mentioned true.
  const both = mapDiscordMessageToCanonical(
    guildMessage({
      content: `hey <@${BOT_ID}> and <@${OTHER_BOT}>`,
      mentions: [
        { id: BOT_ID, username: "Twelve", bot: true },
        { id: OTHER_BOT, username: "Zero", bot: true },
      ],
    }),
    BOT_ID,
  );
  assert.deepEqual(both.mentioned_user_ids, [BOT_ID, OTHER_BOT]);
  assert.equal(both.mentioned, true);
  // @everyone counts as addressed to us, and is flagged.
  const everyone = mapDiscordMessageToCanonical(
    guildMessage({ content: "@everyone discuss this", mention_everyone: true }),
    BOT_ID,
  );
  assert.equal(everyone.mention_everyone, true);
  assert.equal(everyone.mentioned, true);
  // Literal <@id> in text with an empty mentions array is still captured.
  const literal = mapDiscordMessageToCanonical(
    guildMessage({ content: `hey <@!${OTHER_BOT}> seen?`, mentions: [] }),
    BOT_ID,
  );
  assert.deepEqual(literal.mentioned_user_ids, [OTHER_BOT]);
});

test("discord: attachment mapping", () => {
  const c = mapDiscordMessageToCanonical(
    guildMessage({
      attachments: [
        {
          id: "111",
          filename: "cat.png",
          content_type: "image/png",
          size: 1234,
          url: "https://cdn.discordapp.com/attachments/111/cat.png",
        },
      ],
    }),
    BOT_ID,
  );
  assert.deepEqual(c.attachments, [
    {
      id: "111",
      filename: "cat.png",
      content_type: "image/png",
      size: 1234,
      url: "https://cdn.discordapp.com/attachments/111/cat.png",
      local_path: null,
      downloaded: false,
    },
  ]);
});

// ------------------------------------------- decideEnqueueCore: when-addressed mode
// (The when-addressed coverage that the old legacy decideEnqueue
// tests provided, rewritten against the live gate in
// src/core/settings.mjs. The legacy copy in
// src/transports/discord/gateway.mjs is frozen and unexported.)

test("decideEnqueueCore: when-addressed mode — bot rejected, human @ enqueues, unaddressed human dropped", () => {
  const whenAddressed = {
    who: { replies: "when-addressed", dms_from: "shared-servers" },
  };
  const OWNER = "607091249920475157";
  const OTHER_BOT = "1577952098929348719"; // Ruler
  // A bot sender never enqueues, even when it @s this bot.
  assert.equal(
    decideEnqueueCore(
      {
        sender_id: OTHER_BOT,
        sender_is_bot: true,
        is_dm: false,
        mentioned_bot: true,
        text: `hey <@${BOT_ID}> seen?`,
      },
      whenAddressed,
      OWNER,
      false,
      BOT_ID,
    ),
    false,
  );
  // A human @ this bot with substantive content enqueues.
  assert.equal(
    decideEnqueueCore(
      {
        sender_id: OWNER,
        is_dm: false,
        mentioned_bot: true,
        mentioned_user_ids: [BOT_ID],
        text: `hey <@${BOT_ID}> seen?`,
      },
      whenAddressed,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // A human not addressing the bot does not enqueue.
  assert.equal(
    decideEnqueueCore(
      { sender_id: OWNER, is_dm: false, mentioned_bot: false, text: "just chatting" },
      whenAddressed,
      OWNER,
      false,
      BOT_ID,
    ),
    false,
  );
});

test("decideEnqueue (core/settings.mjs, server path): bot record never enqueues", () => {
  const resolved = {
    who: { replies: "conversational", dms_from: "shared-servers" },
  };
  // Canonical flag, raw author form, and a bot DM all rejected.
  assert.equal(
    decideEnqueueCore(
      { sender_id: "1577952098929348719", sender_is_bot: true, is_dm: false, mentioned_bot: true },
      resolved,
      "607091249920475157",
      false,
    ),
    false,
  );
  assert.equal(
    decideEnqueueCore(
      {
        author: { id: "1577952098929348719", bot: true },
        sender_id: "1577952098929348719",
        is_dm: false,
      },
      resolved,
      "607091249920475157",
      false,
    ),
    false,
  );
  assert.equal(
    decideEnqueueCore(
      { sender_id: "1577952098929348719", sender_is_bot: true, is_dm: true },
      resolved,
      "607091249920475157",
      false,
    ),
    false,
  );
  // A human guild message still enqueues.
  assert.equal(
    decideEnqueueCore(
      { sender_id: "607091249920475157", is_dm: false, mentioned_bot: false },
      resolved,
      "607091249920475157",
      false,
    ),
    true,
  );
});

test("decideEnqueueCore: addressing filters — @ another bot / reply to someone else (record 59)", () => {
  const resolved = {
    who: { replies: "conversational", dms_from: "shared-servers" },
  };
  const OWNER = "607091249920475157";
  const ZERO = "1466464950602957036";
  const base = {
    sender_id: OWNER,
    is_dm: false,
    mentioned_bot: false,
  };
  // Human @s another bot only -> filtered, even in conversational mode.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `hey <@${ZERO}> what do you think?`, mentioned_user_ids: [ZERO] },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    false,
  );
  // Human @s this bot -> enqueues.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `hey <@${BOT_ID}> seen?`, mentioned_user_ids: [BOT_ID], mentioned_bot: true },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // Human @s this bot and another bot -> enqueues (addressed to us too).
  assert.equal(
    decideEnqueueCore(
      { ...base, mentioned_user_ids: [BOT_ID, ZERO], mentioned_bot: true },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // @everyone -> enqueues.
  assert.equal(
    decideEnqueueCore(
      { ...base, mention_everyone: true, mentioned_bot: true },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // Human replies to another bot's / someone else's message -> filtered.
  assert.equal(
    decideEnqueueCore(
      {
        ...base,
        reply_to: { message_id: "1577885684600143995", sender_id: ZERO, sender_name: "Zero", text: "hi" },
      },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    false,
  );
  // Human replies to this bot's message -> enqueues.
  assert.equal(
    decideEnqueueCore(
      {
        ...base,
        reply_to: { message_id: "1577885684600143995", sender_id: BOT_ID, sender_name: "Twelve", text: "hi" },
        mentioned_bot: true,
      },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // Reply to someone else but @ this bot as well -> enqueues.
  // (Substantive text: a bare "hey <@bot>" would be short-circuited
  // by the item-3 greeting filter before addressing is consulted.)
  assert.equal(
    decideEnqueueCore(
      {
        ...base,
        text: `hey <@${BOT_ID}> look at this`,
        mentioned_user_ids: [BOT_ID],
        mentioned_bot: true,
        reply_to: { message_id: "1577885684600143995", sender_id: ZERO, sender_name: "Zero", text: "hi" },
      },
      resolved,
      OWNER,
      false,
      BOT_ID,
    ),
    true,
  );
  // Plain message, no @ and no reply -> untouched (conversational).
  assert.equal(decideEnqueueCore({ ...base }, resolved, OWNER, false, BOT_ID), true);
  // DM reply to your own message -> exempt, enqueues.
  assert.equal(
    decideEnqueueCore(
      {
        sender_id: OWNER,
        is_dm: true,
        reply_to: { message_id: "1577885684600143995", sender_id: OWNER, sender_name: "jokernov", text: "hi" },
      },
      resolved,
      OWNER,
      true,
      BOT_ID,
    ),
    true,
  );
  // Unknown bot identity -> filters fail open (old behaviour).
  assert.equal(
    decideEnqueueCore(
      { ...base, mentioned_user_ids: [ZERO] },
      resolved,
      OWNER,
      false,
    ),
    true,
  );
  assert.equal(
    decideEnqueueCore(
      {
        ...base,
        reply_to: { message_id: "1577885684600143995", sender_id: ZERO, sender_name: "Zero", text: "hi" },
      },
      resolved,
      OWNER,
      false,
    ),
    true,
  );
});

test("isGreetingOnly: pure greetings / acks across languages", () => {
  const yes = [
    "你好", "您好", "早安", "午安", "晚安", "嗨", "哈囉",
    "收到", "收到，謝謝", "好的", "好喔", "謝謝", "謝謝你", "辛苦了",
    "了解", "沒問題", "嗯嗯", "掰掰",
    "hello", "hi", "hey", "good morning", "good night",
    "thank you", "thanks", "ok", "okay", "got it", "noted",
    "see you", "bye", "hello everyone", "hi there",
    "こんにちは", "おはようございます", "ありがとうございます", "お疲れ様です",
    "안녕하세요", "감사합니다",
    "👍", "👋🙏", "！！！", "...", "",
    "<@1577877116727590912>", // a bare ping carries no content
    "<@1577877116727590912> 你好",
    "hello <@1577877116727590912>",
    "@everyone 早安",
    "<:wave:123456789> hi",
  ];
  for (const t of yes) {
    assert.equal(isGreetingOnly(t), true, `expected greeting-only: ${JSON.stringify(t)}`);
  }
});

test("isGreetingOnly: anything substantive is NOT greeting-only", () => {
  const no = [
    "你好，請問今天幾點開會？", // greeting + question
    "早安，這是今天的報告", // greeting + content
    "你好嗎", // a question, not a bare greeting
    "收到，我晚點處理", // ack + commitment
    "謝謝你的報告", // thanks + object
    "hello, can you check the build?", // greeting + request
    "hello world", // classic first program — has a non-greeting word
    "hi, the deploy failed again",
    "ok computer",
    "good luck with the release",
    "yes", "no", // bare answers can be real answers — never short-circuited
    "請幫我看一下這個",
    "https://example.com/report", // a bare link is content
    "今天天氣如何？",
  ];
  for (const t of no) {
    assert.equal(isGreetingOnly(t), false, `expected substantive: ${JSON.stringify(t)}`);
  }
  assert.equal(isGreetingOnly(undefined), false);
  assert.equal(isGreetingOnly(null), false);
  assert.equal(isGreetingOnly(42), false);
});

test("decideEnqueueCore: greeting short-circuit (item 3, context-aware — issue #5)", () => {
  const conversational = { who: { replies: "conversational", dms_from: "shared-servers" } };
  const whenAddressed = { who: { replies: "when-addressed", dms_from: "shared-servers" } };
  const OWNER = "607091249920475157";
  const base = { sender_id: OWNER, is_dm: false, mentioned_bot: false };
  // Pure UNADDRESSED greetings never enqueue, in any mode.
  assert.equal(decideEnqueueCore({ ...base, text: "早安" }, conversational, OWNER, false, BOT_ID), false);
  assert.equal(decideEnqueueCore({ ...base, text: "收到，謝謝" }, conversational, OWNER, false, BOT_ID), false);
  // …but an ADDRESSED pure greeting does enqueue: a bare @agent
  // greeting is a roll call, not chatter to drop.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `<@${BOT_ID}> 你好`, mentioned_bot: true, mentioned_user_ids: [BOT_ID] },
      whenAddressed, OWNER, false, BOT_ID,
    ),
    true,
    "an addressed pure greeting enqueues (issue #5)",
  );
  // …and in DMs a greeting/confirmation from a permitted sender
  // enqueues too — a DM is addressed by definition.
  assert.equal(
    decideEnqueueCore({ sender_id: OWNER, is_dm: true, text: "嗨" }, conversational, OWNER, true, BOT_ID),
    true,
  );
  // Greeting + substance enqueues.
  assert.equal(
    decideEnqueueCore({ ...base, text: "早安，今天的報告在這裡" }, conversational, OWNER, false, BOT_ID),
    true,
  );
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `<@${BOT_ID}> 你好，請問部署好了嗎`, mentioned_bot: true, mentioned_user_ids: [BOT_ID] },
      whenAddressed, OWNER, false, BOT_ID,
    ),
    true,
  );
  // A greeting WITH an attachment carries content -> enqueues.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: "你好", attachments: [{ id: "1", filename: "a.png" }] },
      conversational, OWNER, false, BOT_ID,
    ),
    true,
  );
  // Non-greeting short replies are untouched.
  assert.equal(decideEnqueueCore({ ...base, text: "yes" }, conversational, OWNER, false, BOT_ID), true);
});

test("decideEnqueueCore: greeting suppression precedence (issue #5)", () => {
  const conversational = { who: { replies: "conversational", dms_from: "shared-servers" } };
  const whenAddressed = { who: { replies: "when-addressed", dms_from: "shared-servers" } };
  const off = { who: { replies: "off", dms_from: "shared-servers" } };
  const noSuppress = {
    who: { replies: "conversational", dms_from: "shared-servers" },
    greeting: { suppress_unaddressed: false },
  };
  const OWNER = "607091249920475157";
  const OTHER = "1466464950602957036"; // Zero
  const base = { sender_id: OWNER, is_dm: false, mentioned_bot: false };
  const replyToBot = (text) => ({
    ...base,
    text,
    reply_to: { message_id: "1577885684600143995", sender_id: BOT_ID, sender_name: "Twelve", text: "要繼續嗎？" },
  });
  // 1. Owner replies "OK" / "好的" / "沒問題" to a bot question:
  // one record each, in both modes.
  for (const t of ["OK", "好的", "沒問題"]) {
    assert.equal(decideEnqueueCore(replyToBot(t), conversational, OWNER, false, BOT_ID), true, t);
    assert.equal(decideEnqueueCore(replyToBot(t), whenAddressed, OWNER, false, BOT_ID), true, t);
  }
  // 2. DM confirmations follow conversational behaviour, and the
  // DM access restriction is preserved.
  for (const t of ["OK", "好的", "沒問題", "嗨"]) {
    assert.equal(
      decideEnqueueCore({ sender_id: OWNER, is_dm: true, text: t }, conversational, OWNER, true, BOT_ID),
      true, `DM ${t}`,
    );
  }
  assert.equal(
    decideEnqueueCore({ sender_id: "999888777666555444", is_dm: true, text: "OK" }, conversational, OWNER, false, BOT_ID),
    false,
    "unauthorised DM sender still dropped",
  );
  // 3. Bare @agent and @everyone roll calls are retained.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `<@${BOT_ID}>`, mentioned_bot: true, mentioned_user_ids: [BOT_ID] },
      whenAddressed, OWNER, false, BOT_ID,
    ),
    true,
    "bare @agent roll call",
  );
  assert.equal(
    decideEnqueueCore(
      { ...base, text: "@everyone", mention_everyone: true, mentioned_bot: true },
      whenAddressed, OWNER, false, BOT_ID,
    ),
    true,
    "bare @everyone roll call",
  );
  // 4. Unaddressed greeting-only chatter can still be suppressed,
  // and the suppression is optional per place.
  assert.equal(decideEnqueueCore({ ...base, text: "早安" }, conversational, OWNER, false, BOT_ID), false);
  assert.equal(decideEnqueueCore({ ...base, text: "早安" }, noSuppress, OWNER, false, BOT_ID), true);
  // 5. Bot greetings remain blocked; settings off still drops
  // everything, including confirmations.
  assert.equal(
    decideEnqueueCore({ sender_id: OTHER, sender_is_bot: true, is_dm: false, text: "早安" }, conversational, OWNER, false, BOT_ID),
    false,
    "bot greeting blocked",
  );
  assert.equal(decideEnqueueCore(replyToBot("OK"), off, OWNER, false, BOT_ID), false, "off drops confirmations");
  assert.equal(
    decideEnqueueCore({ sender_id: OWNER, is_dm: true, text: "OK" }, off, OWNER, true, BOT_ID),
    false,
    "off drops DM confirmations",
  );
  // 6. Addressing still wins over a greeting: @ another bot, or a
  // reply to someone else, with greeting text is dropped.
  assert.equal(
    decideEnqueueCore(
      { ...base, text: `<@${OTHER}> 早安`, mentioned_user_ids: [OTHER] },
      conversational, OWNER, false, BOT_ID,
    ),
    false,
    "@ another bot greeting dropped by addressing",
  );
  assert.equal(
    decideEnqueueCore(
      { ...base, text: "OK", reply_to: { message_id: "1", sender_id: OTHER, sender_name: "Zero", text: "hi" } },
      conversational, OWNER, false, BOT_ID,
    ),
    false,
    "reply to someone else dropped by addressing",
  );
});

// ------------------------------------------------------- Discord send payload

test("discord: canonical -> send payload shape", () => {
  const canonical = mapDiscordMessageToCanonical(guildMessage(), BOT_ID);
  const payload = mapCanonicalToDiscordSend(canonical, "got it");
  assert.deepEqual(payload, {
    channel_id: "1354053893012848694",
    content: "got it",
    message_reference: { message_id: "1577907410948071536" },
  });
  // buildReplyPayload without a reply target sends a plain message.
  const plain = buildReplyPayload(canonical, "hi", {
    reply_to_message_id: null,
  });
  assert.equal(plain.message_reference, null);
  assert.equal(plain.channel_id, "1354053893012848694");
});

// ------------------------------------------------------------ Discord transport

function mockFetchFactory() {
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    calls.push({ url, init });
    if (url.endsWith("/users/@me")) {
      return {
        ok: true,
        status: 200,
        json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }),
        text: async () => "",
      };
    }
    if (url.endsWith("/users/@me/channels")) {
      return {
        ok: true,
        status: 200,
        json: async () => ({ id: "999000111222333444" }),
        text: async () => "",
      };
    }
    return {
      ok: true,
      status: 200,
      json: async () => ({ id: "555000111222333444" }),
      text: async () => "",
    };
  };
  return { fetchImpl, calls };
}

test("discord: connect verifies identity, send/reply/openDm use REST", async () => {
  const { fetchImpl, calls } = mockFetchFactory();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    // REST-only here: the Gateway WebSocket ingress is covered by
    // tests/test-ingress.mjs against a local mock gateway.
    ingress: false,
  });
  assert.equal(t.platform, "discord");
  assert.equal(t.isConnected(), false);
  await t.connect();
  assert.equal(t.isConnected(), true);
  assert.equal(t.isGatewayConnected(), false);
  assert.equal(calls[0].url, "https://discord.com/api/v10/users/@me");
  assert.equal(calls[0].init.headers.Authorization, "Bot fake-token");

  const id = await t.send({ channel_id: "1354053893012848694" }, "hello");
  assert.equal(id, "555000111222333444");
  const sendCall = calls.at(-1);
  assert.equal(
    sendCall.url,
    "https://discord.com/api/v10/channels/1354053893012848694/messages",
  );
  assert.deepEqual(JSON.parse(sendCall.init.body), { content: "hello" });

  const canonical = mapDiscordMessageToCanonical(guildMessage(), BOT_ID);
  await t.reply(canonical, "replying");
  assert.deepEqual(JSON.parse(calls.at(-1).init.body), {
    content: "replying",
    message_reference: { message_id: "1577907410948071536" },
  });

  const dm = await t.openDm("607091249920475157");
  assert.equal(dm, "999000111222333444");
  assert.equal(typeof dm, "string");
  assert.deepEqual(JSON.parse(calls.at(-1).init.body), {
    recipient_id: "607091249920475157",
  });

  t.disconnect();
  assert.equal(t.isConnected(), false);
});

test("discord: send splits text >1900 chars (code-point safe)", async () => {
  const { fetchImpl, calls } = mockFetchFactory();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
  });
  const long = "🐱".repeat(2000) + "x".repeat(2000); // 4000 code points
  await t.send({ channel_id: "1" }, long);
  const bodies = calls.map((c) => JSON.parse(c.init.body).content);
  assert.equal(bodies.length, 3);
  assert.equal([...bodies[0]].length, 1900);
  assert.equal([...bodies[1]].length, 1900);
  assert.equal([...bodies[2]].length, 200);
  assert.equal(bodies.join(""), long);
});

test("discord: sendAll returns every chunk id; send() keeps returning the first", async () => {
  let seq = 0;
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    calls.push({ url, init });
    if (url.endsWith("/users/@me")) {
      return { ok: true, status: 200, json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }), text: async () => "" };
    }
    if (url.endsWith("/gateway/bot")) {
      return { ok: true, status: 200, json: async () => ({ url: "wss://gateway.example" }), text: async () => "" };
    }
    seq += 1;
    return { ok: true, status: 200, json: async () => ({ id: `chunk-id-${seq}` }), text: async () => "" };
  };
  const t = createDiscordTransport({ token: "fake-token", bot_id: BOT_ID, fetch: fetchImpl, ingress: false });
  await t.connect();
  const long = "a".repeat(4000); // 3 chunks: 1900 + 1900 + 200
  const ids = await t.sendAll({ channel_id: "42" }, long);
  assert.deepEqual(ids, ["chunk-id-1", "chunk-id-2", "chunk-id-3"]);
  const first = await t.send({ channel_id: "42" }, long);
  assert.equal(first, "chunk-id-4", "send() still resolves to the first chunk id only");
  const canonical = mapDiscordMessageToCanonical(guildMessage(), BOT_ID);
  const replyIds = await t.replyAll(canonical, "b".repeat(2000)); // 2 chunks
  assert.deepEqual(replyIds, ["chunk-id-7", "chunk-id-8"]);
  const replyFirst = await t.reply(canonical, "short");
  assert.equal(replyFirst, "chunk-id-9");
  // Only the first reply chunk carries the message_reference.
  const replyCalls = calls.filter((c) => c.url.endsWith("/messages"));
  assert.equal(JSON.parse(replyCalls.at(-3).init.body).message_reference.message_id, "1577907410948071536");
  assert.equal(JSON.parse(replyCalls.at(-2).init.body).message_reference, undefined);
  assert.equal(JSON.parse(replyCalls.at(-1).init.body).message_reference.message_id, "1577907410948071536");
  t.disconnect();
});

test("discord: typing posts to the channel typing endpoint", async () => {
  const { fetchImpl, calls } = mockFetchFactory();
  const t = createDiscordTransport({ token: "fake-token", bot_id: BOT_ID, fetch: fetchImpl, ingress: false });
  assert.equal(await t.typing("1354053893012848694"), true);
  const call = calls.at(-1);
  assert.equal(call.url, "https://discord.com/api/v10/channels/1354053893012848694/typing");
  assert.equal(call.init.method, "POST");
  assert.equal(call.init.headers.Authorization, "Bot fake-token");
  assert.match(call.init.headers["User-Agent"], /^DiscordBot \(.+ gateway, 1\.0\)$/);
  await assert.rejects(() => t.typing(""), /channel_id missing/);
  const noToken = createDiscordTransport({ bot_id: BOT_ID, fetch: fetchImpl, ingress: false });
  await assert.rejects(() => noToken.typing("123"), /token missing/);
});

test("discord: 429 rate limit retries once after Retry-After", async () => {
  let messagesCalls = 0;
  const fetchImpl = async (url, init = {}) => {
    if (url.endsWith("/users/@me")) {
      return { ok: true, status: 200, json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }), text: async () => "" };
    }
    if (url.endsWith("/gateway/bot")) {
      return { ok: true, status: 200, json: async () => ({ url: "wss://gateway.example" }), text: async () => "" };
    }
    messagesCalls += 1;
    if (messagesCalls === 1) {
      return {
        ok: false, status: 429,
        headers: { get: (name) => (name.toLowerCase() === "retry-after" ? "0" : null) },
        json: async () => ({}), text: async () => "slow down",
      };
    }
    return { ok: true, status: 200, json: async () => ({ id: "after-429" }), text: async () => "" };
  };
  const t = createDiscordTransport({ token: "fake-token", bot_id: BOT_ID, fetch: fetchImpl, ingress: false });
  await t.connect();
  const ids = await t.sendAll({ channel_id: "42" }, "hello");
  assert.deepEqual(ids, ["after-429"]);
  assert.equal(messagesCalls, 2, "one 429 + one retry");
  t.disconnect();
});

test("discord: sendAll attaches sentIds when a later chunk fails", async () => {
  let seq = 0;
  const fetchImpl = async (url, init = {}) => {
    if (url.endsWith("/users/@me")) {
      return { ok: true, status: 200, json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }), text: async () => "" };
    }
    if (url.endsWith("/gateway/bot")) {
      return { ok: true, status: 200, json: async () => ({ url: "wss://gateway.example" }), text: async () => "" };
    }
    seq += 1;
    if (seq === 2) {
      return { ok: false, status: 500, json: async () => ({}), text: async () => "boom" };
    }
    return { ok: true, status: 200, json: async () => ({ id: `chunk-id-${seq}` }), text: async () => "" };
  };
  const t = createDiscordTransport({ token: "fake-token", bot_id: BOT_ID, fetch: fetchImpl, ingress: false });
  await t.connect();
  const long = "a".repeat(4000); // 3 chunks; chunk 2 fails
  let caught = null;
  try {
    await t.sendAll({ channel_id: "42" }, long);
  } catch (err) {
    caught = err;
  }
  assert.ok(caught, "sendAll rejects when a chunk fails");
  assert.deepEqual(caught.sentIds, ["chunk-id-1"], "ids that already landed ride on the error");
  t.disconnect();
});

test("memory: sendAll / replyAll / typing parity", async () => {
  const t = createMemoryTransport({});
  await t.connect();
  assert.deepEqual(await t.sendAll({ channel_id: "c1" }, "hello"), ["memory-1"]);
  const msg = { channel_id: "c1", platform_message_id: "m-1" };
  assert.deepEqual(await t.replyAll(msg, "hi back"), ["memory-2"]);
  assert.equal(await t.typing("c1"), true);
  assert.equal(t.typingLog.length, 1);
  assert.equal(t.typingLog[0].channel_id, "c1");
  t.disconnect();
});

test("discord: connect throws without a token", async () => {
  const t = createDiscordTransport({ bot_id: BOT_ID });
  await assert.rejects(() => t.connect(), /token missing/);
});

test("discord: deliverCanonical calls the onMessage handler", () => {
  const t = createDiscordTransport({ token: "x", bot_id: BOT_ID });
  const seen = [];
  t.onMessage((msg) => seen.push(msg));
  const canonical = mapDiscordMessageToCanonical(guildMessage(), BOT_ID);
  t.deliverCanonical(canonical);
  assert.deepEqual(seen, [canonical]);
});

// ------------------------------------------------------------------- Registry

test("registry: create/list when src/core/transport.mjs exists, else SKIP", async (t) => {
  const registryPath = path.join(
    path.dirname(fileURLToPath(import.meta.url)),
    "..",
    "src",
    "core",
    "transport.mjs",
  );
  let exists = true;
  try {
    await access(registryPath);
  } catch {
    exists = false;
  }
  if (!exists) {
    console.log(
      "SKIP registry checks: src/core/transport.mjs does not exist yet (parallel workstream); factories tested directly",
    );
    t.skip("registry not present yet");
    return;
  }
  const registry = await import("../src/core/transport.mjs");
  assert.equal(typeof registry.createTransport, "function");
  assert.equal(typeof registry.listTransports, "function");
  const platforms = registry.listTransports();
  for (const p of ["discord", "telegram", "line", "wechat", "memory"]) {
    assert.ok(
      platforms.includes(p),
      `registry should list ${p}, got ${platforms}`,
    );
  }
  const mem = registry.createTransport("memory", {});
  assert.equal(mem.platform, "memory");
  const disc = registry.createTransport("discord", {
    token: "fake-token",
    fetch: mockFetchFactory().fetchImpl,
  });
  assert.equal(disc.platform, "discord");
});

// ------------------------------------------------------------- Memory transport

test("memory: round-trip (connect, inject, send, reply, openDm)", async () => {
  const t = createMemoryTransport();
  assert.equal(t.platform, "memory");
  assert.equal(t.isConnected(), false);
  await t.connect();
  assert.equal(t.isConnected(), true);

  const seen = [];
  t.onMessage((msg) => seen.push(msg));
  const canonical = {
    platform: "memory",
    platform_message_id: "m1",
    channel_id: "chan-1",
    server_id: null,
    is_dm: true,
    sender_id: "u1",
    sender_name: "tester",
    sender_display_name: null,
    text: "ping",
    mentioned: true,
    reply_to: null,
    attachments: [],
    timestamp: null,
  };
  assert.equal(t.injectMessage(canonical), canonical);
  assert.deepEqual(seen, [canonical]);

  const id = await t.send({ channel_id: "chan-1" }, "pong");
  assert.equal(typeof id, "string");
  assert.equal(t.outbox.length, 1);
  assert.equal(t.outbox[0].text, "pong");
  assert.deepEqual(t.outbox[0].destination, { channel_id: "chan-1" });

  await t.reply(canonical, "reply-pong");
  assert.equal(t.outbox.length, 2);
  assert.deepEqual(t.outbox[1].destination, { channel_id: "chan-1" });
  assert.equal(t.outbox[1].opts.reply_to_message_id, "m1");

  assert.equal(await t.openDm("u9"), "dm:u9");

  t.clearOutbox();
  assert.equal(t.outbox.length, 0);
  t.disconnect();
  assert.equal(t.isConnected(), false);
});

// ------------------------------------------------- Telegram / LINE / WeChat

test("telegram: sample message -> canonical", () => {
  const c = mapTelegramMessageToCanonical(
    {
      message_id: 42,
      chat: { id: -100123, type: "supergroup", title: "group" },
      from: { id: 777, username: "jokernov", first_name: "Chieh" },
      text: "hi @TwelveBot",
      date: 1764762000,
      reply_to_message: null,
    },
    "TwelveBot",
  );
  assert.equal(c.platform, "telegram");
  assert.equal(c.platform_message_id, "42");
  assert.equal(c.channel_id, "-100123");
  assert.equal(c.server_id, "-100123");
  assert.equal(c.is_dm, false);
  assert.equal(c.sender_id, "777");
  assert.equal(c.sender_name, "jokernov");
  assert.equal(c.mentioned, true);
  assert.equal(c.timestamp, new Date(1764762000 * 1000).toISOString());

  const dm = mapTelegramMessageToCanonical(
    {
      message_id: 43,
      chat: { id: 777, type: "private" },
      from: { id: 777, username: "jokernov", first_name: "Chieh" },
      text: "hello",
      date: 1764762000,
    },
    "TwelveBot",
  );
  assert.equal(dm.is_dm, true);
  assert.equal(dm.server_id, null);
  assert.equal(dm.mentioned, false);
});

test("line: sample event -> canonical", () => {
  const c = mapLineEventToCanonical({
    type: "message",
    replyToken: "reply-token",
    source: { type: "group", userId: "U123", groupId: "G456" },
    message: { type: "text", id: "msg-1", text: "hello @bot" },
    timestamp: 1764762000000,
  });
  assert.equal(c.platform, "line");
  assert.equal(c.platform_message_id, "msg-1");
  assert.equal(c.channel_id, "G456");
  assert.equal(c.server_id, "G456");
  assert.equal(c.is_dm, false);
  assert.equal(c.sender_id, "U123");
  assert.equal(c.text, "hello @bot");
  assert.equal(c.mentioned, true);

  const dm = mapLineEventToCanonical({
    type: "message",
    replyToken: "rt",
    source: { type: "user", userId: "U123" },
    message: { type: "text", id: "msg-2", text: "hi" },
    timestamp: 1764762000000,
  });
  assert.equal(dm.is_dm, true);
  assert.equal(dm.server_id, null);
  assert.equal(dm.channel_id, "U123");
  assert.equal(dm.mentioned, true); // 1:1 chat counts as mentioned
});

test("wechat: sample message -> canonical", () => {
  const c = mapWechatMessageToCanonical({
    MsgType: "text",
    FromUserName: "openid-abc",
    ToUserName: "official-account",
    Content: "你好",
    CreateTime: 1764762000,
    MsgId: 987654321,
  });
  assert.equal(c.platform, "wechat");
  assert.equal(c.platform_message_id, "987654321");
  assert.equal(c.channel_id, "openid-abc");
  assert.equal(c.server_id, null);
  assert.equal(c.is_dm, true);
  assert.equal(c.sender_id, "openid-abc");
  assert.equal(c.text, "你好");
  assert.equal(c.mentioned, true);
  assert.equal(c.timestamp, new Date(1764762000 * 1000).toISOString());
});

test("stubs: telegram/line/wechat throw not-implemented on connect/send", async () => {
  for (const create of [
    createTelegramTransport,
    createLineTransport,
    createWechatTransport,
  ]) {
    const t = create({});
    assert.equal(t.isConnected(), false);
    await assert.rejects(() => t.connect(), /not implemented/i);
    await assert.rejects(() => t.send({ channel_id: "1" }, "hi"), /not implemented/i);
    await assert.rejects(
      () => t.reply({ channel_id: "1", platform_message_id: "1" }, "hi"),
      /not implemented/i,
    );
    await assert.rejects(() => t.openDm("u1"), /not implemented/i);
    // onMessage / disconnect still work as stubs.
    let called = false;
    t.onMessage(() => {
      called = true;
    });
    t.disconnect();
    assert.equal(called, false);
  }
});
