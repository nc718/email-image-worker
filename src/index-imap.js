import { connect } from "cloudflare:sockets";
import { PhotonImage, SamplingFilter, resize } from "@cf-wasm/photon/workerd";

const REQUEST_SUBJECT = "צור תמונה";
const IMAGE_MODELS = [
  "@cf/leonardo/phoenix-1.0",
  "@cf/black-forest-labs/flux-2-klein-4b",
  "@cf/black-forest-labs/flux-1-schnell",
];
const EDIT_IMAGE_MODELS = [
  "@cf/black-forest-labs/flux-2-klein-9b",
  "@cf/black-forest-labs/flux-2-klein-4b",
  "@cf/black-forest-labs/flux-2-dev",
];
const GROQ_TRANSLATION_MODEL = "openai/gpt-oss-120b";
const MAX_PROMPT_LENGTH = 1800;
const MAX_IMAGE_BYTES = 8 * 1024 * 1024;
const MAX_EMAIL_BYTES = 16 * 1024 * 1024;
const MAX_REFERENCE_IMAGES = 4;
const MAX_REFERENCE_DIMENSION = 511;
const MAX_ATTEMPTS = 3;
const LOCK_TTL_SECONDS = 10 * 60;
const STATE_TTL_SECONDS = 30 * 24 * 60 * 60;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/run") {
      return new Response("Not found", { status: 404 });
    }
    if (request.method !== "POST") {
      return new Response("Method not allowed", {
        status: 405,
        headers: { Allow: "POST" },
      });
    }
    if (!env.CRON_JOB_TOKEN) {
      console.error("CRON_JOB_TOKEN is not configured.");
      return new Response("Service unavailable", { status: 503 });
    }
    if (!(await hasValidBearerToken(request, env.CRON_JOB_TOKEN))) {
      return new Response("Unauthorized", {
        status: 401,
        headers: { "WWW-Authenticate": "Bearer" },
      });
    }

    try {
      await processInbox(env);
      return new Response(null, { status: 204 });
    } catch (error) {
      console.error(
        "HTTP-triggered inbox processing failed:",
        error instanceof Error ? error.message : String(error),
        error instanceof Error ? error.stack : "",
      );
      return new Response("Inbox processing failed", { status: 500 });
    }
  },

  async scheduled(_controller, env, ctx) {
    ctx.waitUntil(
      processInbox(env).catch((error) => {
        console.error(
          "Scheduled inbox processing failed:",
          error instanceof Error ? error.message : String(error),
          error instanceof Error ? error.stack : "",
        );
      }),
    );
  },
};

async function hasValidBearerToken(request, expectedToken) {
  const authorization = request.headers.get("Authorization") || "";
  const match = authorization.match(/^Bearer ([^\s]+)$/i);
  if (!match || match[1].length < 32 || match[1].length > 256) return false;

  const encoder = new TextEncoder();
  const [providedDigest, expectedDigest] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(match[1])),
    crypto.subtle.digest("SHA-256", encoder.encode(expectedToken)),
  ]);
  const provided = new Uint8Array(providedDigest);
  const expected = new Uint8Array(expectedDigest);
  let difference = 0;
  for (let index = 0; index < expected.length; index++) {
    difference |= provided[index] ^ expected[index];
  }
  return difference === 0;
}

async function processInbox(env) {
  const startedAt = Date.now();
  console.log("Inbox processing started.");
  validateEnvironment(env);
  const message = await findRequest(env);
  if (!message) {
    console.log("Inbox processing finished: no unread message with the configured subject.");
    return;
  }
  console.log(`Found matching unread message UID ${message.uid}.`);

  const stateKey = `imap:${message.uidValidity}:${message.uid}`;
  const previous = await env.IMAGE_JOBS.get(stateKey, "json");
  if (previous?.status === "done") {
    console.log(`Message UID ${message.uid} was already processed; verifying read flag.`);
    await markMessageRead(env, message);
    return;
  }
  if (
    previous?.status === "processing" &&
    Date.now() - previous.startedAt < LOCK_TTL_SECONDS * 1000
  ) {
    console.log(`Message UID ${message.uid} is already being processed.`);
    return;
  }

  const attempts = (previous?.attempts || 0) + 1;
  console.log(`Processing message UID ${message.uid}, attempt ${attempts}.`);
  await env.IMAGE_JOBS.put(
    stateKey,
    JSON.stringify({ status: "processing", attempts, startedAt: Date.now() }),
    { expirationTtl: STATE_TTL_SECONDS },
  );

  try {
    const recipient = extractEmailAddress(message.headers.from || "");
    if (!recipient) throw new Error("The request has no valid sender address.");

    const { prompt, images } = extractMailContent(message.raw);
    console.log(`Parsed message UID ${message.uid}: promptLength=${prompt.length}, imageCount=${images.length}.`);
    if (!prompt) {
      await sendTextReply(env, recipient, message.headers, "לא מצאתי תיאור תמונה בגוף ההודעה. נא לשלוח תיאור בגוף המייל.");
      await finishMessage(env, message, stateKey, attempts);
      return;
    }
    if (prompt.length > MAX_PROMPT_LENGTH) {
      await sendTextReply(
        env,
        recipient,
        message.headers,
        `תיאור התמונה ארוך מדי. נא לקצר אותו לעד ${MAX_PROMPT_LENGTH} תווים.`,
      );
      await finishMessage(env, message, stateKey, attempts);
      return;
    }

    if (images.length > MAX_REFERENCE_IMAGES) {
      await sendTextReply(env, recipient, message.headers, `אפשר לצרף עד ${MAX_REFERENCE_IMAGES} תמונות לבקשה אחת.`);
      await finishMessage(env, message, stateKey, attempts);
      return;
    }
    for (const image of images) validateReferenceImage(image);

    console.log(`Translating request for message UID ${message.uid}.`);
    const englishPrompt = await translatePromptToEnglish(prompt, env.GROQ_API_KEY);
    console.log(`Translation complete for message UID ${message.uid}.`);
    console.log(`Starting ${images.length ? "image editing" : "image generation"} for message UID ${message.uid}.`);
    const image = images.length
      ? await editImage(englishPrompt, images, env.AI, env.IMAGE_MODEL)
      : await generateImage(englishPrompt, env.AI, env.IMAGE_MODEL);
    console.log(`Image ready for message UID ${message.uid} (${image.bytes.byteLength} bytes).`);
    console.log(`Sending reply for message UID ${message.uid}.`);
    await sendImageReply(env, recipient, message.headers, image, images.length > 0);
    await finishMessage(env, message, stateKey, attempts);
    console.log(`Processed IMAP message UID ${message.uid} in ${Date.now() - startedAt}ms.`);
  } catch (error) {
    const messageText = error instanceof Error ? error.message : String(error);
    if (error instanceof NeuronQuotaExceededError) {
      const recipient = extractEmailAddress(message.headers.from || "");
      if (recipient) {
        await sendTextReply(
          env,
          recipient,
          message.headers,
          "מכסת Cloudflare AI נגמרה. נא לנסות שוב לאחר איפוס המכסה.",
        );
      }
      await finishMessage(env, message, stateKey, attempts);
      return;
    }
    console.error(`Failed processing IMAP message UID ${message.uid}:`, error);
    if (attempts >= MAX_ATTEMPTS) {
      const recipient = extractEmailAddress(message.headers.from || "");
      if (recipient) {
        await sendTextReply(
          env,
          recipient,
          message.headers,
          "לא הצלחתי ליצור את התמונה לאחר כמה ניסיונות. אפשר לנסות שוב באמצעות מייל חדש.",
        );
      }
      await finishMessage(env, message, stateKey, attempts);
    } else {
      await env.IMAGE_JOBS.put(
        stateKey,
        JSON.stringify({ status: "retry", attempts }),
        { expirationTtl: STATE_TTL_SECONDS },
      );
    }
  }
}

function validateEnvironment(env) {
  const required = ["GMAIL_ADDRESS", "GMAIL_APP_PASSWORD"];
  const missing = required.filter((name) => !env[name]);
  if (!env.IMAGE_JOBS) missing.push("IMAGE_JOBS KV binding");
  if (!env.AI?.run) missing.push("AI binding");
  if (!env.GROQ_API_KEY) missing.push("GROQ_API_KEY secret");
  if (env.GMAIL_ADDRESS && !extractEmailAddress(env.GMAIL_ADDRESS)) {
    throw new Error("GMAIL_ADDRESS must be a valid email address.");
  }

  if (missing.length) {
    throw new Error(`Missing Cloudflare configuration: ${missing.join(", ")}`);
  }
}

class NeuronQuotaExceededError extends Error {}

function isNeuronQuotaExceeded(error) {
  const message = error instanceof Error ? error.message : String(error);
  return /10,?000 neurons|daily free allocation|4006/i.test(message);
}

async function findRequest(env) {
  console.log("Connecting to Gmail IMAP.");
  const client = await ImapClient.connect(
    "imap.gmail.com",
    993,
    env.GMAIL_ADDRESS,
    env.GMAIL_APP_PASSWORD,
  );
  try {
    const selection = await client.command("SELECT INBOX");
    const uidValidityLine = selection.lines.find((line) => /UIDVALIDITY/i.test(line));
    const uidValidity = uidValidityLine?.match(/UIDVALIDITY\s+(\d+)/i)?.[1];
    if (!uidValidity) throw new Error("Gmail IMAP did not return UIDVALIDITY.");

    const search = await client.command("UID SEARCH UNSEEN");
    const searchLine = search.lines.find((line) => /^\*\s+SEARCH\b/i.test(line));
    const uids = searchLine
      ? searchLine
          .replace(/^\*\s+SEARCH\s*/i, "")
          .trim()
          .split(/\s+/)
          .filter((uid) => /^\d+$/.test(uid))
      : [];
    console.log(`Gmail IMAP returned ${uids.length} unread message(s); checking up to the latest 20.`);

    let checked = 0;
    const subjectDiagnostics = [];
    for (const uid of uids.slice(-20).reverse()) {
      checked++;
      const fetched = await client.command(
        `UID FETCH ${uid} (UID RFC822.SIZE BODY.PEEK[])`,
      );
      const sizeLine = fetched.lines.find((line) => /RFC822\.SIZE\s+\d+/i.test(line));
      const size = Number(sizeLine?.match(/RFC822\.SIZE\s+(\d+)/i)?.[1] || 0);
      if (size > MAX_EMAIL_BYTES) {
        subjectDiagnostics.push({ uid, skipped: "oversized" });
        console.warn(`Skipping oversized email UID ${uid} (${size} bytes).`);
        continue;
      }
      const raw = fetched.literals[0];
      if (!raw?.byteLength) {
        subjectDiagnostics.push({ uid, skipped: "missing-message-body" });
        continue;
      }
      const headers = parseMailHeaders(raw);
      const decodedSubject = decodeMimeWords(headers.subject || "");
      const normalizedSubject = normalizeSubject(decodedSubject);
      subjectDiagnostics.push({
        uid,
        subjectLength: normalizedSubject.length,
        hasFormattingCharacters: /[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]/.test(decodedSubject),
        containsEncodedWord: /=\?[^?]+\?[bq]\?[^?]*\?=/i.test(headers.subject || ""),
        matched: normalizedSubject === normalizeSubject(REQUEST_SUBJECT),
      });
      if (normalizedSubject !== normalizeSubject(REQUEST_SUBJECT)) continue;
      return { uid, uidValidity, raw, headers };
    }
    console.log("Unread message subject diagnostics:", JSON.stringify(subjectDiagnostics));
    console.log(`No unread request subject matched after checking ${checked} message(s).`);
    return null;
  } finally {
    await client.close();
  }
}

class ImapClient {
  constructor(socket) {
    this.socket = socket;
    this.reader = new BufferedSocketReader(socket.readable.getReader());
    this.writer = socket.writable.getWriter();
    this.sequence = 0;
  }

  static async connect(host, port, username, password) {
    console.log("Opening TLS socket to Gmail IMAP.");
    const socket = connect(
      { hostname: host, port },
      { secureTransport: "on", allowHalfOpen: false },
    );
    const client = new ImapClient(socket);
    try {
      await withTimeout(socket.opened, 15000, "Gmail IMAP TLS connection timed out.");
      console.log("Gmail IMAP TLS socket opened; waiting for server greeting.");
      const greeting = await withTimeout(
        client.reader.readLine(),
        15000,
        "Timed out waiting for Gmail IMAP server greeting.",
      );
      if (!greeting.startsWith("* OK")) {
        throw new Error(`Unexpected Gmail IMAP greeting: ${greeting}`);
      }
      console.log("Gmail IMAP greeting received; authenticating.");
      await withTimeout(
        client.command("LOGIN " + quoteImap(username) + " " + quoteImap(password.replace(/\s/g, ""))),
        15000,
        "Timed out while authenticating to Gmail IMAP.",
      );
      console.log("Gmail IMAP authentication succeeded.");
      return client;
    } catch (error) {
      try {
        await socket.close();
      } catch (closeError) {
        console.warn("Could not close timed-out Gmail IMAP socket:", closeError);
      }
      throw error;
    }
  }

  async command(command) {
    const tag = `A${++this.sequence}`;
    await this.writer.write(new TextEncoder().encode(`${tag} ${command}\r\n`));
    const lines = [];
    const literals = [];
    while (true) {
      const line = await this.reader.readLine();
      lines.push(line);
      const literalMarker = line.match(/\{(\d+)\+?\}$/);
      if (literalMarker) literals.push(await this.reader.readExact(Number(literalMarker[1])));
      if (line.startsWith(`${tag} `)) {
        if (!new RegExp(`^${tag} OK\\b`, "i").test(line)) {
          const tokens = command.split(/\s+/);
          const operation =
            tokens[0]?.toUpperCase() === "UID"
              ? `UID ${tokens[1]?.toUpperCase() || "COMMAND"}`
              : tokens[0]?.toUpperCase() === "LOGIN"
                ? "LOGIN"
                : tokens[0]?.toUpperCase() || "COMMAND";
          throw new Error(`Gmail IMAP ${operation} rejected: ${line}`);
        }
        return { lines, literals };
      }
    }
  }

  async close() {
    try {
      await this.command("LOGOUT");
    } catch (error) {
      console.warn("Gmail IMAP logout failed:", error);
    }
    try {
      await this.socket.close();
    } catch (error) {
      console.warn("Gmail IMAP socket close failed:", error);
    }
  }
}

class BufferedSocketReader {
  constructor(reader) {
    this.reader = reader;
    this.buffer = new Uint8Array(0);
  }

  async ensure(length) {
    while (this.buffer.length < length) {
      const { value, done } = await this.reader.read();
      if (done) throw new Error("Gmail IMAP connection closed unexpectedly.");
      const next = value || new Uint8Array(0);
      const joined = new Uint8Array(this.buffer.length + next.length);
      joined.set(this.buffer);
      joined.set(next, this.buffer.length);
      this.buffer = joined;
    }
  }

  async readLine() {
    while (true) {
      for (let index = 1; index < this.buffer.length; index++) {
        if (this.buffer[index - 1] === 13 && this.buffer[index] === 10) {
          const line = this.buffer.subarray(0, index - 1);
          this.buffer = this.buffer.slice(index + 1);
          return new TextDecoder().decode(line);
        }
      }
      await this.ensure(this.buffer.length + 1);
    }
  }

  async readExact(length) {
    await this.ensure(length);
    const result = this.buffer.slice(0, length);
    this.buffer = this.buffer.slice(length);
    return result;
  }
}

async function withTimeout(promise, timeoutMs, message) {
  let timeoutId;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timeoutId = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timeoutId);
  }
}

function parseMailHeaders(raw) {
  const text = new TextDecoder().decode(raw);
  const headerText = text.split(/\r?\n\r?\n/, 1)[0];
  const unfolded = headerText.replace(/\r?\n[ \t]+/g, " ");
  const result = {};
  for (const line of unfolded.split(/\r?\n/)) {
    const separator = line.indexOf(":");
    if (separator < 1) continue;
    const name = line.slice(0, separator).trim().toLowerCase();
    if (["from", "subject", "message-id", "references", "content-type", "content-transfer-encoding"].includes(name)) {
      result[name] = line.slice(separator + 1).trim();
    }
  }
  return {
    from: result.from,
    subject: result.subject,
    messageId: result["message-id"],
    references: result.references,
    contentType: result["content-type"],
    transferEncoding: result["content-transfer-encoding"],
  };
}

function extractTextBody(raw) {
  const text = new TextDecoder().decode(raw);
  const split = text.search(/\r?\n\r?\n/);
  if (split < 0) return "";
  const separatorLength = text.startsWith("\r\n\r\n", split) ? 4 : 2;
  const headerText = text.slice(0, split);
  const body = text.slice(split + separatorLength);
  const headers = parseMailHeaders(raw);
  const boundary = headers.contentType?.match(/boundary="?([^";]+)"?/i)?.[1];
  if (boundary) {
    for (const part of body.split(`--${boundary}`).slice(1)) {
      if (part.startsWith("--")) continue;
      const partSplit = part.search(/\r?\n\r?\n/);
      if (partSplit < 0) continue;
      const partHeaders = part.slice(0, partSplit);
      if (!/^content-type:\s*text\/plain\b/im.test(partHeaders)) continue;
      const partBody = part.slice(
        partSplit + (part.startsWith("\r\n\r\n", partSplit) ? 4 : 2),
      );
      const encoding = partHeaders.match(/^content-transfer-encoding:\s*(.+)$/im)?.[1]?.trim().toLowerCase();
      return decodeTransferEncoding(partBody, encoding);
    }
    return "";
  }
  if (!/^text\/plain\b/i.test(headers.contentType || "text/plain")) return "";
  return decodeTransferEncoding(body, headers.transferEncoding?.toLowerCase());
}

class UserInputError extends Error {}

function extractMailContent(raw) {
  const text = new TextDecoder().decode(raw);
  const images = [];
  const content = parseMimeEntity(text, images);
  return { prompt: content.trim(), images };
}

function parseMimeEntity(entity, images) {
  const split = entity.search(/\r?\n\r?\n/);
  if (split < 0) return "";
  const separatorLength = entity.startsWith("\r\n\r\n", split) ? 4 : 2;
  const headers = parseMimePartHeaders(entity.slice(0, split));
  const body = entity.slice(split + separatorLength);
  const contentType = headers["content-type"] || "text/plain";
  const mediaType = contentType.split(";", 1)[0].trim().toLowerCase().replace("image/jpg", "image/jpeg");
  const boundary = getMimeParameter(contentType, "boundary");

  if (mediaType.startsWith("multipart/") && boundary) {
    let text = "";
    for (const part of body.split(`--${boundary}`).slice(1)) {
      const cleaned = part.replace(/^\r?\n/, "");
      if (cleaned.startsWith("--")) continue;
      const partText = parseMimeEntity(cleaned, images);
      if (!text && partText) text = partText;
    }
    return text;
  }

  if (mediaType.startsWith("image/")) {
    const disposition = headers["content-disposition"] || "";
    const isAttachment = /\battachment\b/i.test(disposition) ||
      Boolean(getMimeParameter(disposition, "filename")) ||
      Boolean(getMimeParameter(contentType, "name"));
    if (isAttachment) {
      const encoding = (headers["content-transfer-encoding"] || "").trim().toLowerCase();
      if (encoding !== "base64") throw new UserInputError("קובץ התמונה המצורף אינו בפורמט Base64 נתמך.");
      let bytes;
      try {
        bytes = base64ToBytes(body.trim().replace(/\s/g, ""));
      } catch {
        throw new UserInputError("לא הצלחתי לפענח את קובץ התמונה המצורף.");
      }
      if (!bytes.byteLength || bytes.byteLength > MAX_IMAGE_BYTES) {
        throw new UserInputError("קובץ התמונה גדול מדי. נא לצרף תמונה שגודלה עד 8MB.");
      }
      if (images.length >= MAX_REFERENCE_IMAGES) {
        throw new UserInputError(`אפשר לצרף עד ${MAX_REFERENCE_IMAGES} תמונות לבקשה אחת.`);
      }
      images.push({ bytes, contentType: mediaType });
    }
    return "";
  }

  if (mediaType !== "text/plain") return "";
  return decodeTransferEncoding(body, (headers["content-transfer-encoding"] || "").trim().toLowerCase());
}

function parseMimePartHeaders(headerText) {
  const result = {};
  for (const line of headerText.replace(/\r?\n[ \t]+/g, " ").split(/\r?\n/)) {
    const separator = line.indexOf(":");
    if (separator > 0) result[line.slice(0, separator).trim().toLowerCase()] = line.slice(separator + 1).trim();
  }
  return result;
}

function getMimeParameter(header, parameter) {
  const match = header.match(new RegExp(`(?:^|;)\\s*${parameter}\\s*=\\s*(?:"([^"]*)"|([^;\\s]+))`, "i"));
  return match ? (match[1] ?? match[2]) : null;
}

function validateReferenceImage(image) {
  if (!getImageDimensions(image.bytes, image.contentType)) {
    throw new UserInputError("הקובץ המצורף אינו תמונת JPEG, PNG או WebP תקינה.");
  }
}

function getImageDimensions(bytes, contentType) {
  if (contentType === "image/png" && bytes.length >= 24 &&
      bytes[0] === 0x89 && bytes[1] === 0x50 && bytes[2] === 0x4e && bytes[3] === 0x47) {
    return { width: (bytes[16] << 24) >>> 0 | (bytes[17] << 16) | (bytes[18] << 8) | bytes[19],
             height: (bytes[20] << 24) >>> 0 | (bytes[21] << 16) | (bytes[22] << 8) | bytes[23] };
  }
  if (contentType === "image/jpeg" && bytes[0] === 0xff && bytes[1] === 0xd8) {
    let offset = 2;
    while (offset + 9 < bytes.length) {
      if (bytes[offset] !== 0xff) { offset++; continue; }
      const marker = bytes[offset + 1];
      if (marker >= 0xc0 && marker <= 0xc3) {
        return { height: (bytes[offset + 5] << 8) | bytes[offset + 6], width: (bytes[offset + 7] << 8) | bytes[offset + 8] };
      }
      const length = (bytes[offset + 2] << 8) | bytes[offset + 3];
      if (length < 2) return null;
      offset += 2 + length;
    }
  }
  if (contentType === "image/webp" && bytes.length >= 30) {
    if (bytes[12] === 0x56 && bytes[13] === 0x50 && bytes[14] === 0x38 && bytes[15] === 0x58) {
      return { width: 1 + (bytes[24] | bytes[25] << 8 | bytes[26] << 16), height: 1 + (bytes[27] | bytes[28] << 8 | bytes[29] << 16) };
    }
  }
  return null;
}

function decodeTransferEncoding(body, encoding) {
  const normalized = body.trim();
  if (encoding === "base64") {
    try {
      return new TextDecoder().decode(base64ToBytes(normalized.replace(/\s/g, "")));
    } catch {
      throw new Error("Could not decode the plain-text email body.");
    }
  }
  if (encoding === "quoted-printable") {
    return new TextDecoder().decode(
      Uint8Array.from(
        normalized.replace(/=\r?\n/g, "").replace(/=([0-9a-f]{2})/gi, (_match, hex) => String.fromCharCode(parseInt(hex, 16))),
        (character) => character.charCodeAt(0),
      ),
    );
  }
  return normalized;
}

async function translatePromptToEnglish(prompt, apiKey) {
  const response = await fetch("https://api.groq.com/openai/v1/chat/completions", {
    method: "POST",
    headers: { Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      model: GROQ_TRANSLATION_MODEL,
      temperature: 0,
      messages: [
        { role: "system", content: "Translate the user's image instruction exactly into English. Preserve all details and return only the translation." },
        { role: "user", content: prompt },
      ],
    }),
    signal: AbortSignal.timeout(15000),
  });
  if (!response.ok) throw new Error(`Groq translation failed (${response.status}): ${(await response.text()).slice(0, 500)}`);
  const result = await response.json();
  const translated = result?.choices?.[0]?.message?.content?.trim();
  if (!translated) throw new Error("Groq returned an empty translation.");
  return translated;
}
async function resizeReferenceImage(image) {
  const source = PhotonImage.new_from_byteslice(image.bytes);
  try {
    const width = source.get_width();
    const height = source.get_height();
    if (width <= MAX_REFERENCE_DIMENSION && height <= MAX_REFERENCE_DIMENSION) return image;
    const scale = Math.min(MAX_REFERENCE_DIMENSION / width, MAX_REFERENCE_DIMENSION / height);
    const resized = resize(source, Math.max(1, Math.round(width * scale)), Math.max(1, Math.round(height * scale)), SamplingFilter.Lanczos3);
    try {
      return { bytes: resized.get_bytes_webp(), contentType: "image/webp" };
    } finally {
      resized.free();
    }
  } finally {
    source.free();
  }
}

async function editImage(prompt, images, ai, selectedModel) {
  const errors = [];
  const models = selectedModel ? [selectedModel] : EDIT_IMAGE_MODELS;
  for (const model of models) {
    try {
      const form = new FormData();
      form.set("prompt", `Edit the provided reference image(s): ${prompt}`);
      form.set("guidance", "8");
      form.set("width", "1024");
      form.set("height", "1024");
      for (const [index, image] of images.entries()) {
        const resized = await resizeReferenceImage(image);
        form.set(`input_image_${index}`, new Blob([resized.bytes], { type: resized.contentType }), `reference-${index}.webp`);
      }
      const request = new Response(form);
      const contentType = request.headers.get("content-type");
      const result = await ai.run(model, { multipart: { body: request.body, contentType } });
      return await getGeneratedImageBytes(result);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (isNeuronQuotaExceeded(error)) {
        throw new NeuronQuotaExceededError(
          "Workers AI daily neuron quota is exhausted.",
        );
      }
      errors.push(`${model}: ${message}`);
    }
  }
  throw new Error(`All image editing models failed. ${errors.join(" | ")}`);
}

async function generateImage(prompt, ai, selectedModel) {
  const errors = [];
  const models = selectedModel ? [selectedModel] : IMAGE_MODELS;
  for (const model of models) {
    try {
      let result;
      if (model === "@cf/leonardo/phoenix-1.0") {
        result = await ai.run(model, {
          prompt: `Follow this description closely. Include only the requested subjects and details; do not invent additional elements. Description: ${prompt}`,
          guidance: 8,
          width: 1024,
          height: 1024,
          num_steps: 25,
        });
      } else if (model.endsWith("flux-2-klein-9b") || model.endsWith("flux-2-klein-4b")) {
        const form = new FormData();
        form.set("prompt", prompt);
        form.set("guidance", "8");
        form.set("width", "1024");
        form.set("height", "1024");
        const request = new Response(form);
        result = await ai.run(model, { multipart: { body: request.body, contentType: request.headers.get("content-type") } });
      } else {
        result = await ai.run(model, { prompt, steps: 8 });
      }
      return await getGeneratedImageBytes(result);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (isNeuronQuotaExceeded(error)) {
        throw new NeuronQuotaExceededError("Workers AI daily neuron quota is exhausted.");
      }
      errors.push(`${model}: ${message}`);
    }
  }
  throw new Error(`All image generation models failed. ${errors.join(" | ")}`);
}

async function getGeneratedImageBytes(result) {
  let bytes;
  if (result instanceof ReadableStream) bytes = new Uint8Array(await new Response(result).arrayBuffer());
  else if (result instanceof Uint8Array) bytes = result;
  else if (result instanceof ArrayBuffer) bytes = new Uint8Array(result);
  else if (typeof result?.image === "string" && result.image) {
    const binary = atob(result.image);
    bytes = Uint8Array.from(binary, (character) => character.charCodeAt(0));
  } else {
    throw new Error("Workers AI returned no generated image.");
  }
  if (!bytes.byteLength || bytes.byteLength > MAX_IMAGE_BYTES) throw new Error(`Generated image size is invalid (${bytes.byteLength} bytes).`);
  return { bytes };
}

async function sendImageReply(env, recipient, headers, image, edited = false) {
  const boundary = `worker-${crypto.randomUUID()}`;
  const contentType = image.contentType || "image/jpeg";
  const extension = contentType === "image/png"
    ? "png"
    : contentType === "image/webp"
      ? "webp"
      : "jpg";
  const raw = [
    `To: ${recipient}`,
    `Subject: ${encodeMimeHeader("התמונה שביקשת")}`,
    "MIME-Version: 1.0",
    ...replyReferenceHeaders(headers),
    `Content-Type: multipart/mixed; boundary="${boundary}"`,
    "",
    `--${boundary}`,
    'Content-Type: text/plain; charset="UTF-8"',
    "Content-Transfer-Encoding: base64",
    "",
    encodeBase64(new TextEncoder().encode(edited ? "מצורפת התמונה שנערכה לפי ההנחיות והתמונה שצירפת." : "מצורפת התמונה שביקשת.")),
    "",
    `--${boundary}`,
    `Content-Type: ${contentType}; name="image.${extension}"`,
    `Content-Disposition: attachment; filename="image.${extension}"`,
    "Content-Transfer-Encoding: base64",
    "",
    wrapBase64(encodeBase64(image.bytes)),
    "",
    `--${boundary}--`,
    "",
  ].join("\r\n");
  await sendSmtpMessage(env, recipient, raw);
}

async function sendTextReply(env, recipient, headers, text) {
  const raw = [
    `To: ${recipient}`,
    `Subject: ${encodeMimeHeader("בקשת יצירת תמונה")}`,
    "MIME-Version: 1.0",
    ...replyReferenceHeaders(headers),
    'Content-Type: text/plain; charset="UTF-8"',
    "Content-Transfer-Encoding: base64",
    "",
    encodeBase64(new TextEncoder().encode(text)),
    "",
  ].join("\r\n");
  await sendSmtpMessage(env, recipient, raw);
}

async function sendSmtpMessage(env, recipient, raw) {
  const socket = connect(
    { hostname: "smtp.gmail.com", port: 465 },
    { secureTransport: "on", allowHalfOpen: false },
  );
  const client = new SmtpClient(socket);
  try {
    await client.expect(220);
    await client.command("EHLO localhost", 250);
    await client.command("AUTH LOGIN", 334);
    await client.command(encodeBase64(new TextEncoder().encode(env.GMAIL_ADDRESS)), 334);
    await client.command(
      encodeBase64(new TextEncoder().encode(env.GMAIL_APP_PASSWORD.replace(/\s/g, ""))),
      235,
    );
    await client.command(`MAIL FROM:<${env.GMAIL_ADDRESS}>`, 250);
    await client.command(`RCPT TO:<${recipient}>`, [250, 251]);
    await client.command("DATA", 354);
    const stuffed = raw.replace(/(^|\r\n)\./g, "$1..");
    await client.writeData(`${stuffed}.\r\n`);
    await client.expect(250);
    await client.command("QUIT", 221);
  } finally {
    await client.close();
  }
}

class SmtpClient {
  constructor(socket) {
    this.socket = socket;
    this.reader = new BufferedSocketReader(socket.readable.getReader());
    this.writer = socket.writable.getWriter();
  }

  async writeLine(value) {
    await this.writer.write(new TextEncoder().encode(`${value}\r\n`));
  }

  async writeData(value) {
    await this.writer.write(new TextEncoder().encode(value));
  }

  async readResponse() {
    const lines = [];
    while (true) {
      const line = await this.reader.readLine();
      lines.push(line);
      if (/^\d{3} /.test(line)) return lines;
      if (!/^\d{3}-/.test(line)) throw new Error(`Unexpected Gmail SMTP response: ${line}`);
    }
  }

  async expect(expectedCodes) {
    const allowed = Array.isArray(expectedCodes) ? expectedCodes : [expectedCodes];
    const lines = await this.readResponse();
    const code = Number(lines.at(-1).slice(0, 3));
    if (!allowed.includes(code)) {
      throw new Error(`Gmail SMTP command failed: ${lines.join(" | ")}`);
    }
  }

  async command(value, expectedCodes) {
    await this.writeLine(value);
    await this.expect(expectedCodes);
  }

  async close() {
    try {
      await this.socket.close();
    } catch (error) {
      console.warn("Gmail SMTP socket close failed:", error);
    }
  }
}

async function finishMessage(env, message, stateKey, attempts) {
  await env.IMAGE_JOBS.put(
    stateKey,
    JSON.stringify({ status: "done", attempts }),
    { expirationTtl: STATE_TTL_SECONDS },
  );
  try {
    await markMessageRead(env, message);
  } catch (error) {
    console.error(`Could not mark IMAP message UID ${message.uid} as read:`, error);
  }
}

async function markMessageRead(env, message) {
  const client = await ImapClient.connect(
    "imap.gmail.com",
    993,
    env.GMAIL_ADDRESS,
    env.GMAIL_APP_PASSWORD,
  );
  try {
    const selection = await client.command("SELECT INBOX");
    const uidValidityLine = selection.lines.find((line) => /UIDVALIDITY/i.test(line));
    const uidValidity = uidValidityLine?.match(/UIDVALIDITY\s+(\d+)/i)?.[1];
    if (uidValidity !== message.uidValidity) {
      throw new Error("Gmail IMAP UIDVALIDITY changed before marking the message read.");
    }
    await client.command(`UID STORE ${message.uid} +FLAGS.SILENT (\\Seen)`);
    const verification = await client.command(`UID FETCH ${message.uid} (UID FLAGS)`);
    const isRead = verification.lines.some((line) =>
      /\bFLAGS\s+\([^)]*\\Seen\b/i.test(line),
    );
    if (!isRead) {
      throw new Error(`Gmail IMAP did not confirm the message was marked read (UID ${message.uid}).`);
    }
  } finally {
    await client.close();
  }
}

function replyReferenceHeaders(headers) {
  const references = [headers.references, headers.messageId].filter(Boolean).join(" ");
  return [
    headers.messageId ? `In-Reply-To: ${safeHeader(headers.messageId)}` : null,
    references ? `References: ${safeHeader(references)}` : null,
  ].filter(Boolean);
}

function extractEmailAddress(value) {
  const match = value.match(/<\s*([^<>]+)\s*>/);
  const address = (match ? match[1] : value).trim();
  if (
    address.length > 254 ||
    !/^[^\s<>@]+@[^\s<>@]+\.[^\s<>@]+$/.test(address)
  ) {
    return null;
  }
  return address;
}

function quoteImap(value) {
  if (/[\r\n\0]/.test(value)) throw new Error("Invalid characters in Gmail credentials.");
  return `"${value.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
}

function decodeMimeWords(value) {
  return value
    .replace(/(\?=)[ \t\r\n]+(?==\?)/g, "$1")
    .replace(
    /=\?([^?]+)\?([bq])\?([^?]*)\?=/gi,
    (_match, charset, encoding, data) => {
      try {
        if (encoding.toLowerCase() === "b") {
          return new TextDecoder(charset).decode(base64ToBytes(data));
        }
        const decoded = data.replace(/_/g, " ").replace(/=([0-9a-f]{2})/gi, (_m, hex) =>
          String.fromCharCode(parseInt(hex, 16)),
        );
        return new TextDecoder(charset).decode(
          Uint8Array.from(decoded, (character) => character.charCodeAt(0)),
        );
      } catch {
        return data;
      }
    },
  );
}

function normalizeSubject(value) {
  return value
    .normalize("NFC")
    .replace(/[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

function base64ToBytes(value) {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const binary = atob(normalized + "=".repeat((4 - (normalized.length % 4)) % 4));
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}

function encodeBase64(bytes) {
  let binary = "";
  for (let offset = 0; offset < bytes.length; offset += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
  }
  return btoa(binary);
}

function encodeMimeHeader(value) {
  return `=?UTF-8?B?${encodeBase64(new TextEncoder().encode(value))}?=`;
}

function safeHeader(value) {
  return value.replace(/[\r\n]/g, " ").slice(0, 1000);
}

function wrapBase64(value) {
  return value.match(/.{1,76}/g)?.join("\r\n") || "";
}
