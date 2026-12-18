import { appendFile, mkdir, readFile, readdir, rename, unlink, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { execFileSync, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import sharp from 'sharp';
import ytdl from 'ytdl-core';
import ytSearch from 'yt-search';
import { downloadMediaMessage } from '@whiskeysockets/baileys';
import { checkIsOwner, getGroupInfo, getMessageInfo, getQuotedMessage, getUserPermissions } from './Utils/messageUtils.js';
import { updateGroupSetting } from './system/group-handler.js';

const promptPath = fileURLToPath(new URL('./system/celia-prompt.txt', import.meta.url));
const histories = new Map();
const memoryWriteQueues = new Map();
const lastResponses = new Map();
const lastAuthorResponses = new Map();
const groupIdleTimers = new Map();
const recentGroupMessages = new Map();
const lastStatusComments = new Map();
const seenMessages = new Set();
const replyQueues = new Map();
const lastGroupReactions = new Map();
const pendingDmFollowups = new Map();
const dmFollowupTimers = new Map();
const relationshipCache = new Map();
const seenStatusMessages = new Set();
const knownOwnMessages = new Set();
const lastCeliaPhotoByContact = new Map();
const lastCeliaVideoByContact = new Map();
const ownOutboundTexts = new WeakMap();
const patchedSendMessageSockets = new WeakSet();
// Diagnostic process-local only: counts and stages, never message text or JIDs.
const diagnostics = global.celiaDiagnostics ||= {
    handlerAttached: 0, events: {}, inbound: 0, readAttempts: 0, readSuccess: 0,
    readErrors: 0, dmRegistrationRequired: 0, groupIgnored: 0, aiAttempts: 0,
    repliesSent: 0, aiErrors: 0, lastEventAt: null, lastEventType: null,
    lastStage: 'starting', lastErrorAt: null, lastErrorName: null,
};
const ownMessagesPath = fileURLToPath(new URL('./data/celia-own-messages.txt', import.meta.url));
const messageCursorsPath = fileURLToPath(new URL('./data/celia-message-cursors.json', import.meta.url));
let ownMessagesLoaded;
let messageCursorsPromise;
let messageCursorWriteQueue = Promise.resolve();
const outboundEditWindows = new WeakMap();
const attachedCeliaSockets = new WeakSet();
// Keep twenty complete user/assistant exchanges so callbacks and older turns
// stay available without sending an unbounded transcript to the model.
const MAX_HISTORY = 40;
const MEMORY_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
const MEMORY_MAX_CHARS = 1200;
const geminiKeyCursors = new Map();

async function enqueueReply(chatId, task) {
    // FIFO: garder chaque message entrant dans la file, notamment ceux reçus
    // pendant une reconnexion, au lieu d’annuler les réponses plus anciennes.
    const isCurrent = () => true;
    const previous = replyQueues.get(chatId) || Promise.resolve();
    const execution = previous.catch(() => {}).then(() => isCurrent() ? task(isCurrent) : undefined);
    replyQueues.set(chatId, execution);
    try {
        return await execution;
    } finally {
        if (replyQueues.get(chatId) === execution) replyQueues.delete(chatId);
    }
}

async function loadMessageCursors() {
    if (!messageCursorsPromise) {
        messageCursorsPromise = readFile(messageCursorsPath, 'utf8')
            .then(JSON.parse)
            .catch(error => {
                if (error.code === 'ENOENT') return {};
                console.error('[Célia messages] Lecture du curseur impossible:', error.message);
                return {};
            });
    }
    return messageCursorsPromise;
}

async function shouldSkipReplayedAppend(chatId, message, type) {
    const timestamp = Number(message.messageTimestamp?.toString?.() || message.messageTimestamp || 0);
    if (!timestamp) return false;
    const cursors = await loadMessageCursors();
    const messageId = String(message.key?.id || '');
    const previous = cursors[chatId];
    const isAppend = type === 'append';
    const ageSeconds = Date.now() / 1000 - timestamp;
    const isOldFirstSync = isAppend && !previous && (ageSeconds > 120 || ageSeconds < -60);
    const alreadyPassed = previous && (timestamp < previous.timestamp
        || (timestamp === previous.timestamp && previous.ids?.includes(messageId)));
    const skip = Boolean(isOldFirstSync || alreadyPassed);

    if (!previous || timestamp > previous.timestamp) {
        cursors[chatId] = { timestamp, ids: messageId ? [messageId] : [], updatedAt: Date.now() };
    } else if (timestamp === previous.timestamp && messageId && !previous.ids?.includes(messageId)) {
        previous.ids = [...(previous.ids || []), messageId].slice(-300);
        previous.updatedAt = Date.now();
    }
    const chats = Object.keys(cursors);
    if (chats.length > 500) {
        chats.sort((left, right) => (cursors[left].updatedAt || 0) - (cursors[right].updatedAt || 0));
        for (const staleChat of chats.slice(0, chats.length - 500)) delete cursors[staleChat];
    }
    messageCursorWriteQueue = messageCursorWriteQueue.catch(() => {}).then(async () => {
        await mkdir(path.dirname(messageCursorsPath), { recursive: true });
        const temporaryPath = `${messageCursorsPath}.tmp`;
        await writeFile(temporaryPath, JSON.stringify(cursors));
        await rename(temporaryPath, messageCursorsPath);
    });
    try {
        await messageCursorWriteQueue;
    } catch (error) {
        console.error('[Célia messages] Sauvegarde du curseur impossible:', error.message);
    }
    return skip;
}

function limitReplyLength(value, limit = 180) {
    const answer = String(value || '').replace(/\s*\n+\s*/g, ' ').trim();
    limit = Math.min(Number(limit) || 180, 180);
    if (answer.length <= limit) return answer;
    const shortened = answer.slice(0, Math.max(1, limit - 1));
    const boundary = shortened.lastIndexOf(' ');
    return `${shortened.slice(0, boundary > limit * 0.65 ? boundary : shortened.length).trim()}…`;
}

function correctObviousWritingSlip(value) {
    return String(value || '')
        .replace(/\b(je|tu|il|elle|on|nous|vous|ils|elles|le|la|les|un|une|des|de|du|et|mais|que|qui|est|suis|a|à)\s+\1\b/giu, '$1')
        .replace(/[ \t]{2,}/g, ' ')
        .replace(/\s+([,;:!?])/g, '$1')
        .trim();
}

function getOutboundEditWindow(celia, chatId) {
    let chats = outboundEditWindows.get(celia);
    if (!chats) {
        chats = new Map();
        outboundEditWindows.set(celia, chats);
    }
    let window = chats.get(chatId);
    if (!window) {
        window = { sentSinceEdit: 0 };
        chats.set(chatId, window);
    }
    return window;
}

async function editIfObviousWritingSlip(celia, chatId, sentMessage, text) {
    const corrected = correctObviousWritingSlip(text);
    const original = String(text || '').trim();
    const editWindow = getOutboundEditWindow(celia, chatId);
    if (corrected === original || !sentMessage?.key?.id || editWindow.sentSinceEdit < 10) return original;
    try {
        await new Promise(resolve => setTimeout(resolve, 900));
        await celia.sendMessage(chatId, { text: corrected, edit: sentMessage.key });
        editWindow.sentSinceEdit = 0;
    } catch (error) {
        console.warn('[Célia] Correction du message impossible:', error.message);
        return original;
    }
    return corrected;
}

function isGeminiServiceError(error) {
    return /(?:\b429\b|RESOURCE_EXHAUSTED|quota|rate limit|\b5\d\d\b|timeout|timed out|abort|network|fetch failed|ECONNRESET|ETIMEDOUT)/i
        .test(String(error?.message || error));
}

const INSULT_PATTERN = /\b(?:idiot(?:e)?|stupide|imb[eé]cile|conn(?:ard|asse)|conne?|salaud|pute|d[eé]gage|tais-toi|ferme(?:-la|\s+ta\s+gueule)|tg)\b/iu;

function avoidInsultInReply(answer, preference) {
    if (!preference || !INSULT_PATTERN.test(String(answer || ''))) return answer;
    return 'D’accord, je fais attention à ma façon de te parler. Dis-moi ce que tu voulais me dire.';
}

async function generateReplyWhenAvailable(prompt, history, speaker, messageText, config, isCurrent = () => true, maxAttempts = Infinity) {
    let retryDelayMs = 2_000;
    let attempts = 0;
    while (true) {
        if (!isCurrent()) return null;
        attempts += 1;
        try {
            const answer = await generateReply(prompt, history, speaker, messageText, config);
            return isCurrent() ? answer : null;
        } catch (error) {
            if (!isGeminiServiceError(error) || attempts >= maxAttempts) throw error;
            if (!isCurrent()) return null;
            console.warn(`[Célia IA] Service indisponible; nouvel essai dans ${Math.round(retryDelayMs / 1000)} s.`);
            await new Promise(resolve => setTimeout(resolve, retryDelayMs));
            retryDelayMs = Math.min(retryDelayMs * 2, 15_000);
        }
    }
}

function getGeminiApiKeys(config, purpose = 'chat') {
    const singular = Array.isArray(config.GEMINI_API_KEY) ? config.GEMINI_API_KEY : [config.GEMINI_API_KEY];
    const allKeys = [...new Set([...(Array.isArray(config.GEMINI_API_KEYS) ? config.GEMINI_API_KEYS : []), ...singular]
        .filter(key => typeof key === 'string' && key.trim())
        .map(key => key.trim()))];
    const chatCount = Math.max(1, Math.min(allKeys.length, Number(config.GEMINI_CHAT_KEY_COUNT) || 4));
    const ttsCount = Math.max(0, Math.min(allKeys.length - chatCount, Number(config.GEMINI_TTS_KEY_COUNT) || 1));
    const ttsStart = allKeys.length - ttsCount;
    const selected = purpose === 'tts'
        ? allKeys.slice(ttsStart)
        : purpose === 'analysis'
            ? allKeys.slice(chatCount, ttsStart)
            : allKeys.slice(0, chatCount);
    // Garder les clés réservées à leur tâche en priorité, puis essayer les
    // autres clés si leur quota ou leur autorisation est épuisé.
    return [...selected, ...allKeys.filter(key => !selected.includes(key))];
}

function hasGeminiApiKey(config) {
    return getGeminiApiKeys(config).length > 0;
}

async function fetchWithGeminiKeyFallback(url, options, config, purpose = 'chat') {
    const keys = getGeminiApiKeys(config, purpose);
    if (!keys.length) throw new Error('Clé Gemini absente de la configuration.');

    // Réserver la clé avant le premier await : des appels simultanés reçoivent
    // ainsi des clés différentes au lieu de se regrouper sur la même clé.
    const startIndex = (geminiKeyCursors.get(purpose) || 0) % keys.length;
    geminiKeyCursors.set(purpose, (startIndex + 1) % keys.length);
    let lastResponse;
    for (let offset = 0; offset < keys.length; offset++) {
        const keyIndex = (startIndex + offset) % keys.length;
        const headers = new Headers(options.headers || {});
        headers.set('x-goog-api-key', keys[keyIndex]);
        try {
            const response = await fetch(url, { ...options, headers });
            if (response.ok) return response;

            lastResponse = response;
            const retryable = [401, 403, 429, 500, 502, 503, 504].includes(response.status);
            if (!retryable || offset === keys.length - 1) return response;
            console.warn(`[Célia IA] Une clé Gemini a échoué (HTTP ${response.status}); essai de la clé de secours ${offset + 1}/${keys.length - 1}.`);
            await response.arrayBuffer();
        } catch (error) {
            if (options.signal?.aborted) throw error;
            if (offset === keys.length - 1) throw error;
            console.warn(`[Célia IA] Requête Gemini impossible (${error.name}); essai d’une clé de secours.`);
        }
    }
    return lastResponse;
}

const stickerDirectories = [
    fileURLToPath(new URL('./stickers/', import.meta.url)),
    fileURLToPath(new URL('./data/stickers/', import.meta.url)),
];

async function listStickerFiles(directory) {
    let entries;
    try { entries = await readdir(directory, { withFileTypes: true }); }
    catch (error) { if (error.code === 'ENOENT') return []; throw error; }
    const files = [];
    for (const entry of entries) {
        const fullPath = path.join(directory, entry.name);
        if (entry.isDirectory()) files.push(...await listStickerFiles(fullPath));
        else if (entry.isFile() && entry.name.toLowerCase().endsWith('.webp')) files.push(fullPath);
    }
    return files;
}

async function makeSticker() {
    const files = (await Promise.all(stickerDirectories.map(listStickerFiles))).flat();
    if (!files.length) return null;
    return readFile(files[Math.floor(Math.random() * files.length)]);
}

function getStickerPackName(text = '') {
    return String(text).match(/https?:\/\/t\.me\/addstickers\/([A-Za-z0-9_]+)/i)?.[1] || '';
}

async function importTelegramStickerPack(celia, chatId, message, packName, config) {
    const token = String(config.TELEGRAM_BOT_TOKEN || '').trim();
    if (!token) {
        await celia.sendMessage(chatId, { text: 'Le téléchargement des packs Telegram n’est pas configuré.' }, { quoted: message });
        return;
    }
    const api = `https://api.telegram.org/bot${token}`;
    const response = await fetch(`${api}/getStickerSet?name=${encodeURIComponent(packName)}`);
    const result = await response.json();
    if (!response.ok || !result.ok) throw new Error('Telegram a refusé la lecture du pack.');
    const pack = result.result;
    const safeName = String(pack.name || packName).replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 70);
    const destination = path.join(stickerDirectories[1], safeName);
    await mkdir(destination, { recursive: true });
    let saved = 0;
    for (const [index, item] of pack.stickers.slice(0, 120).entries()) {
        const fileResponse = await fetch(`${api}/getFile?file_id=${encodeURIComponent(item.file_id)}`);
        const fileResult = await fileResponse.json();
        if (!fileResponse.ok || !fileResult.ok) continue;
        const mediaResponse = await fetch(`https://api.telegram.org/file/bot${token}/${fileResult.result.file_path}`);
        if (!mediaResponse.ok) continue;
        const raw = Buffer.from(await mediaResponse.arrayBuffer());
        try {
            const image = fileResult.result.file_path.endsWith('.webm')
                ? execFileSync('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-i', 'pipe:0', '-vf', 'select=eq(n\\,0)', '-fps_mode', 'passthrough', '-f', 'image2pipe', '-vcodec', 'png', 'pipe:1'], { input: raw, maxBuffer: 8 * 1024 * 1024 })
                : raw;
            const formatted = await sharp(image).rotate().resize(512, 512, { fit: 'inside', withoutEnlargement: true }).webp({ quality: 58, effort: 6 }).toBuffer();
            await writeFile(path.join(destination, `${String(index + 1).padStart(3, '0')}.webp`), formatted);
            saved++;
        } catch (error) {
            console.warn(`[Célia stickers] Format ignoré dans ${safeName}: ${error.message}`);
        }
    }
    await celia.sendMessage(chatId, { text: `Pack « ${String(pack.title || pack.name).slice(0, 80)} » ajouté : ${saved} stickers.` }, { quoted: message });
}

function unwrapMessage(message = {}) {
    let current = message;
    for (let i = 0; i < 5; i++) {
        const wrapped = current.ephemeralMessage?.message
            || current.documentWithCaptionMessage?.message
            || current.viewOnceMessage?.message
            || current.viewOnceMessageV2?.message
            || current.viewOnceMessageV2Extension?.message;
        if (!wrapped) break;
        current = wrapped;
    }
    return current;
}

async function downloadIncomingAudio(celia, message) {
    const content = unwrapMessage(message.message);
    const audioMessage = content.audioMessage;
    if (!audioMessage) return null;
    // Pass the unwrapped message to Baileys. WhatsApp frequently wraps voice
    // notes in ephemeral/view-once containers, which otherwise fail to decrypt.
    return downloadMediaMessage({ ...message, message: content }, 'buffer', {}, {
        logger: console,
        reuploadRequest: celia.updateMediaMessage,
    });
}

function getAudioFileLength(audioMessage) {
    const length = audioMessage?.fileLength;
    if (typeof length === 'number') return length;
    if (typeof length?.toNumber === 'function') return length.toNumber();
    const parsed = Number(length);
    return Number.isFinite(parsed) ? parsed : 0;
}

function getMessageText(message) {
    const content = unwrapMessage(message);
    return content.conversation
        || content.extendedTextMessage?.text
        || content.imageMessage?.caption
        || content.videoMessage?.caption
        || content.documentMessage?.caption
        || content.buttonsResponseMessage?.selectedDisplayText
        || content.listResponseMessage?.title
        || '';
}

function normalizeJid(jid = '') {
    const value = String(jid || '').trim().replace(/:\d+(?=@)/, '');
    return value && !value.includes('@') ? `${value}@s.whatsapp.net` : value;
}

function jidPhoneNumber(jid = '') {
    return String(jid || '').split('@')[0].split(':')[0].replace(/\D/g, '');
}

function normalizeEchoText(value) {
    return String(value || '').toLocaleLowerCase('fr').normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
}

function trackOutboundText(celia, jid, content) {
    const text = normalizeEchoText(content?.text || content?.caption || '');
    const mediaKind = ['image', 'video', 'audio', 'sticker', 'document'].find(kind => content?.[kind] != null) || '';
    if (!text && !mediaKind) return null;
    let outbound = ownOutboundTexts.get(celia);
    if (!outbound) {
        outbound = [];
        ownOutboundTexts.set(celia, outbound);
    }
    const entry = { jid: normalizeJid(jid), text, mediaKind, expiresAt: Date.now() + 2 * 60 * 1000 };
    outbound.push(entry);
    if (outbound.length > 500) outbound.splice(0, outbound.length - 500);
    return entry;
}

function consumeOutboundEcho(celia, message) {
    const outbound = ownOutboundTexts.get(celia);
    if (!outbound?.length) return false;
    const candidates = [message.key?.remoteJid, message.key?.remoteJidAlt, message.key?.participant, message.key?.participantAlt]
        .filter(Boolean).map(normalizeJid);
    const content = unwrapMessage(message.message);
    const text = normalizeEchoText(content.conversation || content.extendedTextMessage?.text
        || content.imageMessage?.caption || content.videoMessage?.caption || content.documentMessage?.caption || '');
    const mediaKind = ['image', 'video', 'audio', 'sticker', 'document']
        .find(kind => content[`${kind}Message`] != null) || '';
    if (!text && !mediaKind) return false;
    const now = Date.now();
    for (let index = outbound.length - 1; index >= 0; index--) {
        const item = outbound[index];
        if (item.expiresAt <= now) {
            outbound.splice(index, 1);
            continue;
        }
        if (((text && item.text === text) || (!text && item.mediaKind === mediaKind))
            && candidates.includes(item.jid)) {
            outbound.splice(index, 1);
            return true;
        }
    }
    return false;
}

function getContext(message) {
    const content = unwrapMessage(message.message);
    const context = Object.values(content).find(value => value && typeof value === 'object' && value.contextInfo)?.contextInfo || {};
    const quoted = getQuotedMessage(message);
    return {
        ...context,
        participant: context.participant || quoted?.sender,
        participantAlt: context.participantAlt || context.remoteJid || context.remoteJidAlt,
    };
}

function isTriggered(message, text, botJids, botName = '') {
    const context = getContext(message);
    const botIds = botJids instanceof Set ? botJids : new Set([normalizeJid(botJids || '')]);
    const matchesBot = jid => botIds.has(normalizeJid(jid));
    const mentionsBot = (context.mentionedJid || []).some(matchesBot);
    const repliedToBot = [context.participant, context.participantAlt].filter(Boolean).some(matchesBot);
    const normalizedText = String(text || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
    const normalizedBotName = String(botName || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
    const escapedBotName = normalizedBotName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const nameCalled = Boolean(escapedBotName)
        && new RegExp(`(?:^|[^\\p{L}\\p{N}_])@?${escapedBotName}(?:$|[^\\p{L}\\p{N}_])`, 'iu').test(normalizedText);
    return mentionsBot || repliedToBot || nameCalled;
}

function isSisterMentioned(message, text, config) {
    const sisterNumber = String(config.SISTER_NUMBER || '').replace(/\D/g, '');
    const sisterName = String(config.SISTER_NAME || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
    const escapedSisterName = sisterName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const context = getContext(message);
    const mentionsSisterJid = Boolean(sisterNumber)
        && (context.mentionedJid || []).some(jid => jidPhoneNumber(jid) === sisterNumber);
    const normalizedText = String(text || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
    const mentionsSisterByName = Boolean(escapedSisterName)
        && new RegExp(`(?:^|[^\\p{L}\\p{N}_])@${escapedSisterName}(?:$|[^\\p{L}\\p{N}_])`, 'iu').test(normalizedText);
    const mentionsSisterByNumber = Boolean(sisterNumber)
        && new RegExp(`(?:^|[^\\p{L}\\p{N}_])@${sisterNumber}(?:$|[^\\p{L}\\p{N}_])`, 'u').test(String(text || ''));
    return mentionsSisterJid || mentionsSisterByName || mentionsSisterByNumber;
}

function isExplicitAudioReplyRequest(text) {
    const request = /\b(?:envoie(?:-moi|\s+)?|envoyer|fais(?:-moi|\s+)?|faire|r[eé]ponds?|r[eé]pondre|parle|parler|dis(?:-moi|\s+)?|donne(?:-moi|\s+)?|veux|voudrais|peux-tu|pourrais-tu|j'aimerais)\b[\s\S]{0,65}\b(?:un\s+)?(?:audio|vocal|message\s+vocal|note\s+vocale)\b/i;
    return request.test(text)
        || /\b(?:r[eé]ponds?|parle|dis)\b[\s\S]{0,40}\b(?:en\s+audio|en\s+vocal|vocalement)\b/i.test(text);
}

async function loadOwnMessages() {
    ownMessagesLoaded ||= readFile(ownMessagesPath, 'utf8').then(contents => {
        for (const encoded of contents.split('\n').filter(Boolean)) {
            try { knownOwnMessages.add(Buffer.from(encoded, 'base64url').toString('utf8')); } catch {}
        }
    }).catch(error => { if (error.code !== 'ENOENT') console.warn('[Célia] Historique local indisponible:', error.message); });
    await ownMessagesLoaded;
}

async function rememberOwnMessage(text) {
    const normalized = String(text || '').toLocaleLowerCase('fr').normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    if (!normalized) return;
    await loadOwnMessages();
    if (knownOwnMessages.has(normalized)) return;
    knownOwnMessages.add(normalized);
    await mkdir(path.dirname(ownMessagesPath), { recursive: true });
    await appendFile(ownMessagesPath, `${Buffer.from(normalized).toString('base64url')}\n`);
    if (knownOwnMessages.size > 2000) {
        const recent = [...knownOwnMessages].slice(-2000);
        knownOwnMessages.clear();
        recent.forEach(value => knownOwnMessages.add(value));
        await writeFile(ownMessagesPath, `${recent.map(value => Buffer.from(value).toString('base64url')).join('\n')}\n`);
    }
}

async function ownMessageReference(message, text, history, celia) {
    const ownJids = getBotJids(celia);
    const quoted = getQuotedMessage(message);
    const quotedSender = normalizeJid(quoted?.sender || '');
    const quotedOwnMessage = quotedSender && ownJids.has(quotedSender);
    const normalizeText = value => String(value || '').toLocaleLowerCase('fr').normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    const current = normalizeText(text);
    const matchesRecentOwnMessage = current && (history || []).slice(-12).some(item => item.role === 'model'
        && (item.parts || []).some(part => normalizeText(part.text) === current));
    if (!quotedOwnMessage && !matchesRecentOwnMessage) return '';
    const source = quotedOwnMessage
        ? 'la personne répond à un message que tu as réellement envoyé et cité juste au-dessus'
        : 'la personne reprend exactement un de tes derniers messages dans cette conversation';
    return `\n\nCONTEXTE IMPORTANT : ${source}. Réponds à sa réaction sans lui attribuer tes propres mots.`;
}

function getReactionForMessage(text = '') {
    const value = text.toLocaleLowerCase('fr');
    if (/\b(joyeux anniversaire|bon anniversaire|félicitations|felicitations|bravo|bien joué)\b/.test(value)) return '🎉';
    if (/\b(condoléances|condoleances|courage|désolé pour toi|desole pour toi|mes pensées)\b/.test(value)) return '🤍';
    if (/\b(merci|je te remercie|trop gentil|trop gentille)\b/.test(value)) return '🙏';
    if (/\b(je t'aime|je t’adore|je t'adore|tu me manques)\b/.test(value)) return '❤️';
    if (/\b(mdr|ptdr|lol|hilarant|trop drôle|trop drole)\b/.test(value) || /😂|🤣/.test(value)) return '😂';
    if (/\b(oui|exactement|c'est vrai|tu as raison|je confirme|bonne idée|bonne idee)\b/.test(value)) return '👍';
    if (/\b(attends?|je regarde|je vérifie|je verifie|sérieux|serieux|vraiment)\b/.test(value)) return '👀';
    if (/\b(fatigué|fatiguee|dur|journée difficile|journee difficile|ça va aller|ca va aller)\b/.test(value)) return '🫶';
    return '';
}

async function maybeReactToMessage(celia, chatId, message, text, senderKey, config) {
    const reaction = getReactionForMessage(text);
    if (!reaction) return false;
    const reactionKey = `${chatId}:${senderKey}`;
    const cooldown = config.GROUP_REACTION_COOLDOWN_MS ?? 15000;
    if (Date.now() - (lastGroupReactions.get(reactionKey) || 0) < cooldown
        || Math.random() >= (config.GROUP_REACTION_CHANCE ?? 0.34)) return false;
    lastGroupReactions.set(reactionKey, Date.now());
    if (lastGroupReactions.size > 2000) lastGroupReactions.clear();
    try {
        await celia.sendMessage(chatId, { react: { text: reaction, key: message.key } });
        return true;
    } catch (error) {
        console.error('[Célia] Réaction impossible:', error.message);
        return false;
    }
}

async function waitForTypingDuration(text, config = {}) {
    const minMs = Math.max(0, Number(config.TYPING_DELAY_MIN_MS) || 3000);
    const maxMs = Math.max(minMs, Number(config.TYPING_DELAY_MAX_MS) || 8000);
    const perCharMs = Math.max(0, Number(config.TYPING_DELAY_PER_CHAR_MS) || 35);
    const delayMs = Math.min(maxMs, Math.max(minMs, String(text || '').length * perCharMs));
    await new Promise(resolve => setTimeout(resolve, delayMs));
}

function getWavDurationMs(audio) {
    if (!Buffer.isBuffer(audio) || audio.length < 44 || audio.toString('ascii', 0, 4) !== 'RIFF') return 3_000;
    const rate = audio.readUInt32LE(24);
    const channels = audio.readUInt16LE(22);
    const bits = audio.readUInt16LE(34);
    const dataOffset = audio.indexOf('data');
    if (!rate || !channels || !bits || dataOffset < 0 || dataOffset + 8 > audio.length) return 3_000;
    return Math.min(30_000, Math.max(3_000, Math.ceil(audio.readUInt32LE(dataOffset + 4) / (rate * channels * bits / 8) * 1_000)));
}

function getBotJids(celia) {
    const user = celia.user || {};
    return new Set([user.id, user.lid, user.phoneNumber]
        .filter(value => typeof value === 'string' && value)
        .map(normalizeJid));
}

const registrationsPath = fileURLToPath(new URL('./data/registered-users.json', import.meta.url));
const statusStatePath = fileURLToPath(new URL('./data/celia-status-published.json', import.meta.url));
const statusContactsPath = fileURLToPath(new URL('./data/celia-status-contacts.json', import.meta.url));
const conversationMemoryDirectory = fileURLToPath(new URL('./data/conversations/', import.meta.url));
let registrationsPromise;

function todayInTimeZone(timeZone) {
    const parts = new Intl.DateTimeFormat('en-CA', {
        timeZone,
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
    }).formatToParts(new Date());
    const values = Object.fromEntries(parts.map(part => [part.type, part.value]));
    return `${values.year}-${values.month}-${values.day}`;
}

async function readJsonFile(filePath, fallback) {
    try {
        return JSON.parse(await readFile(filePath, 'utf8'));
    } catch (error) {
        if (error.code !== 'ENOENT') console.error('[Célia] Lecture des données impossible:', error.message);
        return fallback;
    }
}

async function writeJsonFile(filePath, data) {
    await mkdir(path.dirname(filePath), { recursive: true });
    const temporaryPath = `${filePath}.tmp`;
    await writeFile(temporaryPath, JSON.stringify(data, null, 2), { mode: 0o600 });
    await rename(temporaryPath, filePath);
}

function conversationMemoryPath(historyKey) {
    const digest = createHash('sha256').update(String(historyKey)).digest('hex');
    return path.join(conversationMemoryDirectory, `${digest}.json`);
}

function normalizeConversationHistory(history) {
    if (!Array.isArray(history)) return [];
    return history.slice(-MAX_HISTORY).flatMap(item => {
        if (!['user', 'model'].includes(item?.role) || !Array.isArray(item.parts)) return [];
        const parts = item.parts.flatMap(part => {
            if (typeof part?.text !== 'string') return [];
            const text = part.text.trim().slice(0, MEMORY_MAX_CHARS);
            return text ? [{ text }] : [];
        });
        return parts.length ? [{
            role: item.role,
            parts,
            ...(typeof item.senderJid === 'string' ? { senderJid: normalizeJid(item.senderJid) } : {}),
            ...(typeof item.mediaRef === 'string' ? { mediaRef: item.mediaRef } : {}),
            ...(typeof item.mediaType === 'string' ? { mediaType: item.mediaType } : {}),
        }] : [];
    });
}

async function loadConversationHistory(historyKey) {
    if (histories.has(historyKey)) return histories.get(historyKey);
    const filePath = conversationMemoryPath(historyKey);
    const stored = await readJsonFile(filePath, null);
    const fresh = stored && Date.now() - Number(stored.savedAt || 0) <= MEMORY_RETENTION_MS;
    const history = fresh ? normalizeConversationHistory(stored.history) : [];
    if (stored && !fresh) await unlink(filePath).catch(() => {});
    histories.set(historyKey, history);
    return history;
}

async function saveConversationHistory(historyKey, history) {
    const normalized = normalizeConversationHistory(history);
    histories.set(historyKey, normalized);
    const filePath = conversationMemoryPath(historyKey);
    const previous = memoryWriteQueues.get(historyKey) || Promise.resolve();
    const next = previous.catch(() => {}).then(() => writeJsonFile(filePath, {
        savedAt: Date.now(),
        history: normalized,
    }));
    memoryWriteQueues.set(historyKey, next);
    try {
        await next;
    } catch (error) {
        console.warn('[Célia mémoire] Sauvegarde impossible; le contexte reste disponible jusqu’au prochain redémarrage:', error.message);
    } finally {
        if (memoryWriteQueues.get(historyKey) === next) memoryWriteQueues.delete(historyKey);
    }
}

function scheduleMediaMemoryRedaction(historyKey, mediaRef, speaker, mediaType) {
    if (!mediaRef) return;
    const timer = setTimeout(async () => {
        try {
            const history = await loadConversationHistory(historyKey);
            const index = history.findIndex(turn => turn.mediaRef === mediaRef);
            if (index < 0) return;
            const previous = history[index];
            history[index] = {
                role: previous.role,
                ...(previous.senderJid ? { senderJid: previous.senderJid } : {}),
                parts: [{ text: `${speaker}: [a envoyé un média ${mediaType}; contenu retiré de la mémoire après 30 secondes]` }],
            };
            await saveConversationHistory(historyKey, history);
        } catch (error) {
            console.warn('[Célia mémoire] Nettoyage du média impossible:', error.message);
        }
    }, 30_000);
    timer.unref?.();
}

function relationshipFilePath(jid) {
    const digest = createHash('sha256').update(normalizeJid(jid)).digest('hex');
    return fileURLToPath(new URL(`./data/relationships/${digest}.json`, import.meta.url));
}

function asksToStopInsults(text) {
    const message = String(text || '').toLocaleLowerCase('fr');
    return /\b(?:arr[eê]te|stop|cesse)\b.{0,60}\b(?:insult\w*|injur\w*)\b/u.test(message)
        || /\bne\b.{0,35}\b(?:insult\w*|injur\w*)\b.{0,20}\b(?:plus|pas)\b/u.test(message)
        || /\bpas\s+d['’]?insult\w*/u.test(message);
}

async function rememberNoInsultsPreference(jid, text) {
    const contact = normalizeJid(jid || '');
    if (!contact || !asksToStopInsults(text)) return;
    const memory = relationshipCache.get(contact)
        || await readJsonFile(relationshipFilePath(contact), { level: 0, updatedAt: 0 });
    if (memory.avoidInsults) {
        relationshipCache.set(contact, memory);
        return;
    }
    const updated = { ...memory, avoidInsults: true, updatedAt: Date.now() };
    relationshipCache.set(contact, updated);
    await writeJsonFile(relationshipFilePath(contact), updated).catch(error => {
        console.warn('[Célia mémoire] Préférence de ton non sauvegardée:', error.message);
    });
}

async function updateRelationshipMemory(jid, text) {
    const contact = normalizeJid(jid || '');
    if (!contact) return { level: 0, context: '' };
    await rememberNoInsultsPreference(contact, text);
    const message = String(text || '').toLocaleLowerCase('fr');
    const kind = /\b(merci|t'es gentil|tu es gentil|tu es adorable|je t'appr[eé]cie|tu m'as aid[eé]|tu assures|tu me fais rire|prends soin de toi)\b/.test(message)
        ? 1
        : /\b(tais-toi|ferme-la|idiot|stupide|d[eé]gage|je te d[eé]teste|sale)\b/.test(message) ? -1 : 0;
    let memory = relationshipCache.get(contact);
    if (!memory) memory = await readJsonFile(relationshipFilePath(contact), { level: 0, updatedAt: 0 });
    const level = kind ? Math.max(0, Math.min(5, Number(memory.level || 0) + kind)) : Number(memory.level || 0);
    if (kind) {
        memory = { ...memory, level, updatedAt: Date.now() };
        await writeJsonFile(relationshipFilePath(contact), memory).catch(error => {
            console.warn('[Célia mémoire] Relation non sauvegardée:', error.message);
        });
    }
    relationshipCache.set(contact, memory);
    const contextParts = [level >= 4 ? 'Vous êtes devenus proches au fil de vos échanges. Reste affectueuse sans être envahissante.'
        : level >= 2 ? 'Vous avez déjà une bonne entente. Garde un ton familier et chaleureux.'
            : level === 1 ? 'Vous commencez à bien vous entendre. Reste ouverte et naturelle.' : ''];
    if (memory.avoidInsults) contextParts.push('Cette personne t’a demandé d’arrêter les insultes. Ne l’insulte plus, même pour rire ou en réponse à une provocation. Reste calme et réponds au sujet.');
    return { level, context: contextParts.filter(Boolean).join(' '), avoidInsults: Boolean(memory.avoidInsults) };
}

function addStatusContact(contacts, contact) {
    for (const value of [contact?.id, contact?.jid, contact?.phoneNumber]) {
        const jid = normalizeJid(value || '');
        // Limit daily status delivery to WhatsApp phone contacts, never group members or LIDs.
        if (jid.endsWith('@s.whatsapp.net')) contacts.add(jid);
    }
}

function escapeXml(value) {
    return String(value).replace(/[&<>"']/g, character => ({
        '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;',
    })[character]);
}

async function makeStatusCard(text) {
    const safeText = escapeXml(limitReplyLength(text, 120));
    const words = safeText.split(/\s+/);
    const lines = [];
    let line = '';
    for (const word of words) {
        if (`${line} ${word}`.trim().length > 24 && line) {
            lines.push(line);
            line = word;
        } else line = `${line} ${word}`.trim();
    }
    if (line) lines.push(line);
    const textLines = lines.slice(0, 5).map((part, index) =>
        `<text x="540" y="${650 + index * 78}" text-anchor="middle" font-family="Arial,sans-serif" font-size="54" font-weight="600" fill="#fff">${part}</text>`
    ).join('');
    const svg = Buffer.from(`<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="1920"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop stop-color="#161b2e"/><stop offset=".55" stop-color="#4f46a5"/><stop offset="1" stop-color="#bd618d"/></linearGradient></defs><rect width="100%" height="100%" fill="url(#g)"/><circle cx="540" cy="510" r="88" fill="#ffffff" fill-opacity=".13"/><text x="540" y="535" text-anchor="middle" font-family="Arial,sans-serif" font-size="84" font-weight="700" fill="#fff">C</text><text x="540" y="320" text-anchor="middle" font-family="Arial,sans-serif" font-size="34" letter-spacing="8" fill="#ffffff" fill-opacity=".78">CÉLIA</text>${textLines}</svg>`);
    return sharp(svg).png().toBuffer();
}

async function publishDailyStatus(celia, config, contacts) {
    if (config.DAILY_STATUS_ENABLED === false || !contacts.size) return;
    if (statusPublishing.has(celia)) return;
    statusPublishing.add(celia);
    try {
    const now = new Date();
    const timeZone = config.DAILY_STATUS_TIME_ZONE || 'Africa/Libreville';
    const day = todayInTimeZone(timeZone);
    const clockParts = new Intl.DateTimeFormat('en-GB', {
        timeZone, hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
    }).formatToParts(now);
    const hour = Number(clockParts.find(part => part.type === 'hour')?.value || 0);
    const minute = Number(clockParts.find(part => part.type === 'minute')?.value || 0);
    const hours = [...new Set((config.DAILY_STATUS_HOURS || [config.DAILY_STATUS_HOUR ?? 10])
        .map(Number).filter(value => Number.isInteger(value) && value >= 0 && value <= 23))].sort((a, b) => a - b);
    if (!hours.length) return;

    const state = await readJsonFile(statusStatePath, {});
    const accountId = normalizeJid(celia.user?.id || celia.user?.phoneNumber || 'unknown');
    const previous = state[accountId];
    const todayState = typeof previous === 'object' && previous?.day === day
        ? previous
        : { day, slots: previous === day ? [0] : [] };
    const postedSlots = new Set(Array.isArray(todayState.slots) ? todayState.slots : []);
    const dueSlot = hours.findIndex((slotHour, index) => !postedSlots.has(index)
        && (hour > slotHour || (hour === slotHour && minute >= 0)));
    if (dueSlot < 0) return;

    promptPromiseStatus ||= readFile(promptPath, 'utf8');
    const prompt = await promptPromiseStatus;
    const phrase = await generateReply(
        prompt,
        [],
        'Célia',
        'Écris une pensée ou une petite phrase chaleureuse pour mon statut WhatsApp du jour. Une phrase courte, naturelle, sans emoji sauf si cela convient vraiment. Réponds uniquement avec cette phrase.',
        config,
    );
    if (!phrase) return;

    const statusJidList = [...contacts].filter(jid => jid !== accountId);
    if (!statusJidList.length) return;
    // Alternate text and image stories across the five daily publishing slots.
    const dayNumber = Number(day.replaceAll('-', ''));
    if ((dayNumber + dueSlot) % 2 === 0) {
        await celia.sendMessage('status@broadcast', {
            image: await makeStatusCard(phrase),
            mimetype: 'image/png',
            caption: phrase,
        }, { statusJidList, broadcast: true });
    } else {
        await celia.sendMessage('status@broadcast', { text: phrase }, {
            statusJidList,
            broadcast: true,
            backgroundColor: '#302a55',
            font: 2,
        });
    }
    todayState.slots = [...postedSlots, dueSlot];
    state[accountId] = todayState;
    await writeJsonFile(statusStatePath, state);
    console.info(`[Célia statut] Story ${dueSlot + 1}/${hours.length} publiée pour ${day}.`);
    } finally {
        statusPublishing.delete(celia);
    }
}

let promptPromiseStatus;
const statusTimers = new WeakMap();
const statusPublishing = new WeakSet();

async function getRegistrations() {
    registrationsPromise ||= readFile(registrationsPath, 'utf8')
        .then(content => {
            const stored = JSON.parse(content);
            return new Map((Array.isArray(stored) ? stored : []).map(entry => {
                if (typeof entry === 'string') return [normalizeJid(entry), { jid: normalizeJid(entry), aliases: [normalizeJid(entry)], name: '' }];
                const jid = normalizeJid(entry?.jid || '');
                return jid ? [jid, { ...entry, jid, aliases: [...new Set([jid, ...(entry.aliases || []).map(normalizeJid)])] }] : null;
            }).filter(Boolean));
        })
        .catch(async error => {
            if (error.code !== 'ENOENT') console.error('[Célia inscriptions] Lecture impossible:', error.message);
            return new Map();
        });
    return registrationsPromise;
}

async function saveRegistrations(registrations) {
    await mkdir(new URL('./data/', import.meta.url), { recursive: true });
    const temporaryPath = `${registrationsPath}.tmp`;
    await writeFile(temporaryPath, JSON.stringify([...registrations.values()], null, 2), { mode: 0o600 });
    await rename(temporaryPath, registrationsPath);
}

function findRegisteredContact(registrations, ids) {
    const wanted = new Set(ids.map(normalizeJid));
    for (const contact of registrations.values()) {
        if ((contact.aliases || [contact.jid]).some(alias => wanted.has(normalizeJid(alias)))) return contact;
    }
    return null;
}

function isRegistrationMessage(text) {
    return /^(?:enregistr[eé](?:\s+(?:mon|ton|le|ce)\s+num[eé]ro)?|c['’]est\s+(?:fait|bon)|j['’]ai\s+(?:enregistr[eé]|sauvegard[eé])(?:\s+(?:mon|ton|le)\s+num[eé]ro)?|num[eé]ro\s+enregistr[eé])(?:\s*[.!])?$/i.test(text.trim());
}

function isUnregistrationMessage(text) {
    return /^(?:se d[eé]sinscrire|d[eé]sinscrire|stop)$/i.test(text.trim());
}

function isCeliaPhotoRequest(text) {
    return /\b(?:envoie(?:-moi|\s+)?|montre(?:-moi|\s+)?|partage(?:-moi|\s+)?|balance(?:-moi|\s+)?|envoi(?:e)?\s+de)\b[\s\S]{0,70}\b(?:photo(?:s)?|image(?:s)?|selfie(?:s)?)\b/i.test(text)
        || /\b(?:peux|pourrais)-tu\s+m['’]envoyer\b[\s\S]{0,50}\b(?:photo(?:s)?|image(?:s)?|selfie(?:s)?)\b/i.test(text)
        || /\b(?:ta|tes|une|plusieurs|toutes?\s+les)\s+(?:photo(?:s)?|image(?:s)?|selfie(?:s)?)\b/i.test(text);
}

function isImageCreationRequest(text) {
    const value = String(text || '');
    const asksToCreate = /\b(?:g[eé]n[eè]re|cr[eé]e|fabrique|dessine|imagine|produis|fais(?:-moi|\s+moi)?)\b[\s\S]{0,100}\b(?:image|photo|illustration|visuel|dessin|logo|affiche)\b/i.test(value)
        || /\b(?:je veux|j'aimerais|peux-tu me faire|pourrais-tu me faire)\s+(?:une?|des?)?\s*(?:image|photo|illustration|visuel|dessin|logo|affiche)\b/i.test(value);
    const asksToEdit = /\b(?:modifie|retouche|transforme|change|am[eé]liore|efface|ajoute|remplace|d[eé]toure)\b[\s\S]{0,100}\b(?:image|photo|illustration|visuel|dessin|fond|arrière.plan)\b/i.test(value);
    return asksToCreate || asksToEdit;
}

function isMusicDownloadRequest(text) {
    return /\b(?:t[eé]l[eé]charge|t[eé]l[eé]charger|download|envoie|envoie-moi|trouve|cherche|r[eé]cup[eè]re)\b[\s\S]{0,100}\b(?:musique|son|chanson|morceau|audio|mp3|titre)\b/i.test(String(text || ''))
        || (/\b(?:t[eé]l[eé]charge|download|r[eé]cup[eè]re)\b/i.test(String(text || '')) && /(?:youtube\.com|youtu\.be)/i.test(String(text || '')))
        || /^(?:\.song|!song|\/song)\s+\S/i.test(String(text || '').trim());
}

function isCeliaVideoRequest(text) {
    return /\b(?:envoie|montre|partage|balance|envoi)\b[\s\S]{0,60}\b(?:vid[eé]o|clip)\b/i.test(text)
        || /\b(?:ta|une)\s+vid[eé]o\b/i.test(text);
}

function isMultipleCeliaPhotosRequest(text) {
    return /\b(?:plusieurs|toutes?(?:\s+les)?|quelques|des|tes|photos|images|selfies)\b/i.test(text)
        || /\b(?:2|3|4|5|plusieurs)\s+(?:photo|image|selfie)/i.test(text);
}

function shufflePhotoPaths(photoPaths) {
    const shuffled = [...photoPaths];
    for (let index = shuffled.length - 1; index > 0; index--) {
        const swapIndex = Math.floor(Math.random() * (index + 1));
        [shuffled[index], shuffled[swapIndex]] = [shuffled[swapIndex], shuffled[index]];
    }
    return shuffled;
}

function chooseCeliaPhoto(photoPaths, contactJid) {
    const previous = lastCeliaPhotoByContact.get(contactJid);
    const alternatives = photoPaths.filter(photoPath => photoPath !== previous);
    const choices = alternatives.length ? alternatives : photoPaths;
    const chosen = choices[Math.floor(Math.random() * choices.length)];
    if (chosen) lastCeliaPhotoByContact.set(contactJid, chosen);
    if (lastCeliaPhotoByContact.size > 2000) {
        const oldestContact = lastCeliaPhotoByContact.keys().next().value;
        lastCeliaPhotoByContact.delete(oldestContact);
    }
    return chosen;
}

async function getCeliaPhotos(config) {
    const baseDir = path.dirname(fileURLToPath(import.meta.url));
    const configured = Array.isArray(config.CELIA_PHOTO_PATHS) && config.CELIA_PHOTO_PATHS.length
        ? config.CELIA_PHOTO_PATHS
        : [config.CELIA_PHOTO_PATH || 'media/celia-photo.jpg'];
    const photosDir = path.resolve(baseDir, config.CELIA_PHOTOS_DIR || 'media/celia-photos');
    let extraPhotos = [];
    try {
        extraPhotos = (await readdir(photosDir, { withFileTypes: true }))
            .filter(entry => entry.isFile() && /\.(?:jpe?g|png|webp)$/i.test(entry.name))
            .map(entry => path.join(photosDir, entry.name))
            .sort((a, b) => a.localeCompare(b));
    } catch (error) {
        if (error.code !== 'ENOENT') throw error;
    }
    return [...new Set([...configured.map(file => path.resolve(baseDir, file)), ...extraPhotos])];
}

async function getCeliaVideos(config) {
    const baseDir = path.dirname(fileURLToPath(import.meta.url));
    const videosDir = path.resolve(baseDir, config.CELIA_VIDEOS_DIR || 'media/celia-videos');
    let videos = [];
    try {
        videos = (await readdir(videosDir, { withFileTypes: true }))
            .filter(entry => entry.isFile() && /\.(?:mp4|mov|webm)$/i.test(entry.name))
            .map(entry => path.join(videosDir, entry.name))
            .sort((a, b) => a.localeCompare(b));
    } catch (error) {
        if (error.code !== 'ENOENT') throw error;
    }
    if (!videos.length && config.CELIA_VIDEO_PATH) {
        const fallback = path.resolve(baseDir, config.CELIA_VIDEO_PATH);
        try { await readFile(fallback); videos.push(fallback); }
        catch (error) { if (error.code !== 'ENOENT') throw error; }
    }
    return videos;
}

function chooseRandomMediaPath(paths, previousByContact, contactJid) {
    if (!paths.length) return null;
    const previous = previousByContact.get(contactJid);
    const options = paths.length > 1 ? paths.filter(item => item !== previous) : paths;
    const chosen = options[Math.floor(Math.random() * options.length)];
    if (contactJid) previousByContact.set(contactJid, chosen);
    return chosen;
}

async function sendCeliaPhoto(celia, chatId, message, config, contactJid, multiple = false) {
    const photos = await getCeliaPhotos(config);
    const selected = multiple ? shufflePhotoPaths(photos) : [chooseRandomMediaPath(photos, lastCeliaPhotoByContact, contactJid)].filter(Boolean);
    let sent = 0;
    for (const photoPath of selected) {
        const photo = await readFile(photoPath);
        const extension = path.extname(photoPath).toLowerCase();
        await celia.sendMessage(chatId, {
            image: photo,
            mimetype: extension === '.png' ? 'image/png' : extension === '.webp' ? 'image/webp' : 'image/jpeg',
        }, sent === 0 && message ? { quoted: message } : {});
        sent++;
    }
    if (!sent) await celia.sendMessage(chatId, { text: 'Je n’ai pas de photo configurée pour le moment.' }, message ? { quoted: message } : {});
}

async function createOrEditImage(image, mimeType, prompt, config) {
    const models = [...new Set([
        config.GEMINI_IMAGE_MODEL || 'gemini-nano-banana-3',
        ...(Array.isArray(config.GEMINI_IMAGE_MODEL_FALLBACKS) ? config.GEMINI_IMAGE_MODEL_FALLBACKS : ['gemini-3.1-flash-image']),
    ].filter(Boolean))];
    const input = [];
    if (image?.length) input.push({ type: 'image', mime_type: mimeType || 'image/jpeg', data: image.toString('base64') });
    input.push({ type: 'text', text: `${prompt.trim()}\nRetourne une image correspondant à la demande. Ne réponds pas uniquement par du texte.` });
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), config.GEMINI_IMAGE_TIMEOUT_MS || 120_000);
    try {
        let lastError;
        for (const model of models) {
            const response = await fetchWithGeminiKeyFallback('https://generativelanguage.googleapis.com/v1beta/interactions', {
                method: 'POST',
                headers: { 'content-type': 'application/json', 'Api-Revision': '2026-05-20' },
                body: JSON.stringify({
                    model,
                    input,
                    response_format: { type: 'image', mime_type: 'image/png', image_size: '1K' },
                }),
                signal: controller.signal,
            }, config, 'analysis');
            if (!response.ok) {
                const detail = (await response.text()).slice(0, 300);
                lastError = new Error(`Génération d’image Gemini HTTP ${response.status}${detail ? `: ${detail}` : ''}`);
                if (![404, 429, 500, 502, 503, 504].includes(response.status)) throw lastError;
                continue;
            }
            const result = await response.json();
            const imageData = result.output_image?.data
                || result.steps?.flatMap(step => step.content || [])
                    .filter(part => part.type === 'image' && part.data).at(-1)?.data;
            if (!imageData) {
                lastError = new Error(`Le modèle ${model} n’a renvoyé aucun fichier image.`);
                continue;
            }
            const output = Buffer.from(imageData, 'base64');
            if (output.length > 20 * 1024 * 1024) throw new Error('Image générée trop volumineuse pour WhatsApp.');
            return output;
        }
        throw lastError || new Error('Aucun modèle image Gemini disponible.');
    } finally {
        clearTimeout(timeout);
    }
}

function getMusicSearchQuery(text) {
    return String(text || '')
        .replace(/^(?:\.song|!song|\/song)\s*/i, '')
        .replace(/\b(?:c[eé]lia|s'il te pla[iî]t|stp|moi|cette|ce|cet|t[eé]l[eé]charge(?:-moi)?|t[eé]l[eé]charger|download|envoie(?:-moi)?|trouve(?:-moi)?|cherche(?:-moi)?|r[eé]cup[eè]re(?:-moi)?|la musique|une musique|le son|un son|la chanson|une chanson|le morceau|un morceau|en mp3)\b/gi, ' ')
        .replace(/\s+/g, ' ').trim();
}

async function downloadMusicFromYouTube(query) {
    const directUrl = String(query).match(/https?:\/\/(?:www\.)?(?:youtube\.com|youtu\.be)\/\S+/i)?.[0];
    let video = null;
    if (directUrl && ytdl.validateURL(directUrl)) video = { url: directUrl };
    else {
        const search = await ytSearch(query);
        video = search.videos?.find(item => item.seconds > 0 && item.seconds <= 8 * 60);
    }
    if (!video?.url || !ytdl.validateURL(video.url)) throw new Error('Aucun morceau court trouvé pour cette recherche.');
    const info = await ytdl.getInfo(video.url);
    if (Number(info.videoDetails?.lengthSeconds || 0) > 8 * 60) throw new Error('Ce morceau dépasse la durée autorisée pour l’envoi WhatsApp.');
    const stream = ytdl.downloadFromInfo(info, { quality: 'highestaudio', filter: 'audioonly', highWaterMark: 1 << 20 });
    const chunks = [];
    let size = 0;
    for await (const chunk of stream) {
        size += chunk.length;
        if (size > 24 * 1024 * 1024) {
            stream.destroy(new Error('Le fichier audio est trop volumineux.'));
            throw new Error('Le fichier audio est trop volumineux.');
        }
        chunks.push(chunk);
    }
    const source = Buffer.concat(chunks);
    const audio = await runFfmpegBuffer(source, ['-vn', '-ac', '2', '-b:a', '128k', '-f', 'mp3', 'pipe:1'], 15 * 1024 * 1024, 90_000);
    return { audio, title: String(info.videoDetails?.title || video.title).slice(0, 120), url: video.url };
}

async function handleImageCreationRequest(celia, chatId, message, text, config) {
    const image = unwrapMessage(message.message).imageMessage;
    if (/\b(?:modifie|retouche|transforme|change|am[eé]liore|efface|ajoute|remplace|d[eé]toure)\b/i.test(text) && !image) {
        await celia.sendMessage(chatId, { text: 'Envoie l’image à modifier avec ta consigne dans le même message.' }, { quoted: message });
        return true;
    }
    let source = null;
    let mimeType = 'image/jpeg';
    if (image) {
        source = await downloadMediaMessage(message, 'buffer', {}, { logger: console, reuploadRequest: celia.updateMediaMessage });
        mimeType = String(image.mimetype || mimeType).split(';')[0].trim();
    }
    const prompt = text.replace(/@?c[eé]lia/ig, '').trim();
    const generated = await createOrEditImage(source, mimeType, prompt, config);
    await celia.sendMessage(chatId, { image: generated, mimetype: 'image/png', caption: 'Voilà.' }, { quoted: message });
    return true;
}

async function handleMusicDownloadRequest(celia, chatId, message, text) {
    const query = getMusicSearchQuery(text);
    if (!query) {
        await celia.sendMessage(chatId, { text: 'Envoie le nom du morceau et de l’artiste que tu cherches.' }, { quoted: message });
        return true;
    }
    const { audio, title } = await downloadMusicFromYouTube(query);
    await celia.sendMessage(chatId, { audio, mimetype: 'audio/mpeg', fileName: `${title.replace(/[\\/:*?"<>|]/g, '').slice(0, 80)}.mp3`, ptt: false }, { quoted: message });
    return true;
}

async function sendCeliaVideo(celia, chatId, message, config, contactJid) {
    const videos = await getCeliaVideos(config);
    const videoPath = chooseRandomMediaPath(videos, lastCeliaVideoByContact, contactJid);
    if (!videoPath) {
        await celia.sendMessage(chatId, { text: 'Je n’ai pas de vidéo configurée pour le moment.' }, message ? { quoted: message } : {});
        return;
    }
    const extension = path.extname(videoPath).toLowerCase();
    await celia.sendMessage(chatId, {
        video: await readFile(videoPath),
        mimetype: extension === '.webm' ? 'video/webm' : extension === '.mov' ? 'video/quicktime' : 'video/mp4',
    }, message ? { quoted: message } : {});
}

function hasBusyCommitment(text) {
    return /\b(?:je\s+suis\s+)?(?:occup[eé]e?|en\s+route|j['’]arrive|je\s+viens|je\s+suis\s+l[aà]|je\s+te\s+recontacte|je\s+te\s+rappelle|je\s+réponds?\s+(?:après|plus\s+tard)|je\s+parle\s+après|je\s+finis\s+(?:ça|un\s+truc)\s+et\s+je\s+te\s+réponds?)\b/i.test(text);
}

function cancelDmFollowups(jid) {
    for (const [messageId, followup] of pendingDmFollowups) {
        if (followup.jid !== jid) continue;
        const timer = dmFollowupTimers.get(messageId);
        if (timer) clearTimeout(timer);
        dmFollowupTimers.delete(messageId);
        pendingDmFollowups.delete(messageId);
    }
}

async function generateReply(prompt, history, speaker, messageText, config) {
    if (!hasGeminiApiKey(config)) {
        throw new Error('Clé Gemini absente de la configuration.');
    }

    // Les quotas Gemini sont appliqués par projet et par modèle, pas par clé.
    // Si le modèle principal est limité, basculer vers un modèle actuellement
    // disponible évite de laisser le message sans réponse.
    const models = [...new Set([
        config.GEMINI_MODEL,
        ...(Array.isArray(config.GEMINI_MODEL_FALLBACKS)
            ? config.GEMINI_MODEL_FALLBACKS
            : ['gemini-3.1-flash-lite']),
    ].filter(Boolean))];
    const contextHistory = history.slice(-20);
    const currentTime = new Intl.DateTimeFormat('fr-GA', {
        dateStyle: 'full', timeStyle: 'short', timeZone: config.TIME_ZONE || 'Africa/Libreville',
    }).format(new Date());
    const currentEventsRequest = /\bactualit[eé]s?\b|\b(?:quoi de neuf|nouvelles? du jour|infos? (?:du jour|r[eé]centes?)|derni[eè]res? nouvelles?|ce qui se passe dans le monde|[eé]v[eé]nements? r[eé]cents?)\b/i.test(messageText);
    const recentAssistantReplies = history.filter(item => item?.role === 'model')
        .slice(-5).flatMap(item => item.parts || [])
        .map(part => String(part?.text || '').trim().slice(0, 180)).filter(Boolean);
    const repetitionNote = recentAssistantReplies.length
        ? `\n\nÉVITE LES RÉPÉTITIONS\nTes réponses récentes étaient :\n${recentAssistantReplies.map(reply => `- ${reply}`).join('\n')}\nN’en reprends pas les débuts ni les formules. Réponds d’abord au fond du dernier message; varie le vocabulaire naturellement, sans remplacer une réponse précise par une paraphrase vague.`
        : '\n\nÉVITE LES RÉPÉTITIONS\nRéponds directement au dernier message et varie tes formulations. N’ajoute pas de phrase passe-partout si elle n’apporte rien.';
    let lastError;
    for (const model of models) {
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), 20_000);
        try {
            const response = await fetchWithGeminiKeyFallback(
                `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`,
                {
                    method: 'POST',
                    headers: { 'content-type': 'application/json' },
                    body: JSON.stringify({
                        systemInstruction: { parts: [{ text: `${prompt}\n\nDATE ET HEURE ACTUELLES\nNous sommes le ${currentTime} (fuseau Africa/Libreville). Utilise cette date pour comprendre « aujourd’hui », les échéances et les anniversaires. Ne prétends pas connaître une actualité récente sans vérification.${currentEventsRequest ? '\nLa demande porte sur des informations récentes : vérifie-les avec la recherche Google activée pour cette requête. Reste brève et cite au moins une source consultée.' : ''}\n\nCONTINUITÉ DE CONVERSATION — PRIORITÉ\nL’historique ci-dessous est le fil de la conversation, dans l’ordre. Les messages de l’utilisateur et tes réponses précédentes sont distincts : ne confonds jamais qui a dit quoi. Avant d’écrire, identifie mentalement le sujet en cours, la dernière question posée, ce que la personne attend et les éléments déjà établis. Réponds précisément au dernier message en tenant compte de ce contexte, même s’il est très court (« oui », « pourquoi ? », « et après ? »). Reste sur le sujet déjà engagé tant que la personne ne l’a pas changé ou terminé. Ne lance pas un nouveau sujet, ne réponds pas à côté, ne répète pas une réponse déjà donnée et ne prétends pas qu’une étape est faite si elle ne l’est pas. Si la personne reprend un sujet après une pause, repars des derniers échanges pertinents au lieu de recommencer la conversation. Ne contredis pas les informations établies; si tu as fait une erreur, corrige-la simplement. Si une référence reste vraiment ambiguë malgré l’historique, pose une seule question courte plutôt que d’inventer.\n\nFORMAT DE RÉPONSE\nFais un seul envoi, directement utile, de une ou deux phrases courtes (environ 180 caractères maximum). N’ajoute ni deuxième message, ni conclusion, ni relance, ni détail hors sujet. Développe seulement si la personne demande explicitement une explication détaillée.${repetitionNote}` }] },
                        contents: [
                            ...contextHistory.map(({ role, parts }) => ({ role, parts })),
                            { role: 'user', parts: [{ text: `${speaker}: ${messageText}` }] },
                        ],
                        ...(currentEventsRequest && config.GEMINI_SEARCH_CURRENT_EVENTS !== false ? { tools: [{ google_search: {} }] } : {}),
                        generationConfig: { maxOutputTokens: 110, temperature: 0.55 },
                    }),
                    signal: controller.signal,
                },
                config,
            );
            if (!response.ok) {
                const details = (await response.text()).slice(0, 220);
                lastError = new Error(`Gemini ${model} HTTP ${response.status}${details ? `: ${details}` : ''}`);
                console.warn(`[Célia IA] ${model} HTTP ${response.status}; bascule vers le modèle de secours.`);
                if (![404, 429, 500, 502, 503, 504].includes(response.status)) break;
                continue;
            }
            const result = await response.json();
            const answer = result.candidates?.[0]?.content?.parts
                ?.map(part => part.text || '')
                .join('')
                .trim() || null;
            if (answer) {
                if (currentEventsRequest && config.GEMINI_SEARCH_CURRENT_EVENTS !== false) {
                    const chunks = result.candidates?.[0]?.groundingMetadata?.groundingChunks || [];
                    const source = chunks.find(chunk => chunk.web?.uri)?.web;
                    if (source?.uri) return `${answer}\nSource : ${source.title || source.uri} — ${source.uri}`;
                }
                return answer;
            }
            lastError = new Error(`Gemini ${model} a renvoyé une réponse vide.`);
        } catch (error) {
            lastError = new Error(`Gemini ${model} indisponible: ${error.message}`);
            console.warn(`[Célia IA] ${model} indisponible; essai du modèle de secours.`);
        } finally {
            clearTimeout(timeout);
        }
    }
    throw lastError || new Error('Aucun modèle Gemini disponible.');
}

async function transcribeAudio(audio, mimeType, config) {
    const models = [...new Set([
        config.GEMINI_TRANSCRIBE_MODEL,
        config.GEMINI_MODEL,
        'gemini-3.5-flash-lite',
    ].filter(Boolean))];
    for (const model of models) {
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), config.AUDIO_TRANSCRIBE_TIMEOUT_MS || 60000);
        try {
            const response = await fetchWithGeminiKeyFallback(
                `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent`, {
                    method: 'POST',
                    headers: { 'content-type': 'application/json' },
                    body: JSON.stringify({
                        contents: [{ role: 'user', parts: [
                            { text: 'Écoute attentivement cette note vocale WhatsApp. Transcris fidèlement toutes les paroles audibles en français, en gardant les noms et expressions. Si le message est dans une autre langue, transcris-le dans sa langue d’origine. Réponds uniquement avec les paroles entendues.' },
                            { inline_data: { mime_type: mimeType || 'audio/ogg', data: audio.toString('base64') } },
                        ] }],
                        generationConfig: { maxOutputTokens: 1200, temperature: 0.1 },
                    }),
                    signal: controller.signal,
                }, config, 'analysis');
            if (!response.ok) {
                const detail = (await response.text()).slice(0, 300);
                console.error(`[Célia transcription] ${model} HTTP ${response.status}: ${detail}`);
                continue;
            }
            const result = await response.json();
            const transcript = result.candidates?.[0]?.content?.parts
                ?.map(part => part.text || '').join(' ').trim() || '';
            if (transcript) return transcript;
            console.warn(`[Célia transcription] ${model} a renvoyé une transcription vide; essai du modèle suivant.`);
        } catch (error) {
            console.error(`[Célia transcription] Échec de ${model}:`, error.message);
        } finally {
            clearTimeout(timeout);
        }
    }
    return '';
}

async function describeImage(image, mimeType, caption, config) {
    const response = await fetchWithGeminiKeyFallback(
        `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(config.GEMINI_MODEL)}:generateContent`,
        {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({
                contents: [{ role: 'user', parts: [
                    { text: `Décris cette image en français pour que Célia comprenne le contexte du groupe. Lis le texte visible si possible. Légende éventuelle : ${caption || '(aucune)'}` },
                    { inline_data: { mime_type: mimeType, data: image.toString('base64') } },
                ] }],
                generationConfig: { maxOutputTokens: 180, temperature: 0.3 },
            }),
        },
        config,
        'analysis',
    );
    if (!response.ok) {
        console.error(`[Célia vision] Gemini HTTP ${response.status}`);
        return '';
    }
    const result = await response.json();
    return result.candidates?.[0]?.content?.parts?.map(part => part.text || '').join('').trim() || '';
}

function runFfmpegBuffer(input, args, maxOutputBytes = 12 * 1024 * 1024, timeoutMs = 20_000) {
    return new Promise((resolve, reject) => {
        const ffmpeg = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-i', 'pipe:0', ...args]);
        const chunks = [];
        let outputBytes = 0;
        const timeout = setTimeout(() => {
            ffmpeg.kill('SIGKILL');
            reject(new Error('La conversion vidéo a dépassé le délai autorisé.'));
        }, timeoutMs);
        ffmpeg.stdout.on('data', chunk => {
            outputBytes += chunk.length;
            if (outputBytes > maxOutputBytes) {
                ffmpeg.kill('SIGKILL');
                return;
            }
            chunks.push(chunk);
        });
        ffmpeg.stderr.on('data', () => {});
        ffmpeg.on('error', error => {
            clearTimeout(timeout);
            reject(error);
        });
        ffmpeg.on('close', code => {
            clearTimeout(timeout);
            if (outputBytes > maxOutputBytes) return reject(new Error('Le GIF généré est trop volumineux.'));
            if (code !== 0) return reject(new Error(`La conversion vidéo a échoué (ffmpeg ${code}).`));
            resolve(Buffer.concat(chunks));
        });
        ffmpeg.stdin.on('error', () => {});
        ffmpeg.stdin.end(input);
    });
}

async function analyzeShortVideo(celia, message, videoMessage, config, caption = '') {
    const maxSeconds = Math.min(6, Number(config.MAX_ANALYZED_VIDEO_SECONDS) || 6);
    const duration = Number(videoMessage?.seconds || 0);
    if (duration > maxSeconds) return { tooLong: true, description: '' };
    const video = await downloadMediaMessage(message, 'buffer', {}, {
        logger: console,
        reuploadRequest: celia.updateMediaMessage,
    });
    if (!video?.length || video.length > (config.MAX_VIDEO_INPUT_BYTES || 20 * 1024 * 1024)) {
        throw new Error('Vidéo vide ou trop volumineuse.');
    }
    const gif = await runFfmpegBuffer(video, [
        '-t', String(maxSeconds), '-vf', 'fps=2,scale=256:-1:flags=lanczos',
        '-loop', '0', '-f', 'gif', 'pipe:1',
    ]);
    const metadata = await sharp(gif, { animated: true }).metadata();
    const frames = Math.max(1, Math.min(12, Number(metadata.pages) || 1));
    const columns = 4;
    const tileWidth = 256;
    const tileHeight = 192;
    const tiles = [];
    for (let index = 0; index < frames; index++) {
        const frame = await sharp(gif, { page: index })
            .resize(tileWidth, tileHeight, { fit: 'contain', background: '#111111' })
            .jpeg({ quality: 78 }).toBuffer();
        tiles.push({ input: frame, left: (index % columns) * tileWidth, top: Math.floor(index / columns) * tileHeight });
    }
    const sheet = await sharp({
        create: { width: columns * tileWidth, height: Math.ceil(frames / columns) * tileHeight, channels: 3, background: '#111111' },
    }).composite(tiles).png().toBuffer();
    const description = await describeImage(sheet, 'image/png',
        `Planche chronologique extraite d’une vidéo de ${duration || maxSeconds} secondes. ${caption || ''}`, config);
    return { tooLong: false, description, gifBytes: gif.length };
}

function adminIntent(text) {
    const value = text.toLocaleLowerCase('fr');
    if (/(arr[eê]te|stop|d[eé]sactive|coupe).{0,35}(souhait|dire|message de )?bienvenue|ne (dis|souhaite) plus bienvenue/.test(value)) return 'welcome-off';
    if (/(active|reprends?|recommence|remets?).{0,35}bienvenue|recommence [aà] souhaiter la bienvenue/.test(value)) return 'welcome-on';
    if (/(arr[eê]te|stop|d[eé]sactive|coupe).{0,35}(anti.?lien|liens? dans le groupe)|autorise.{0,30}liens?/.test(value)) return 'antilink-off';
    if (/(active|mets|remets?).{0,35}anti.?lien|bloque.{0,25}liens?/.test(value)) return 'antilink-on';
    if (/(arr[eê]te|stop|refuse|d[eé]sactive).{0,45}(demande|requ[eê]te).{0,25}(groupe|entrer)|n'accepte plus.{0,35}demande/.test(value)) return 'join-requests-off';
    if (/(accepte|valide|approuve|active).{0,45}(demande|requ[eê]te).{0,25}(groupe|entrer)|accepte.{0,30}rejoindre le groupe/.test(value)) return 'join-requests-on';
    if (/\b(ferme|verrouille|cl[oô]ture)\b/.test(value) && /\b(groupe|discussion)\b/.test(value)) return 'close';
    if (/\b(ouvre|d[eé]verrouille|rouvre)\b/.test(value) && /\b(groupe|discussion)\b/.test(value)) return 'open';
    if (/\b(infos?|informations|description|membres)\b/.test(value) && /\b(groupe|discussion)\b/.test(value)) return 'group-info';
    if (/(renouvelle|r[eé]initialise|change|r[eé]voque).{0,35}(lien|invitation)/.test(value)) return 'new-link';
    if (/(mentionne|identifie|tag(?:ue)?).{0,35}(tout le monde|tous les membres|tout le groupe)|(?:tout le monde|tous les membres).{0,25}(mentionne|identifie|tag)/.test(value)) return 'tag-all';
    if (/^(?:@?C[eé]lia[, ]*)?(?:cache|masque|mentionne discr[eè]tement).{0,35}(tout le monde|tout le groupe|les membres)/i.test(String(text || '').trim())) return 'hide-tag';
    if (/\b(lien|invitation)\b/.test(value) && /\b(groupe|partage|envoi|invite)\b/.test(value)) return 'invite';
    if (/\b(retire|enl[eè]ve|supprime|d[eé]met)\b/.test(value) && /\b(admin|administrat\w*|droits? d['’ ]?admin)\b/.test(value)) return 'demote';
    if (/\b(promouv\w*|nomm\w*|passe\w*|ajoute\w*)\b/.test(value) && /\b(admin|administrat\w*)\b/.test(value)) return 'promote';
    if (/\b(exclu\w*|expulse\w*|kick|banni\w*)\b/.test(value)
        || (/\b(supprime\w*|retire\w*)\b/.test(value)
            && /\b(personne|quelqu'un|quelqu’un|membre|utilisateur|participant|du groupe|le groupe)\b/.test(value))) return 'remove';
    return null;
}

function normalizeGroupName(value) {
    return String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
        .toLocaleLowerCase('fr').replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
}

async function findNamedGroup(celia, text) {
    if (!/\bgroupe\b/i.test(text) || typeof celia.groupFetchAllParticipating !== 'function') return null;
    const search = normalizeGroupName(text);
    const groups = await celia.groupFetchAllParticipating();
    const matches = Object.entries(groups || {}).map(([id, group]) => ({
        id: group.id || id,
        subject: String(group.subject || '').trim(),
    })).filter(group => group.subject && normalizeGroupName(group.subject).length >= 3
        && search.includes(normalizeGroupName(group.subject)));
    return matches.length === 1 ? matches[0] : null;
}

function requestedTargets(message, botJid) {
    const context = getContext(message);
    const sender = normalizeJid(message.key?.participant || '');
    const mentions = (context.mentionedJid || []).map(normalizeJid);
    const quoted = context.participant && normalizeJid(context.participant);
    return [...new Set([...mentions, ...(quoted ? [quoted] : [])])]
        .filter(jid => jid && jid !== sender && jid !== normalizeJid(botJid || ''));
}

async function handleAdminIntent(celia, message, text, botJid) {
    const action = adminIntent(text);
    if (!action) return false;
    const groupId = message.key.remoteJid;
    const sender = normalizeJid(message.key.participant || '');
    const groupInfo = await getGroupInfo(message, celia);
    const isOwner = checkIsOwner(sender, sender.split('@')[0], message, celia);
    const permissions = getUserPermissions(sender, isOwner, Boolean(groupInfo.isAdmin));
    if (!permissions.canUseAdminCommands) {
        await celia.sendMessage(groupId, {
            text: "t'es pas admin toi 😌 j'écoute que les admins pour ça",
            ...(sender ? { mentions: [sender] } : {}),
        }, { quoted: message });
        return true;
    }
    const toggles = {
        'welcome-off': ['welcome', false, ['D’accord, j’arrête les messages de bienvenue ici.', 'Compris, je ne souhaiterai plus la bienvenue aux nouveaux dans ce groupe.', 'C’est noté, je coupe les messages de bienvenue.']],
        'welcome-on': ['welcome', true, ['C’est reparti, je souhaiterai la bienvenue aux nouveaux.', 'Compris, je remets les messages de bienvenue.', 'D’accord, les nouveaux auront de nouveau un petit accueil.']],
        'antilink-off': ['antilink', false, ['C’est noté, je laisse passer les liens.', 'D’accord, je désactive la suppression des liens dans ce groupe.', 'Compris, je ne retirerai plus les liens ici.']],
        'antilink-on': ['antilink', true, ['C’est activé : je retirerai les liens et je rappellerai la règle au besoin.', 'Compris, je bloque les liens dans ce groupe.', 'D’accord, je supprime les liens publiés ici et je le signalerai.']],
        'join-requests-off': ['autoAcceptJoinRequests', false, ['D’accord, je ne validerai plus automatiquement les demandes.', 'C’est noté, les demandes d’accès ne seront plus acceptées automatiquement.', 'Compris, j’arrête l’acceptation automatique.']],
        'join-requests-on': ['autoAcceptJoinRequests', true, ['C’est activé, j’accepterai automatiquement les demandes pour rejoindre le groupe.', 'D’accord, je validerai les demandes d’accès automatiquement.', 'Compris, je m’occupe des demandes pour entrer dans le groupe.']],
    };
    if (toggles[action]) {
        const [key, value, replies] = toggles[action];
        if (!updateGroupSetting(groupId, key, value)) {
            await celia.sendMessage(groupId, { text: 'Je n’ai pas réussi à enregistrer ce réglage.' }, { quoted: message });
        } else {
            await celia.sendMessage(groupId, { text: replies[Math.floor(Math.random() * replies.length)] }, { quoted: message });
        }
        return true;
    }
    if (action === 'invite') {
        const code = await celia.groupInviteCode(groupId);
        await celia.sendMessage(groupId, { text: `Voici le lien du groupe : https://chat.whatsapp.com/${code}\nPartagez-le avec les personnes que vous souhaitez inviter.` }, { quoted: message });
        return true;
    }

    if (action === 'close' || action === 'open') {
        await celia.groupSettingUpdate(groupId, action === 'close' ? 'announcement' : 'not_announcement');
        const answers = action === 'close'
            ? ['C’est fait, seuls les admins peuvent écrire pour le moment.', 'J’ai fermé le groupe aux messages des membres.', 'D’accord, le groupe est fermé pour l’instant.']
            : ['C’est bon, tout le monde peut de nouveau écrire.', 'J’ai rouvert le groupe.', 'Le groupe est de nouveau ouvert aux messages.'];
        await celia.sendMessage(groupId, { text: answers[Math.floor(Math.random() * answers.length)] }, { quoted: message });
        return true;
    }
    if (action === 'group-info') {
        const metadata = await celia.groupMetadata(groupId);
        const admins = (metadata.participants || []).filter(participant => participant.admin);
        const description = metadata.desc ? `\nDescription : ${String(metadata.desc).slice(0, 500)}` : '';
        await celia.sendMessage(groupId, {
            text: `Groupe : ${metadata.subject || 'Sans nom'}\nMembres : ${metadata.participants?.length || 0}\nAdmins : ${admins.length}${description}`,
        }, { quoted: message });
        return true;
    }
    if (action === 'new-link') {
        const code = await celia.groupRevokeInvite(groupId);
        await celia.sendMessage(groupId, { text: `J’ai renouvelé le lien : https://chat.whatsapp.com/${code}` }, { quoted: message });
        return true;
    }
    if (action === 'tag-all' || action === 'hide-tag') {
        const metadata = await celia.groupMetadata(groupId);
        const mentions = (metadata.participants || []).map(participant => participant.id || participant.jid).filter(Boolean);
        const contextText = String(text || '').replace(/@?c[eé]lia/ig, '').trim();
        await celia.sendMessage(groupId, {
            text: `${action === 'hide-tag' ? ' ' : (contextText || 'Petit message pour tout le monde')}\n${mentions.map(jid => `@${jid.split('@')[0]}`).join(' ')}`,
            mentions,
        }, { quoted: message });
        return true;
    }

    const targets = requestedTargets(message, botJid);
    if (!targets.length) {
        await celia.sendMessage(groupId, { text: 'Mentionne la personne ou réponds directement à son message pour que je sache qui tu désignes.' }, { quoted: message });
        return true;
    }
    const operation = action === 'promote' ? 'promote' : action === 'demote' ? 'demote' : 'remove';
    try {
        await celia.groupParticipantsUpdate(groupId, targets, operation);
        const labels = {
            promote: 'D’accord, je lui ai donné les droits administrateur.',
            demote: 'D’accord, je lui ai retiré les droits administrateur.',
            remove: 'D’accord, la personne a été exclue du groupe.',
        };
        await celia.sendMessage(groupId, { text: labels[operation], mentions: targets }, { quoted: message });
    } catch (error) {
        console.error(`[Célia groupe] Action ${operation} impossible:`, error.message);
        await celia.sendMessage(groupId, { text: 'Je n’ai pas pu faire ça. Vérifie que je suis administratrice du groupe.' }, { quoted: message });
    }
    return true;
}

async function generateVoice(text, config, timeoutMs = 45_000) {
    if (!hasGeminiApiKey(config)) return null;
    const models = [...new Set([config.GEMINI_TTS_MODEL, 'gemini-3.8-flash-lite-tts'].filter(Boolean))];
    for (const model of models) {
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), timeoutMs);
        try {
            const response = await fetchWithGeminiKeyFallback('https://generativelanguage.googleapis.com/v1beta/interactions', {
                method: 'POST',
                headers: { 'content-type': 'application/json' },
                body: JSON.stringify({
                    model,
                    input: [{
                        type: 'user_input',
                        content: [{
                            type: 'text',
                            text,
                            annotations: [{
                                type: 'speech_metadata',
                                style: 'Speak French with a light Gabonese accent in a soft, gentle feminine voice. Sound calm, kind, warm, and close, with relaxed conversational pacing, naturally varied pitch and rhythm, connected phrasing, and small natural pauses. Keep the delivery tender and clear; avoid a flat, metallic, over-enunciated, or announcer-like sound.',
                            }],
                        }],
                    }],
                    response_format: { type: 'audio' },
                    generation_config: { speech_config: [{ voice: config.GEMINI_TTS_VOICE || 'Leda' }] },
                }),
                signal: controller.signal,
            }, config, 'tts');
            if (!response.ok) {
                const details = await response.text();
                console.error(`[Célia TTS] ${model} HTTP ${response.status}: ${details.slice(0, 300)}`);
                continue;
            }
            const result = await response.json();
            const audioBase64 = result.output_audio?.data
                || result.steps?.flatMap(step => step.content || [])
                    .filter(item => item.type === 'audio' && item.data)
                    .at(-1)?.data;
            if (audioBase64) return Buffer.from(audioBase64, 'base64');
            console.warn(`[Célia TTS] ${model} n’a pas renvoyé de données audio; essai du modèle suivant.`);
        } catch (error) {
            console.error(`[Célia TTS] Échec de ${model}:`, error.message);
        } finally {
            clearTimeout(timeout);
        }
    }
    return null;
}

function toOpusVoiceNote(wavBuffer) {
    return new Promise(resolve => {
        const ffmpeg = spawn('ffmpeg', [
            '-hide_banner', '-loglevel', 'error', '-i', 'pipe:0',
            '-c:a', 'libopus', '-b:a', '32k', '-vbr', 'on',
            '-application', 'voip', '-f', 'ogg', 'pipe:1',
        ]);
        const chunks = [];
        const timeout = setTimeout(() => {
            ffmpeg.kill('SIGKILL');
            resolve(null);
        }, 12_000);
        ffmpeg.stdout.on('data', chunk => chunks.push(chunk));
        ffmpeg.on('error', () => {
            clearTimeout(timeout);
            resolve(null);
        });
        ffmpeg.on('close', code => {
            clearTimeout(timeout);
            resolve(code === 0 ? Buffer.concat(chunks) : null);
        });
        ffmpeg.stdin.on('error', () => {});
        ffmpeg.stdin.end(wavBuffer);
    });
}

export default function setupCeliaAIHandler(celia, config) {
    if (attachedCeliaSockets.has(celia)) return;
    attachedCeliaSockets.add(celia);
    if (!patchedSendMessageSockets.has(celia) && typeof celia.sendMessage === 'function') {
        const sendMessage = celia.sendMessage.bind(celia);
        celia.sendMessage = async (jid, content, options) => {
            const outbound = trackOutboundText(celia, jid, content);
            try {
                const result = await sendMessage(jid, content, options);
                if (!content?.edit) getOutboundEditWindow(celia, jid).sentSinceEdit += 1;
                return result;
            } catch (error) {
                if (outbound) {
                    const entries = ownOutboundTexts.get(celia) || [];
                    const index = entries.indexOf(outbound);
                    if (index >= 0) entries.splice(index, 1);
                }
                throw error;
            }
        };
        patchedSendMessageSockets.add(celia);
    }
    diagnostics.handlerAttached += 1;
    diagnostics.lastStage = 'handler_attached';
    let promptPromise;
    const statusContacts = new Set();
    let saveContactsPending = Promise.resolve();
    let statusContactsLoaded = Promise.resolve();
    const persistStatusContacts = () => {
        saveContactsPending = saveContactsPending
            .then(() => writeJsonFile(statusContactsPath, [...statusContacts]))
            .catch(error => console.error('[Célia statut] Sauvegarde des contacts impossible:', error.message));
        return saveContactsPending;
    };
    const rememberStatusContact = async jid => {
        await statusContactsLoaded;
        addStatusContact(statusContacts, { id: jid });
        return persistStatusContacts();
    };
    if (!statusTimers.has(celia)) {
        for (const contact of celia.contactStore?.values?.() || []) addStatusContact(statusContacts, contact);
        statusContactsLoaded = readJsonFile(statusContactsPath, []).then(stored => {
            for (const jid of Array.isArray(stored) ? stored : []) addStatusContact(statusContacts, { id: jid });
        }).catch(error => console.error('[Célia statut] Chargement des contacts impossible:', error.message));
        const rememberContacts = async contacts => {
            await statusContactsLoaded;
            for (const contact of Array.isArray(contacts) ? contacts : [contacts]) addStatusContact(statusContacts, contact);
            await persistStatusContacts();
        };
        celia.ev.on('contacts.upsert', rememberContacts);
        celia.ev.on('contacts.update', rememberContacts);
        const statusTimer = setInterval(() => {
            publishDailyStatus(celia, config, statusContacts)
                .catch(error => console.error('[Célia statut] Publication impossible:', error.message));
        }, 5 * 60 * 1000);
        statusTimer.unref?.();
        statusTimers.set(celia, statusTimer);
        publishDailyStatus(celia, config, statusContacts)
            .catch(error => console.error('[Célia statut] Publication impossible:', error.message));
    }
    const scheduleDmFollowup = (chatId, jid, messageId, historyKey, speaker) => {
        if (config.DM_FOLLOWUP_ENABLED === false || !messageId) return;
        const followupKey = `${chatId}:${messageId}`;
        pendingDmFollowups.set(followupKey, { chatId, jid, historyKey, speaker, read: false });
    };
    celia.ev.on('group-participants.update', async ({ id, participants = [], action } = {}) => {
        if (!id || !['remove', 'leave'].includes(String(action || '').toLowerCase())) return;
        const removedJids = participants.map(participant => normalizeJid(typeof participant === 'string'
            ? participant : participant?.id || participant?.jid || '')).filter(Boolean);
        if (!removedJids.length) return;
        if (removedJids.some(jid => getBotJids(celia).has(jid))) {
            const timer = groupIdleTimers.get(id);
            if (timer) clearTimeout(timer);
            groupIdleTimers.delete(id);
            histories.delete(id);
            recentGroupMessages.delete(id);
            lastResponses.delete(id);
            await unlink(conversationMemoryPath(id)).catch(() => {});
            console.info(`[Célia mémoire] Historique du groupe ${id} effacé après le retrait du bot.`);
            return;
        }
        const removed = new Set(removedJids);
        const history = await loadConversationHistory(id);
        const kept = [];
        for (let index = 0; index < history.length; index++) {
            const turn = history[index];
            if (turn.senderJid && removed.has(turn.senderJid)) {
                if (history[index + 1]?.role === 'model') index++;
                continue;
            }
            kept.push(turn);
        }
        await saveConversationHistory(id, kept);
        const recent = recentGroupMessages.get(id) || [];
        recentGroupMessages.set(id, recent.filter(line => !removedJids.some(jid => line.includes(`[${jid}]`))));
    });
    celia.ev.on('messages.update', updates => {
        for (const item of updates || []) {
            if (!item.key?.fromMe || !item.key?.remoteJid || item.key.remoteJid.endsWith('@g.us')) continue;
            const status = Number(item.update?.status);
            if (status < 4) continue; // WhatsApp READ acknowledgement
            const followupKey = `${item.key.remoteJid}:${item.key.id}`;
            const followup = pendingDmFollowups.get(followupKey);
            if (!followup || followup.read) continue;
            followup.read = true;
            const delayMs = Math.max(60_000, Number(config.DM_FOLLOWUP_DELAY_MS) || 2 * 60 * 60 * 1000);
            const timer = setTimeout(async () => {
                dmFollowupTimers.delete(followupKey);
                if (pendingDmFollowups.get(followupKey) !== followup) return;
                try {
                    promptPromise ||= readFile(promptPath, 'utf8');
                    const prompt = await promptPromise;
                    const history = await loadConversationHistory(followup.historyKey);
                    const answer = await generateReply(
                        `${prompt}\n\nRELANCE PRIVÉE\nLa personne a lu le dernier message sans répondre. Décide si une petite relance est naturelle dans ce contexte. N'insiste pas, ne reproche rien et ne parle jamais des accusés de lecture. Si la conversation ne demande aucune suite, si la personne avait dit qu'elle était occupée, qu'elle arrivait ou qu'elle répondrait plus tard, réponds exactement [SKIP]. Sinon, écris un seul message bref et léger. Tu peux parfois dire « Yo, tu ne veux plus parler avec moi ? », mais varie la formulation et garde un ton affectueux, sans culpabiliser.`,
                        history,
                        followup.speaker,
                        'Évalue si une relance discrète convient maintenant.',
                        config,
                    );
                    if (pendingDmFollowups.get(followupKey) !== followup) return;
                    if (!answer || /^\[SKIP\]$/i.test(answer.trim())) {
                        pendingDmFollowups.delete(followupKey);
                        return;
                    }
                    const reply = limitReplyLength(answer, config.MAX_REPLY_CHARACTERS);
                    await celia.sendMessage(followup.chatId, { text: reply });
                    pendingDmFollowups.delete(followupKey);
                    await saveConversationHistory(followup.historyKey, [
                        ...history,
                        { role: 'user', parts: [{ text: `${followup.speaker}: [a lu sans répondre]` }] },
                        { role: 'model', parts: [{ text: reply }] },
                    ].slice(-MAX_HISTORY));
                } catch (error) {
                    pendingDmFollowups.delete(followupKey);
                    console.error('[Célia DM] Relance impossible:', error.message);
                }
            }, delayMs);
            timer.unref?.();
            dmFollowupTimers.set(followupKey, timer);
        }
    });
    const scheduleQuietCheck = groupId => {
        clearTimeout(groupIdleTimers.get(groupId));
        const timer = setTimeout(async () => {
            if (Math.random() >= (config.QUIET_GROUP_REPLY_CHANCE ?? 0.25)) return;
            if (Date.now() - (lastResponses.get(groupId) || 0) < (config.RANDOM_GROUP_REPLY_COOLDOWN_MS ?? 90000)) return;
            try {
                promptPromise ||= readFile(promptPath, 'utf8');
                const prompt = await promptPromise;
                const history = await loadConversationHistory(groupId);
                const recent = recentGroupMessages.get(groupId) || [];
                if (!history.length && !recent.length) return;
                const answer = await generateReply(prompt, history, 'Le groupe',
                    `Le groupe est calme depuis un moment. Voici les derniers messages :\n${recent.slice(-8).join('\n')}\nSi cela s’y prête, lance une petite relance courte et liée à la discussion. Tu peux parfois taquiner doucement le groupe avec une phrase variée comme « vous êtes devenus silencieux, vous ne voulez plus me parler ? »; ne culpabilise personne et ne répète pas toujours la même formule. Sinon réponds exactement [SKIP].`, config);
                if (!answer || /^\[SKIP\]$/i.test(answer.trim())) return;
                await celia.sendMessage(groupId, { text: answer.slice(0, 700) });
                lastResponses.set(groupId, Date.now());
            } catch (error) {
                console.error('[Célia] Relance du groupe impossible:', error.message);
            }
        }, config.QUIET_GROUP_REPLY_DELAY_MS ?? 30 * 60 * 1000);
        timer.unref?.();
        groupIdleTimers.set(groupId, timer);
    };

    celia.ev.on('messages.upsert', async ({ messages, type }) => {
        if (type !== 'notify' && type !== 'append') return;
        diagnostics.events[type] = (diagnostics.events[type] || 0) + 1;
        diagnostics.lastEventAt = new Date().toISOString();
        diagnostics.lastEventType = type;
        diagnostics.lastStage = 'event_received';
        console.info(`[Célia messages] Événement ${type} reçu (${messages?.length || 0} message(s)).`);
        for (const message of messages || []) {
            const chatId = message.key?.remoteJid;
            const messageId = message.key?.id;
            if (!chatId || !messageId) continue;
            // WhatsApp delivers emoji reactions as separate reactionMessage events.
            // Ignore them before DM/group automation so a reaction can never trigger a reply.
            if (unwrapMessage(message.message).reactionMessage) continue;
            if (message.key.fromMe) {
                if (consumeOutboundEcho(celia, message)) continue;
                const selfChatOwner = checkIsOwner(chatId, chatId.split('@')[0], message, celia);
                if (!selfChatOwner) continue;
                const isSelfGroupMessage = chatId.endsWith('@g.us');
                diagnostics.lastStage = isSelfGroupMessage ? 'owner_self_group_received' : 'owner_self_dm_received';
                console.info(isSelfGroupMessage
                    ? '[Célia groupe] Message manuel du propriétaire reçu depuis son propre compte; traitement activé.'
                    : '[Célia DM] Message du propriétaire reçu dans son propre compte WhatsApp; traitement activé.');
            }
            const messageInfo = getMessageInfo(message, celia);
            diagnostics.inbound += 1;
            diagnostics.lastStage = 'inbound_message';

            const isGroup = chatId.endsWith('@g.us');
            let reactedToMessage = false;
            if (chatId === 'status@broadcast') {
                const statusDedupeKey = `${message.key.participant || message.key.participantAlt || ''}:${messageId}`;
                if (seenStatusMessages.has(statusDedupeKey)) continue;
                seenStatusMessages.add(statusDedupeKey);
                if (seenStatusMessages.size > 5000) seenStatusMessages.clear();
                if (config.AUTO_VIEW_STATUSES !== false && typeof celia.readMessages === 'function') {
                    diagnostics.readAttempts += 1;
                    celia.readMessages([message.key]).then(() => {
                        diagnostics.readSuccess += 1;
                    }).catch(error => {
                        diagnostics.readErrors += 1;
                        diagnostics.lastErrorAt = new Date().toISOString();
                        diagnostics.lastErrorName = error?.name || 'Error';
                        console.error('[Célia statut] Marquage comme vu impossible:', error.message);
                    });
                }
                const statusOwnerIds = [message.key.participantAlt, message.key.participant, message.key.remoteJidAlt]
                    .filter(value => typeof value === 'string' && value)
                    .map(normalizeJid);
                for (const jid of [...statusOwnerIds]) {
                    if (!jid.endsWith('@lid')) continue;
                    try {
                        const phoneJid = await celia.signalRepository?.lidMapping?.getPNForLID(jid);
                        if (phoneJid) statusOwnerIds.push(normalizeJid(phoneJid));
                    } catch (error) {
                        console.warn('[Célia statut] Résolution du contact impossible:', error.message);
                    }
                }
                const registrations = await getRegistrations();
                const statusOwner = findRegisteredContact(registrations, statusOwnerIds);
                if (!statusOwner?.statusOptIn) continue;
                const statusOwnerJid = statusOwnerIds.find(jid => jid.endsWith('@s.whatsapp.net'))
                    || (statusOwner.phone ? `${statusOwner.phone}@s.whatsapp.net` : statusOwner.jid);
                if (!statusOwnerJid || !statusOwnerJid.endsWith('@s.whatsapp.net')) continue;
                const lastCommentAt = lastStatusComments.get(statusOwner.jid) || 0;
                const commentCooldown = config.STATUS_REPLY_COOLDOWN_MS ?? 6 * 60 * 60 * 1000;
                if (Date.now() - lastCommentAt < commentCooldown
                    || Math.random() >= (config.STATUS_REPLY_CHANCE ?? 0.10)) continue;

                try {
                    const statusContent = unwrapMessage(message.message);
                    let statusText = statusContent.conversation
                        || statusContent.extendedTextMessage?.text
                        || statusContent.imageMessage?.caption
                        || statusContent.videoMessage?.caption
                        || '';
                    if (statusContent.imageMessage && hasGeminiApiKey(config)) {
                        const image = await downloadMediaMessage(message, 'buffer', {}, {
                            logger: console,
                            reuploadRequest: celia.updateMediaMessage,
                        });
                        const description = await describeImage(image,
                            String(statusContent.imageMessage.mimetype || 'image/jpeg').split(';')[0].trim(), statusText, config);
                        if (description) statusText = `${statusText ? `Légende : ${statusText}\n` : ''}${description}`;
                    }
                    if (statusContent.audioMessage && hasGeminiApiKey(config)) {
                        const audio = await downloadMediaMessage(message, 'buffer', {}, {
                            logger: console,
                            reuploadRequest: celia.updateMediaMessage,
                        });
                        const transcript = await transcribeAudio(audio,
                            String(statusContent.audioMessage.mimetype || 'audio/ogg').split(';')[0].trim(), config);
                        if (transcript) statusText = `Audio : ${transcript}`;
                    }
                    if (!statusText) statusText = 'La personne a partagé un statut visuel.';
                    promptPromise ||= readFile(promptPath, 'utf8');
                    const prompt = await promptPromise;
                    const historyKey = `dm:${statusOwner.jid}`;
                    const history = await loadConversationHistory(historyKey);
                    const answer = await generateReply(prompt, history, statusOwner.name || 'Cette personne',
                        `Elle vient de publier ce statut : ${statusText.slice(0, 1000)}. Écris un commentaire court et précis qui réagit vraiment à ce statut. Si tu n’as rien de naturel à ajouter, réponds exactement [SKIP].`, config);
                    if (!answer || /^\[SKIP\]$/i.test(answer.trim())) continue;
                    const reply = limitReplyLength(answer, config.MAX_REPLY_CHARACTERS);
                    await celia.sendMessage(statusOwnerJid, { text: reply }, { quoted: message });
                    lastStatusComments.set(statusOwner.jid, Date.now());
                    await saveConversationHistory(historyKey, [
                        ...history,
                        { role: 'user', parts: [{ text: `${statusOwner.name || 'Cette personne'} : [statut] ${statusText.slice(0, 700)}` }] },
                        { role: 'model', parts: [{ text: reply }] },
                    ]);
                } catch (error) {
                    console.error('[Célia statut] Lecture ou commentaire impossible:', error.message);
                }
                continue;
            }
            if (config.AUTO_READ_MESSAGES !== false
                && (!isGroup || config.AUTO_READ_GROUP_MESSAGES !== false)
                && typeof celia.readMessages === 'function') {
                diagnostics.readAttempts += 1;
                celia.readMessages([message.key]).then(() => {
                    diagnostics.readSuccess += 1;
                }).catch(error => {
                    diagnostics.readErrors += 1;
                    diagnostics.lastErrorAt = new Date().toISOString();
                    diagnostics.lastErrorName = error?.name || 'Error';
                    diagnostics.lastStage = 'read_error';
                    console.error('[Célia] Lecture auto impossible:', error.message);
                });
            }

            const dedupeKey = `${chatId}:${messageId}`;
            if (seenMessages.has(dedupeKey)) continue;
            seenMessages.add(dedupeKey);
            if (seenMessages.size > 5000) seenMessages.clear();

            // L'append contient parfois les messages reçus pendant la coupure.
            // Le curseur durable écarte l'historique déjà traité et conserve ce
            // qui est arrivé depuis le dernier message vu avant la déconnexion.
            if (await shouldSkipReplayedAppend(chatId, message, type)) continue;

            const extractedText = getMessageText(message.message).trim();
            let text = extractedText || (/^\[[^\]]+\]$/.test(messageInfo.body) ? '' : String(messageInfo.body || '').trim());
            const stickerPackName = getStickerPackName(text);
            if (stickerPackName) {
                const senderJid = normalizeJid(messageInfo.sender || message.key.participantAlt || message.key.participant || message.key.remoteJid);
                const senderIds = [senderJid, message.key.remoteJidAlt, message.key.participantAlt, message.key.participant]
                    .filter(Boolean).map(normalizeJid);
                const senderNumbers = senderIds.map(jid => jid.split('@')[0].split(':')[0]);
                const isOwner = (config.OWNERS || []).some(owner => senderIds.includes(normalizeJid(owner)))
                    || senderNumbers.includes(String(config.OWNER_NUMBER || ''));
                let isAdmin = false;
                if (isGroup) {
                    try {
                        const metadata = await celia.groupMetadata(chatId);
                        const participant = metadata.participants?.find(item => normalizeJid(item.id || item.jid) === senderJid);
                        isAdmin = participant?.admin === 'admin' || participant?.admin === 'superadmin';
                    } catch (error) {
                        console.warn('[Célia stickers] Impossible de vérifier le statut admin:', error.message);
                    }
                }
                if (isOwner || isAdmin) {
                    try {
                        await importTelegramStickerPack(celia, chatId, message, stickerPackName, config);
                    } catch (error) {
                        console.error('[Célia stickers] Import impossible:', error.message);
                        await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à importer ce pack Telegram.' }, { quoted: message }).catch(() => {});
                    }
                    continue;
                }
            }
            if (isGroup && text && typeof celia.sendMessage === 'function') {
                const senderKey = normalizeJid(messageInfo.sender || message.key.participantAlt || message.key.participant || '');
                const groupBotJids = getBotJids(celia);
                // Un message directement adressé à Célia reçoit sa réponse
                // habituelle; la réaction automatique reste pour les autres.
                if (!isTriggered(message, text, groupBotJids, config.BOT_NAME)
                    && !isSisterMentioned(message, text, config)) {
                    reactedToMessage = await maybeReactToMessage(celia, chatId, message, text, senderKey, config);
                }
            }
            if (!isGroup) {
                const senderIds = [message.key.remoteJid, message.key.remoteJidAlt, message.key.participant, message.key.participantAlt, messageInfo.sender]
                    .filter(value => typeof value === 'string' && value)
                    .map(normalizeJid);
                const senderJid = senderIds[0];
                if (!senderJid) continue;
                cancelDmFollowups(senderJid);

                try {
                    const registrations = await getRegistrations();
                    let registeredContact = findRegisteredContact(registrations, senderIds);
                    const isOwner = checkIsOwner(senderJid, senderIds.find(jid => jid.endsWith('@s.whatsapp.net'))?.split('@')[0], message, celia);
                    if (isOwner) {
                        registeredContact ||= {
                            jid: senderJid,
                            aliases: [],
                            name: String(message.pushName || 'Messy').trim().slice(0, 100),
                            phone: String(config.OWNER_NUMBER || '24166230950').replace(/\D/g, ''),
                            registeredAt: new Date().toISOString(),
                        };
                        registeredContact.aliases = [...new Set([...(registeredContact.aliases || []), ...senderIds])];
                        registeredContact.phone ||= String(config.OWNER_NUMBER || '24166230950').replace(/\D/g, '');
                        registeredContact.statusOptIn = true;
                        registeredContact.contactSaveRequestedAt ||= new Date().toISOString();
                        registrations.set(registeredContact.jid, registeredContact);
                        registrationsPromise = Promise.resolve(registrations);
                        // Keep the owner DM path available even if local persistence fails.
                        saveRegistrations(registrations).catch(error => {
                            console.error('[Célia inscriptions] Sauvegarde du propriétaire impossible:', error.message);
                        });
                        rememberStatusContact(`${registeredContact.phone}@s.whatsapp.net`).catch(error => {
                            console.error('[Célia statut] Enregistrement du propriétaire impossible:', error.message);
                        });
                    }
                    if (isRegistrationMessage(text)) {
                        const contact = registeredContact || {
                            jid: senderJid,
                            aliases: [],
                            name: String(message.pushName || '').trim().slice(0, 100),
                            registeredAt: new Date().toISOString(),
                        };
                        contact.aliases = [...new Set([...contact.aliases, ...senderIds])];
                        if (!contact.name && message.pushName) contact.name = String(message.pushName).trim().slice(0, 100);
                        contact.phone = senderIds.find(jid => jid.endsWith('@s.whatsapp.net'))?.split('@')[0] || contact.phone || '';
                        contact.statusOptIn = true;
                        contact.contactSaveRequestedAt ||= new Date().toISOString();
                        registrations.set(contact.jid, contact);
                        await saveRegistrations(registrations);
                        if (contact.phone) await rememberStatusContact(`${contact.phone}@s.whatsapp.net`);
                        registrationsPromise = Promise.resolve(registrations);
                        await celia.sendMessage(chatId, { text: `Merci${contact.name ? `, ${contact.name}` : ''}. J’ai gardé ton numéro. Si tes réglages WhatsApp me donnent accès à tes statuts, je pourrai les voir.` }, { quoted: message });
                        continue;
                    }
                    if (isUnregistrationMessage(text)) {
                        if (isOwner) {
                            await celia.sendMessage(chatId, { text: 'Tu es propriétaire, je reste disponible pour toi.' }, { quoted: message });
                            continue;
                        }
                        if (!registeredContact) {
                            await celia.sendMessage(chatId, { text: 'Tu n’étais pas inscrit·e aux discussions privées.' }, { quoted: message });
                            continue;
                        }
                        registrations.delete(registeredContact.jid);
                        await saveRegistrations(registrations);
                        registrationsPromise = Promise.resolve(registrations);
                        await celia.sendMessage(chatId, { text: 'C’est noté, je ne répondrai plus à tes messages privés.' }, { quoted: message });
                        continue;
                    }
                    if (!registeredContact) {
                        registeredContact = {
                            jid: senderJid,
                            aliases: senderIds,
                            name: String(message.pushName || '').trim().slice(0, 100),
                            phone: senderIds.find(jid => jid.endsWith('@s.whatsapp.net'))?.split('@')[0] || '',
                            registeredAt: new Date().toISOString(),
                            statusOptIn: false,
                            contactSaveRequestedAt: new Date().toISOString(),
                        };
                        registrations.set(registeredContact.jid, registeredContact);
                        await saveRegistrations(registrations);
                        registrationsPromise = Promise.resolve(registrations);
                        diagnostics.lastStage = 'dm_contact_saved_locally';
                        const ownNumber = String(celia.user?.id || '').split('@')[0].split(':')[0];
                        await celia.sendMessage(chatId, {
                            text: `J’ai gardé ton numéro. Enregistre aussi le mien${ownNumber ? ` (+${ownNumber})` : ''} dans tes contacts et réponds « c’est fait » si tu veux que je puisse voir tes statuts lorsqu’ils me sont accessibles.`,
                        }, { quoted: message });
                    }
                    if (!registeredContact.contactSaveRequestedAt && !registeredContact.statusOptIn) {
                        registeredContact.contactSaveRequestedAt = new Date().toISOString();
                        registrations.set(registeredContact.jid, registeredContact);
                        await saveRegistrations(registrations);
                        const ownNumber = String(celia.user?.id || '').split('@')[0].split(':')[0];
                        await celia.sendMessage(chatId, {
                            text: `Enregistre mon numéro${ownNumber ? ` (+${ownNumber})` : ''} dans tes contacts et réponds « c’est fait » si tu veux que je puisse voir tes statuts lorsqu’ils me sont accessibles.`,
                        }, { quoted: message });
                    }
                    if (text && typeof celia.sendMessage === 'function') {
                        reactedToMessage = await maybeReactToMessage(celia, chatId, message, text, senderJid, config);
                    }
                    if (reactedToMessage) continue;
                    const dmContent = unwrapMessage(message.message);
                    const dmAudio = dmContent.audioMessage;
                    const dmImage = dmContent.imageMessage;
                    const dmSticker = dmContent.stickerMessage;
                    const dmVideo = dmContent.videoMessage;
                    const dmMemoryMediaType = dmVideo ? 'vidéo' : dmImage ? 'image' : '';
                    let dmAudioTranscriptionFailed = false;
                    if (dmAudio && hasGeminiApiKey(config)) {
                        diagnostics.lastStage = 'dm_audio_transcribing';
                        const fileLength = getAudioFileLength(dmAudio);
                        if (!fileLength || fileLength <= (config.MAX_AUDIO_INPUT_BYTES || 15 * 1024 * 1024)) {
                            try {
                                const audio = await downloadIncomingAudio(celia, message);
                                if (!audio?.length) throw new Error('Le média audio téléchargé est vide.');
                                if (audio.length > (config.MAX_AUDIO_INPUT_BYTES || 15 * 1024 * 1024)) throw new Error('Audio trop volumineux.');
                                const mimeType = String(dmAudio.mimetype || 'audio/ogg').split(';')[0].trim().toLowerCase();
                                const transcript = await transcribeAudio(audio, mimeType, config);
                                if (transcript) {
                                    text = `${text ? `${text}\n` : ''}Transcription de l’audio : ${transcript}`;
                                    diagnostics.lastStage = 'dm_audio_transcribed';
                                } else {
                                    text = `${text ? `${text}\n` : ''}[La note vocale a été reçue, mais aucune transcription n’a abouti.]`;
                                    dmAudioTranscriptionFailed = true;
                                    diagnostics.lastStage = 'dm_audio_transcription_empty';
                                }
                            } catch (error) {
                                console.error('[Célia DM] Transcription audio impossible:', error.message);
                                dmAudioTranscriptionFailed = true;
                            }
                        } else {
                            text = `${text ? `${text}\n` : ''}[La note vocale est trop volumineuse pour être écoutée.]`;
                            dmAudioTranscriptionFailed = true;
                        }
                    }
                    if (dmAudioTranscriptionFailed && !extractedText) {
                        await celia.sendMessage(chatId, {
                            text: 'Je n’ai pas réussi à écouter cette note vocale. Renvoie-la ou écris-moi ce qu’elle dit.',
                        }, { quoted: message }).catch(() => {});
                        continue;
                    }
                    // Garder les mots réellement écrits ou transcrits par la personne
                    // séparés des descriptions générées à partir d’une image/sticker.
                    const explicitMediaRequestText = text;
                    if (isImageCreationRequest(text)) {
                        try {
                            await handleImageCreationRequest(celia, chatId, message, text, config);
                        } catch (error) {
                            console.error('[Célia image] Génération/modification impossible:', error.message);
                            await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à créer l’image cette fois.' }, { quoted: message }).catch(() => {});
                        }
                        continue;
                    }
                    if (isMusicDownloadRequest(text)) {
                        try {
                            await handleMusicDownloadRequest(celia, chatId, message, text);
                        } catch (error) {
                            console.error('[Célia musique] Téléchargement impossible:', error.message);
                            await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à récupérer ce morceau. Donne-moi son titre et l’artiste.' }, { quoted: message }).catch(() => {});
                        }
                        continue;
                    }
                    const hasDeferredReply = hasBusyCommitment(text);
                    if (dmVideo && hasGeminiApiKey(config)) {
                        try {
                            const videoResult = await analyzeShortVideo(celia, message, dmVideo, config, dmVideo.caption || text);
                            if (videoResult.tooLong) {
                                await celia.sendMessage(chatId, { text: 'Je peux regarder les vidéos jusqu’à 6 secondes. Tu peux m’en envoyer un extrait plus court ?' }, { quoted: message });
                                continue;
                            }
                            if (videoResult.description) text = `${text ? `Légende : ${text}\n` : ''}Description de la vidéo : ${videoResult.description}`;
                        } catch (error) {
                            console.error('[Célia DM] Lecture vidéo impossible:', error.message);
                            text = `${text ? `${text}\n` : ''}[Je n’ai pas réussi à analyser cette vidéo.]`;
                        }
                    }
                    if ((dmImage || dmSticker) && hasGeminiApiKey(config)) {
                        try {
                            let image = await downloadMediaMessage(message, 'buffer', {}, {
                                logger: console,
                                reuploadRequest: celia.updateMediaMessage,
                            });
                            let mimeType = String((dmSticker || dmImage).mimetype || (dmSticker ? 'image/webp' : 'image/jpeg')).split(';')[0].trim();
                            if (dmSticker || mimeType === 'image/webp') {
                                image = await sharp(image).png().toBuffer();
                                mimeType = 'image/png';
                            }
                            const description = await describeImage(
                                image,
                                mimeType,
                                `${dmSticker ? 'Autocollant reçu. ' : ''}${dmImage?.caption || text || ''}`,
                                config,
                            );
                            if (description) text = `${text ? `Légende : ${text}\n` : ''}${dmSticker ? 'Description de l’autocollant' : 'Description de l’image'} : ${description}`;
                        } catch (error) {
                            console.error('[Célia DM] Lecture image ou autocollant impossible:', error.message);
                        }
                    }
                    // Même si l’analyse visuelle échoue ou qu’aucune clé IA
                    // n’est configurée, un sticker ou un média reste un tour
                    // de conversation à traiter au lieu d’être abandonné.
                    if (!text && dmSticker) text = 'Un autocollant vient de m’être envoyé. Réagis naturellement à ce que tu vois.';
                    if (!text && dmImage) text = 'Une image vient de m’être envoyée. Réagis naturellement à ce que tu vois.';
                    if (!text && dmVideo) text = 'Une vidéo vient de m’être envoyée. Réagis naturellement à ce que tu vois.';
                    if (isCeliaVideoRequest(explicitMediaRequestText)) {
                        try { await sendCeliaVideo(celia, chatId, message, config, senderJid); }
                        catch (error) {
                            console.error('[Célia DM] Envoi de la vidéo impossible:', error.message);
                            await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à envoyer la vidéo.' }, { quoted: message }).catch(() => {});
                        }
                        continue;
                    }
                    if (isCeliaPhotoRequest(explicitMediaRequestText)) {
                        try {
                            await sendCeliaPhoto(celia, chatId, message, config, senderJid, isMultipleCeliaPhotosRequest(explicitMediaRequestText));
                        } catch (error) {
                            console.error('[Célia DM] Envoi des photos impossible:', error.message);
                            await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à envoyer mes photos.' }, { quoted: message });
                        }
                        continue;
                    }
                    const dmAction = /\bgroupe\b/i.test(explicitMediaRequestText)
                        ? adminIntent(explicitMediaRequestText)
                        : null;
                    if (dmAction) {
                        let targetGroup;
                        try {
                            targetGroup = await findNamedGroup(celia, explicitMediaRequestText);
                        } catch (error) {
                            console.error('[Célia DM] Recherche du groupe impossible:', error.message);
                        }
                        if (!targetGroup) {
                            await celia.sendMessage(chatId, { text: 'Indique le nom exact du groupe dans ton message pour que je sache où agir.' }, { quoted: message });
                            continue;
                        }
                        const senderPhoneJid = senderIds.find(jid => jid.endsWith('@s.whatsapp.net'));
                        const groupCommand = {
                            ...message,
                            key: {
                                ...message.key,
                                remoteJid: targetGroup.id,
                                participant: senderJid,
                                participantAlt: senderPhoneJid && senderPhoneJid !== senderJid ? senderPhoneJid : message.key.participantAlt,
                            },
                        };
                        const groupInfo = await getGroupInfo(groupCommand, celia);
                        const ownerInDm = checkIsOwner(senderJid, senderPhoneJid?.split('@')[0], message, celia);
                        const permissions = getUserPermissions(senderJid, ownerInDm, Boolean(groupInfo.isAdmin));
                        if (!permissions.canUseAdminCommands) {
                            await celia.sendMessage(chatId, { text: 'Tu dois être propriétaire ou administrateur de ce groupe pour me demander ça.' }, { quoted: message });
                            continue;
                        }
                        try {
                            if (await handleAdminIntent(celia, groupCommand, explicitMediaRequestText, [...getBotJids(celia)][0])) {
                                await celia.sendMessage(chatId, { text: `J’ai traité ta demande pour le groupe « ${targetGroup.subject} ».` }, { quoted: message });
                                continue;
                            }
                        } catch (error) {
                            console.error('[Célia DM] Action de groupe impossible:', error.message);
                            await celia.sendMessage(chatId, { text: 'Je n’ai pas pu effectuer cette action dans le groupe.' }, { quoted: message });
                            continue;
                        }
                    }
                    if (!text && dmAudio) {
                        await celia.sendMessage(chatId, { text: 'Je n’ai pas réussi à comprendre cet audio. Tu peux me le renvoyer ou m’écrire ce que tu disais ?' }, { quoted: message }).catch(() => {});
                        continue;
                    }
                    if (!text) continue;

                    try {
                        diagnostics.aiAttempts += 1;
                        diagnostics.lastStage = 'dm_ai_generation';
                        const historyKey = `dm:${registeredContact.jid}`;
                        const speaker = registeredContact.name || message.pushName || senderJid.split('@')[0] || 'Toi';
                        const relationship = await updateRelationshipMemory(senderJid, text);
                        await enqueueReply(chatId, async isCurrent => {
                            promptPromise ||= readFile(promptPath, 'utf8');
                            const prompt = await promptPromise;
                            const history = await loadConversationHistory(historyKey);
                            const explicitAudioRequest = isExplicitAudioReplyRequest(text);
                            const wantsAudio = explicitAudioRequest || Math.random() < (config.AUDIO_REPLY_CHANCE ?? 0.32);
                            await celia.sendPresenceUpdate('composing', chatId);
                            const dmPrompt = `${prompt}\n\nCONVERSATION PRIVÉE APRÈS INSCRIPTION\nCette personne s’est inscrite explicitement aux échanges privés. Tu peux répondre normalement à ses DM. Ne lui demande pas une autorisation supplémentaire, ne la menace pas de blocage et ne prétends pas que les DM sont interdits. Garde ta personnalité habituelle.${relationship.context ? `\n\nREPÈRE DE RELATION : ${relationship.context}` : ''}`;
                            const dmMessageText = `${text}${await ownMessageReference(message, text, history, celia)}`;
                            const userTurn = {
                                role: 'user', parts: [{ text: `${speaker}: ${dmMessageText}` }],
                                ...(dmMemoryMediaType ? { mediaRef: messageId, mediaType: dmMemoryMediaType } : {}),
                            };
                            await saveConversationHistory(historyKey, [...history, userTurn].slice(-MAX_HISTORY));
                            if (dmMemoryMediaType) scheduleMediaMemoryRedaction(historyKey, messageId, speaker, dmMemoryMediaType);
                            const generatedAnswer = await generateReplyWhenAvailable(dmPrompt, history, speaker, dmMessageText, config, isCurrent);
                            const candidateAnswer = avoidInsultInReply(generatedAnswer, relationship.avoidInsults);
                            const answer = !candidateAnswer || /^\[SKIP\]$/i.test(String(candidateAnswer).trim())
                                ? 'Je t’ai bien lu. Tu peux m’en dire un peu plus ?'
                                : candidateAnswer;
                            if (!isCurrent()) {
                                await celia.sendPresenceUpdate('paused', chatId);
                                return;
                            }
                            let reply = limitReplyLength(answer, config.MAX_REPLY_CHARACTERS);
                            // Keep the former behavior: randomly voice substantial
                            // replies, but don't spend a TTS request on tiny answers.
                            const sendAsAudio = explicitAudioRequest || (reply.length >= 18 && wantsAudio);
                            let audio = null;
                            if (sendAsAudio) {
                                await celia.sendPresenceUpdate('recording', chatId);
                                try { audio = await generateVoice(reply, config, 45_000); }
                                catch (error) { console.error('[Célia TTS DM] Synthèse impossible; envoi du texte:', error.message); }
                                if (audio) {
                                    await new Promise(resolve => setTimeout(resolve, getWavDurationMs(audio)));
                                } else {
                                    await celia.sendPresenceUpdate('composing', chatId);
                                }
                            }
                            if (!isCurrent()) {
                                await celia.sendPresenceUpdate('paused', chatId);
                                return;
                            }
                            let sentReply;
                            if (audio) {
                                const opusAudio = await toOpusVoiceNote(audio);
                                sentReply = await celia.sendMessage(chatId, opusAudio
                                    ? { audio: opusAudio, mimetype: 'audio/ogg; codecs=opus', ptt: true }
                                    : { audio, mimetype: 'audio/wav', ptt: false }, { quoted: message });
                            } else {
                                await celia.sendPresenceUpdate('composing', chatId);
                                await waitForTypingDuration(reply, config);
                                sentReply = await celia.sendMessage(chatId, { text: reply }, { quoted: message });
                                reply = await editIfObviousWritingSlip(celia, chatId, sentReply, reply);
                            }
                            diagnostics.repliesSent += 1;
                            diagnostics.lastStage = 'dm_reply_sent';
                            rememberOwnMessage(reply).catch(error => console.warn('[Célia] Mémorisation locale impossible:', error.message));
                            if (Math.random() < (config.STICKER_REPLY_CHANCE ?? 0.33)) {
                                const sticker = await makeSticker();
                                if (sticker) await celia.sendMessage(chatId, { sticker });
                            }
                            await saveConversationHistory(historyKey, [
                                ...history,
                                {
                                    role: 'user', parts: [{ text: `${speaker}: ${text}` }],
                                    ...(dmMemoryMediaType ? { mediaRef: messageId, mediaType: dmMemoryMediaType } : {}),
                                },
                                { role: 'model', parts: [{ text: reply }] },
                            ].slice(-MAX_HISTORY));
                            if (dmMemoryMediaType) scheduleMediaMemoryRedaction(historyKey, messageId, speaker, dmMemoryMediaType);
                        });
                        await celia.sendPresenceUpdate('paused', chatId);
                    } catch (error) {
                        diagnostics.aiErrors += 1;
                        diagnostics.lastErrorAt = new Date().toISOString();
                        diagnostics.lastErrorName = error?.name || 'Error';
                        diagnostics.lastStage = 'dm_reply_error';
                        await celia.sendPresenceUpdate('paused', chatId).catch(() => {});
                        console.error('[Célia DM] Erreur de réponse:', error.message);
                    }
                } catch (error) {
                    diagnostics.lastStage = 'dm_registration_error';
                    diagnostics.lastErrorAt = new Date().toISOString();
                    diagnostics.lastErrorName = error?.name || 'Error';
                    console.error('[Célia inscriptions] Traitement impossible:', error.message);
                }
                continue;
            }

            const groupId = chatId;
            {
                const audioMessage = unwrapMessage(message.message).audioMessage;
                if (audioMessage && hasGeminiApiKey(config)) {
                    const fileLength = getAudioFileLength(audioMessage);
                    if (fileLength > (config.MAX_AUDIO_INPUT_BYTES || 15 * 1024 * 1024)) {
                        text = `${text ? `${text}\n` : ''}[La note vocale est trop volumineuse pour être écoutée.]`;
                    } else {
                    try {
                        const audio = await downloadIncomingAudio(celia, message);
                        if (!audio?.length) throw new Error('Le média audio téléchargé est vide.');
                        if (audio.length > (config.MAX_AUDIO_INPUT_BYTES || 15 * 1024 * 1024)) throw new Error('Audio trop volumineux.');
                        const mimeType = String(audioMessage.mimetype || 'audio/ogg').split(';')[0].trim().toLowerCase();
                        const transcript = await transcribeAudio(audio, mimeType, config);
                        text = transcript
                            ? `${text ? `${text}\n` : ''}Transcription de l’audio : ${transcript}`
                            : '[Je n’ai pas réussi à comprendre cette note vocale.]';
                    } catch (error) {
                        console.error('[Célia transcription] Erreur de lecture audio:', error.message);
                        text = '[Je n’ai pas réussi à écouter cette note vocale.]';
                    }
                    }
                }
            }
            const groupContent = unwrapMessage(message.message);
            const imageMessage = groupContent.imageMessage;
            const stickerMessage = groupContent.stickerMessage;
            const videoMessage = groupContent.videoMessage;
            // Les descriptions IA d’images et de stickers ne sont jamais des
            // demandes de photo adressées à Célia.
            const explicitMediaRequestText = text;
            const groupMemoryMediaType = videoMessage ? 'vidéo' : imageMessage ? 'image' : '';
            const botJids = getBotJids(celia);
            if (!botJids.size) continue;

            const senderJid = normalizeJid(messageInfo.sender || message.key.participantAlt || message.key.participant || '');
            const sisterNumber = String(config.SISTER_NUMBER || '').replace(/\D/g, '');
            const senderAliases = [
                senderJid,
                message.key.participant,
                message.key.participantAlt,
                message.key.remoteJidAlt,
                messageInfo.sender,
            ].filter(Boolean);
            if (sisterNumber && senderAliases.some(jid => jidPhoneNumber(jid) === sisterNumber)) {
                diagnostics.groupIgnored += 1;
                continue;
            }
            const ownerInGroup = checkIsOwner(senderJid, senderJid.split('@')[0], message, celia);
            // Une description produite par la vision ne doit jamais être prise
            // pour une mention de Célia. Seuls les mots réellement envoyés,
            // une mention WhatsApp ou une réponse à son message la déclenchent.
            const triggered = isTriggered(message, explicitMediaRequestText, botJids, config.BOT_NAME)
                || (ownerInGroup && !isSisterMentioned(message, explicitMediaRequestText, config));
            if (triggered && isImageCreationRequest(text)) {
                try {
                    await handleImageCreationRequest(celia, groupId, message, text, config);
                } catch (error) {
                    console.error('[Célia groupe image] Génération/modification impossible:', error.message);
                    await celia.sendMessage(groupId, { text: 'Je n’ai pas réussi à créer l’image cette fois.' }, { quoted: message }).catch(() => {});
                }
                continue;
            }
            if (triggered && isMusicDownloadRequest(text)) {
                try {
                    await handleMusicDownloadRequest(celia, groupId, message, text);
                } catch (error) {
                    console.error('[Célia groupe musique] Téléchargement impossible:', error.message);
                    await celia.sendMessage(groupId, { text: 'Je n’ai pas réussi à récupérer ce morceau. Donne-moi son titre et l’artiste.' }, { quoted: message }).catch(() => {});
                }
                continue;
            }
            if (videoMessage && hasGeminiApiKey(config)) {
                try {
                    const videoResult = await analyzeShortVideo(celia, { ...message, message: groupContent }, videoMessage, config, videoMessage.caption || text);
                    if (videoResult.tooLong) {
                        text = `${text ? `${text}\n` : ''}[Vidéo ignorée : Célia peut analyser les clips jusqu’à 6 secondes.]`;
                    } else if (videoResult.description) {
                        text = `${text ? `Légende du message : ${text}\n` : ''}Description de la vidéo : ${videoResult.description}`;
                    }
                } catch (error) {
                    console.error('[Célia vision] Analyse de la vidéo impossible:', error.message);
                    text = `${text ? `${text}\n` : ''}[Je n’ai pas réussi à analyser cette vidéo.]`;
                }
            }
            if ((imageMessage || stickerMessage) && hasGeminiApiKey(config)) {
                try {
                    let image = await downloadMediaMessage({ ...message, message: groupContent }, 'buffer', {}, {
                        logger: console,
                        reuploadRequest: celia.updateMediaMessage,
                    });
                    let mimeType = String((stickerMessage || imageMessage).mimetype || (stickerMessage ? 'image/webp' : 'image/jpeg')).split(';')[0].trim();
                    if (stickerMessage || mimeType === 'image/webp') {
                        image = await sharp(image, { page: 0 }).png().toBuffer();
                        mimeType = 'image/png';
                    }
                    const description = await describeImage(image, mimeType,
                        `${stickerMessage ? 'Autocollant reçu. ' : ''}${imageMessage?.caption || text || ''}`, config);
                    if (description) text = `${text ? `Légende du message : ${text}\n` : ''}${stickerMessage ? 'Description du sticker' : 'Description de l’image'} : ${description}`;
                } catch (error) {
                    console.error(`[Célia vision] Erreur de lecture ${stickerMessage ? 'sticker' : 'image'}:`, error.message);
                    if (!text && stickerMessage) text = '[Un sticker a été envoyé, mais sa lecture a échoué.]';
                }
            }
            if (!text) text = stickerMessage ? 'Un membre a envoyé un sticker.' : imageMessage ? 'Un membre a partagé une image dans le groupe.' : '';
            if (!text && !videoMessage) continue;
            const speaker = ownerInGroup ? 'Messy, le propriétaire de Célia' : message.pushName || senderJid.split('@')[0] || 'Membre';
            const recent = recentGroupMessages.get(groupId) || [];
            recent.push(`${speaker} [${senderJid}]: ${text}`);
            recentGroupMessages.set(groupId, recent.slice(-12));
            await rememberNoInsultsPreference(senderJid, text);

            // Les commandes doivent être explicites et adressées à Célia aussi.
            if (triggered && adminIntent(explicitMediaRequestText)) {
                try {
                    if (await handleAdminIntent(celia, message, explicitMediaRequestText, [...botJids][0])) continue;
                } catch (error) {
                    console.error('[Célia groupe] Vérification de commande impossible:', error.message);
                    await celia.sendMessage(groupId, { text: 'Je n’ai pas pu vérifier les droits ou faire cette action.' }, { quoted: message });
                    continue;
                }
            }

            if (reactedToMessage && !triggered) continue;

            const now = Date.now();
            const replyCooldown = config.RANDOM_GROUP_REPLY_COOLDOWN_MS ?? 60_000;
            const randomEligible = !triggered
                && Boolean(text)
                && now - (lastResponses.get(groupId) || 0) >= replyCooldown
                && now - (lastAuthorResponses.get(senderJid) || 0) >= replyCooldown
                && Math.random() < (config.RANDOM_GROUP_REPLY_CHANCE ?? 0.25);
            if (!triggered && !randomEligible) {
                diagnostics.groupIgnored += 1;
                continue;
            }

            const explicitAudioRequest = isExplicitAudioReplyRequest(text);

            if (triggered && isCeliaVideoRequest(explicitMediaRequestText)) {
                try { await sendCeliaVideo(celia, groupId, message, config, senderJid); }
                catch (error) {
                    console.error('[Célia groupe] Envoi de vidéo impossible:', error.message);
                    await celia.sendMessage(groupId, { text: 'Je n’ai pas réussi à envoyer la vidéo.' }, { quoted: message }).catch(() => {});
                }
                continue;
            }
            if (triggered && isCeliaPhotoRequest(explicitMediaRequestText)) {
                try { await sendCeliaPhoto(celia, groupId, message, config, senderJid, isMultipleCeliaPhotosRequest(explicitMediaRequestText)); }
                catch (error) {
                    console.error('[Célia groupe] Envoi de photos impossible:', error.message);
                    await celia.sendMessage(groupId, { text: 'Je n’ai pas réussi à envoyer les photos.' }, { quoted: message }).catch(() => {});
                }
                continue;
            }

            lastResponses.set(groupId, now);
            if (senderJid) lastAuthorResponses.set(senderJid, now);

            await enqueueReply(groupId, async isCurrent => {
            try {
                diagnostics.aiAttempts += 1;
                diagnostics.lastStage = 'group_ai_generation';
                promptPromise ||= readFile(promptPath, 'utf8');
                const prompt = await promptPromise;
                const history = await loadConversationHistory(groupId);
                const ownReference = await ownMessageReference(message, text, history, celia);
                // Keep messages that did not directly trigger Célia in context too.
                // Without this, she sees only the messages she answered and loses
                // the subject the group was discussing between her replies.
                const recentContext = (recentGroupMessages.get(groupId) || [])
                    .slice(0, -1)
                    .slice(-10)
                    .map(line => String(line).slice(0, 400));
                const groupContext = recentContext.length
                    ? `CONTEXTE RÉCENT DU GROUPE (ordre chronologique; ces messages ne te sont pas tous adressés) :\n${recentContext.join('\n')}\n\n`
                    : '';
                const relationship = await updateRelationshipMemory(senderJid, text);
                const messageForModel = `${groupContext}${relationship.context ? `REPÈRE DE RELATION : ${relationship.context}\n` : ''}MESSAGE ACTUEL DU GROUPE À TRAITER : ${text}${ownReference}\n\nRéponds à ce message par une intervention courte et pertinente. Ne laisse pas le message sans réponse.`;
                const userTurn = {
                    role: 'user', parts: [{ text: `${speaker}: ${text}` }], senderJid,
                    ...(groupMemoryMediaType ? { mediaRef: messageId, mediaType: groupMemoryMediaType } : {}),
                };
                await saveConversationHistory(groupId, [...history, userTurn].slice(-MAX_HISTORY));
                if (groupMemoryMediaType) scheduleMediaMemoryRedaction(groupId, messageId, speaker, groupMemoryMediaType);
                const wantsAudio = explicitAudioRequest || Math.random() < (config.AUDIO_REPLY_CHANCE ?? 0.32);
                await celia.sendPresenceUpdate('composing', groupId);
                const generatedAnswer = await generateReplyWhenAvailable(prompt, history, speaker, messageForModel, config, isCurrent);
                const candidateAnswer = avoidInsultInReply(generatedAnswer, relationship.avoidInsults);
                const answer = !candidateAnswer || /^\[SKIP\]$/i.test(String(candidateAnswer).trim())
                    ? (text ? 'Je vois ce que tu veux dire.' : 'Bien reçu.')
                    : candidateAnswer;
                if (!answer || !isCurrent()) {
                    diagnostics.lastStage = 'group_ai_skipped';
                    await celia.sendPresenceUpdate('paused', groupId);
                    return;
                }
                const trimmedAnswer = limitReplyLength(answer, config.MAX_REPLY_CHARACTERS);
                const sendAsAudio = explicitAudioRequest || (trimmedAnswer.length >= 18 && wantsAudio);
                let audio = null;
                if (sendAsAudio) {
                    await celia.sendPresenceUpdate('recording', groupId);
                    try { audio = await generateVoice(trimmedAnswer, config, 45_000); }
                    catch (error) { console.error('[Célia TTS groupe] Synthèse impossible; envoi du texte:', error.message); }
                    if (audio) {
                        await new Promise(resolve => setTimeout(resolve, getWavDurationMs(audio)));
                    } else {
                        await celia.sendPresenceUpdate('composing', groupId);
                    }
                }
                if (!isCurrent()) {
                    await celia.sendPresenceUpdate('paused', groupId);
                    return;
                }
                let finalAnswer = trimmedAnswer;
                if (audio) {
                    const opusAudio = await toOpusVoiceNote(audio);
                    await celia.sendMessage(groupId, opusAudio
                        ? { audio: opusAudio, mimetype: 'audio/ogg; codecs=opus', ptt: true }
                        : { audio, mimetype: 'audio/wav', ptt: false }, { quoted: message });
                } else {
                    await celia.sendPresenceUpdate('composing', groupId);
                    await waitForTypingDuration(trimmedAnswer, config);
                    const sentReply = await celia.sendMessage(groupId, { text: trimmedAnswer }, { quoted: message });
                    finalAnswer = await editIfObviousWritingSlip(celia, groupId, sentReply, trimmedAnswer);
                }
                diagnostics.repliesSent += 1;
                diagnostics.lastStage = 'group_reply_sent';
                rememberOwnMessage(finalAnswer).catch(error => console.warn('[Célia] Mémorisation locale impossible:', error.message));

                if (Math.random() < (config.STICKER_REPLY_CHANCE ?? 0.33)) {
                    const sticker = await makeSticker();
                    if (sticker) await celia.sendMessage(groupId, { sticker });
                }
                await celia.sendPresenceUpdate('paused', groupId);

                const nextHistory = [
                    ...history,
                    {
                        role: 'user', parts: [{ text: `${speaker}: ${text}` }], senderJid,
                        ...(groupMemoryMediaType ? { mediaRef: messageId, mediaType: groupMemoryMediaType } : {}),
                    },
                    { role: 'model', parts: [{ text: finalAnswer }] },
                ].slice(-MAX_HISTORY);
                await saveConversationHistory(groupId, nextHistory);
                if (groupMemoryMediaType) scheduleMediaMemoryRedaction(groupId, messageId, speaker, groupMemoryMediaType);
            } catch (error) {
                diagnostics.aiErrors += 1;
                diagnostics.lastErrorAt = new Date().toISOString();
                diagnostics.lastErrorName = error?.name || 'Error';
                diagnostics.lastStage = 'group_reply_error';
                await celia.sendPresenceUpdate('paused', groupId).catch(() => {});
                console.error('[Célia IA] Erreur de réponse:', error.message);
            }
            });
        }
    });
}
