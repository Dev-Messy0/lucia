// system/group-handler.js
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const DB_PATH = path.resolve(__dirname, '../data/groupSetting.json');

// Stockage des warns pour anti-spam et anti-link
const userActivity = new Map();
const lastLinkWarnings = new Map();

function isSisterAccount(config, jid) {
    const sisterNumber = String(config?.SISTER_NUMBER || '').replace(/\D/g, '');
    const number = String(jid || '').split('@')[0].split(':')[0].replace(/\D/g, '');
    return Boolean(sisterNumber && number === sisterNumber);
}

function loadGroupSettings() {
    try {
        if (fs.existsSync(DB_PATH)) {
            return JSON.parse(fs.readFileSync(DB_PATH, 'utf8'));
        }
    } catch (error) {
        console.error('Error loading settings:', error);
    }
    return {};
}

function saveGroupSettings(settings) {
    try {
        fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
        fs.writeFileSync(DB_PATH, JSON.stringify(settings, null, 2));
        return true;
    } catch (error) {
        console.error('Error saving settings:', error);
        return false;
    }
}

export function updateGroupSetting(groupId, key, value) {
    const settings = loadGroupSettings();
    settings[groupId] = { ...(settings[groupId] || {}), [key]: value };
    return saveGroupSettings(settings);
}

// ==================== FONCTION POUR EXTRAIRE LE TEXTE ====================
function extractBody(m) {
    if (!m?.message) return null;
    const msg = m.message;
    if (msg.conversation) return msg.conversation;
    if (msg.extendedTextMessage?.text) return msg.extendedTextMessage.text;
    if (msg.imageMessage?.caption) return msg.imageMessage.caption;
    if (msg.videoMessage?.caption) return msg.videoMessage.caption;
    if (msg.documentMessage?.caption) return msg.documentMessage.caption;
    if (msg.buttonsResponseMessage?.selectedDisplayText) return msg.buttonsResponseMessage.selectedDisplayText;
    if (msg.listResponseMessage?.title) return msg.listResponseMessage.title;
    return null;
}

// ==================== VÉRIFICATION ADMIN POUR BAILEYS V7 ====================
async function isGroupAdmin(dvmsy, groupId, userJid) {
    try {
        const groupMetadata = await dvmsy.groupMetadata(groupId);
        const participants = groupMetadata.participants || [];

        const normalizedUser = String(userJid || '').replace(/:\d+(?=@)/, '');
        const participant = participants.find(p => String(p.id || p.jid || '').replace(/:\d+(?=@)/, '') === normalizedUser);

        return !!(participant && (participant.admin === 'admin' || participant.admin === 'superadmin'));
    } catch (error) {
        console.error('[isGroupAdmin] Error:', error.message);
        return false;
    }
}

// ==================== ANTI-LINK HANDLER ====================
async function setupAntiLinkHandler(dvmsy, config = {}) {
    dvmsy.ev.on('messages.upsert', async ({ messages }) => {
        try {
            const m = messages[0];

            if (!m?.key?.remoteJid?.endsWith('@g.us')) return;

            const groupSettings = loadGroupSettings();
            const groupId = m.key.remoteJid;

            if (groupSettings[groupId]?.antilink === false) return;

            const ownerNums = [config?.OWNER_NUMBER].filter(Boolean);
            const senderJidRaw = m.key.participant || m.key.remoteJid;
            if ([m.key.participant, m.key.participantAlt].some(jid => isSisterAccount(config, jid))) return;
            const senderNumber = senderJidRaw?.split('@')[0] || "";
            const isOwner = ownerNums.includes(senderNumber) || m.key.fromMe;

            const isAdmin = await isGroupAdmin(dvmsy, groupId, senderJidRaw);

            if (isOwner || isAdmin) return;

            const body = String(extractBody(m) || "").trim();

            const linkRegex = /(https?:\/\/[^\s]+|www\.[^\s]+|wa\.me\/[0-9]+|t\.me\/[^\s]+|chat\.whatsapp\.com\/[^\s]+)/gi;
            const hasLinks = linkRegex.test(body);

            if (hasLinks) {
                const warnKey = `${groupId}-link-warns`;

                if (!userActivity.has(warnKey)) {
                    userActivity.set(warnKey, new Map());
                }

                const linkWarns = userActivity.get(warnKey);
                const currentWarns = (linkWarns.get(senderJidRaw) || 0) + 1;
                linkWarns.set(senderJidRaw, currentWarns);

                try {
                    await dvmsy.sendMessage(groupId, {
                        delete: m.key
                    });
                } catch (e) {
                    console.error('Error deleting message:', e);
                }

                const replies = [
                    `@${senderJidRaw.split('@')[0]}, tu peux éviter les liens ici, s’il te plaît ?`,
                    `Petit rappel @${senderJidRaw.split('@')[0]} : on ne partage pas de liens dans ce groupe.`,
                    `Je viens de retirer le lien. Merci de ne pas en publier ici, @${senderJidRaw.split('@')[0]}.`,
                    `@${senderJidRaw.split('@')[0]}, garde le lien pour un autre endroit stp 🙂`,
                    `On évite les liens dans le groupe, merci @${senderJidRaw.split('@')[0]} !`,
                    `Désolée, le lien n’est pas autorisé ici. Pense à le retirer la prochaine fois, @${senderJidRaw.split('@')[0]}.`,
                ];
                const warningKey = `${groupId}:${senderJidRaw}`;
                const previous = lastLinkWarnings.get(warningKey);
                const choices = replies.filter(reply => reply !== previous);
                const reply = choices[Math.floor(Math.random() * choices.length)] || replies[0];
                lastLinkWarnings.set(warningKey, reply);
                await dvmsy.sendMessage(groupId, { text: reply, mentions: [senderJidRaw] });
            }
        } catch (error) {
            console.error('Anti-link error:', error);
        }
    });
}

// ==================== WELCOME/GOODBYE HANDLER ====================
async function setupWelcomeGoodbyeHandler(dvmsy, config = {}) {
    dvmsy.ev.on('group-participants.update', async (update) => {
        try {
            const groupSettings = loadGroupSettings();
            const { id, participants, action } = update;

            if (!participants || !Array.isArray(participants)) return;

            console.log(`[Welcome/Goodbye] Processing ${action} for ${participants.length} participant(s) in ${id}`);

            for (const participant of participants) {
                try {
                    const participantJid = typeof participant === 'string'
                        ? participant
                        : participant?.id || participant?.jid || '';

                    if (!participantJid) continue;

                    const sisterNumber = String(config.SISTER_NUMBER || '').replace(/\D/g, '');
                    const participantNumber = participantJid.split('@')[0].split(':')[0].replace(/\D/g, '');
                    if (sisterNumber && participantNumber === sisterNumber) continue;

                    const normalizeJid = value => String(value || '').replace(/:\d+(?=@)/, '');
                    const celiaJids = [dvmsy.user?.id, dvmsy.user?.lid, dvmsy.user?.phoneNumber]
                        .filter(Boolean).map(normalizeJid);
                    if ((action === 'add' || action === 'invite') && celiaJids.includes(normalizeJid(participantJid))) {
                        const name = config.CELIA_DISPLAY_NAME || 'Célia';
                        const age = config.CELIA_AGE || 18;
                        await dvmsy.sendMessage(id, { text: `Salut tout le monde, moi c’est ${name}. J’ai ${age} ans. Contente d’être avec vous !` });
                        const photoPath = path.resolve(__dirname, '..', config.CELIA_PHOTO_PATH || 'media/celia-photo.jpg');
                        try {
                            const photo = await fs.promises.readFile(photoPath);
                            await dvmsy.sendMessage(id, {
                                image: photo,
                                mimetype: photoPath.toLowerCase().endsWith('.png') ? 'image/png' : 'image/jpeg',
                                caption: `${name}, ${age} ans.`,
                                viewOnce: true,
                            });
                        } catch (error) {
                            console.error('[Welcome] Photo de Célia indisponible:', error.message);
                        }
                        continue;
                    }

                    const username = participantJid.split('@')[0] || 'user';

                    // Bienvenue aléatoire, sans image externe.
                    if ((action === 'add' || action === 'invite') && groupSettings[id]?.welcome !== false) {
                        const welcomes = [
                            `Mbolo @${username}, bienvenue parmi nous 😄`,
                            `Yo @${username} ! bienvenue dans le groupe, cv ?`,
                            `Bienvenue @${username} ✨ installe-toi bien avec nous`,
                            `Coucou @${username}, contente de te voir ici !`,
                            `Mbolo @${username} 👋 bienvenue, on espère que tu vas te plaire ici`,
                        ];
                        const first = welcomes[Math.floor(Math.random() * welcomes.length)];
                        await dvmsy.sendMessage(id, { text: first, mentions: [participantJid] });
                        if (Math.random() < 0.35) {
                            const followUps = [
                                'Tu peux te présenter un peu si tu veux 😊',
                                'On fait comme ça, bienvenue encore 😄',
                                'Tu viens d’où ?',
                            ];
                            await new Promise(resolve => setTimeout(resolve, 1200 + Math.random() * 1800));
                            await dvmsy.sendMessage(id, { text: followUps[Math.floor(Math.random() * followUps.length)] });
                        }
                        console.log(`[Welcome] ${username} a rejoint le groupe`);
                    }

                    // Goodbye message avec image
                    if (action === 'remove' && groupSettings[id]?.goodbye) {
                        try {
                            const metadata = await dvmsy.groupMetadata(id);
                            const groupName = metadata.subject || 'le groupe';
                            const groupDesc = metadata.desc || 'Aucune description';

                            // Get profile picture (par défaut si pas de photo)
                            let ppUrl;
                            try {
                                ppUrl = await dvmsy.profilePictureUrl(participantJid, 'image');
                            } catch {
                                ppUrl = 'https://files.catbox.moe/g9u27f.jpg'; // Image par défaut
                            }

                            const goodbyeText = `@${username} a quitté ${groupName}. Il reste ${metadata.participants.length} membres.`;

                            await dvmsy.sendMessage(id, {
                                image: { url: ppUrl },
                                caption: goodbyeText,
                                mentions: [participantJid]
                            });

                            console.log(`[Goodbye] ${username} a quitté ${groupName}`);
                        } catch (err) {
                            console.error('[Goodbye] Error:', err.message);
                        }
                    }
                } catch (participantError) {
                    console.error('[Welcome/Goodbye] Participant error:', participantError.message);
                }
            }
        } catch (err) {
            console.error('[Welcome/Goodbye] Handler error:', err.message);
        }
    });
}

// ==================== ANTI-SPAM HANDLER ====================
async function setupAntiSpamHandler(dvmsy, config = {}) {
    dvmsy.ev.on('messages.upsert', async ({ messages }) => {
        try {
            const m = messages[0];

            // Vérifications de base
            if (!m?.key?.remoteJid?.endsWith('@g.us')) return;

            const groupSettings = loadGroupSettings();
            const groupId = m.key.remoteJid;

            if (!groupSettings[groupId]?.antispam) return;

            // ===== TA LOGIQUE DE RECONNAISSANCE =====
            const ownerNums = [config?.OWNER_NUMBER].filter(Boolean);
            const senderJidRaw = m.key.participant || m.key.remoteJid;
            if ([m.key.participant, m.key.participantAlt].some(jid => isSisterAccount(config, jid))) return;
            const senderNumber = senderJidRaw?.split('@')[0] || "";
            const isOwner = ownerNums.includes(senderNumber) || m.key.fromMe;

            // Vérifier si admin avec Baileys v7
            const isAdmin = await isGroupAdmin(dvmsy, groupId, senderJidRaw);

            // ✅ NE PAS SUPPRIMER LE PROPRIÉTAIRE DU BOT NI LES ADMINS
            if (isOwner || isAdmin) return;

            const activityKey = `${groupId}-spam`;

            if (!userActivity.has(activityKey)) {
                userActivity.set(activityKey, new Map());
            }

            const groupActivity = userActivity.get(activityKey);
            const now = Date.now();

            if (!groupActivity.has(senderJidRaw)) {
                groupActivity.set(senderJidRaw, {
                    count: 1,
                    lastMessage: now,
                    firstMessage: now,
                    warns: 0
                });
            } else {
                const userData = groupActivity.get(senderJidRaw);
                userData.count++;

                const timeDiff = now - userData.firstMessage;
                // 10 messages en moins de 10 secondes = spam
                if (timeDiff < 10000 && userData.count > 10) {
                    userData.warns++;

                    if (userData.warns >= 3) {
                        try {
                            await dvmsy.groupParticipantsUpdate(groupId, [senderJidRaw], "remove");
                            await dvmsy.sendMessage(groupId, {
                                text: `🚫 @${senderJidRaw.split('@')[0]} a été retiré pour spam excessif.`,
                                mentions: [senderJidRaw]
                            });
                            groupActivity.delete(senderJidRaw);
                        } catch (error) {
                            console.error('Error removing spammer:', error);
                        }
                    } else {
                        await dvmsy.sendMessage(groupId, {
                            text: `⚠️ @${senderJidRaw.split('@')[0]} : arrête de spammer. Avertissement ${userData.warns}/3.`,
                            mentions: [senderJidRaw]
                        });
                    }

                    userData.count = 0;
                    userData.firstMessage = now;
                }

                groupActivity.set(senderJidRaw, userData);
            }

            // Nettoyage des anciennes entrées
            for (const [user, data] of groupActivity.entries()) {
                if (now - data.firstMessage > 30000) {
                    groupActivity.delete(user);
                }
            }

        } catch (error) {
            console.error('Anti-spam error:', error);
        }
    });
}


// ==================== ANTI-ADMIN ACTIONS HANDLER ====================
async function setupAntiAdminActionsHandler(dvmsy, config = {}) {
    dvmsy.ev.on('group-participants.update', async ({ id, participants, action, author }) => {
        const groupSettings = loadGroupSettings();

        // ===== TA LOGIQUE DE RECONNAISSANCE POUR L'AUTEUR =====
        const ownerNums = [config?.OWNER_NUMBER].filter(Boolean);
        const authorJid = typeof author === 'string' ? author : author?.id || author?.jid || '';
        const authorNumber = authorJid?.split('@')[0] || "";
        const isOwner = ownerNums.includes(authorNumber) || authorJid === dvmsy.user.id;

        // ✅ NE PAS BLOQUER LES ACTIONS DU PROPRIÉTAIRE DU BOT
        if (isOwner) return;

        // Anti-Demote
        if (action === 'demote' && groupSettings[id]?.antidemote) {
            try {
                const participantJids = (participants || []).map(p => {
                    return typeof p === 'string' ? p : p?.id || p?.jid || '';
                }).filter(Boolean);

                if (participantJids.length === 0) return;


                // ✅ Vérifier si on essaie de démote le bot
                const isDemotingBot = participantJids.some(jid => jid === dvmsy.user.id);
                if (isDemotingBot) {
                    // Re-promote immédiatement
                    await dvmsy.groupParticipantsUpdate(id, [dvmsy.user.id], 'promote');

                    await dvmsy.sendMessage(id, {
                        text: `🛡️ @${authorJid.split('@')[0]} a tenté de retirer les droits administrateur du bot.`,
                        mentions: [authorJid]
                    });
                    return;
                }

                // Restaurer les admins démotes
                await dvmsy.groupParticipantsUpdate(id, participantJids, 'promote');

                let demotedBy = 'Système';
                let mentionList = [...participantJids];

                if (authorJid) {
                    demotedBy = `@${authorJid.split('@')[0]}`;
                    mentionList.push(authorJid);
                }

                await dvmsy.sendMessage(id, {
                    text: `🛡️ ${demotedBy} a tenté de retirer des droits administrateur, mais l’action a été bloquée.`,
                    mentions: mentionList
                });
            } catch (error) {
                console.error('Anti-demote error:', error);
            }
        }

        // Anti-Promote
        if (action === 'promote' && groupSettings[id]?.antipromote) {
            try {
                const participantJids = (participants || []).map(p => {
                    return typeof p === 'string' ? p : p?.id || p?.jid || '';
                }).filter(Boolean);

                if (participantJids.length === 0) return;


                // ✅ Ne pas démote le bot s'il est promu
                const isPromotingBot = participantJids.some(jid => jid === dvmsy.user.id);
                if (isPromotingBot) {
                    // Laisser le bot être promu
                    return;
                }

                await dvmsy.groupParticipantsUpdate(id, participantJids, 'demote');

                const promotedUserJid = participantJids[0];
                let promotedBy = 'Système';

                if (authorJid) {
                    promotedBy = `@${authorJid.split('@')[0]}`;
                }

                await dvmsy.sendMessage(id, {
                    text: `🛡️ ${promotedBy} a tenté de promouvoir @${promotedUserJid.split('@')[0]}, mais l’action a été bloquée.`,
                    mentions: [promotedUserJid, authorJid]
                });
            } catch (e) {
                console.error('Anti-promote error:', e);
            }
        }

        // Anti-Remove (protège le bot)
        if (action === 'remove' && groupSettings[id]?.antiremove) {
            try {
                if (authorJid) {

                    // ✅ Vérifier si on essaie de retirer le bot
                    const isRemovingBot = participants.some(p => {
                        const pJid = typeof p === 'string' ? p : p?.id || p?.jid || '';
                        return pJid === dvmsy.user.id;
                    });

                    if (isRemovingBot) {
                        // Retirer celui qui a essayé de retirer le bot
                        await dvmsy.groupParticipantsUpdate(id, [authorJid], "remove");

                        await dvmsy.sendMessage(id, {
                            text: `🛡️ @${authorJid.split('@')[0]} a tenté de retirer le bot du groupe.`,
                            mentions: [authorJid]
                        });
                        return;
                    }

                    // Anti-remove normal
                    if (authorJid !== dvmsy.user.id) {
                        await dvmsy.groupParticipantsUpdate(id, [authorJid], "remove");

                        await dvmsy.sendMessage(id, {
                            text: `🛡️ @${authorJid.split('@')[0]} a été retiré pour avoir tenté de supprimer un membre.`,
                            mentions: [authorJid]
                        });
                    }
                }
            } catch (error) {
                console.error('Anti-remove error:', error);
            }
        }
    });
}

// ==================== MAIN SETUP ====================
export default function setupGroupHandlers(dvmsy, config = {}) {
    dvmsy.ev.on('group.join-request', async (request = {}) => {
        const { id, action } = request;
        if (!id || (action && !['created', 'request', 'add'].includes(String(action).toLowerCase()))) return;
        const entries = request.participants || [request.participantPn || request.participant];
        const jids = entries
            .map(entry => typeof entry === 'string' ? entry : entry?.phoneNumber || entry?.jid || entry?.id)
            .filter(Boolean);
        if (!jids.length) return;
        if (loadGroupSettings()[id]?.autoAcceptJoinRequests === false) return;
        try {
            await dvmsy.groupRequestParticipantsUpdate(id, jids, 'approve');
            console.log(`[Join request] ${jids.length} demande(s) acceptée(s) dans ${id}`);
        } catch (error) {
            console.error('[Join request] Impossible d’accepter la demande:', error.message);
        }
    });
    setupAntiLinkHandler(dvmsy, config);
    setupWelcomeGoodbyeHandler(dvmsy, config);
    setupAntiSpamHandler(dvmsy, config);
    setupAntiAdminActionsHandler(dvmsy, config);
    console.log('✅ Group handlers setup complete');
}
