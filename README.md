# Lucia

Bot WhatsApp autonome basé sur Baileys, destiné à la gestion des groupes. Les messages privés ne sont pas traités.

## Socle inclus

- Connexion WhatsApp depuis la page d’administration à `/` avec code de liaison ou QR code. L’accès admin utilise le mot de passe configuré via `ADMIN_PASSWORD_SHA256` dans `config.js`. Si aucun mot de passe ni jeton n’est configuré, le serveur crée un jeton local dans `data/admin-token.txt` et l’affiche une seule fois dans ses logs.
- Gestion des groupes dans `system/group-handler.js` : accueil aléatoire, acceptation automatique des demandes d'adhésion, anti-spam et suppression des liens envoyés par les membres (admins exemptés; désactivation possible par groupe avec `antilink: false` dans `data/groupSetting.json`).
- Le handler de groupe est dans `handler.js`. Lucia comprend les images et transcrit les audios ordinaires, répond lorsqu'on l'appelle et peut intervenir rarement dans une discussion ou relancer le groupe après une période calme.
- Les commandes de promotion, retrait des droits admin, exclusion et partage du lien du groupe ne sont exécutées qu'après vérification que l'auteur est administrateur.
- La lecture automatique des messages de groupe est activée par `AUTO_READ_GROUP_MESSAGES` dans `config.js`.
- Les messages, images et audios en vue unique sont ignorés.
- Les réponses alternent entre texte et note vocale Google Gemini TTS. Environ une réponse sur trois reçoit un sticker de la bibliothèque importée.
- Les packs de stickers reçus depuis Telegram sont convertis en WebP statiques (les animations deviennent leur première image) et conservés dans `stickers/` (packs initiaux) ou `data/stickers/` (imports ultérieurs). Les imports ultérieurs utilisent `TELEGRAM_BOT_TOKEN` dans `config.js` et sont réservés au propriétaire ou aux admins du groupe.
- Les notes vocales entrantes sont transcrites pour détecter le prénom « Lucia ».
- Le prompt de personnalité fourni est conservé dans `system/celia-prompt.txt`.
- Vérification de santé et état des sessions.

Le prompt définit le style et les limites de Lucia. L'IA de groupe et ses fonctions médias utilisent Gemini.

## Démarrage local

1. Installer les dépendances avec `npm ci`.
2. Renseigner les paramètres directement dans `config.js`.
3. Lancer avec `npm start`.
4. Ouvrir `/`, saisir le mot de passe admin, puis choisir Code de liaison ou QR code.

Les données de connexion WhatsApp et les fichiers d’état restent locaux et sont ignorés par Git.

## Déploiement VPS

Le workflow `.github/workflows/deploy-vps.yml` reprend les secrets `VPS_HOST`, `VPS_USER` et `VPS_PASSWORD` déjà utilisés par Mobile Store. Il déploie sur le même VPS dans `/opt/lucia`, lance Lucia avec PM2 sous le compte système `mobile-store` et vérifie `/health` sur le port `3778`. Le workflow installe Node.js 20 et PM2 si nécessaire. L’interface est accessible sur `http://162.35.35.42:3778/`; si UFW est actif, le workflow ouvre le port TCP 3778.

Chaque push sur `main` ou `master` déclenche le déploiement. Les dossiers `accounts/` et `data/` sur le VPS sont exclus de la synchronisation afin de conserver les sessions WhatsApp et les données locales.
