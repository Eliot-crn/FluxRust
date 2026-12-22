# Exigences SDK et décisions du propriétaire

Source : `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md` §16. Statuts : `DECIDED`, `PROVISIONAL`, `OPEN`.
Aucune cible chiffrée n'est fixée tant que les questions `OPEN` ne sont pas tranchées par le propriétaire.

## Décisions enregistrées (v2.2)

| ID | Décision | Statut |
|---|---|---|
| OWN-01 | Runtime/SDK générique, sans logique métier automobile. | DECIDED |
| OWN-02 | Le diagnostic automobile sert de charge de référence ; le cœur reste neutre. | DECIDED |
| OWN-03 | ISO-TP, UDS, OBD-II, KWP2000, DoIP, CANopen, J1939 : extensions composables, pas toutes à livrer. | DECIDED |
| OWN-04 | Ajouter un protocole = crate + manifeste + dépendances + tests, sans toucher runtime/core/CAN. | DECIDED |
| OWN-05 | Aucune interface physique ni adaptateur fournisseur. CAN et transports virtuels seulement. | DECIDED |
| OWN-06 | Linux d'abord ; Windows préparé (compilation), sans parité promise. | DECIDED |
| OWN-07 | Montée en charge jusqu'à la capacité de l'hôte, ressources toujours bornées. | DECIDED |
| OWN-08 | Cibles chiffrées (hôte, débits, latences, durabilité) non choisies. Depuis le 22/12/2026 : repères validés (QP-01 à QP-15), pas des cibles (QP-14). | OPEN |

## Réponses du propriétaire (phase B, 21/12/2026)

| ID | Question | Décision | Statut |
|---|---|---|---|
| Q-05 | Machine de référence | Ce poste : Manjaro, noyau 7.3.4, 8 cœurs, 12 Gio. Les chiffres ne valent que pour lui. | DECIDED |
| Q-06 | Profils de trafic | Les agents mesurent sur la machine de référence et proposent léger / nominal / lourd / stress ; le propriétaire valide. Proposition déposée le 21/12/2026 : `PROFILES_AND_VALUES.md` (D-09b). Validés le 22/12/2026 (QP-01, QP-02) : léger 2 000, nominal 8 000, lourd 16 000, stress 32 000 trames par seconde, voie d'émission, comme repères (QP-14). Voie de réception : non proposée, attend D-11a (QP-15). | DECIDED (repères, 22/12/2026) ; réception OPEN |
| Q-07 | Latences prioritaires | Même méthode que Q-06 : mesurer, proposer p50/p95/p99, faire valider. Proposition déposée le 21/12/2026 : `PROFILES_AND_VALUES.md` (D-09b). Validées le 22/12/2026 (QP-03) : pires valeurs mesurées, sans marge, voie d'émission (VAL-09 à VAL-20), comme repères (QP-14). La latence de réception attend D-11a, puis une nouvelle mesure M1 (QP-15). | DECIDED (repères, 22/12/2026) ; réception OPEN |
| Q-08 | Classes de perte | Deux niveaux. **Strict** : aucune perte silencieuse, on freine ou on échoue explicitement. **Télémétrie** : perte permise si comptée et marquée comme trou. | DECIDED |
| Q-09 | Place du journal | Module optionnel (pas un service du cœur), avec les deux niveaux de Q-08. Débits, rétention et disque : mesurés puis proposés. Proposition déposée le 21/12/2026 : `PROFILES_AND_VALUES.md` (D-09b). Décidé le 22/12/2026 (QP-06, QP-07) : débit d'écriture de 39 318 (strict) et 44 386 (télémétrie) trames par seconde, profil stress suivi, plancher du délai d'arrêt de 26,4 ms, comme repères (QP-14) ; rétention des captures de 24 heures. Restent à faire : mesure de l'arrêt sur signal ; quota en octets et seuil d'espace libre. | DECIDED (22/12/2026) ; quota et espace libre OPEN |
| Q-10 | Isolation par processus | ADR seulement. Modules dans un seul processus, avec droits et quotas ; processus séparés conçus, pas codés. | DECIDED |
| Q-11 | Budgets de ressources | Mesurés + refus : files, sessions et travail en cours bornés par module, refus explicite au-delà, compteurs visibles. Pas de limite dure mémoire/CPU. | DECIDED |
| Q-12 | Distribution des modules | Intégrés au workspace, déclarés par manifeste. Pas de signature ni de chargement externe. | DECIDED |
| Q-13 | Livrables SDK | Tous : traits + manifeste vérifié, crate modèle de pack, harnais de test virtuel + conformité, guide court. | DECIDED |
| Q-14 | Protocoles | Preuve seule : un protocole d'exemple minimal + carte des 7 familles en ADR. Aucun protocole réel codé. | DECIDED |
| Q-15 | Format du manifeste | Valeur Rust dans le crate du module, vérifiée au démarrage. Assemblage en Rust dans `app`, pas de fichier de configuration. | DECIDED (phase C) |
| Q-16 | Protocole d'exemple | Deux couches, deux crates : liaison (découpage en trames CAN) + application requête/réponse. Protocole fictif. | DECIDED (phase C) |
| Q-17 | Colonnes CAN FD dans `trames` | Plus tard : le format v1 du journal reste celui accepté le 21/12 ; les colonnes FD/séquence feront l'objet d'une migration ultérieure. | DECIDED (phase C) |
| Q-18 | Type `CanFrame` | Un seul type à 64 octets de données, `Copy` ; API existante inchangée. Coût de copie à mesurer. | DECIDED (phase C) |
| Q-19 | Strict, file pleine | Échec immédiat par défaut ; frein optionnel par bus, durée bornée, n'affecte que ce bus. | DECIDED (phase C) |
| Q-20 | Découpage en crates | Un seul nouveau crate `fluxrust-runtime` + `packs/<nom>` ; scission seulement sur besoin mesuré, par ADR. | DECIDED (phase C) |
| Q-21 | Trame FD/RTR devant le journal v1 | Option A : non écrite, comptée comme trou, cause `non_representable` ; strict échoue à la première, télémétrie continue. Format inchangé. | DECIDED (phase C) |
| Q-22 | Contrat des modules (niveau 3) | Accepté : besoins par rôle liés par l'assemblage, refus au démarrage de tout ce qui n'est pas déclaré et lié ; 8 états ; arrêt coopératif sous délai ; stockage à écrivain unique, bus partageable. | DECIDED (phase C) |
| Q-23 | Précision d'ADR-0001 D8 | Acceptée : enregistreur `can.lire:<bus>`, rejeu `can.emettre:<bus>` sur un autre bus, `flux.*` réservé aux liens (ADR-0003 D7). | DECIDED (phase C) |
| Q-24 | ADR-0002, ADR-0004, CAN_FABRIC_SPEC, démonstrateur | Acceptés après corrections de la relecture Fable. | DECIDED (phase C) |
| Q-25 | Option tokio `signal` (Ctrl+C, D-03b) | Acceptée malgré Q-20 : ajoute le paquet tiers `signal-hook-registry` (téléchargé, inscrit dans `Cargo.lock`) et fait compiler `mio`. Aucun port. Correction : la première question disait à tort « aucune nouvelle dépendance ». | DECIDED (phase D) |
| Q-26 | Paquets inscrits par l'option `signal` (D-03b) | Acceptés : errno 0.3.15, mio 1.2.6, signal-hook-registry 1.4.9 (compilés sur Linux) ; wasi 0.11.1, windows-sys 0.61.2, windows-link 0.2.1 (inscrits, non compilés ici). Aucune version existante changée. | DECIDED (phase D) |
| Q-27 | Échéance de `pret()` (D-05b, MOD §13) | Délai de démarrage ajouté au manifeste (ADR + changement de contrat) : passé ce délai sans `pret()`, le module est arrêté et ses dépendants écartés avec une raison lisible. | DECIDED (phase D, 21/12/2026) |
| Q-28 | Cascade quand un prérequis tombe en marche (D-05b, MOD §13) | Les dépendants passent `Degrade` et reviennent `EnMarche` quand le prérequis revient ; aucun arrêt en chaîne. | DECIDED (phase D, 21/12/2026) |
| Q-29 | Validation du niveau 3 de D-05b | Le propriétaire relit l'analyse de menace et le cahier avant le lancement du code, puis donne son accord avant la fusion. | DECIDED (phase D, 21/12/2026) |
| Q-30 | File pleine à l'envoi sur un lien (D-06a, MOD-29, MOD-31) | `envoyer` attend une place au plus `echeance`, puis rend `Echeance` et compte `files_pleines` ; échéance nulle = refus immédiat. `Refus` reste réservé aux droits. | DECIDED (phase D, 21/12/2026) |
| Q-31 | Extrémité du module fournisseur d'un lien (D-05b) | Service symétrique `ctx.lien_fourni(nom)` : le fournisseur obtient son extrémité par le nom déclaré dans `fournit` ; refus si le nom n'est pas déclaré. | DECIDED (phase D, 21/12/2026) |
| Q-32 | Lien consommé par plusieurs modules (D-05b, MOD-03) | Une paire point à point par consommateur ; le fournisseur reçoit une extrémité par consommateur. Pannes et budgets restent séparés. | DECIDED (phase D, 21/12/2026) |
| Q-33 | Analyse de menace de D-05b (niveau 3) et découpage | Acceptée par le propriétaire avant le code : frontière d'API, pas de sécurité ; elle ne tient que si chaque pack est audité. Trois paquets, dans l'ordre b1 (CAN, budgets), b2 (liens, stockage, config), b3 (délai de démarrage, cascade), un seul ADR-0006 pour Q-27 et Q-28. | DECIDED (phase D, 21/12/2026) |
| Q-34 | Délai de démarrage dépassé ; fin sans erreur d'un prérequis (D-05b3) | Module arrêté définitivement, dépendants écartés (texte de Q-27). Seule une panne d'un prérequis met ses dépendants en `Degrade` ; une fin normale ou un arrêt demandé, non. | DECIDED (phase D, 21/12/2026) |
| Q-35 | Budgets et droits CAN (D-05b1, D-05b2) | Budget d'émissions épuisé : `ErreurEmission::FilePleine` plus un refus compté pour le module (`bus.rs` intact). Filtre accordé sur `can.lire` (FAB-06) : plus tard, le droit porte sur tout le bus. Abonné strict qui freine un bus partagé : limite connue, documentée ; frein nul recommandé sur un bus partagé tant que rien n'est mesuré. Budget disque : le module déclare son occupation à sa poignée, le runtime ne touche jamais au disque. Audit de pack obligatoire dès `packs/modele` (liste de onze points, `#![forbid(unsafe_code)]`). | DECIDED (phase D, 21/12/2026) |
| Q-36 | Suites de D-05c (relance d'un bus) | Distinguer panne et arrêt d'un abonnement : nouvelle variante de `FinAbonnement` dans D-07b2, avec un ADR. Bornes sur `open` et `close` : après les mesures (D-09). Levée de quarantaine sans redémarrage : non, pour l'instant. | DECIDED (phase D, 21/12/2026) |
| Q-37 | Fusion de D-05b1 (niveau 3) | Accord du propriétaire, sur la recommandation du coordinateur : fusion avec l'attaque A1 et deux défauts de budget ouverts, confiés à D-05d qui passe avant D-05b2. Règle : aucun pack n'est fusionné tant que D-05d ne l'est pas. Plafonds de sûreté acceptés : 32 filtres, capacité de lecture 65 536, à revoir en D-09. | DECIDED (phase D, 21/12/2026) |
| Q-38 | Travail de nuit autonome (21-22/12/2026) | Le coordinateur fusionne seul un paquet de niveau 3 si les deux relectures (Fable, Opus en attaque) l'acceptent, sans constat moyen ou plus ouvert après au plus deux tours de corrections, 30 lancements verts. Arrêt d'un paquet sur : verdict refusé, constat élevé non résolu, choix non couvert, besoin d'un port, d'un téléchargement ou d'une suppression non prévue. Fichiers de travail (y compris `/tmp`) et caches de compilation des paquets fusionnés : suppression autorisée, jamais le code, les worktrees non fusionnés ni les cahiers. | DECIDED (phase D, 21/12/2026) |
| Q-39 | ADR de la nuit (ADR-0006 pour Q-27, Q-28, Q-34 ; ADR de la variante de `FinAbonnement`, Q-36) | Passés « Accepté » par le coordinateur après relecture de Fable s'ils ne font que traduire les décisions ; tout choix nouveau les laisse « Proposé » et bloque le paquet. | DECIDED (phase D, 21/12/2026) |
| Q-40 | Plafonds de sûreté du manifeste (D-05d) | `delai_arret` ≤ 60 s et `battement_max` ≤ 60 s, refus de l'assemblage au-delà ; à revoir en D-09. | DECIDED (phase D, 21/12/2026) |
| Q-41 | Quota disque du journal (JRN-31) | Après les mesures (D-09), pas dans D-07b2. | DECIDED (phase D, 21/12/2026) |
| Q-42 | Identifiants CAN des packs Pico (D-08) | Choisis par le coordinateur dans une plage standard 11 bits réservée à la démo (0x600–0x60F), valeur d'exemple écrite dans ADR-0004, sans lien avec un protocole réel. | DECIDED (phase D, 21/12/2026) |
| Q-43 | Valeurs de D-09b ; démonstrateur D-08d | Valeurs mesurées sur le bus virtuel publiées au statut « Proposé », aucune valeur par défaut dans le code avant validation du propriétaire. `module_exemple` retiré de `app`, remplacé par le démonstrateur (plan §16.4). | DECIDED (phase D, 21/12/2026) |
| Q-44 | D-05d : forme du refus des durées, effet du jeton `travaux`, battement hors manifeste | Nouvelle variante `ErreurRegistre::DureeHorsBornes { id, champ }` (précisions, sans ADR). Après une `Echeance`, la part de `travaux` reste prise jusqu'au retrait de la trame par le bus : accepté et documenté. Débordement de `battement_max` pour `superviser` appelé seul : corrigé en D-05b3 (`checked_add`), constat ouvert de gravité basse d'ici là. | DECIDED (phase D, 21/12/2026) |
| Q-45 | D-07b2 / ADR-0007 : cause du trou sur panne du bus, précisions de la variante `Panne` | Cause `relance` réutilisée dans le format v1 (« bus_en_panne » à décider avec la migration v2, D-11). Précisions N1–N6 de l'ADR-0007 acceptées : nom `Panne` ; toute fin de la tâche sans arrêt demandé est une panne, une panique pendant un arrêt demandé reste `Ferme` ; un bus non relançable rend aussi `Panne` ; l'enregistreur échoue aux deux niveaux ; une panne compte 1 trame perdue au bilan. ADR-0007 « Accepté » après relecture de Fable (Q-39). | DECIDED (phase D, 21/12/2026) |
| Q-46 | D-05b2 / D-05b3 : bornes de `delai_demarrage`, version d'API, doublons | `delai_demarrage` nul refusé par `DureeHorsBornes` ; plafond décidé en D-09. `API` reste 0.1.0 tant qu'aucun pack n'existe hors du dépôt. Doublon d'espace ou de réglage de lien refusé par `RessourceExclusive` existante, écart de message documenté dans les précisions. | DECIDED (phase D, 21/12/2026) |
| Q-47 | ADR-0006 : délai de démarrage dépassé pendant une relance | Le module est arrêté définitivement ; ses dépendants déjà lancés passent en `Degrade` et y restent jusqu'à une action de l'opérateur (pas d'arrêt en chaîne, Q-28). ADR-0006 et ADR-0007 « Accepté » (Q-39). | DECIDED (phase D, 21/12/2026) |
| Q-48 | D-05d après quatre tours de relecture : V1 (un module immobilise les places de la file de commandes d'un bus partagé) | Corriger V1 dans D-05d (borne de places propre à chaque module), puis fusionner D-05d sur accord du propriétaire. | DECIDED (phase D, 22/12/2026) |
| Q-49 | Liste d'audit des packs : classe « réveils piégés et avortement » (D-05d) | Quatre points ajoutés à la liste de Q-35, désormais dans `MODULE_CONTRACTS.md` « Liste d'audit des packs » : aucun `Waker` écrit à la main ; aucun `Drop` qui panique ni `panic_any` ; aucun futur de `can_lire` ou d'`emettre` gardé sans être sondé ; aucun `std::process::{abort, exit}`. | DECIDED (phase D, 22/12/2026) |
| Q-50 | Nuit du 22/12/2026 : autonomie complète | « je m'en vais, valide tous les choix selon tes décisions. Il ne faut pas que tu te bloques cette nuit. TERMINE LE CODE. » Le coordinateur tranche seul tout choix non couvert (recommandation de l'architecte par défaut, consignée en décision du coordinateur), fusionne après relecture et correction de tous les constats moyens ou plus, sans limite de tours ; un constat qu'il juge hors de portée d'un paquet est consigné et confié à un paquet suivant plutôt que de bloquer. Restent interdits : ouvrir un port, télécharger, supprimer hors des fichiers de travail autorisés (Q-38), changer une valeur de réglage par défaut sans mesure (Q-43). | DECIDED (phase D, 22/12/2026) |

## Réponses du propriétaire sur les valeurs (22/12/2026)

Réponses aux questions QP-01 à QP-15 de `PROFILES_AND_VALUES.md` (D-09b ; trace : `DECISIONS_ATTENDUES.md`). Chaque réponse suit la recommandation de l'architecte, sauf QP-07, qui n'en avait pas. Les valeurs validées sont des repères pour la machine de référence (Q-05), pas des cibles (QP-14). Aucune n'est encore dans le code. Le propriétaire a demandé le lancement immédiat des corrections acceptées (D-11a, D-11b).

| ID | Question | Décision | Statut |
|---|---|---|---|
| QP-14 | Portée des chiffres mesurés | Repères, pas des seuils, tant qu'aucun essai de longue durée n'a tourné. Cette réponse fixe la portée de toutes les autres. | DECIDED (22/12/2026) |
| QP-01 | Profil stress | 32 000 trames par seconde, voie d'émission : accepté (VAL-01). | DECIDED (22/12/2026) |
| QP-02 | Profils léger, nominal, lourd | 2 000, 8 000 et 16 000 trames par seconde : acceptés (VAL-02 à VAL-04). | DECIDED (22/12/2026) |
| QP-03 | Latences | Pires valeurs mesurées, sans marge, de l'envoi à la lecture, voie d'émission (VAL-09 à VAL-20). | DECIDED (22/12/2026) |
| QP-04 | Frein du niveau strict | Laissé à zéro tant qu'il n'est pas mesuré (Q-35). | DECIDED (22/12/2026) |
| QP-05 | File d'un abonné de 64 trames | Conseil du guide. Le code n'est pas modifié (VAL-22). | DECIDED (22/12/2026) |
| QP-06 | Journal : débit d'écriture et délai d'arrêt | Acceptés : 39 318 (strict) et 44 386 (télémétrie) trames par seconde ; le journal suit le profil stress ; plancher du délai d'arrêt de 26,4 ms (VAL-27 à VAL-29, VAL-31). Une mesure de l'arrêt sur signal est à prévoir. | DECIDED (22/12/2026) |
| QP-07 | Rétention des captures | 24 heures. Choix du propriétaire, sans recommandation de l'architecte. Ordre de grandeur : 10 à 163 Go par jour et par bus selon le profil (`PROFILES_AND_VALUES.md` §7.2). Quota en octets et seuil d'espace libre : non fixés (VAL-34, VAL-35). | DECIDED (22/12/2026) |
| QP-08 | Durées d'échange de l'exemple Pico | Repères seulement ; les packs ne changent pas (VAL-36 à VAL-39). | DECIDED (22/12/2026) |
| QP-09 | D07A1-04 : journal lent à l'ouverture avec beaucoup de sessions | Laissé en l'état. Aucun paquet. | DECIDED (22/12/2026) |
| QP-10 | D02-05 : parcours récursif du registre | Corrigé par un parcours itératif. Paquet D-11b lancé, en cours, non fusionné. | DECIDED (22/12/2026) |
| QP-11 | Plafonds de sûreté | Plafonds actuels gardés, faute de mesure contraire (Q-37, Q-40, Q-46, Q-36). | DECIDED (22/12/2026) |
| QP-12 | Ordre des campagnes de mesure | Ordre déjà accepté gardé (`DEMONSTRATOR_AND_BENCHMARKS.md` §7, Q-24). | DECIDED (22/12/2026) |
| QP-13 | Emplacement des valeurs validées | Dans l'application (`crates/app`) et le guide, pas dans les bibliothèques. | DECIDED (22/12/2026) |
| QP-15 | D09A-10 : mesure en réception faussée par le bus virtuel | Corrigé : le bus virtuel n'attend plus la minuterie quand l'échéance est passée. Paquet D-11a lancé, en cours, non fusionné. M1 en réception est à refaire ensuite ; VAL-05 à VAL-08 restent non proposées jusque-là. | DECIDED (22/12/2026) |

## Contradictions relevées en phase A

| ID | Contradiction | Décision | Statut |
|---|---|---|---|
| Q-51 | D-07b2 : `AbonnementCan::fin_constatee`, méthode publique ajoutée hors cahier au tour de corrections (constat D07B2-01) | Décision du coordinateur, sous Q-50 : acceptée comme API publique du runtime, couverte par l'ADR-0007 D6 (fin lue sans consommer ; l'enregistreur l'appelle une fois, au signal d'arrêt). `AbonnementModule` ne l'expose pas (amendé par Q-52 : il l'expose depuis D-07b3). La version d'API reste 0.1.0. | DECIDED (coordinateur, phase D, 22/12/2026) ; amendée par Q-52 |
| Q-52 | D-07b3 : une fin d'abonnement (panne, débordement) cachée par un lot plein n'était pas vue à l'arrêt du module enregistreur, faute de `fin_constatee` sur `AbonnementModule` (constat D07B3-01) | Décision du coordinateur, sous Q-50 : `AbonnementModule::fin_constatee` est acceptée comme API publique du runtime ; elle délègue à `AbonnementCan::fin_constatee` et rend `Some(Ferme)` si le lancement est terminé. Amende Q-51 et l'ADR-0007 D6. Pas d'attaque d'Opus : lecteur `&self` de six lignes, sans réveil, sans budget, sans état modifié. La version d'API reste 0.1.0. | DECIDED (coordinateur, phase D, 21/12/2026) |
| C-01 | SocketCAN / `vcan` | Virtuel pur : bus virtuel en mémoire seulement dans le dépôt, sans root ni noyau. SocketCAN reste dans le banc externe. Pas de job CI `vcan`. | DECIDED |
| C-02 | Langue | Français pour docs, ADR, commentaires, messages. Le plan reste en anglais. | DECIDED |
| C-03 | Ports DoIP | Sans objet : aucun protocole réel (Q-14), donc aucun port. Tout port futur demande l'accord du propriétaire. | DECIDED |
| C-04 | MSRV | 1.78 retenue d'abord, puis invalidée par l'essai (tokio 1.54.2 exige 1.85). Décision finale : `rust-version` = 1.85, vérifiée (check + 36 tests). | DECIDED, appliqué |
| C-05 | Nom du plan | Le plan reste `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`, non versionné, local seulement. | DECIDED |
