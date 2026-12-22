# Démonstrateur et campagnes de mesure (B-15)

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-24)
- Date : 21/12/2026
- Niveau d'audit : 0
- Tâche : B-15
- Références : plan `FLUXRUST_MASTER_DEVELOPMENT_v2.2.md` §8.3, §8.5, §16.2, §16.3, §16.4 ; `docs/SDK_REQUIREMENTS.md` (Q-05, Q-06, Q-07, Q-09, Q-11) ; `docs/decisions/ADR-0001-domaines-de-panne-et-droits.md` ; `docs/decisions/ADR-0002-trame-can-fd-et-enveloppe.md` ; `docs/decisions/ADR-0003-crates-manifeste-et-modules.md` ; `docs/decisions/ADR-0004-carte-des-protocoles-et-pack-exemple.md` ; `docs/MODULE_CONTRACTS.md` ; `docs/CAN_FABRIC_SPEC.md` ; `docs/JOURNAL_STORAGE_SPEC.md`.

Ce document décrit comment on montrera que l'architecture tient (démonstrateur) et comment on mesurera
ses limites (campagnes). Il ne contient aucune valeur chiffrée de performance : toutes sont « à mesurer (Q-06/Q-07) »
puis proposées au propriétaire. Le §1 est codé depuis D-08d (`crates/app`) ; une partie de l'outillage du §6 l'est depuis D-09a (`crates/app/tests/mesures.rs`, §8) ; le reste ne l'est pas ; les mots « doit » et « prouve » désignent
l'état visé en phase D.

## 1. Démonstrateur (plan §16.4)

Le démonstrateur est une tranche verticale : un module « de type tiers » s'ajoute par les contrats du SDK, sans
modifier l'orchestration du runtime ni les services CAN de base. Ce n'est ni un diagnostic, ni un flux métier, ni une
preuve d'interopérabilité avec un calculateur ou un appareil réel. Un passage en virtuel ne prouve rien sur du
matériel (plan §16.4, dernier alinéa ; `docs/CAN_FABRIC_SPEC.md` FAB-20).

| Étape (plan §16.4) | Composants | Contrat | Scénario §8.3 | Critère de réussite observable | Preuve (D-08d) |
|---|---|---|---|---|---|
| 1. Démarrer le runtime ; enregistrer plusieurs bus CAN virtuels et des points d'accès de transport virtuels | `crates/runtime`, bus virtuel, liens virtuels | `docs/CAN_FABRIC_SPEC.md` §3 et §9 ; `docs/MODULE_CONTRACTS.md` §8 | n° 1, 2, 11 | Plusieurs bus actifs ; le trafic d'un bus n'apparaît sur aucun autre ; arrêt propre sous charge | Binaire : deux bus, deux liens `pico` ; constat 4 (0 trame reçue sur `rejeu`, `capture` inchangé pendant le rejeu) |
| 2. Charger des modules par manifeste, capacités et budgets différents | manifestes (valeurs Rust), registre, superviseur | `docs/MODULE_CONTRACTS.md` §3, §4, §9 ; ADR-0003 D2 | n° 3, 10, 14 | Chaque module démarre avec ses seuls droits et budgets déclarés ; un manifeste invalide est refusé et aucun module ne démarre | Binaire : trois manifestes en phase 1 (journal, `pico-liaison`, `pico-requete`), un en phase 2, budgets affichés en `maximum/limite`. Manifeste invalide : `registre.rs`, `refuse_un_id_invalide`, `refuse_une_capacite_inconnue`, `refuse_un_budget_manquant` |
| 3. Ajouter un pack d'exemple par son propre crate et manifeste | `pico-liaison`, `pico-requete`, `app` | ADR-0004 §6 et §7.5 ; ADR-0003 D3 | n° 27, 28 | Le diff de `fluxrust-core`, du runtime et de la Fabric est vide ; un conflit de version est refusé de façon déterministe | `crates/app/Cargo.toml` (deux lignes) ; OWN-04 : `git diff --stat 3446587 a2b9e2a -- crates/` vide ; D-08d ne touche que `crates/app` et deux lignes de `Cargo.lock` |
| 4. Composer le pack avec le transport virtuel : requête/réponse typées, abonnements, filtres, échéances, annulation | `pico-requete`, lien virtuel, Fabric | ADR-0004 §7.3 ; `docs/MODULE_CONTRACTS.md` §8 ; `docs/CAN_FABRIC_SPEC.md` §4 | n° 3, 5, 12, 29 | Les essais de ADR-0004 §7.3 passent ; le pack tourne à l'identique sur la liaison et sur un lien en mémoire | Binaire : `Echo` (0, 5, 447 octets) et `Compter`, 4 échanges sur 4, bruit filtré (`filtrees` 6 = 3 trames × 2 abonnés). Essais de `pico-requete` : `annulation_ne_laisse_rien`, `meme_scenario_sur_deux_liens`, `echeance_sans_repondeur_a_l_instant_exact` |
| 5. Enregistrer puis rejouer avec ordre, horodatage et durabilité explicites | module journal, fichiers SQLite | `docs/JOURNAL_STORAGE_SPEC.md` §7, §9, §11 ; `docs/CAN_FABRIC_SPEC.md` FAB-25 | n° 13, 16 | Le rejeu redonne les mêmes trames dans le même ordre ; l'écart de temps et l'état de durabilité sont dits, pas supposés | Binaire : constat 3 (138 rejouées pour 138 vues), bilans complets. Ordre et horodatage : `enregistre_puis_rejoue_dans_l_ordre`, `rejeu_bus_emet_dans_l_ordre_avec_les_ecarts`, `bus_garde_l_horodatage_de_l_enveloppe` (journal) |
| 6. Injecter panique de module, saturation de file, déconnexion de bus ou de point d'accès, panne de l'enregistreur | harnais, bus virtuel (réglages de panne), superviseur | `docs/MODULE_CONTRACTS.md` MOD-43 ; `docs/CAN_FABRIC_SPEC.md` FAB-19 ; ADR-0001 D1, D2, D7 | n° 6, 7, 8, 13, 21 | Chaque panne reste dans son domaine ; les autres modules et bus restent dans leur service ; pertes comptées et marquées comme trous | Essais seulement : `panique_d_un_module_ne_relance_pas_l_autre`, `panique_relance_avec_attente_croissante_puis_quarantaine` (superviseur, MOD-43), `fournisseur_relance_le_repondeur_revient` (pico-requete), `panne_de_l_enregistreur_ne_touche_pas_un_autre_module` (journal) |
| 7. Prouver qu'un module sans droit déclaré n'accède ni au bus, ni au service, ni à la session | droits, poignées, compteurs de refus | ADR-0001 D5 ; `docs/CAN_FABRIC_SPEC.md` FAB-23 ; `docs/MODULE_CONTRACTS.md` MOD-40 | n° 4, 25 | Accès non déclaré ou non lié refusé par une erreur typée ; refus compté et tracé ; n° 26 : reporté (révocation en marche, `MODULE_CONTRACTS.md` MOD-18) | Essais seulement : `le_pack_n_a_aucun_droit_sur_le_bus`, `repondeur_sans_droit_est_refuse` (pico-requete) |
| 8. Essais de conformité, modèle de pack, guide court ; second pack ajoutable sans changer le runtime | harnais, `packs/modele`, guide | `docs/MODULE_CONTRACTS.md` §11 (MOD-39 à MOD-44) ; ADR-0004 §6 | n° 14, 27 | Le harnais couvre la table MOD-44 sans ligne vide ; le chemin du développeur d'ADR-0004 §6 se déroule de bout en bout | `packs/modele` (`tests/conformite.rs`), harnais ; guide : D-10 |

Ordre de réalisation : les étapes 1 et 2 d'abord, 3 et 4 ensuite, 5 à 7 en parallèle, 8 en dernier. Le démonstrateur
est livré en phase D ; ce document n'en fixe pas la date.

## 2. Machine de référence (Q-05)

Les mesures sont faites sur ce poste (Q-05, `docs/SDK_REQUIREMENTS.md`) : Manjaro, noyau 7.3.4, 8 cœurs, 12 Gio de
mémoire. Les résultats ne valent que pour lui ; aucun chiffre n'est extrapolé à une autre machine.

Chaque rapport de mesure enregistre (plan §16.3, dernier alinéa) :

- processeur et mémoire de l'hôte ;
- système et noyau ;
- version de Rust ;
- commit ;
- profil de compilation ;
- backend ou point d'accès virtuel utilisé ;
- configuration des bus ;
- graine du jeu d'essai ;
- commande exacte.

Un rapport sans l'un de ces éléments n'est pas reproductible et n'est pas retenu. La graine suit la définition de
déterminisme de `docs/CAN_FABRIC_SPEC.md` FAB-20 (horloge en pause, un seul thread). Une mesure de vitesse tourne hors horloge en
pause : la graine fixe le trafic, pas les durées.

## 3. Matrice de mesure (plan §16.3)

Les neuf familles du plan. « Variables » : ce qu'on fait croître, une à la fois. « Métriques » : ce qu'on relève.
Les compteurs viennent de `docs/CAN_FABRIC_SPEC.md` FAB-21 et des budgets de `docs/MODULE_CONTRACTS.md` MOD-34.

| # | Famille | Variables que l'on fait croître | Métriques relevées |
|---|---|---|---|
| 1 | Charge CAN | trames par seconde et par bus ; répartition des tailles de données ; rafales ; bus classique puis FD | trames par seconde, taux d'occupation du débit, répartition des tailles, remplissage des files, pertes |
| 2 | Isolation multi-bus | nombre de bus actifs ; trafic indépendant puis corrélé | fuites entre bus (attendu : aucune), famine, blocage en tête de file, compteurs par bus |
| 3 | Éventail d'abonnés (fan-out) | abonnés et filtres par bus ; abonné lent ; politique de perte ou de frein | débit par abonné, remplissage de chaque file, pertes et trous, retard induit aux autres abonnés (FAB-09) |
| 4 | Transactions de protocole | sessions de requête/réponse en parallèle ; délais, relances, annulations ; réponses mal formées ; point d'accès lent ; déconnexion | latence p50/p95/p99, sessions refusées (`BudgetEpuise`), échéances tenues, nettoyage après annulation |
| 5 | Enregistrement et rejeu | trafic soutenu puis en rafale ; saturation de la file ; disque plein ; arrêt brutal | débit d'écriture, trous et leur cause, durée de reprise, ordre et écart de temps au rejeu (JRN-33, JRN-34) |
| 6 | Échelle du runtime | modules, dépendances, contrôles de santé, minuteries, événements, appels de service | durée de démarrage et d'arrêt, tâches actives, durée de récupération sous charge |
| 7 | Isolation des pannes | panique d'un module, file saturée, budget épuisé, thread bloqué, bus déconnecté, enregistreur en panne | service des domaines non touchés, durée de relance, refus comptés ; limites d'ADR-0001 D2 écrites dans le rapport |
| 8 | Montée en capacité | modules, bus, sessions, abonnés et débit d'événements, tous ensemble | capacité sûre, point de saturation (genou), marge, comportement en surcharge (refus ou dégradation, jamais blocage) |
| 9 | Endurance | profils validés, durées de plus en plus longues | mémoire, tâches, descripteurs, tailles de files, latences, taux d'erreur, tendances (fuites possibles) |

Pour la famille 9, le plan §8.5 ne fixe pas de durée maximale : on choisit des durées progressives selon le risque,
avec des boucles courtes pendant le développement et des campagnes longues avant une version candidate. Une longue
exécution sans suivi ni preuve ne compte pas.

## 4. Méthode des profils de charge (Q-06, Q-07)

Les profils ne sont pas décidés d'avance. On les déduit de mesures, dans cet ordre :

1. Pour une famille donnée, on monte la charge par paliers, sur la machine de référence, à graine fixée.
2. À chaque palier, on relève les métriques du §3 (latences p50/p95/p99 comprises, Q-07) et les compteurs de pertes
   et de refus.
3. On s'arrête au point de saturation, le « genou » : le palier où les latences ou les pertes cessent de croître
   doucement.
4. Le profil stress est ce point lui-même.
5. Les profils lourd, nominal et léger sont ensuite proposés comme parts du profil stress. Les parts sont proposées
   par l'agent de performance après lecture de la courbe, pas fixées ici.
6. Le propriétaire valide les quatre profils et les cibles qui en découlent. Tant qu'il n'a pas validé, ils restent
   `PROVISIONAL` ou `OPEN` (plan §16.2).

Ce document ne donne aucune valeur de profil, de débit ou de latence. Le profil sert ensuite à l'endurance
(famille 9) et aux seuils des fiches d'exigence du §5.

## 5. Fiche d'exigence mesurable (plan §16.2)

Gabarit vide, un par exigence :

| Champ | Contenu attendu | Valeur |
|---|---|---|
| ID et capacité | Identifiant stable et capacité du runtime ou du SDK | |
| Charge | Bus, débit binaire, trames par seconde, modules, sessions, abonnés, taille des données, durée | |
| Métrique | Latence p50/p95/p99, débit, perte, récupération, mémoire, CPU ou entrées-sorties disque | |
| Cible | Seuil approuvé par le propriétaire et conditions admises | |
| Mesure | Essai virtuel reproductible, banc d'essai, trace ou point d'accès virtuel représentatif | |
| Preuve | Journaux, graine, système et noyau, version de Rust, commit, profil matériel | |
| Comportement en échec | Refus, dégradation ou reprise attendus | |
| Priorité | Fondation / plus tard / hors périmètre | |
| Statut | DECIDED / PROVISIONAL / OPEN | |

Exemple rempli (aucune valeur chiffrée, rien n'est décidé) :

| Champ | Valeur |
|---|---|
| ID et capacité | EXG-EXEMPLE-01 : abonné strict d'un bus virtuel (`docs/CAN_FABRIC_SPEC.md` §5) |
| Charge | un bus classique ; un abonné strict lent ; débit : à mesurer (Q-06/Q-07) ; durée : à mesurer |
| Métrique | taux de perte ; latence p50/p95/p99 vue par les autres abonnés du bus |
| Cible | à mesurer (Q-06/Q-07), puis à faire valider par le propriétaire |
| Mesure | essai virtuel déterministe à graine fixée, famille 3 du §3 |
| Preuve | journal d'essai, graine, Manjaro noyau 7.3.4, version de Rust, commit, profil de la machine de référence |
| Comportement en échec | frein à 0 : première perte = fermeture de l'abonnement par `Debordement`, jamais de perte silencieuse (FAB-09, FAB-11) |
| Priorité | Fondation |
| Statut | OPEN (valeurs), DECIDED (comportement en échec) |

Le plan interdit une promesse globale de « zéro perte » ou de « temps réel » : chaque fiche vise une classe de
message et une étape du circuit. On distingue reçu, accepté, en file, livré, écrit et commité durablement
(plan §16.2 ; `docs/JOURNAL_STORAGE_SPEC.md` §2).

## 6. Outillage

- Les essais de mesure sont des essais Rust lancés en `--release` : un profil de débogage ne mesure rien d'utile.
- Le temps est mesuré avec la bibliothèque standard (`std::time::Instant`), sans outil de mesure externe.
- Aucune dépendance de benchmark n'est ajoutée tant qu'un besoin n'est pas montré (ADR-0003 D4 : aucune dépendance
  nouvelle). Si la bibliothèque standard ne suffit pas pour une famille, la lacune est écrite dans le rapport de
  mesure avant toute demande de dépendance, qui reste une décision du propriétaire.
- Les essais en horloge en pause (`docs/CAN_FABRIC_SPEC.md` FAB-20) vérifient l'ordre et les compteurs, pas la
  vitesse : les durées réelles se mesurent hors horloge en pause.
- Chaque campagne écrit son rapport dans `docs/reports/mesures/`, avec les champs du §2.
- Aucun port réseau et aucune interface CAN réelle ne sont ouverts : tout reste en mémoire (ADR-0004 §1.1, OWN-05 et C-03).

## 7. Ordre des campagnes et ce qu'elles débloquent

Les valeurs suivantes sont aujourd'hui « à mesurer » ; chaque campagne en débloque une partie. Dans tous les cas, la
valeur est proposée puis validée par le propriétaire.

| Ordre | Campagne (famille du §3) | Ce qu'elle débloque |
|---|---|---|
| 1 | Charge CAN (1) | profils de trafic de Q-06 ; capacité du bus virtuel et de ses files (FAB-19) |
| 2 | Éventail d'abonnés (3) | capacité des files d'entrée ; délai de frein `delai_frein` (`docs/CAN_FABRIC_SPEC.md` FAB-09) |
| 3 | Isolation multi-bus (2), isolation des pannes (7) | budgets par défaut de chaque module (ADR-0001 D7), seuils de relance et de quarantaine |
| 4 | Enregistrement et rejeu (5) | capacité de file du journal (JRN-08), délai de drain à l'arrêt (JRN-24), quotas et rétention (JRN-30, JRN-31) |
| 5 | Transactions de protocole (4), échelle du runtime (6) | limites de sessions et de travail en cours (ADR-0001 D7) ; latences de Q-07 |
| 6 | Montée en capacité (8) | capacité sûre, genou, marge, profil stress (§4) |
| 7 | Endurance (9) | validation des profils lourd, nominal et léger sur la durée ; tendances de fuite |

L'ordre suit les dépendances : les files du journal et les budgets ne peuvent être fixés qu'après avoir mesuré les
débits qu'elles absorbent. Les campagnes 1 et 2 peuvent commencer dès que le bus virtuel existe (phase D) ; la
campagne 7 vient en dernier parce qu'elle réutilise les profils validés.

## 8. Points ouverts

- Première courbe faite en D-09a (`reports/mesures/2026-12-21-d09a-premiere-courbe.md`, machine non isolée), puis campagne au calme (`reports/mesures/2026-12-21-d09a-campagne-calme.md`). Outil : `crates/app/tests/mesures.rs` ; commandes : `AGENTS.md` §5.
- Les parts proposées pour lourd, nominal et léger relativement au stress, et toute autre valeur : à proposer en D-09b, puis à faire valider par le propriétaire (§4).
- M1 réception n'était pas exploitable pour un profil le 21/12 (D09A-01, D09A-10). Corrigé par D-11a (fusion `016b34c`) et remesuré le 22/12/2026 (`reports/mesures/2026-12-22-reception-arret-registre.md`) : la réception tient jusqu'à 256 000 trames par seconde offertes sans trame saturée ni perdue. Profils et latences de réception validés comme repères le 22/12/2026 (`PROFILES_AND_VALUES.md`, QP-16 : A).
- Durée des campagnes d'endurance : choisie par l'agent de performance selon le risque (plan §8.5).
- Arrêt de la capture sur signal (QP-06, JRN-23, JRN-24) : outil livré en D-12c (`m6_enregistreur_arret_sur_signal`, `crates/app/tests/mesures.rs`). Campagne faite le 22/12/2026 (même rapport, §3.2) : 48 arrêts de 14,6 à 24,7 ms, sous le plancher de 26,4 ms (VAL-31), qui reste une clôture par `Ferme`. VAL-56 validée comme repère le 22/12/2026 ; le plancher reste 26,4 ms (QP-17 : A).
- M5b (`m5_registre_profondeur_limite`) n'est plus destructif depuis D-11b (parcours itératif du registre, fusion `a29c9f2`) : il ne finit plus par SIGABRT. Jusqu'à D-14b il finissait sur sa limite de temps, code 0 (16 000 inscriptions en 5,02 s, plus de 30 s à 32 000) : `verifier` était quadratique (D11B-03). Depuis D-14b (fusion `426eb9d`, 22/12/2026), `verifier` construit un index une fois et passe en temps linéaire, avec un résultat identique : M5b va au bout de ses paliers et finit sur `etat=borne_atteinte_sans_debordement` à 1 024 000 inscriptions, en 4,1 s chez le codeur et 3,65 s chez le relecteur, crête mémoire d'environ 1,2 Go (511 Mo propres à `verifier`, le reste vient de l'assemblage et de l'outil). M5 à 1 000 modules : p50 de 24,6 ms avant, 1,75 ms après chez le codeur, 0,8 à 0,94 ms chez le relecteur. Ce sont des mesures du paquet, en release, machine non isolée, sans sortie brute déposée : pas une campagne, aucune valeur. D11B-03 est clos.
- Commande des mesures (`AGENTS.md` §5) : quatre commandes. L'outil compte treize essais `#[ignore]`, M0 à M8. `MESURE_REDUITE=1` devant : essai de bout en bout, lignes `reduit=1`, pas une mesure.
  - tout sauf M5b et M8, M7 compris : `cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite --skip m8_purge_gros_fichier_a_la_rotation`
  - M5b seul : `cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m5_registre_profondeur_limite`
  - M7 seul, pour la campagne du journal v2 : `cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m7_journal_v2_trames_fd`
  - M8 seul : `cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m8_purge_gros_fichier_a_la_rotation`. Il écrit environ 113 Gio par campagne, 16 Gio au plus à la fois, sous `target/tmp` (`CARGO_TARGET_TMPDIR`).
- Durée de suppression d'un gros fichier du jour à la rotation (rétention de D-12b, constat D12B-09) : outil livré en D-15 (`m8_purge_gros_fichier_a_la_rotation`), **campagne non lancée : le propriétaire a répondu « pas maintenant » le 22/12/2026** ; aucune valeur avancée ici. Constats ouverts de la relecture : la fenêtre de purge majore la mesure, lire l'écart au témoin (D15-01) ; pas de garde d'espace libre, vérifier `df` avant (D15-04) ; une panique laisse le gros fichier dans `target/tmp/d09a-*` (D15-05). Il mesure une capture en rétention de 24 heures qui reçoit un débit offert fixe, à deux capacités d'abonné et aux deux niveaux, pendant qu'un vieux fichier de taille donnée est purgé à la rotation ; il relève la fenêtre de purge, le bilan de la capture (observées, écrites, perdues, trous) et la plus longue attente d'une émission. Le jour passe sans attendre minuit : l'horloge du bus part en avance, à minuit UTC prochain moins quelques secondes, et la capture ouvre d'abord le fichier du jour réel. Un point témoin (vieux fichier de 4 Kio) donne le coût de la rotation sans purge ; l'essai n'imprime pas la soustraction. Une ligne `cas=directe` par taille donne la suppression brute sans capture. Limites : la fenêtre de purge majore la suppression (elle contient l'ouverture de la session du nouveau jour) et se lit à un pas de sondage près ; le système de fichiers peut rendre l'espace en différé (btrfs le fait à la validation suivante), de sorte que le coût peut tomber après la suppression, voire après la fin du point ; la purge juge à l'heure système, donc un point qui croise le vrai minuit UTC porte `minuit_reel=true` et ne compte pas ; la plus grande taille (16 Gio) est sous celle d'un jour réel (10 à 163 Go par jour et par bus, ADR-0008 §1). Espace disque : environ 113 Gio écrits par campagne, 16 Gio au plus à la fois.
- Journal en format v2 avec des trames FD : outil livré en D-15 (`m7_journal_v2_trames_fd`) ; il mesure le débit d'écriture et les octets par trame avec des trames FD avec BRS de 8, 32 et 64 octets, aux deux niveaux, avec un témoin classique de 8 octets dans le même lancement. **Campagne faite le 22/12/2026 à `426eb9d`, trois lancements, sur machine chargée (3,1 à 3,4)** : `reports/mesures/2026-12-22-journal-v2-fd.md`. Résultat : 93 points, aucune trame perdue, aucun trou. Octets par trame : 65,25 pour la trame classique de 8 octets (58,37 en v1 au même nombre de trames, soit 6,88 de plus), 66,27 en FD 8 octets, 90,23 en FD 32 octets, 124,31 en FD 64 octets. Débit : médianes de 49 981 à 58 692 trames écrites par seconde ; plus bas constatés 38 366 en strict et 31 447 en télémétrie, sous VAL-27 (39 318), VAL-28 (44 386) et, pour le second, sous le profil stress de 32 000 (VAL-29). Clôture : 6 sur 93 au-dessus du plancher VAL-31 (26,4 ms), 32,8 ms au pire. La mesure ne sépare pas le format, les trames FD et la charge du poste. **Rien n'est validé** : VAL-57 à VAL-60 sont « Proposé », et QP-06 et QP-07 restent les valeurs validées en v1 : le propriétaire a répondu à QP-18 le 22/12/2026 (option C précisée : repères gardés, écart documenté ; `PROFILES_AND_VALUES.md` §7.1, §7.2). Aucune valeur n'est avancée ici.
