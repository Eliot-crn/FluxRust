# Cahier du journal : garanties de stockage

| Champ | Valeur |
|---|---|
| Version | 0.3 |
| Date | 21/12/2026 |
| Statut | Accepté le 21/12/2026 par le propriétaire, format des tables `sessions` et `trous` compris (relecture Fable `MANUAL_FALLBACK`) ; v0.2 : renvois de la phase C, cause `non_representable` (Q-21) ; v0.3 : état d'implémentation après D-07a1, D-07a2, D-07c (les renvois `J:` de l'état des exigences non touchées valent pour l'ancien code) |
| Tâche | B-04, niveau d'audit 2 |
| Périmètre | `crates/journal` : `enregistrer`, `rejouer`, `Journal`, schéma des fichiers du jour |
| Sources | `docs/SDK_REQUIREMENTS.md` (Q-08, Q-09, Q-11 : font foi), `docs/reports/PHASE_A_BASELINE.md` §3, `readmeIA.md` §5 et §8, plan §2.8 |

Renvois : `J` = `crates/journal/src/lib.rs`, `C` = `crates/core/src/lib.rs`, `A` = `crates/app/src/main.rs`, `E1`…`H2` = défaillances de `PHASE_A_BASELINE.md` §3. Le plan n'est pas recopié : on renvoie à sa section.

Ce cahier dit ce que le journal doit garantir avant toute modification de son code. Chaque exigence a : un identifiant stable `JRN-xx`, une phrase normative, l'état actuel (fichier:ligne) et l'essai d'acceptation attendu (écrit en B-05, pas ici). Aucune valeur chiffrée nouvelle : elles sont « à mesurer (Q-06/Q-07/Q-09) » puis proposées au propriétaire. Seules les constantes du code sont citées, avec leur ligne. Les chiffres du README ne sont pas repris comme cibles.

## 1. Portée

**JRN-01 : module optionnel.**
Doit : le journal est un module optionnel ; `fluxrust-core` et `app` n'en dépendent pas ; sa panne n'arrête aucun autre module (Q-09).
État : vrai aujourd'hui, `crates/app/Cargo.toml` ne liste pas `journal`, `core` ne l'importe pas.
Précision (D-07b3) : `app` en dépend depuis D-07b3 ; voir « Précisions de la phase D (D-07b3) » en fin de document.
Essai : vérification du graphe de dépendances du workspace ; un module d'essai continue de recevoir ses trames pendant que l'enregistreur est en panne.

**JRN-02 : aucun type SQLite dans l'API publique.**
Doit : l'API publique n'expose aucun type `rusqlite` (plan §2.8, dernier alinéa).
État : écart, `ErreurJournal::Sqlite(rusqlite::Error)` (J:31) et `From<rusqlite::Error>` (J:53). La correction change le contrat public : décision par ADR (plan §4.2), au plus tard en B-08.
Essai : compilation d'un client de test qui n'a pas `rusqlite` dans ses dépendances.

`handshake` (J:472-495) n'est pas du stockage : hors de cette spécification (voir H1, H2 au §13).

## 2. États d'une trame

```
observée ──> en file ──> commitée ──> durable
   │            │
   └──> perdue <┘      (perte comptée et marquée, jamais silencieuse)
```

- **Observée** : vue par l'enregistreur, y compris les trames annoncées perdues par `Lagged` (J:346-348).
- **En file** : dans le lot en mémoire (J:300, J:350) ou dans l'écriture en cours (J:311).
- **Commitée** : la transaction du lot a rendu `Ok` (J:165).
- **Durable** : sur disque après synchronisation.

**JRN-03 : pas de trame sans destin.**
Doit : toute trame observée finit commitée ou perdue (et alors comptée, JRN-13).
État : acquis (D-07a1/D-07a2), chaque lot décidé est compté : commitées ou perdues (J:1139-1205, `ecrire`), un abonné lent en `Retard` (J:1355), une panique par `apres_panique` (J:1308) ; test `invariant_des_compteurs` (J:3405). L'arrêt sur délai compte le reste (`arret_delai`, D-07b2).
Essai : après arrêt propre, observées = commitées + perdues sur tous les scénarios du §14.

**JRN-04 : jamais « enregistrée » avant commit.**
Doit : une trame n'est jamais annoncée enregistrée avant d'être commitée ; avec `synchronous = FULL` en WAL (J:124-125), commitée vaut durable ; tout autre réglage demande une mesure et un ADR.
État : acquis, le lot n'est acquitté qu'après `tx.commit()` (J:165) ; réglage `FULL` en place.
Essai : kill pendant une écriture, puis relecture : tout lot dont le commit a rendu `Ok` est présent.

Propriété à part : un fichier n'est lisible sans `-wal` (autonome) qu'après `finir` (J:238-241). Voir JRN-18.

## 3. Niveaux strict et télémétrie (Q-08)

**JRN-05 : niveau explicite.**
Doit : le niveau (`strict` ou `telemetrie`) est un paramètre obligatoire de chaque capture, sans défaut implicite, et il est écrit dans la base (`sessions.niveau`).
État : acquis (D-07a1/D-07a2), `ReglagesCapture.niveau` sans valeur par défaut (J:748-753), écrit dans `sessions.niveau` par `ouvrir_session` (J:439-453) ; test `session_s_ouvre_et_se_clot` (J:2556).
Essai : une capture sans niveau ne compile pas ; le niveau se relit dans `sessions`.

**JRN-06 : niveau strict.**
Doit : aucune perte silencieuse. À la première perte, le trou est écrit, la capture est marquée `echouee` et le module rend une erreur. Un lot dont l'écriture échoue est retenté un nombre borné de fois (à mesurer) avant l'échec.
État : acquis (D-07a1/D-07a2), `tentatives` essais bornés (`ecrire_groupe`, J:1063-1078), première perte = lecture arrêtée, session `echouee`, `Err(ErreurCapture::Perte)` (J:1451) ; tests `strict_reessaie_puis_echoue` (J:3131), `strict_echoue_a_la_premiere_perte` (J:3024).
Essai : écriture en échec injectée : après les tentatives, session `echouee`, trou présent, erreur rendue.

**JRN-07 : niveau télémétrie.**
Doit : une perte est permise si elle est comptée et marquée comme trou ; un lot en échec n'est pas retenté ; l'enregistrement continue.
État : acquis (D-07a1/D-07a2), un seul essai (J:1067), trou écrit, capture poursuivie ; test `telemetrie_continue_apres_une_ecriture_en_echec` (J:3110).
Essai : écriture en échec injectée : trou écrit, lot suivant commité, session `close`.

**JRN-08 : file bornée.**
Doit : la file interne est bornée ; aucun tampon sans borne ; capacité configurable, valeur à mesurer.
État : une borne existe, `LOT` = 256 (J:13), une seule écriture à la fois (J:307) ; la lecture s'arrête quand le lot est plein (J:349), le débordement se reporte sur le `broadcast` (E1). Non configurable.
Essai : consommateur lent injecté : la mémoire de la file ne dépasse pas la capacité configurée.

**JRN-09 : strict ne freine pas sur le `broadcast`.**
Doit : tant que le flux est un `broadcast`, l'émetteur ne peut pas être freiné (C:71-78 : `send` ne bloque jamais, l'abonné lent perd ses plus anciens messages). Sur ce flux, « strict » signifie donc : échec explicite au premier `Lagged`, pas ralentissement de la source. Le report est levé : le frein strict et l'échec explicite sont définis par `docs/CAN_FABRIC_SPEC.md` FAB-09 et FAB-11.
État : `Lagged` est compté puis sauté (C:94, J:346-348), quel que soit le niveau futur.
Essai : consommateur lent injecté : en strict, première perte = trou écrit + session `echouee` ; en télémétrie, trou compté et capture poursuivie.

Comportement attendu par niveau :

| Situation | Strict | Télémétrie |
|---|---|---|
| Abonné lent (`Lagged`) | trou `abonne_lent`, capture `echouee`, erreur | trou `abonne_lent`, capture poursuivie |
| Échec d'écriture | tentatives bornées, puis trou `ecriture_echec`, `echouee`, erreur | pas de nouvelle tentative, trou `ecriture_echec`, suite |
| Base occupée (`SQLITE_BUSY`) | comme échec d'écriture, cause `base_occupee` | trou `base_occupee`, suite |
| Disque plein | échec, cause `disque_plein` | trou gardé en mémoire (JRN-11), nouvelle tentative avec attente bornée |
| Trame CAN FD ou RTR | enregistrée depuis le format v2 (ADR-0008). Fichiers v1 seulement : trou `non_representable` (Q-21), plus jamais écrit | idem |
| Arrêt au délai | reste compté, trou `arret_delai`, bilan incomplet | idem |

## 4. Trous

**JRN-10 : tout trou est écrit.**
Doit : toute perte connue donne une ligne dans la table `trous` du fichier du jour, commitée comme une trame.
État : acquis (D-07a1/D-07a2), `ecrire_marque` / `ecrire_ou_attendre` (J:1081-1121) écrivent un trou par perte connue ; tests `trou_s_ecrit_et_se_relit` (J:2597), `telemetrie_ecrit_un_trou_pour_un_abonne_lent` (J:2998). La cause `arret_delai` est émise par `enregistrer_bus` quand le délai d'arrêt est dépassé (D-07b2).
Essai : pour chaque cause du §14, un trou relisible avec cause, bornes et flux.

**JRN-11 : trou non écrivable.**
Doit : un trou impossible à écrire (disque plein) est gardé en mémoire, fusionné par cause (une entrée par cause, donc borné) et écrit à la première écriture réussie. S'il reste non écrit à l'arrêt, la session reste ouverte et le démarrage suivant la marque (JRN-16).
État : acquis (D-07a1/D-07a2), `Suivi::mettre_en_attente` fusionne par cause (J:956), `vider_attente` (J:1123), `terminer` laisse la session `ouverte` s'il reste un trou (J:1207-1228) ; tests `trou_non_ecrivable_laisse_la_session_ouverte` (J:3163), `trou_en_attente_s_ecrit_quand_la_panne_cesse` (J:3202).
Essai : disque plein injecté puis levé : le trou apparaît ; arrêt pendant disque plein : session `interrompue` au démarrage suivant.

**JRN-12 : un log par panne, pas un par lot.**
Doit : un log à l'entrée en panne et un à la sortie.
État : acquis (D-07a1/D-07a2), `entrer_en_panne` / `sortir_de_panne` (J:939-955) : un log à l'entrée, un à la sortie ; test `un_log_par_panne` (J:3428).
Essai : N lots en échec consécutifs produisent une ligne à l'entrée en panne, une à la sortie ; aucune par lot.

Format du fichier du jour (accepté le 21/12/2026 ; table `trames` en v2 : ADR-0008, accepté le 22/12/2026) :

```sql
CREATE TABLE trames (
    id INTEGER PRIMARY KEY,
    flux TEXT NOT NULL,
    horodatage_us INTEGER NOT NULL,
    can_id INTEGER NOT NULL,
    etendu INTEGER NOT NULL,
    donnees BLOB NOT NULL,               -- 0 à 64 octets ; vide pour une trame distante
    drapeaux INTEGER NOT NULL DEFAULT 0, -- bit 0 (1) FD, bit 1 (2) BRS, bit 2 (4) ESI, bit 3 (8) RTR
    dlc_rtr INTEGER,                     -- longueur demandée (0 à 8) d'une trame distante ; NULL sinon
    seq INTEGER,                         -- séquence de l'enveloppe (FAB-16) ; NULL si inconnue
    session INTEGER                      -- sessions.id de la capture qui a écrit la ligne ; NULL si inconnue
);
CREATE TABLE sessions (
    id INTEGER PRIMARY KEY,
    flux TEXT NOT NULL,
    niveau TEXT NOT NULL,      -- 'strict' | 'telemetrie'
    debut_us INTEGER NOT NULL,
    fin_us INTEGER,            -- NULL tant que la session n'est pas close
    etat TEXT NOT NULL,        -- 'ouverte' | 'close' | 'echouee' | 'interrompue'
    observees INTEGER, commitees INTEGER, perdues INTEGER
);
CREATE TABLE trous (
    id INTEGER PRIMARY KEY,
    session INTEGER NOT NULL,
    flux TEXT NOT NULL,
    apres_trame INTEGER,       -- id de la dernière trame commitée avant le trou ; NULL si aucune
    debut_us INTEGER NOT NULL,
    fin_us INTEGER NOT NULL,
    nombre INTEGER,            -- NULL = nombre inconnu
    cause TEXT NOT NULL
);
```

Causes : `abonne_lent`, `ecriture_echec`, `base_occupee`, `disque_plein`, `panique_ecriture`, `relance`, `arret_delai`, `arret_non_propre`, `corruption`, `non_representable`, `bus_en_panne`.

`drapeaux` et `dlc_rtr` : une trame classique vaut `drapeaux` 0 et `dlc_rtr` NULL (c'est aussi la valeur de toute ligne écrite avant la v2). Une trame FD porte le bit 1 (et 2, 4 selon BRS, ESI). Une trame distante porte le bit 8, `donnees` vide et `dlc_rtr`. Les bits 4 et suivants sont réservés, écrits à 0 ; une relecture refuse toute combinaison incohérente (`ErreurJournal::Trame`), rien n'est corrigé.

`non_representable` : fichiers v1 seulement (trame CAN FD ou RTR que le format v1 ne pouvait pas garder, Q-21, ADR-0002 §7). Elle est toujours lue, plus jamais écrite par le format v2 (ADR-0008 D3) ; la capture n'écrit plus ce trou depuis D-13b. `bus_en_panne` : panne du bus pendant une capture (ADR-0008 D4, écrite depuis D-13b) ; les trous `relance` déjà écrits ne sont pas réécrits. La colonne `cause` est du texte : le schéma de `trous` ne change pas.

`corruption` ne figure qu'au bilan du rejeu (JRN-36) ; elle n'est jamais écrite dans `trous` par le rejeu.

Chaque fichier du jour est complet à lui seul : une ligne `sessions` par fichier, close à la rotation et rouverte dans le fichier suivant.

## 5. Comptage

**JRN-13 : compteurs par flux et par session.**
Doit : compteurs observées, en file, commitées, perdues, par flux et par session. Invariant : observées = commitées + perdues + en file ; en file = 0 après arrêt propre. Ils remplacent `TRAMES_PERDUES` et sont écrits dans `sessions` à la clôture.
État : acquis (D-07a1/D-07a2), `Compteurs` (J:194) par session, écrits dans `sessions` à la clôture (J:455-489) et cumulés au `BilanCapture` ; test `invariant_des_compteurs` (J:3405). Pas de compteur « en file » séparé : l'invariant est vérifié à l'arrêt, où il vaut 0. `TRAMES_PERDUES` n'existe plus.
Essai : l'invariant est vérifié à la fin de chaque essai du §14.

**JRN-14 : chaque perte porte une cause.**
Doit : `SQLITE_BUSY` et disque plein sont distingués des autres erreurs.
État : acquis (D-07a1/D-07a2), `base` distingue `Occupee` et `Plein` (J:79-85), `cause_de` (J:824-830) ; tests `base_occupee_est_distinguee` (J:2787), `base_occupee_et_disque_plein_ont_leur_cause` (J:3153).
Essai : base verrouillée par un autre processus : cause `base_occupee` ; disque plein injecté : cause `disque_plein`.

## 6. Démarrage et reprise

**JRN-15 : une session par ouverture.**
Doit : une ligne `sessions` est ouverte au démarrage et close à l'arrêt propre.
État : acquis (D-07a1/D-07a2), `changer_de_jour` ouvre la session (J:999-1013), `terminer` la clôt (J:1207) ; test `session_s_ouvre_et_se_clot` (J:2556).
Essai : démarrage puis arrêt propre : une ligne `close`, `fin_us` renseigné.

**JRN-16 : reprise après arrêt non propre.**
Doit : au démarrage, on regarde la dernière session du flux dans le fichier du jour le plus récent. `ouverte` : elle passe à `interrompue` et un trou `arret_non_propre` de nombre inconnu est écrit, de la dernière trame commitée à l'heure de reprise (kill, coupure, panique). `echouee` : un trou `relance` de nombre inconnu est écrit, de son `fin_us` à l'heure de reprise (relance par le superviseur après une erreur). `close` : aucun trou.
État : acquis (D-07a1/D-07a2), `reprendre` (J:1290-1306) et `Journal::interrompre_session` (J:502-539), trou `relance` écrit dans `demarrer` (J:1262-1282) ; tests J:3275, J:3300, J:3315.
Essai : kill pendant une écriture, redémarrage : session `interrompue`, trou `arret_non_propre` ; relance par le superviseur : trou `relance`.
Précision (D-07b2, ADR-0007 N5, Q-45) : avant le format v2, `relance` était aussi la cause du trou écrit quand le bus tombait en panne pendant la capture (nombre inconnu, une perte comptée). Depuis le format v2 (ADR-0008 D4, D-13b), la panne écrit `bus_en_panne` et seul le démarrage suivant écrit `relance` : un fichier écrit après une panne porte `bus_en_panne`, puis `relance`. Les fichiers v1 gardent deux trous `relance` à la suite, non réécrits.

**JRN-17 : fusion de tous les `-wal` du jour.**
Doit : au démarrage, tous les fichiers du jour de la base qui ont un `-wal` sont fusionnés (`wal_checkpoint(TRUNCATE)`) puis passés hors WAL. L'opération est bornée ; un échec est signalé et n'empêche pas l'enregistrement.
État : acquis (D-07a1/D-07a2), `fusionner_wal` (J:1563) appelé par `demarrer` (J:1237) sur tous les fichiers du jour, échec compté dans `fusions_en_echec` ; tests `fusion_wal_traite_tous_les_jours` (J:2853), `fusion_wal_signale_un_echec_et_continue` (J:2875), `demarrage_fusionne_les_wal_des_jours_passes` (J:3336).
Essai : fichier d'un jour passé laissé avec un `-wal` après un kill : lisible seul après le démarrage.

**JRN-18 : règle de copie.**
Doit : un fichier non autonome se copie avec `-wal` et `-shm` ; la documentation le dit, et le bilan de lecture signale un fichier encore en WAL.
État : acquis (D-07c), `finir` (J:739) et `sortir_du_wal` (J:1030) laissent le fichier hors WAL en fin de capture ; le rejeu signale un fichier encore en WAL dans `BilanRejeu::fichiers_en_wal` (J:1617, rempli J:1713, rend `complet()` faux J:1630) ; tests `enregistrer_laisse_la_base_hors_wal` (J:2206), `fichier_avec_wal_est_signale` (J:3605). La règle de copie reste dite dans `readmeIA.md` §8.
Essai : copie du seul `.db` d'un fichier laissé en WAL : le bilan de lecture signale le risque.

**JRN-42 : ouverture bornée.**
Doit : l'ouverture est bornée (`ATTENTE_BASE`, J:24) ; les trames arrivées pendant l'ouverture sont comptées et marquées comme toute perte ; le module ne se déclare prêt qu'après l'ouverture.
État : partiel (D-07a1/D-07a2). Acquis : l'ouverture (fusion, reprise, session) se fait hors de l'async, dans `spawn_blocking` (J:1390), bornée par `ATTENTE_BASE` (J:20), et un échec rend `ErreurCapture::Ouverture`. Non acquis : aucun essai ne couvre l'attente sous base verrouillée ; les trames arrivées pendant l'ouverture restent dans le `broadcast` et ne sont comptées (`abonne_lent`) que si sa capacité déborde ; « prêt seulement après ouverture » dépend du module `runtime` (`ctx.pret()` est appelé avant le module, `module.rs:85`), pas du journal.
Essai : base verrouillée au démarrage : trames d'attente comptées en trou, module prêt seulement après ouverture.

## 7. Écriture

**JRN-19 : lot atomique.**
Doit : un lot est atomique ; un lot à cheval sur minuit compte exactement ses trames non écrites.
État : acquis (D-07a1/D-07a2), transaction unique (`ecrire_lot`, J:367-394) et groupes par jour (`ecrire`, J:1139) ; tests `ecriture_compte_seulement_les_trames_non_ecrites` (J:2134), `lot_a_cheval_sur_minuit_va_dans_deux_fichiers` (J:2169).
Essai : transaction interrompue : aucune ligne partielle.

**JRN-20 : réouverture après échec.**
Doit : après un échec d'écriture, la connexion est rouverte avant le lot suivant ; la suite dépend du niveau (§3).
État : acquis (D-07a1/D-07a2), `connexion` rouvre une connexion abandonnée (J:985-997), `ecrire_groupe` l'abandonne à chaque échec (J:1075) ; test `strict_reessaie_puis_echoue` (J:3131).
Essai : échec injecté puis levé : le lot suivant est commité sur une connexion neuve.

**JRN-21 : panique d'écriture.**
Doit : une panique de la tâche d'écriture compte le lot perdu, cause `panique_ecriture`, puis rend une erreur.
État : acquis (D-07a1/D-07a2), panique de la tâche d'écriture gérée par `apres_panique` (J:1308-1329) et `apres_panique_async` (J:1497) : lot compté, trou `panique_ecriture`, `Err(Perte)` (J:1481) ; test `panique_d_ecriture_est_comptee_et_marquee` (J:3233).
Essai : panique injectée dans l'écriture : lot compté, trou `panique_ecriture`.

**JRN-22 : bilan, jamais de succès nu.**
Doit : le résultat d'`enregistrer` porte un bilan (compteurs, trous, état) ; jamais un succès nu après des pertes. Le type exact est fixé en B-08 (changement de contrat).
État : acquis (D-07a1/D-07a2), `enregistrer` rend `Result<BilanCapture, ErreurCapture>` (J:1378) ; `BilanCapture::complet()` (J:775) ; une perte en strict est une erreur qui porte le bilan.
Essai : après une perte, le résultat de `enregistrer` indique un bilan incomplet.

## 8. Arrêt propre

**JRN-23 : arrêt sur signal.**
Doit : l'enregistreur s'arrête sur un signal d'arrêt du runtime, pas seulement à la fermeture du flux. La capture de Ctrl+C appartient à `app` (B-06).
État : acquis sur `enregistrer_bus` (D-07b2) : paramètre `arret` (un futur ; `std::future::pending()` = jamais). Tout ce qui a été lu avant que la capture voie le signal est écrit ou compté ; rien n'est lu après ; le bus n'est pas fermé. Tests `bus_arret_sur_signal_sort_sans_fermeture_du_bus`, `bus_arret_sans_trame_clot_une_session_vide`, `bus_arret_deja_demande_ecrit_ce_qui_etait_lu`. `enregistrer` (flux `broadcast`) ne reçoit pas le signal. La capture de Ctrl+C reste à `app` (B-06) ; le branchement comme module est D-07b3.
Essai : signal d'arrêt émis : l'enregistreur sort sans attendre la fermeture du flux.

**JRN-24 : drain ordonné sous délai.**
Doit : sous un délai configurable (à mesurer), dans l'ordre : arrêt de la lecture, écriture de la file, écriture des trous en attente, clôture de la session, point de contrôle, sortie du WAL. Passé le délai, le reste est compté, trou `arret_delai`.
État : acquis sur `enregistrer_bus` (D-07b2) : paramètre `delai_arret`, sans valeur par défaut, valeur à mesurer. L'ordre est tenu par le code existant (`vider_attente`, `clore`, `finir`). Passé le délai, les groupes restants ne sont plus tentés et aucun nouvel essai d'un groupe n'est fait : un trou `arret_delai` par groupe ; strict : `Err(Perte)`, session `echouee` ; télémétrie : `Ok` non complet, session `close`. Limites : le délai n'interrompt pas un appel SQLite en cours (borné par `ATTENTE_BASE`) ; trous en attente, clôture et sortie du WAL sont toujours tentés, et les trous qui suivent le délai sont écrits un par un (les fusionner changerait leur ordre) ; un groupe compté après le délai est rangé dans le fichier du jour ouvert, même si ses trames sont d'un autre jour (ses bornes gardent les vraies heures) ; un délai nul est permis mais son effet sur le lot en cours n'est pas reproductible. Borne ultime : le `delai_arret` du module (60 s au plus) ; s'il coupe la capture, la session reste `ouverte` et JRN-16 s'applique. Tests `bus_delai_d_arret_depasse_donne_un_trou_arret_delai`, `bus_delai_d_arret_depasse_en_strict_echoue`, `ecrivain_apres_le_delai_compte_le_reste`, `ecrivain_apres_le_delai_garde_les_autres_trous`, `ecrivain_sans_delai_depasse_ecrit_tout`, `ecrivain_ne_refait_aucun_essai_apres_le_delai`.
Essai : arrêt avec file pleine : tout est commité avant le délai ; délai dépassé : trou `arret_delai` et bilan incomplet.

**JRN-25 : échec de `finir` sans relance.**
Doit : un échec de `finir` à l'arrêt est inscrit au bilan et ne devient pas une erreur qui relance le module.
État : acquis (D-07b2) : `sortir_du_wal` logge l'échec, marque `fin_incomplete` et la capture rend `Ok(bilan)` non complet, session `close`. Essai par échec injecté (flux `sortie-wal-echec`), et non par lecteur ouvert, qui ferait attendre 5 s réelles : test `echec_de_la_sortie_du_wal_va_au_bilan_sans_erreur`.
Essai : lecteur ouvert pendant l'arrêt : `finir` échoue, le bilan l'indique, retour `Ok` avec bilan.

## 9. Horodatage et rotation

**JRN-26 : l'ordre vient de l'`id`.**
Doit : l'ordre fait foi par `id` dans un fichier, puis par date de fichier ; l'horodatage ne sert jamais à ordonner.
État : acquis, `ORDER BY id` (J:178) et tri des fichiers (J:391).
Essai : horodatages décroissants insérés : le rejeu suit l'ordre d'écriture.

**JRN-27 : horodatage = heure de dépilement.**
Doit : la documentation dit que l'horodatage actuel est l'heure de dépilement, pas de réception, comprimé sous charge. L'horodatage à la source est défini par `docs/decisions/ADR-0002-trame-can-fd-et-enveloppe.md` §3 et `docs/CAN_FABRIC_SPEC.md` FAB-16 ; reste à coder.
État : écart de fond (R3), `maintenant_us()` est appelé à la sortie de `suivant_avec` (J:350). La documentation est corrigée (B-14 : J:59, J:278, `readmeIA.md` §5, `README.md`). L'horodatage à la source reste à coder.
Mise à jour D-07b1 (21/12/2026) : acquis sur le bus logiciel, `enregistrer_bus` écrit `TrameBus.horodatage_us` (test `bus_garde_l_horodatage_de_l_enveloppe`). L'entrée `enregistrer` (flux `broadcast`) garde l'heure de dépilement.
Mise à jour D-13b (format v2) : `enregistrer_bus` et `module_enregistreur` écrivent aussi `seq` (séquence de l'enveloppe, FAB-16, sans calcul : un saut n'est pas un trou) ; toute capture écrit `session` (l'`id` de la session du fichier où la ligne est écrite). `enregistrer` (flux `broadcast`) écrit `seq` NULL. Essais B3 à B6, B11.
Essai : contrôle documentaire : J:278 et `readmeIA.md` §5 disent « heure de dépilement » (B-14).

**JRN-28 : le jour ne recule jamais.**
Doit : dans une session, le jour du fichier ne recule jamais ; une trame datée d'un jour antérieur va dans le fichier courant.
État : écart (R2), le fichier est fermé et rouvert à chaque changement de jour, y compris en arrière (J:260-265).
Essai : horloge reculée au-delà de minuit : un seul fichier courant, pas de réouverture.

**JRN-29 : échec de rotation compté.**
Doit : un échec de rotation compte et marque le reste du lot.
État : écart (R1), `?` sort de la boucle (J:262, J:264) ; le décompte par `ecrites` (J:315) couvre la perte mais sans trou écrit.
Essai : ouverture du fichier du lendemain refusée : la fin du lot est comptée et marquée.

## 10. Rétention et disque plein

**JRN-30 : aucune suppression par défaut.**
Doit : aucune suppression automatique par défaut ; toute rétention est une politique explicite, configurée et approuvée par le propriétaire ; valeurs à mesurer puis proposer (Q-09).
État : politique livrée en D-12b. `ReglagesCapture.retention` : `None` = aucune suppression (acquis) ; `Some(d)` : au démarrage et à chaque rotation, un fichier du jour `J` est supprimé quand `(J + 1) × 86 400 s + d <= min(maintenant, début du jour ouvert)` (chaque trame est gardée au moins `d`, soit jusqu'à environ deux fois `d` sur disque ; jamais le fichier ouvert, un nom inexact, un lien, un fichier avec `-wal` ou `-shm`). Durée de 24 heures choisie par le propriétaire le 22/12/2026 (QP-07), portée par l'assemblage (`crates/app`). Pas de limite de croissance (écart R4, voir JRN-31).
Essai : arrêts et redémarrages répétés sur de vieux fichiers : aucun n'est supprimé sans politique configurée (`capture_sans_retention_ne_supprime_rien`, T11) ; avec une politique, le vieux fichier échu est supprimé au démarrage (`capture_avec_retention_supprime_au_demarrage`, T12).

**JRN-31 : quota et seuil d'espace libre.**
Doit : un quota par espace de stockage et un seuil d'espace libre (valeurs à mesurer) ; au-delà, l'écriture est refusée par le même chemin que disque plein.
État : écart (R5), aucune détection.
Essai : quota atteint : cause `disque_plein`, même comportement que disque plein injecté.

**JRN-32 : disque plein.**
Doit : disque plein détecté comme tel, cause `disque_plein`. Strict : échec. Télémétrie : perte comptée, trou en attente (JRN-11), nouvelle tentative avec attente bornée.
État : écart (R5), même chemin que L2 (J:341-344).
Essai : disque plein injecté (petit système de fichiers) : comportement du tableau du §3.

## 11. Rejeu

**JRN-33 : ordre du rejeu.**
Doit : fichiers par date, lignes par `id`.
État : acquis (D-07c), fichiers triés (`fichiers_du_flux`, J:1556), lignes `ORDER BY id` (`lire_par`, J:411) ; test `rejeu_passe_au_fichier_suivant_apres_un_fichier_abime` (J:3492).
Essai : trois fichiers de jours différents rejoués dans l'ordre.

**JRN-34 : écart de temps.**
Doit : écart = max(0, Δ) / facteur, plafonné par `ECART_MAX` ; documenté et configurable. Les pauses sont calculées sur des échéances absolues, sans dérive cumulée.
État : acquis (D-07c), écart = max(0, Δ) / facteur plafonné (J:1790-1794), échéance absolue depuis la première trame, sans dérive cumulée (J:1796), configurable par `ReglagesRejeu { facteur, ecart_max }` (J:1593) ; `ECART_MAX` public (J:22) ; tests `rejeu_respecte_les_ecarts_et_le_facteur` (J:1989), `rejeu_plafonne_un_saut_d_horloge` (J:2304).
Essai : rejeu long à horloge simulée : l'instant d'émission de la trame N ne dérive pas.

**JRN-35 : trous au bilan du rejeu.**
Doit : les trous lus dans `trous` figurent au bilan du rejeu. Un marqueur dans le flux rejoué est reporté (`CAN_FABRIC_SPEC.md` FAB-25) : `Livraison::Perte` ne couvre que l'abonné en direct, pas le flux rejoué.
État : acquis (D-07c), `rejouer` rend `Result<BilanRejeu, ErreurRejeu>` (J:1763) ; `BilanRejeu` compte `trous`, `perdues_connues`, `trous_de_nombre_inconnu` (J:1602-1612) ; test `bilan_compte_les_trous` (J:3530).
Essai : fichier avec un trou : le bilan du rejeu le liste.

**JRN-36 : corruption n'arrête pas tout.**
Doit : un fichier ou une ligne corrompus n'arrêtent plus le rejeu entier ; passage au fichier suivant, segment inscrit au bilan. Le bilan est « incomplet », pas une erreur : une erreur ferait recommencer le rejeu depuis le début par le superviseur.
État : acquis (D-07c), `lire_les_fichiers` note le fichier dans `fichiers_abimes` et passe au suivant (J:1692-1750), bilan rendu en `Ok` ; tests `rejeu_continue_apres_une_ligne_invalide` (J:2101), `rejeu_passe_au_fichier_suivant_apres_un_fichier_abime` (J:3492).
Essai : ligne abîmée au milieu d'un fichier : le reste est rejoué, segment au bilan.

**JRN-37 : jour manquant.**
Doit : un jour sans fichier entre deux fichiers est listé au bilan.
État : acquis (D-07c), `jours_manquants` (J:1682) copié dans `BilanRejeu::jours_manquants` (J:1619, J:1813) ; test `jour_manquant_est_compte` (J:3575).
Essai : fichiers des jours 1 et 3 : le bilan liste le jour 2.

**JRN-38 : rejeu en lecture seule.**
Doit : le rejeu est en lecture seule et ne crée rien.
État : acquis (D-07c), `ouvrir_lecture` en `SQLITE_OPEN_READ_ONLY` (J:353-359) ; tests `rejeu_ne_cree_ni_ne_modifie_rien` (J:3618), `fichier_avec_wal_est_signale` (J:3605), `rejeu_d_un_chemin_inconnu_est_une_erreur` (J:2010).
Précision : le rejeu ne crée rien pour un fichier hors WAL ; un fichier resté en WAL après un arrêt brutal fait créer `-wal`/`-shm` par SQLite à l'ouverture en lecture seule : c'est inévitable et signalé par `fichiers_en_wal`.
Essai : rejeu d'un dossier en lecture seule dont les fichiers sont hors WAL : aucun fichier créé, aucune erreur de droits. Fichier resté en WAL : signalé au bilan (JRN-18), pas d'arrêt du rejeu (JRN-36).

## 12. Schéma

**JRN-39 : version de schéma.**
Doit : la version est dans `PRAGMA user_version`. v0 = fichiers actuels (table `trames` seule, J:126-134). v1 = v0 + `sessions` + `trous`. v2 = v1 + quatre colonnes de `trames` : `drapeaux`, `dlc_rtr`, `seq`, `session` (ADR-0008).
État : acquis (D-13a), `VERSION_SCHEMA` = 2, `PRAGMA user_version` écrit par `migrer` à l'ouverture, `Journal::version` ; tests `fichier_neuf_est_en_version_2`, `aller_retour_fd_de_chaque_longueur`, `aller_retour_trame_distante`, `trame_classique_s_ecrit_avec_les_valeurs_par_defaut`, `ligne_v2_invalide_est_refusee_a_la_lecture`.
Essai : fichier neuf : `user_version` = 2 et dix colonnes ; fichier v0 ou v1 relu tel quel.

**JRN-40 : contrôle et migration.**
Doit : à l'ouverture, une version plus récente est refusée et les colonnes de `trames` sont vérifiées (six pour v0 et v1, dix pour v2). La migration v0 ou v1 vers v2 est additive (`ALTER TABLE ... ADD COLUMN`, aucune ligne réécrite), faite à l'ouverture en écriture seulement, dans une transaction `IMMEDIATE` qui relit version et colonnes. Un fichier v0 ou v1 ouvert en lecture seule est accepté tel quel, avec la mention « trous inconnus » au bilan pour v0.
État : acquis (D-13a), `controler`, `migrer`, `ouvrir_avec`, `ouvrir_lecture` ; essais `fichier_v1_est_migre_sans_perte`, `fichier_v0_est_migre_en_v2`, `fichiers_v0_et_v1_se_lisent_sans_migration`, `migration_abandonnee_ne_change_rien`, `migration_refusee_par_un_autre_ecrivain_ne_change_rien`, `deux_ouvertures_migrent_une_seule_fois`, `version_future_est_refusee_sans_ecriture`, `version_et_colonnes_incoherentes_sont_refusees`, `rejeu_mixte_v0_v1_v2`.
Essai : fichier d'un schéma futur refusé ; table `trames` altérée refusée ; fichier v0 et v1 migrés en écriture sans perte, lus tels quels en lecture seule ; migration abandonnée sans effet.

**JRN-41 : pas de migration destructive sans copie.**
Doit : aucune migration destructive sans copie de sauvegarde et accord du propriétaire (plan §2.8, évolution de schéma).
État : migration v2 additive : sans objet (ADR-0008 D2). Un fichier migré ne se relit plus par une version d'avant la v2.
Essai : toute migration future qui retire une colonne exige une copie préalable vérifiée.

## 13. Table de couverture des défaillances

Chaque défaillance de `PHASE_A_BASELINE.md` §3 est couverte ou reportée avec sa destination.

| Défaillance | Exigences ou report |
|---|---|
| E1 | JRN-08, JRN-10 |
| E2 | JRN-10, JRN-13 |
| E3 | JRN-12, JRN-13 ; `signaler_pertes` est dans `core` (C:104-115) : reporté à B-08 |
| E4 | JRN-16 |
| E5 | JRN-42 |
| L2 | JRN-12, JRN-20, JRN-22 |
| L3 | JRN-14, JRN-20 |
| L5 | JRN-21 |
| S2 | Reporté : hypothèse non mesurée (croissance du `-wal` pendant un rejeu), à traiter dans la campagne de mesure Q-09 |
| A1 | JRN-23, JRN-24 ; la capture du signal dans `app` : B-06 |
| A3 | JRN-25 |
| A4 | JRN-17, JRN-18 |
| K1 | JRN-16 |
| R1 | JRN-29 |
| R2 | JRN-28 |
| R3 | JRN-27 ; horodatage à la source : B-09/B-10 |
| R4 | JRN-30 |
| R5 | JRN-31, JRN-32 |
| P3 | JRN-36 |
| P4 | JRN-37 |
| P2 | JRN-34 |
| P6 | Reporté à ADR-0001 (`docs/decisions/ADR-0001-domaines-de-panne-et-droits.md`, D5) : le journal ne connaît pas l'identité des modules ; précisé par ADR-0003 D7 (`can.lire`/`can.emettre`) |
| M1 | JRN-39, JRN-40, JRN-41 |
| I1 | Reporté à ADR-0001 (espaces `stockage.*`) et B-08 : droits et espaces de stockage par module ; précisé par ADR-0003 D7 |
| H1 | Reporté : `handshake` n'est pas du stockage ; contrat de communication (plan §2.6, phase C) |
| H2 | Reporté, même raison que H1 |

## 14. Essais d'acceptation à écrire (B-05)

Ils reprennent la liste du plan §2.8 (« Acceptance must include… »). Chacun vérifie aussi l'invariant JRN-13.

| Essai | Exigences visées |
|---|---|
| Disque plein injecté | JRN-11, JRN-14, JRN-31, JRN-32 |
| Permission refusée | JRN-14, JRN-17, JRN-38 |
| Base occupée (`SQLITE_BUSY`) | JRN-14, JRN-42 |
| Transaction interrompue | JRN-06, JRN-07, JRN-19, JRN-20 |
| Kill pendant une écriture | JRN-04, JRN-15, JRN-16 |
| Reprise du WAL | JRN-17, JRN-18, JRN-39 |
| Ligne abîmée | JRN-36, JRN-40 |
| Rotation (minuit, recul d'horloge, échec) | JRN-19, JRN-28, JRN-29 |
| Consommateur lent | JRN-03, JRN-08, JRN-09, JRN-10 |
| Arrêt propre, panique d'écriture, rejeu | JRN-21 à JRN-25, JRN-33 à JRN-38 |

Les tests tournent en root sur ce poste (`readmeIA.md` §8) : « permission refusée » demande un utilisateur non root (ou un contournement documenté), sinon l'essai ne prouve rien.

## 15. Points ouverts

- Valeurs : capacité de file (JRN-08), délai de drain (JRN-24), nombre de tentatives (JRN-06), quotas et seuils (JRN-31) : à mesurer (Q-06/Q-07/Q-09), puis à proposer.
- Type exact du bilan (JRN-22) : B-08.
- Signal d'arrêt (JRN-23) : aucune dépendance nouvelle nécessaire, `tokio::sync` suffit pour le transport ; seule la capture de Ctrl+C dans `app` demande la feature `signal` (B-06).
- Marqueur de trou dans le flux rejoué (JRN-35) : reporté, le rejeu ne peut pas injecter `Livraison::Perte` (`CAN_FABRIC_SPEC.md` FAB-25).
- Frein strict : levé, voir `CAN_FABRIC_SPEC.md` FAB-09 et FAB-11 ; valeurs de `delai_frein` à mesurer.

## Précisions de la phase D (D-07b3, enregistreur et rejeu comme modules, relu par Fable, 21/12/2026)

- **JRN-01** : `fluxrust-core` et `fluxrust-runtime` n'en dépendent pas ; `app`, qui assemble, en dépend depuis D-07b3 (décision A5 du cahier). Sa panne n'arrête aucun autre module : test `panne_de_l_enregistreur_ne_touche_pas_un_autre_module`.
- **Modules** : `module_enregistreur` (manifeste `journal-enregistreur` : `can.lire` sur le rôle `bus`, `stockage.ecrire` sur le rôle `espace`) et `module_rejeu` (manifeste `journal-rejeu` : `can.emettre`, `stockage.lire`), droits de Q-23. Ils n'obtiennent leurs ressources que de leur contexte et gardent le `qui` de l'orchestre. `enregistrer`, `enregistrer_bus`, `rejouer` et `rejouer_bus` sont inchangés : ils restent pour le code hors module et les tests.
- **JRN-42** : acquis pour le module. `module_enregistreur` n'appelle `pret()` qu'après l'ouverture du fichier et de la session ; l'abonnement est pris avant, donc les trames arrivées pendant l'ouverture attendent dans sa file. Test `module_enregistreur_est_pret_apres_l_ouverture`. Le `delai_demarrage` du manifeste doit dépasser l'ouverture, faite de plusieurs appels bornés chacun par `ATTENTE_BASE` (reprise, puis ouverture) ; sinon une base occupée arrête le module pour de bon (délai de démarrage dépassé) au lieu de le faire relancer (constat D07B3-02 ; `app` donne 30 s, valeur de démonstration). Non acquis : aucun essai automatique sous base verrouillée.
- **JRN-23** : acquis pour le module. L'arrêt vient de `ctx.arret()` : test `module_enregistreur_s_arrete_sur_demande`. Au signal, une panne ou un débordement déjà survenus sont constatés sans lire la file, comme dans `enregistrer_bus` (`AbonnementModule::fin_constatee`, Q-52) : test `module_panne_avant_le_signal_cachee_par_un_lot_plein`. Les trames encore en file au signal ne sont ni lues ni comptées. Le `delai_arret` des réglages (JRN-24) doit être plus court que celui du manifeste, sinon le superviseur coupe la capture avant sa clôture.
- **JRN-22** : le `Bilan` du module porte `complet` et les compteurs (« N observées, N écrites, N perdues, N trous » ; rejeu : « N rejouées, N non émises, N trous »). Ni trame ni chemin dans un `Bilan` ou une erreur ; les deux traces de l'ouverture (fusion du `-wal`, reprise) nomment le fichier sans son dossier (D07B3-03).
- **Erreurs de l'enregistreur** : `Reglage` → `Configuration` ; `Ouverture` → `Ressource` (relançable) ; `Perte` → `Transitoire` (la panne écrit `bus_en_panne`, la relance le trou `relance`, JRN-16). Nom de fichier invalide ou espace sans droit d'écrire : `Configuration`, rien n'est ouvert.
- **Erreurs du rejeu** : `Facteur` → `Configuration` ; `Fichiers` → `Permanente` (pas de relance : elle ne crée pas de fichier) ; `Interne` → `Transitoire`. Un `Ok` incomplet est une fin définitive : une erreur ferait recommencer le rejeu depuis le début. `BusArrete` ou `DroitRefuse` à l'émission : fin, bilan incomplet ; tout autre refus : trame comptée `non émise`, sans nouvel essai.
- **Budget disque (A7)** : `declarer_occupation` n'est pas appelé, `disque_octets.courant` reste 0 ; le quota vient après les mesures (Q-41, JRN-31).
- **Non contrôlé** : rien n'empêche de lier le rejeu au bus enregistré (FAB-25, Q-23) ; la règle est à l'assembleur. Deux enregistreurs sur le même espace sont refusés (`RessourceExclusive`).
- **Suivi ouvert** : pendant le drain d'arrêt, l'enregistreur garde son abonnement (D07B2-06) ; non traité par D-07b3.

## Hors périmètre

Code, benchmarks, remplacement de SQLite, chiffrement, pause et recherche dans le rejeu, `handshake`.
