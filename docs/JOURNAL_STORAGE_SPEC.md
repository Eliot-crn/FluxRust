# Cahier du journal : garanties de stockage

| Champ | Valeur |
|---|---|
| Version | 0.2 |
| Date | 21/12/2026 |
| Statut | Accepté le 21/12/2026 par le propriétaire, format des tables `sessions` et `trous` compris (relecture Fable `MANUAL_FALLBACK`) ; v0.2 : renvois de la phase C, cause `non_representable` (Q-21) |
| Tâche | B-04, niveau d'audit 2 |
| Périmètre | `crates/journal` : `enregistrer`, `rejouer`, `Journal`, schéma des fichiers du jour |
| Sources | `docs/SDK_REQUIREMENTS.md` (Q-08, Q-09, Q-11 : font foi), `docs/reports/PHASE_A_BASELINE.md` §3, `readmeIA.md` §5 et §8, plan §2.8 |

Renvois : `J` = `crates/journal/src/lib.rs`, `C` = `crates/core/src/lib.rs`, `A` = `crates/app/src/main.rs`, `E1`…`H2` = défaillances de `PHASE_A_BASELINE.md` §3. Le plan n'est pas recopié : on renvoie à sa section.

Ce cahier dit ce que le journal doit garantir avant toute modification de son code. Chaque exigence a : un identifiant stable `JRN-xx`, une phrase normative, l'état actuel (fichier:ligne) et l'essai d'acceptation attendu (écrit en B-05, pas ici). Aucune valeur chiffrée nouvelle : elles sont « à mesurer (Q-06/Q-07/Q-09) » puis proposées au propriétaire. Seules les constantes du code sont citées, avec leur ligne. Les chiffres du README ne sont pas repris comme cibles.

## 1. Portée

**JRN-01 : module optionnel.**
Doit : le journal est un module optionnel ; `fluxrust-core` et `app` n'en dépendent pas ; sa panne n'arrête aucun autre module (Q-09).
État : vrai aujourd'hui, `crates/app/Cargo.toml` ne liste pas `journal`, `core` ne l'importe pas.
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
État : non garanti ; une perte `Lagged` est comptée globalement (J:347), une relance ou une panique ne l'est pas (E4, L5).
Essai : après arrêt propre, observées = commitées + perdues sur tous les scénarios du §14.

**JRN-04 : jamais « enregistrée » avant commit.**
Doit : une trame n'est jamais annoncée enregistrée avant d'être commitée ; avec `synchronous = FULL` en WAL (J:124-125), commitée vaut durable ; tout autre réglage demande une mesure et un ADR.
État : acquis, le lot n'est acquitté qu'après `tx.commit()` (J:165) ; réglage `FULL` en place.
Essai : kill pendant une écriture, puis relecture : tout lot dont le commit a rendu `Ok` est présent.

Propriété à part : un fichier n'est lisible sans `-wal` (autonome) qu'après `finir` (J:238-241). Voir JRN-18.

## 3. Niveaux strict et télémétrie (Q-08)

**JRN-05 : niveau explicite.**
Doit : le niveau (`strict` ou `telemetrie`) est un paramètre obligatoire de chaque capture, sans défaut implicite, et il est écrit dans la base (`sessions.niveau`).
État : écart, `enregistrer` n'a pas de niveau (J:281-285).
Essai : une capture sans niveau ne compile pas ; le niveau se relit dans `sessions`.

**JRN-06 : niveau strict.**
Doit : aucune perte silencieuse. À la première perte, le trou est écrit, la capture est marquée `echouee` et le module rend une erreur. Un lot dont l'écriture échoue est retenté un nombre borné de fois (à mesurer) avant l'échec.
État : écart, une erreur d'écriture est loggée et le lot perdu sans suite (J:341-344).
Essai : écriture en échec injectée : après les tentatives, session `echouee`, trou présent, erreur rendue.

**JRN-07 : niveau télémétrie.**
Doit : une perte est permise si elle est comptée et marquée comme trou ; un lot en échec n'est pas retenté ; l'enregistrement continue.
État : partiel, la perte est comptée globalement (J:342) mais non marquée dans la base (E2).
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
| Trame CAN FD ou RTR non représentable au format v1 (Q-21) | trou `non_representable`, capture `echouee` à la première, erreur | trou `non_representable` compté, capture poursuivie |
| Arrêt au délai | reste compté, trou `arret_delai`, bilan incomplet | idem |

## 4. Trous

**JRN-10 : tout trou est écrit.**
Doit : toute perte connue donne une ligne dans la table `trous` du fichier du jour, commitée comme une trame.
État : écart, aucune table de trous (E1, E2) ; seul un compteur global existe (J:17).
Essai : pour chaque cause du §14, un trou relisible avec cause, bornes et flux.

**JRN-11 : trou non écrivable.**
Doit : un trou impossible à écrire (disque plein) est gardé en mémoire, fusionné par cause (une entrée par cause, donc borné) et écrit à la première écriture réussie. S'il reste non écrit à l'arrêt, la session reste ouverte et le démarrage suivant la marque (JRN-16).
État : sans objet aujourd'hui (pas de trous).
Essai : disque plein injecté puis levé : le trou apparaît ; arrêt pendant disque plein : session `interrompue` au démarrage suivant.

**JRN-12 : un log par panne, pas un par lot.**
Doit : un log à l'entrée en panne et un à la sortie.
État : écart, un `eprintln!` par lot en échec (J:343).
Essai : N lots en échec consécutifs produisent une ligne à l'entrée en panne, une à la sortie ; aucune par lot.

Format du fichier du jour (accepté le 21/12/2026) :

```sql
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

Causes : `abonne_lent`, `ecriture_echec`, `base_occupee`, `disque_plein`, `panique_ecriture`, `relance`, `arret_delai`, `arret_non_propre`, `corruption`, `non_representable`.

`non_representable` : trame CAN FD ou RTR que le format v1 ne peut pas garder fidèlement (Q-21, ADR-0002 §7) ; elle n'est pas écrite dans `trames`, elle est comptée comme perte. La colonne `cause` est du texte : le schéma ne change pas.

`corruption` ne figure qu'au bilan du rejeu (JRN-36) ; elle n'est jamais écrite dans `trous` par le rejeu.

Chaque fichier du jour est complet à lui seul : une ligne `sessions` par fichier, close à la rotation et rouverte dans le fichier suivant.

## 5. Comptage

**JRN-13 : compteurs par flux et par session.**
Doit : compteurs observées, en file, commitées, perdues, par flux et par session. Invariant : observées = commitées + perdues + en file ; en file = 0 après arrêt propre. Ils remplacent `TRAMES_PERDUES` et sont écrits dans `sessions` à la clôture.
État : écart, un seul compteur global au processus, sans flux, perdu au redémarrage (J:17, J:20-22, E2).
Essai : l'invariant est vérifié à la fin de chaque essai du §14.

**JRN-14 : chaque perte porte une cause.**
Doit : `SQLITE_BUSY` et disque plein sont distingués des autres erreurs.
État : écart, toutes les erreurs d'écriture sont confondues (J:341-344, L3).
Essai : base verrouillée par un autre processus : cause `base_occupee` ; disque plein injecté : cause `disque_plein`.

## 6. Démarrage et reprise

**JRN-15 : une session par ouverture.**
Doit : une ligne `sessions` est ouverte au démarrage et close à l'arrêt propre.
État : écart, pas de table `sessions`.
Essai : démarrage puis arrêt propre : une ligne `close`, `fin_us` renseigné.

**JRN-16 : reprise après arrêt non propre.**
Doit : au démarrage, on regarde la dernière session du flux dans le fichier du jour le plus récent. `ouverte` : elle passe à `interrompue` et un trou `arret_non_propre` de nombre inconnu est écrit, de la dernière trame commitée à l'heure de reprise (kill, coupure, panique). `echouee` : un trou `relance` de nombre inconnu est écrit, de son `fin_us` à l'heure de reprise (relance par le superviseur après une erreur). `close` : aucun trou.
État : écart, rien n'est détecté ni marqué (E4, K1).
Essai : kill pendant une écriture, redémarrage : session `interrompue`, trou `arret_non_propre` ; relance par le superviseur : trou `relance`.

**JRN-17 : fusion de tous les `-wal` du jour.**
Doit : au démarrage, tous les fichiers du jour de la base qui ont un `-wal` sont fusionnés (`wal_checkpoint(TRUNCATE)`) puis passés hors WAL. L'opération est bornée ; un échec est signalé et n'empêche pas l'enregistrement.
État : écart (A4), seul le fichier d'aujourd'hui est traité (J:292-293). La liste des fichiers existe : `fichiers_du_flux` (J:359-393).
Essai : fichier d'un jour passé laissé avec un `-wal` après un kill : lisible seul après le démarrage.

**JRN-18 : règle de copie.**
Doit : un fichier non autonome se copie avec `-wal` et `-shm` ; la documentation le dit, et le bilan de lecture signale un fichier encore en WAL.
État : consigne seulement en prose (`readmeIA.md` §8).
Essai : copie du seul `.db` d'un fichier laissé en WAL : le bilan de lecture signale le risque.

**JRN-42 : ouverture bornée.**
Doit : l'ouverture est bornée (`ATTENTE_BASE`, J:24) ; les trames arrivées pendant l'ouverture sont comptées et marquées comme toute perte ; le module ne se déclare prêt qu'après l'ouverture.
État : écart (E5), l'ouverture peut attendre jusqu'à `ATTENTE_BASE` hors de l'async (J:287-299). Pendant ce temps les trames s'accumulent dans le `broadcast` ; au-delà de sa capacité elles sont comptées globalement (J:347). Si l'ouverture échoue, le module est relancé et l'intervalle n'est ni compté ni marqué.
Essai : base verrouillée au démarrage : trames d'attente comptées en trou, module prêt seulement après ouverture.

## 7. Écriture

**JRN-19 : lot atomique.**
Doit : un lot est atomique ; un lot à cheval sur minuit compte exactement ses trames non écrites.
État : acquis, transaction unique (J:149-165) et décompte (J:315) ; test J:729 (`ecriture_compte_seulement_les_trames_non_ecrites`).
Essai : transaction interrompue : aucune ligne partielle.

**JRN-20 : réouverture après échec.**
Doit : après un échec d'écriture, la connexion est rouverte avant le lot suivant ; la suite dépend du niveau (§3).
État : écart, ni relance ni réouverture (L2, J:341-344).
Essai : échec injecté puis levé : le lot suivant est commité sur une connexion neuve.

**JRN-21 : panique d'écriture.**
Doit : une panique de la tâche d'écriture compte le lot perdu, cause `panique_ecriture`, puis rend une erreur.
État : écart, la panique remonte par `?` (J:339) sans compter le lot (L5).
Essai : panique injectée dans l'écriture : lot compté, trou `panique_ecriture`.

**JRN-22 : bilan, jamais de succès nu.**
Doit : le résultat d'`enregistrer` porte un bilan (compteurs, trous, état) ; jamais un succès nu après des pertes. Le type exact est fixé en B-08 (changement de contrat).
État : écart, `Ok(())` même après des pertes (J:327, L2).
Essai : après une perte, le résultat de `enregistrer` indique un bilan incomplet.

## 8. Arrêt propre

**JRN-23 : arrêt sur signal.**
Doit : l'enregistreur s'arrête sur un signal d'arrêt du runtime, pas seulement à la fermeture du flux. La capture de Ctrl+C appartient à `app` (B-06).
État : écart (A1), l'arrêt n'a lieu que sur `None` du flux (J:351) et rien dans `app` ne ferme le flux ; la feature tokio `signal` est absente (`Cargo.toml`:11).
Essai : signal d'arrêt émis : l'enregistreur sort sans attendre la fermeture du flux.

**JRN-24 : drain ordonné sous délai.**
Doit : sous un délai configurable (à mesurer), dans l'ordre : arrêt de la lecture, écriture de la file, écriture des trous en attente, clôture de la session, point de contrôle, sortie du WAL. Passé le délai, le reste est compté, trou `arret_delai`.
État : écart (A1), pas de drain borné ; la sortie du WAL n'a lieu qu'à la fermeture du flux (J:318-327).
Essai : arrêt avec file pleine : tout est commité avant le délai ; délai dépassé : trou `arret_delai` et bilan incomplet.

**JRN-25 : échec de `finir` sans relance.**
Doit : un échec de `finir` à l'arrêt est inscrit au bilan et ne devient pas une erreur qui relance le module.
État : écart (A3), l'échec remonte par `?` (J:322-325).
Essai : lecteur ouvert pendant l'arrêt : `finir` échoue, le bilan l'indique, retour `Ok` avec bilan.

## 9. Horodatage et rotation

**JRN-26 : l'ordre vient de l'`id`.**
Doit : l'ordre fait foi par `id` dans un fichier, puis par date de fichier ; l'horodatage ne sert jamais à ordonner.
État : acquis, `ORDER BY id` (J:178) et tri des fichiers (J:391).
Essai : horodatages décroissants insérés : le rejeu suit l'ordre d'écriture.

**JRN-27 : horodatage = heure de dépilement.**
Doit : la documentation dit que l'horodatage actuel est l'heure de dépilement, pas de réception, comprimé sous charge. L'horodatage à la source est défini par `docs/decisions/ADR-0002-trame-can-fd-et-enveloppe.md` §3 et `docs/CAN_FABRIC_SPEC.md` FAB-16 ; reste à coder.
État : écart de fond (R3), `maintenant_us()` est appelé à la sortie de `suivant_avec` (J:350). La documentation est corrigée (B-14 : J:59, J:278, `readmeIA.md` §5, `README.md`). L'horodatage à la source reste à coder.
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
État : aucune suppression aujourd'hui (acquis) ; aucune politique de rétention ni limite de croissance (écart R4, voir JRN-31).
Essai : arrêts et redémarrages répétés sur de vieux fichiers : aucun n'est supprimé sans politique configurée.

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
État : acquis, J:391 et J:178.
Essai : trois fichiers de jours différents rejoués dans l'ordre.

**JRN-34 : écart de temps.**
Doit : écart = max(0, Δ) / facteur, plafonné par `ECART_MAX` ; documenté et configurable. Les pauses sont calculées sur des échéances absolues, sans dérive cumulée.
État : partiel (P2), formule et plafond acquis (J:426-428, `ECART_MAX` J:26) ; `sleep` successifs, donc dérive cumulée (J:430) ; non configurable.
Essai : rejeu long à horloge simulée : l'instant d'émission de la trame N ne dérive pas.

**JRN-35 : trous au bilan du rejeu.**
Doit : les trous lus dans `trous` figurent au bilan du rejeu. Un marqueur dans le flux rejoué est reporté (`CAN_FABRIC_SPEC.md` FAB-25) : `Livraison::Perte` ne couvre que l'abonné en direct, pas le flux rejoué.
État : écart, aucune table `trous` ; `rejouer` ne rend aucun bilan (J:402-407).
Essai : fichier avec un trou : le bilan du rejeu le liste.

**JRN-36 : corruption n'arrête pas tout.**
Doit : un fichier ou une ligne corrompus n'arrêtent plus le rejeu entier ; passage au fichier suivant, segment inscrit au bilan. Le bilan est « incomplet », pas une erreur : une erreur ferait recommencer le rejeu depuis le début par le superviseur.
État : écart (P3), `?` à l'ouverture et à la lecture arrête tout (J:418-419) ; le test existant `rejeu_s_arrete_sur_une_ligne_invalide` (J:705) fixe l'ancien comportement.
Essai : ligne abîmée au milieu d'un fichier : le reste est rejoué, segment au bilan.

**JRN-37 : jour manquant.**
Doit : un jour sans fichier entre deux fichiers est listé au bilan.
État : écart (P4), ignoré sans signalement (J:359-393).
Essai : fichiers des jours 1 et 3 : le bilan liste le jour 2.

**JRN-38 : rejeu en lecture seule.**
Doit : le rejeu est en lecture seule et ne crée rien.
État : acquis, `ouvrir_lecture` (J:141-145) ; test `rejeu_d_un_chemin_inconnu_est_une_erreur` (J:618).
Essai : rejeu d'un dossier en lecture seule dont les fichiers sont hors WAL : aucun fichier créé, aucune erreur de droits. Fichier resté en WAL : signalé au bilan (JRN-18), pas d'arrêt du rejeu (JRN-36).

## 12. Schéma

**JRN-39 : version de schéma.**
Doit : la version est dans `PRAGMA user_version`. v0 = fichiers actuels (table `trames` seule, J:126-134). v1 = v0 + `sessions` + `trous`. Colonnes CAN FD et séquence : migration v2 ultérieure, par ADR (Q-17, ADR-0002 §5).
État : écart (M1), pas de version.
Essai : fichier neuf : `user_version` = 1 ; fichier actuel : 0.

**JRN-40 : contrôle et migration.**
Doit : à l'ouverture, une version plus récente est refusée et les colonnes de `trames` sont vérifiées. La migration v0 vers v1 est additive, faite à l'ouverture en écriture seulement, dans une transaction. Un fichier v0 ouvert en lecture seule est accepté, avec la mention « trous inconnus » au bilan.
État : écart (M1), `CREATE TABLE IF NOT EXISTS` accepte une table différente sans contrôle (J:126-134).
Essai : fichier d'un schéma futur refusé ; table `trames` altérée refusée ; fichier v0 migré en écriture, lu tel quel en lecture seule.

**JRN-41 : pas de migration destructive sans copie.**
Doit : aucune migration destructive sans copie de sauvegarde et accord du propriétaire (plan §2.8, évolution de schéma).
État : sans objet aujourd'hui (aucune migration).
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

- Valeurs : capacité de file (JRN-08), délai de drain (JRN-24), nombre de tentatives (JRN-06), quotas et seuils (JRN-31), rétention (JRN-30) : à mesurer (Q-06/Q-07/Q-09), puis à proposer.
- Type exact du bilan (JRN-22) : B-08.
- Signal d'arrêt (JRN-23) : aucune dépendance nouvelle nécessaire, `tokio::sync` suffit pour le transport ; seule la capture de Ctrl+C dans `app` demande la feature `signal` (B-06).
- Marqueur de trou dans le flux rejoué (JRN-35) : reporté, le rejeu ne peut pas injecter `Livraison::Perte` (`CAN_FABRIC_SPEC.md` FAB-25).
- Frein strict : levé, voir `CAN_FABRIC_SPEC.md` FAB-09 et FAB-11 ; valeurs de `delai_frein` à mesurer.

## Hors périmètre

Code, benchmarks, remplacement de SQLite, chiffrement, pause et recherche dans le rejeu, `handshake`.
