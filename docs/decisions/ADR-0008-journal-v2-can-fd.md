# ADR-0008 : format v2 du journal (CAN FD, trame distante, séquence) et migration

- Statut : `Accepté` le 22/12/2026 par le propriétaire (les trois points du §6 : recommandations retenues)
- Date : 22/12/2026
- Niveau d'audit : 2 (format de persistance, API publique)
- Demande du propriétaire : « lance la migration v2 » (22/12/2026). Étape 10 du backlog de la phase D
  ([`docs/PROJECT_STATUS.md`](../PROJECT_STATUS.md)), nommée « D-11 » dans Q-45. Le paquet de code s'appelle
  **D-13**, pour ne pas le confondre avec D-11a et D-11b.
- Décisions du propriétaire touchées ([`docs/SDK_REQUIREMENTS.md`](../SDK_REQUIREMENTS.md)) : Q-17 (colonnes FD
  « plus tard » : c'est maintenant), Q-21 (trou `non_representable` devant le journal **v1**), Q-45 (cause
  `bus_en_panne` « à décider avec la migration v2 »), QP-07 (rétention de 24 heures, D-12b)
- ADR liés : [ADR-0002](ADR-0002-trame-can-fd-et-enveloppe.md) §3, §5, §7 ; [ADR-0005](ADR-0005-api-du-journal-v1.md)
  (contrat modifié ici, §3) ; [ADR-0007](ADR-0007-fin-abonnement-panne.md) N5
- Spécifications touchées : [`docs/JOURNAL_STORAGE_SPEC.md`](../JOURNAL_STORAGE_SPEC.md) §3, §4, JRN-16, JRN-26,
  JRN-36, JRN-38 à JRN-41 ; [`docs/CAN_FABRIC_SPEC.md`](../CAN_FABRIC_SPEC.md) FAB-16, FAB-25, FAB-26
- Paquet : D-13a puis D-13b (cahier `.claude/cahiers/cahier-D13.md`)

Aucun code n'est écrit par cet ADR. Numéros de la forme fichier:ligne, relevés sur le commit `c6bce7d`.
`J` = `crates/journal/src/lib.rs`, `C` = `crates/core/src/lib.rs`.

## 1. Contexte (faits du code)

- `CanFrame` porte déjà les trois sortes de trames (C:37-47) : classique (`new`), FD (`new_fd`, longueurs 0 à 8,
  12, 16, 20, 24, 32, 48, 64, drapeaux `brs` et `esi`), distante (`new_remote`, `dlc` de 0 à 8, `data()` vide).
  `rtr` et `fd` ne sont jamais vrais ensemble ; `brs` ou `esi` sans `fd` ne se construisent pas.
- L'enveloppe `TrameBus` porte `bus`, `seq`, `horodatage_us`, `sens`, `trame` (C:178-184). La séquence est par bus,
  croissante, et repart à 1 à chaque démarrage du runtime (FAB-16).
- Le fichier est en version 1 (`VERSION_SCHEMA`, J:33). La table `trames` a six colonnes (`COLONNES_TRAMES`, J:35) :
  `id`, `flux`, `horodatage_us`, `can_id`, `etendu`, `donnees`.
- `controler` (J:696) refuse une version plus grande que celle connue (`ErreurJournal::Version`) et toute liste de
  colonnes différente (`ErreurJournal::Schema`). Il sert à l'ouverture en écriture et en lecture seule.
- `Journal::ouvrir` (J:301) migre v0 vers v1 dans une transaction, par `CREATE TABLE IF NOT EXISTS` (J:321). Un
  fichier déjà en v1 n'écrit rien (J:317). `Journal::ouvrir_lecture` (J:361) ne migre jamais.
- Seuls deux fichiers sont ouverts en écriture par une capture : le dernier fichier du flux (`reprendre`, J:1378) et
  le fichier du jour (`changer_de_jour`, J:1041). `fusionner_un` (J:2038) et `purger` (J:1904) n'appellent pas
  `Journal::ouvrir` ; `purger` n'ouvre aucune base.
- Trame FD ou distante : `ecrire_lot` rend `ErreurJournal::NonRepresentable` (J:375) ; la capture l'écarte et écrit
  un trou `non_representable` (`accueillir`, J:1542 ; prédicat J:24).
- Panne du bus : trou `relance` de nombre inconnu (`accueillir`, J:1563). Le démarrage suivant écrit un second trou
  `relance` (`demarrer`, J:1367). Les deux ne se distinguent pas (JRN-16, précision D-07b2).
- La capture ne lit ni `seq` ni `sens` de l'enveloppe (`recu_du_bus`, J:1504).
- `Cause::depuis_texte` (J:153 et suivantes) refuse un texte inconnu par `ErreurJournal::Schema`.
- Relecture : `lire_par` (J:410) reconstruit chaque ligne par `CanFrame::new`. Le rejeu (`lire_les_fichiers`,
  J:2151) compte les fichiers v0, lit les trous des autres, et range dans `fichiers_abimes` tout fichier qu'il ne
  peut pas ouvrir.
- Ordre de grandeur des fichiers : 10 à 163 Go par jour et par bus (QP-07). Une migration qui réécrit les lignes
  n'est pas envisageable.

## 2. Décision

### D1. Schéma v2 : quatre colonnes de plus dans `trames`

Options :
1. Colonnes ajoutées à `trames` (proposition indicative d'ADR-0002 §5).
2. Nouvelle table `trames_fd` à côté de `trames` : deux tables à lire dans l'ordre, l'`id` ne fait plus foi seul
   (contre JRN-26).
3. Enveloppe binaire dans `donnees` : une ligne v1 et une ligne v2 ne se distinguent plus par le schéma.

**Choix : option 1.** `PRAGMA user_version` = 2. Les tables `sessions` et `trous` et l'index `trames_flux` ne
changent pas.

```sql
CREATE TABLE trames (
    id INTEGER PRIMARY KEY,
    flux TEXT NOT NULL,
    horodatage_us INTEGER NOT NULL,
    can_id INTEGER NOT NULL,
    etendu INTEGER NOT NULL,
    donnees BLOB NOT NULL,              -- 0 à 64 octets ; vide pour une trame distante
    drapeaux INTEGER NOT NULL DEFAULT 0, -- bit 0 (1) FD, bit 1 (2) BRS, bit 2 (4) ESI, bit 3 (8) RTR
    dlc_rtr INTEGER,                    -- longueur demandée (0 à 8) d'une trame distante ; NULL sinon
    seq INTEGER,                        -- séquence de l'enveloppe (FAB-16) ; NULL si inconnue
    session INTEGER                     -- `sessions.id` de la capture qui a écrit la ligne ; NULL si inconnue
);
```

Règles :
- Une ligne écrite avant la migration vaut `drapeaux` = 0, les trois autres colonnes NULL : c'est exactement une
  trame classique sans séquence connue. Aucune ligne ancienne n'est réécrite.
- Longueur : celle de `donnees`. Pas de colonne de longueur pour une trame de données ; le code DLC se recalcule
  (`CanFrame::dlc`).
- Trame distante (ADR-0002 §2 : elle existe, classique seulement) : `drapeaux` = 8, `donnees` vide, `dlc_rtr` = la
  longueur demandée. Elle est donc enregistrée, plus refusée.
- `seq` : écrite par les captures du bus logiciel (`enregistrer_bus`, `module_enregistreur`). NULL pour
  `enregistrer` (flux `broadcast`, sans enveloppe) et pour `ecrire_lot`.
- `session` : la séquence repart à 1 à chaque démarrage du runtime ; ADR-0002 §3 pose que seule la paire
  (session, bus, séquence) est unique. Sans cette colonne, deux captures du même jour auraient des séquences égales
  dans le même fichier, sans moyen sûr de les séparer.
- Aucune contrainte `CHECK`, aucun index nouveau : SQLite parcourt toutes les lignes pour vérifier un `CHECK`
  ajouté. La validité se contrôle à la relecture (D5).
- Le schéma d'un fichier neuf et celui d'un fichier migré sont identiques, colonnes dans le même ordre.
- Bits 4 et suivants de `drapeaux` : réservés, écrits à 0.

Non retenu dans v2 (personne ne le demande ; une colonne de plus se ferait par la même migration additive) :
`sens` de l'enveloppe (reçue ou émise), `bus` (c'est déjà `flux`), code DLC classique de 9 à 15 (non constructible,
ADR-0002 point ouvert 2). Voir §6, point 3.

### D2. Migration : en place, additive, à l'ouverture en écriture

Options :
1. En place à l'ouverture en écriture : `ALTER TABLE trames ADD COLUMN`, quatre fois, et `user_version`, dans une
   transaction.
2. Lire l'ancien fichier et écrire un nouveau : double l'espace disque (jusqu'à 163 Go par jour), n'est pas atomique
   entre deux fichiers, demande de supprimer l'ancien (interdit sans accord) et croise la rétention.
3. Ne rien migrer, écrire en v1 dans les fichiers v1 jusqu'à minuit : deux formats d'écriture à entretenir, et les
   trames FD restent des trous jusqu'au lendemain.

**Choix : option 1.** C'est la règle de JRN-40, étendue d'un cran.

- **Qui migre.** `Journal::ouvrir` seulement. `Journal::ouvrir_lecture` ne migre jamais (JRN-38). Les fichiers des
  jours passés que personne ne rouvre en écriture restent en v0 ou v1 pour toujours ; ils se relisent tels quels (D5).
- **Atomique.** Une seule transaction d'écriture (`BEGIN IMMEDIATE`) pour tout : tables `sessions` et `trous` si
  elles manquent (v0), les quatre colonnes si elles manquent, `PRAGMA user_version = 2`. La version et les colonnes
  sont relues **dans** la transaction : si un autre processus a migré entre-temps, rien n'est refait. Échec, panique
  ou coupure avant le `COMMIT` : SQLite annule tout, le fichier reste à sa version d'origine, lisible, et la
  prochaine ouverture recommence.
- **Sans perte.** `ADD COLUMN` ne touche aucune ligne existante : le coût ne dépend pas de la taille du fichier.
  Interdits dans la migration : `DROP`, `DELETE`, `UPDATE`, `VACUUM`, reconstruction de table, renommage. Elle est
  additive : JRN-41 (copie de sauvegarde) ne s'applique pas.
- **Chemins.** v0 vers v2 et v1 vers v2, en un pas chacun. Un fichier v2 n'écrit rien à l'ouverture (règle de
  D07A1-02, gardée).
- **Contrôle d'ouverture (`controler`).** Version 0 ou 1 : les six colonnes d'origine. Version 2 : les dix colonnes.
  Toute autre association (version 1 avec dix colonnes, version 2 avec six, colonne en trop) :
  `ErreurJournal::Schema`, rien n'est écrit.
- **Version future (3 ou plus).** Refusée avant toute écriture, en écriture comme en lecture seule :
  `ErreurJournal::Version(n)`. Le fichier n'est pas touché, pas même son mode de journalisation. Effets : la capture
  dont le fichier du jour est futur rend `ErreurCapture::Ouverture` ; une reprise sur un dernier fichier futur est
  tracée et la capture continue dans le fichier du jour (J:1338-1344) ; le rejeu range le fichier dans
  `fichiers_abimes` et passe au suivant (JRN-36).
- **Pas de retour arrière.** Un binaire d'avant D-13 refuse un fichier v2 (`Version(2)`). Dès qu'un binaire v2 a
  ouvert le fichier du jour, l'ancien binaire ne peut plus y écrire ni le rejouer. Voir §6, point 2.

Essais exigés : fichiers v0 et v1 **fabriqués par du SQL littéral dans l'essai** (pas par le code livré, qui
n'écrit plus que du v2), avec trames, sessions et trous ; comparaison ligne à ligne avant et après ; migration
abandonnée avant le `COMMIT` ; deux ouvertures concurrentes ; version future. Liste complète dans le cahier.

### D3. Cause `non_representable` : plus jamais écrite, toujours lue

Avec D1, toute `CanFrame` constructible se range dans une ligne v2. Q-21 visait le journal v1 : elle n'a plus de cas.

Options : (1) retirer la variante `Cause::NonRepresentable` ; (2) la garder en lecture seule ; (3) la garder pour
les trames distantes seulement.

**Choix : option 2.**
- `Cause::NonRepresentable` et son texte `non_representable` restent : des fichiers v1 portent ces trous, et un
  fichier v1 migré les garde. Les retirer rendrait ces fichiers illisibles (`depuis_texte` refuse un texte inconnu).
- Plus aucun chemin ne l'écrit : le prédicat privé `non_representable` (J:24) et sa branche dans `accueillir`
  disparaissent. Une trame FD ou distante est écrite, comptée `commitee`, en strict comme en télémétrie.
- Trame distante (option 3 rejetée) : ADR-0002 §2 en fait une trame à part entière et §5 prévoyait `dlc_rtr`. La
  compter perdue alors qu'on sait la garder serait une perte volontaire.
- `ErreurJournal::NonRepresentable` : **retirée**. Elle n'a plus d'émetteur et n'est écrite dans aucun fichier.
  C'est une suppression d'API publique, dite ici (§3).

### D4. Cause `bus_en_panne` (Q-45)

Options : (1) garder `relance` pour la panne du bus ; (2) nouvelle cause `bus_en_panne`.

**Choix : option 2.**
- `Cause::BusEnPanne`, texte `bus_en_panne`. La capture l'écrit pour `FinAbonnement::Panne`, à la place de
  `relance`. Tout le reste d'ADR-0007 D5 tient : nombre NULL, une perte comptée, session `echouee`,
  `Err(ErreurCapture::Perte { cause: Cause::BusEnPanne, .. })` aux deux niveaux.
- `relance` garde son seul sens d'origine (JRN-16) : trou écrit au démarrage qui suit une session `echouee`. Après
  une panne, un fichier porte donc `bus_en_panne`, puis `relance` : les deux trous se distinguent enfin.
- Raison du moment : un texte de cause inconnu fait échouer la lecture des trous par un ancien binaire. Le
  changement de version protège : un ancien binaire refuse déjà tout fichier v2. Le nouveau texte n'apparaît que
  dans des fichiers v2, puisque l'écriture migre d'abord.
- **Trous v1 existants : ni réécrits ni réinterprétés.** Un trou `relance` d'avant D-13 reste ambigu (panne du bus,
  ou démarrage après un échec). La migration ne touche pas la table `trous`. La documentation de `Cause::Relance`
  le dit.
- Le classement du module ne change pas : `Perte` reste `Transitoire`, l'enregistreur est relancé.

### D5. Relecture et rejeu : v0, v1 et v2 par le même chemin

- `lire_par` lit la version et les lignes **dans une même transaction de lecture** (une migration concurrente ne
  peut pas changer le sens des lignes en cours de lecture). Version 0 ou 1 : les quatre colonnes nouvelles sont
  remplacées par leurs valeurs par défaut dans la requête (0, NULL, NULL, NULL). Un seul code de reconstruction.
- Reconstruction : `drapeaux` = 0 : `CanFrame::new` ; bit FD : `new_fd` avec BRS et ESI ; bit RTR : `new_remote`
  avec `dlc_rtr`. Ligne refusée par `ErreurJournal::Trame` (ligne abîmée, JRN-36) : bit inconnu, RTR avec FD, BRS ou
  ESI sans FD, RTR sans `dlc_rtr` ou avec des données, `dlc_rtr` hors RTR, `seq` négative, longueur refusée par le
  constructeur. Rien n'est corrigé en silence.
- `rejouer`, `rejouer_bus` et `module_rejeu` : signatures et bilan inchangés. Ils rejouent un dossier qui mêle des
  fichiers v0, v1 et v2, dans l'ordre de JRN-33. `fichiers_v0` compte toujours les seuls v0 ; un fichier v1 ou v2
  ne rend pas le bilan incomplet par sa version.
- Une trame FD rejouée sur un bus classique est refusée par la `Fabric` : comptée `non_emises`, comme aujourd'hui.
  Le rejeu réémet la trame avec ses drapeaux ; il n'émet ni la séquence ni la session d'origine (la `Fabric`
  attribue les siennes).
- Le rejeu reste en lecture seule : il ne migre rien (JRN-38).

### D6. Rétention (D-12b) : aucun effet

Vérifié dans le code : `purger` (J:1904) juge sur le nom, le genre du fichier et la présence d'un `-wal` ou d'un
`-shm` ; il n'ouvre aucune base et ne lit aucune version. La migration a lieu dans `Journal::ouvrir`, avant la
purge (ordre de `demarrer` : fusion des `-wal`, reprise, ouverture du jour, purge). Deux remarques, sans règle
nouvelle : la reprise peut migrer un fichier d'un jour passé juste avant que la purge le supprime (écriture
inutile, sans coût) ; `ADD COLUMN` ne crée pas de fichier annexe durable de plus que l'ouverture actuelle.
ADR-0005 D6quinquies n'est pas modifié.

## 3. Effets sur l'API publique de `crates/journal` (ADR-0005)

| Élément | Changement |
|---|---|
| Format | `user_version` 2 ; quatre colonnes dans `trames` (D1). ADR-0005 D6 (« le format ne change pas ») est remplacé par cet ADR |
| `Journal::ouvrir` | Migre v0 et v1 vers v2 ; signature inchangée |
| `Journal::ouvrir_lecture`, `version`, `sessions`, `trous_par`, `derniere_trame`, `derniere_session` | Signatures inchangées ; `version()` peut rendre 2 |
| `Journal::ecrire_lot` | Signature inchangée ; accepte les trames FD et distantes ; écrit `seq` et `session` à NULL ; ne rend plus `NonRepresentable` |
| `Enregistrement` | Deux champs de plus : `pub seq: Option<u64>`, `pub session: Option<i64>` (rupture pour qui construit le littéral ; aucun appelant hors du crate) |
| `ErreurJournal` | Variante `NonRepresentable` retirée (D3) ; `Version(n)` : le message cite la version 2 |
| `Cause` | Variante `BusEnPanne` ajoutée (D4) ; `NonRepresentable` gardée, jamais écrite (D3) ; rupture pour un `match` exhaustif hors du crate (aucun aujourd'hui) |
| `enregistrer`, `enregistrer_bus`, `module_enregistreur` | Signatures inchangées ; FD et distantes enregistrées ; panne du bus : `Cause::BusEnPanne` ; les captures du bus écrivent `seq`, toutes écrivent `session` |
| `rejouer`, `rejouer_bus`, `module_rejeu`, `BilanRejeu`, `ReglagesRejeu`, `ErreurRejeu` | Inchangés |
| `ReglagesCapture`, `BilanCapture`, `ErreurCapture`, `Compteurs`, `Session`, `Trou`, `Niveau`, `EtatSession` | Inchangés |

Aucune méthode publique nouvelle : la capture écrit `seq` et `session` par un chemin privé.

## 4. Alternatives rejetées

- Voir les options écartées de D1 à D4.
- Migrer tous les fichiers du dossier au démarrage : écrit dans des fichiers que personne ne modifie, allonge
  l'ouverture (bornée par `ATTENTE_BASE` par fichier) et ne sert à rien, puisque la relecture sait lire v0 et v1.
- Colonne `drapeaux` nullable : deux valeurs (NULL et 0) pour « trame classique ».
- Longueur RTR dans `donnees` (octets à zéro) ou dans les bits hauts de `drapeaux` : des octets faux dans la
  colonne des données, ou un codage à deux sens pour une colonne.
- Champ `fichiers_futurs` dans `BilanRejeu` : un champ public de plus pour un cas que `fichiers_abimes` signale déjà.
- Réécrire les trous `relance` des fichiers v1 en `bus_en_panne` : l'information manque (les deux cas ont le même
  texte et le même nombre NULL).

## 5. Conséquences

- Les trames FD et distantes sont enregistrées et rejouées. La ligne « non représentable » du tableau de
  `JOURNAL_STORAGE_SPEC.md` §3 devient historique ; FAB-26 est levée ; Q-17 est close ; Q-21 ne vaut plus que pour
  les trous déjà écrits.
- Chaque ligne grossit de quelques octets (quatre colonnes), et une trame FD de jusqu'à 56 octets de données en
  plus. Les débits d'écriture validés (QP-06 : 39 318 et 44 386 trames par seconde) et le volume par jour (QP-07)
  ont été mesurés en v1 avec des trames classiques : **à remesurer** après D-13 (campagne à part, hors du paquet).
  Aucune valeur n'est promise ici (OWN-08).
- Un dossier peut mêler v0, v1 et v2 durablement. C'est voulu : la lecture les accepte tous.
- Limite : la séquence d'une trame n'est comparable qu'entre lignes de même `flux` et de même `session`. Un saut de
  séquence n'est pas une perte (filtres, écho, FAB-16) : seuls les trous disent les pertes.
- Limite : un fichier du jour d'une version future bloque la capture de ce flux (`Ouverture`, classée `Ressource`,
  donc relances puis quarantaine). C'est le comportement actuel ; il devient atteignable après un retour à un
  ancien binaire (§6, point 2).
- Documents à mettre à jour par le paquet ou le coordinateur : `JOURNAL_STORAGE_SPEC.md` (§3, §4, JRN-16, JRN-39,
  JRN-40), `CAN_FABRIC_SPEC.md` (FAB-26), ADR-0002 (§5, §7 : renvoi), ADR-0005 (D6 et §5 : renvoi),
  `SDK_REQUIREMENTS.md` (Q-17, Q-21, Q-45), `readmeIA.md` §5, `AGENTS.md` §5 (compte de tests).

## 6. Points qui demandent le propriétaire

1. **Cause `bus_en_panne` (D4).** Q-45 a laissé ce choix ouvert. Recommandation : oui, nouvelle cause ; les trous
   `relance` déjà écrits restent tels quels.
2. **Pas de retour arrière (D2).** Après D-13, un ancien binaire ne lit plus les fichiers écrits ou rouverts en
   écriture. Recommandation : accepter. Aucune copie de sauvegarde n'est faite par le code ; qui veut pouvoir
   revenir copie `donnees/` avant le premier lancement.
3. **Sens de la trame (reçue ou émise) non enregistré (D1).** Personne ne l'a demandé ; un bit de `drapeaux` y
   suffirait. Recommandation : ne pas l'ajouter maintenant. Si le propriétaire le veut, le dire avant D-13a : après,
   ce serait une version 3.

**Réponses du propriétaire (22/12/2026)** : 1. nouvelle cause `bus_en_panne` ; 2. pas de retour arrière, accepté ;
3. sens de la trame non enregistré.

Le reste (noms des colonnes, codage des drapeaux, retrait de `ErreurJournal::NonRepresentable`, champs de
`Enregistrement`) est du ressort de la relecture de niveau 2.

## 7. Points ouverts

- Mesures du journal en v2 (débit, volume par jour, trames FD de 64 octets) : campagne à lancer après D-13.
- Classement d'un fichier de version future pour le module (`Ressource` relançable aujourd'hui) : inchangé, à revoir
  si le cas se présente.
- Marqueur de trou dans le flux rejoué (JRN-35) et horodatage d'un backend physique (ADR-0002 point ouvert 1) :
  inchangés, hors de cet ADR.
