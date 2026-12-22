# ADR-0002 : trame CAN FD, enveloppe de trame et compatibilité

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-18, Q-21, Q-24)
- Date : 21/12/2026
- Niveau d'audit : 2 (API publique)
- Références plan (`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`) : §2.4 (« CAN FD support designed into the data model and API from the beginning », « Timestamping policy, ordering guarantees, and clock-source documentation »)
- Décisions du propriétaire (`docs/SDK_REQUIREMENTS.md`) : Q-17 (colonnes FD du journal : plus tard), Q-18 (un seul type `CanFrame`, 64 octets, `Copy`), Q-21 (trame FD ou RTR devant l'enregistreur v1 : refus compté, trou `non_representable`), OWN-01, OWN-05
- Ajout à l'implémentation (D-01, relu par Fable) : `IdBus::new(u16)` et `IdBus::numero()`, nécessaires car le champ est privé et le registre vit dans un autre crate ; `IdBus` dérive aussi `Hash`. Tailles mesurées sur la machine de référence : `CanFrame` 76 octets, `TrameBus` 96 octets.
- Backlog (`docs/PROJECT_STATUS.md`) : B-09 (cet ADR) ; liés : B-10 (Fabric), B-08 (contrats de module)
- Cahiers liés : `docs/JOURNAL_STORAGE_SPEC.md` (JRN-09, JRN-27, JRN-35, JRN-39, JRN-40), `docs/CAN_FABRIC_SPEC.md`

Les blocs Rust ci-dessous sont des signatures cibles : rien n'est codé aujourd'hui. Cet ADR fixe le
modèle de trame (classique, FD, distante), l'enveloppe, et la migration de `CanFrame` et du journal sans
casser l'existant. Arbitrage, débit binaire, files et abonnements sont hors périmètre (Fabric).

## 1. Contexte (faits du code)

Tous les numéros sont de la forme fichier:ligne, vérifiés le 21/12/2026. `C` = `crates/core/src/lib.rs`,
`J` = `crates/journal/src/lib.rs`.

- `CanFrame` est une structure à champs privés : `id: u32`, `extended: bool`, `len: u8`, `data: [u8; 8]`
  (C:32-38). Elle est `Copy` et sans allocation (C:30-32).
- `CanFrame::new(id, extended, data)` valide l'ID (11 bits standard, 29 bits étendu, C:43-46) et refuse
  plus de 8 octets avec le message « plus de 8 octets (CAN classique) » (C:47-49). Les octets au-delà de
  `len` sont à zéro (C:50-51), ce qui garde `PartialEq` et `Eq` dérivés exacts (C:32).
- Accesseurs publics : `id`, `is_extended`, `data` (C:60-68). Aucun accesseur de drapeau : il n'existe
  ni FD, ni BRS, ni ESI, ni RTR dans le code.
- Tests de la trame : `rejette_id_et_longueur_invalides` et `trame_renvoie_les_octets_donnes`
  (C:146-161). Le dépôt compte 36 tests (6 dans `core`, 24 dans `journal`, 6 dans `app`).
- Une trame circule seule : `canal::<CanFrame>` (C:75-78). Elle ne porte ni numéro de séquence, ni nom de
  bus, ni heure, ni sens (reçue ou émise).
- Table `trames` du journal (J:126-134) : `id`, `flux`, `horodatage_us`, `can_id`, `etendu`, `donnees`.
  Aucune colonne de drapeau, de séquence ou de longueur de trame distante.
- Écriture : `ecrire_lot` prend des `(i64, CanFrame)` (J:148) et écrit `id`, `is_extended`, `data`
  (J:151-162). Relecture : `CanFrame::new(id, etendu, &donnees)` (J:193), donc toute ligne dont les
  données dépassent 8 octets est refusée à la relecture (`ErreurJournal::Trame`).
- L'enregistrement associe flux, heure et trame (`Enregistrement`, J:59-66).
- L'horodatage est pris à la sortie du flux : `maintenant_us()` (J:96-101, lit `SystemTime` à chaque
  appel) est appelé au dépilement (J:350). C'est l'heure de dépilement, pas de réception (JRN-27 : écart
  de fond, report à l'enveloppe de trame). Un abonné en perte (`Lagged`) est compté puis sauté
  (C:94, J:346-348), sans marqueur de trou dans le flux (JRN-35 : report à l'enveloppe).
- Le nom d'un flux, côté journal, suit la règle de `Dossier::fichier` : non vide, lettres ASCII, chiffres,
  `-` et `_` (J:84-93).

## 2. Décision : la trame

`CanFrame` devient un type unique, `Copy`, sans allocation, qui représente les trois sortes de trames de
données ou de requête du bus : classique, FD et distante (Q-18). Les champs restent privés.

```rust
// fluxrust-core. `CanFrame` reste `Copy`, sans allocation.
pub struct CanFrame { /* id: u32, extended, fd, brs, esi, rtr: bool, len: u8, data: [u8; 64] */ }
impl CanFrame {
    pub fn new(id: u32, extended: bool, data: &[u8]) -> Result<Self, DriverError>;      // inchangé : classique, ≤ 8 octets
    pub fn new_fd(id: u32, extended: bool, data: &[u8], brs: bool, esi: bool) -> Result<Self, DriverError>;
    pub fn new_remote(id: u32, extended: bool, dlc: u8) -> Result<Self, DriverError>;   // RTR, classique seulement
    pub fn id(&self) -> u32;  pub fn is_extended(&self) -> bool;  pub fn data(&self) -> &[u8];  // inchangés
    pub fn is_fd(&self) -> bool;  pub fn brs(&self) -> bool;  pub fn esi(&self) -> bool;
    pub fn is_remote(&self) -> bool;  pub fn dlc(&self) -> u8;
}
```

Règles :

- Longueurs FD valides : 0 à 8, 12, 16, 20, 24, 32, 48, 64. Toute autre longueur est refusée (par
  exemple 9, 13 ou 65) ; il n'y a pas de bourrage implicite : l'appelant fournit exactement la longueur
  voulue.
- Les plages d'ID sont celles de `new` (C:43-46) pour les trois constructeurs ; les erreurs sont des
  `DriverError::Invalid`.
- `new` garde sa signature et son sens : classique, 8 octets au plus, `fd`, `brs`, `esi`, `rtr` à `false`.
- `new_fd` crée une trame FD ; `brs` et `esi` sont portés tels que donnés (valides de 0 à 8 octets aussi).
  `brs` ou `esi` vrais sans `fd` ne sont pas constructibles.
- `new_remote` crée une trame distante (RTR) classique : `dlc` de 0 à 8, `data()` est vide et `dlc()`
  renvoie la longueur demandée. Un RTR en CAN FD n'existe pas : `rtr` et `fd` ne sont jamais vrais
  ensemble.
- Pour une trame de données, `dlc()` est le code de la longueur selon le tableau ci-dessous.
- BRS (changement de débit) et ESI (indicateur d'état d'erreur de l'émetteur) sont des drapeaux portés
  et conservés. Ils n'ont aucun effet de débit simulé : le bus virtuel ne modélise pas le débit binaire.
- Les octets de `data` au-delà de `len` restent à zéro (C:50-51) : `PartialEq` et `Eq` restent exacts.

Tableau DLC et longueur (le code DLC est celui du champ de contrôle du bus) :

| DLC | Longueur classique (octets) | Longueur FD (octets) |
|---|---|---|
| 0 | 0 | 0 |
| 1 | 1 | 1 |
| 2 | 2 | 2 |
| 3 | 3 | 3 |
| 4 | 4 | 4 |
| 5 | 5 | 5 |
| 6 | 6 | 6 |
| 7 | 7 | 7 |
| 8 | 8 | 8 |
| 9 | non représenté (voir §7) | 12 |
| 10 | non représenté | 16 |
| 11 | non représenté | 20 |
| 12 | non représenté | 24 |
| 13 | non représenté | 32 |
| 14 | non représenté | 48 |
| 15 | non représenté | 64 |

Trame d'erreur : ce n'est pas une `CanFrame` mais un événement d'état du bus, traité par la Fabric
(`EtatBus`, `CAN_FABRIC_SPEC.md`).

Bus classique : une trame FD envoyée sur un bus configuré « classique » est refusée par la Fabric, avec
une erreur « trame invalide pour ce bus ». Le détail est dans `CAN_FABRIC_SPEC.md`. Le contrat de
`CanDriver` (C:135-140) n'est pas modifié : `send` reçoit une `CanFrame` et peut renvoyer
`DriverError::Invalid` (C:12-13).

## 3. Décision : l'enveloppe

Une trame livrée par la Fabric est accompagnée d'une enveloppe. `CanFrame` reste la trame seule, sans
contexte ; l'enveloppe est un autre type, `Copy` lui aussi.

```rust
pub struct IdBus(u16);            // numéro donné par le registre, stable pendant la vie du processus
pub enum Sens { Recue, Emise }
pub struct TrameBus {             // enveloppe, `Copy`
    pub bus: IdBus,
    pub seq: u64,                 // par bus, croissante, attribuée à la source par la Fabric
    pub horodatage_us: i64,       // µs Unix, pris à la source, jamais décroissant sur un bus
    pub sens: Sens,
    pub trame: CanFrame,
}
```

Règles :

- `IdBus` est un numéro compact donné par le registre de la Fabric. Il n'est pas stable d'un démarrage à
  l'autre ; seul le nom l'est.
- `NomBus` : chaîne `[A-Za-z0-9_-]+`, même règle que `Dossier::fichier` (J:84-93). C'est le nom des
  capacités (`can.lire:<bus>`) et de la colonne `flux` du journal (J:128). Avec cette règle, le nom d'un
  bus sert sans transformation de nom de flux et de fichier.
- Séquence : par bus, croissante, attribuée par la Fabric au moment où la trame entre dans le bus. Elle
  repart à 1 à chaque démarrage du runtime. Une séquence n'identifie donc une trame qu'avec la session de
  capture du journal : la paire (session, bus, séquence) est unique, la séquence seule ne l'est pas.
- Sens : `Recue` pour une trame venue du bus, `Emise` pour une trame envoyée par un module. Un abonné
  décide s'il voit ses propres émissions (Fabric).
- Horloge : au démarrage, le runtime relève une fois l'heure murale ; ensuite `horodatage_us` est cette
  heure plus le temps écoulé de `tokio::time::Instant`. L'horodatage ne recule jamais, même si l'heure
  murale est corrigée pendant l'exécution. Il est pilotable en test (horloge tokio en pause).
- « Source » : pour le bus virtuel, l'instant où la Fabric prend la trame en charge, pas celui où un
  abonné la lit. L'heure d'un futur backend physique n'est pas modélisée (§7).
- L'enveloppe résout JRN-27 : l'horodatage vient de la source et non plus du dépilement (J:350). Elle
  prépare JRN-35 : un trou n'est plus silencieux, la Fabric le signale par `Livraison::Perte(n)` dans le
  flux (`CAN_FABRIC_SPEC.md`), et l'enregistreur peut en faire un trou précis.
- Le journal v1 stocke un seul horodatage par trame (J:129) : l'enregistreur y écrit `horodatage_us`
  de l'enveloppe, sans changement de schéma.

## 4. Migration de `CanFrame`

`new`, `id`, `is_extended` et `data` gardent leur signature et leur sens. Les champs privés changent
(`data: [u8; 64]`, drapeaux ajoutés) ; aucun appelant ne les voit. Les 36 tests existants doivent passer
sans retouche.

Appelants à contrôler (aucun ne lit un champ) :

- `journal` : J:4 (import) ; J:59-66, J:148, J:249, J:284, J:300, J:405, J:473-478 (le type dans des
  signatures) ; J:193 (`CanFrame::new(id, etendu, &donnees)` : une ligne v1 se relit comme trame
  classique) ; tests J:503, J:573, J:863, J:912, J:918, J:946, J:961 (`CanFrame::new(...)`).
- `core` : tests C:146-161 (`new`, `data`).
- `README.md` : README:247 (import) et README:266 (`CanFrame::new(0x123, false, &[self.n])`).
- `crates/app` : aucune occurrence de `CanFrame` dans `crates/app/src/main.rs`.

Tous compilent inchangés : mêmes signatures, mêmes types. Autres effets :

- La sortie de `Debug` (C:32) change ; aucun test actuel ne la compare (à recontrôler en phase D).
- La taille de la structure augmente. Elle n'est pas chiffrée ici : à mesurer en phase D (Q-18). Aucune
  valeur de performance n'est promise.
- `CanDriver` (C:135-140) n'est pas touché.
- Les nouveaux types vont dans `fluxrust-core` (emplacement exact : ADR-0003). `canal` et
  `signaler_pertes` ne sont pas modifiés.
- Contrat public modifié (AGENTS.md §9) : ajouts seulement ; aucune signature existante ne change.

## 5. Compatibilité du journal (Q-17 = plus tard)

Renvoi (22/12/2026) : la migration v2 annoncée ici est faite. Voir l'[ADR-0008](ADR-0008-journal-v2-can-fd.md) (colonnes `drapeaux`, `dlc_rtr`, `seq`, `session` ; paquet D-13). Le texte de cette section décrit le format v1.

Le format v1 du journal, accepté le 21/12/2026 (tables `sessions` et `trous`, `user_version` : JRN-39 et
JRN-40), n'est pas modifié par cet ADR. Q-17 le confirme : pas de colonnes FD maintenant.

- Une ligne v1 ou v0 se relit comme une trame classique (J:193) : `fd`, `brs`, `esi`, `rtr` à `false`,
  longueur de 0 à 8.
- Les colonnes FD et séquence relèvent d'une migration ultérieure v2, par ADR, quand le CAN FD sera codé.
  Proposition indicative, non engageante : `drapeaux` (FD, BRS, ESI, RTR), `seq`, `dlc_rtr` (longueur
  demandée d'une trame distante). Noms et codage restent à fixer.
- v1 ne conserve pas la séquence : les pertes passent par les trous (`Livraison::Perte(n)`, JRN-35).
- v1 ne sait représenter ni une trame FD de plus de 8 octets, ni les drapeaux FD, BRS, ESI, ni une trame
  distante. Le sort d'une telle trame est fixé par Q-21 (§7).

## 6. Alternatives rejetées

- Un type par famille (enum classique / FD, ou deux structures) : chaque module, chaque trait et chaque
  signature devrait accepter les deux ; `canal::<CanFrame>` et les appelants du §4 changeraient. Q-18
  retient un seul type.
- Données sur le tas (`Vec<u8>`, `Bytes`) : fait perdre `Copy` et ajoute une allocation par trame ; la
  copie bon marché entre abonnés est une propriété que le dépôt documente (C:30-32, README:128).
- Taille générique (`CanFrame<const N: usize>`) : propage un paramètre dans tous les traits et signatures.
- Horodatage mural relu à chaque trame (comportement actuel, J:96-101) : l'heure murale peut reculer
  et n'est pas pilotable en test.
- Séquence globale au processus : compteur partagé qui lie les bus entre eux, contre un travailleur par
  bus (ADR-0001 D1). L'ordre n'étant garanti que par bus, une séquence par bus suffit.

## 7. Conséquences et points ouverts

Conséquences :

- Le type unique garde l'API actuelle. En échange, chaque trame, même classique, occupe la taille d'une
  trame de 64 octets. Le coût de copie est à mesurer en phase D (Q-18) ; aucune valeur ici.
- Un code DLC de 9 à 15 reçu sur un bus classique (qui signifie 8 octets) n'a pas de valeur propre : il se
  normalise en 8 octets, et le code d'origine est perdu. Choix à confirmer à l'implémentation.
- **Trame FD ou RTR devant un enregistreur v1 (Q-21, décidé le 21/12/2026).** La trame n'est pas écrite. Elle est comptée et inscrite comme un trou de cause `non_representable` (`JOURNAL_STORAGE_SPEC.md` §3 et §4). En strict, la première fait échouer la capture ; en télémétrie, la capture continue. Aucune ligne fausse n'est écrite. Alternative rejetée : enregistrement tronqué sans drapeaux (lignes fausses, format v1 à rouvrir). Renvoi (22/12/2026) : depuis le format v2, ces trames sont enregistrées et ce trou n'est plus écrit ; il reste lu dans les fichiers v1 ([ADR-0008](ADR-0008-journal-v2-can-fd.md) D1, D3).

Points ouverts :

1. Horodatage fourni par un backend physique (matériel, hors programme, OWN-05) : l'enveloppe suppose
   que la Fabric date à la source. Si un backend fournit sa propre heure, il faudra décider de
   la précédence et de la conversion vers l'horloge du runtime, par ADR.
2. Valeur du code DLC classique de 9 à 15 (voir Conséquences) : normalisation à confirmer.
3. Édition de la norme CAN qui définit DLC, BRS et ESI : à fixer à l'implémentation.

Hors périmètre : arbitrage, débit binaire, files, abonnements, politiques de perte (Fabric) ; format
v2 du journal.
