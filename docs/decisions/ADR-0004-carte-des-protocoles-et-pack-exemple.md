# ADR-0004 : carte des protocoles et pack d'exemple

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-16, Q-24)
- Date : 21/12/2026
- Niveau d'audit : 2
- Références plan (`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`) : §2.4.1, §2.7, §8.3 (n° 27, 28, 29), §16.4 (points 3, 4, 8), §16.4.1, §16.5
- Décisions du propriétaire (`docs/SDK_REQUIREMENTS.md`) : Q-14, Q-16, Q-12, Q-13, OWN-03, OWN-04, OWN-05, C-03
- Backlog (`docs/PROJECT_STATUS.md`) : B-11 (cet ADR)
- Documents liés : ADR-0001 (D5 : droits), ADR-0002 (trame), ADR-0003 (crates et manifeste), `docs/MODULE_CONTRACTS.md` (manifeste, lien de messages), `docs/CAN_FABRIC_SPEC.md`

Cet ADR ne contient aucun code et n'implémente aucun protocole. Il fait deux choses : il classe les sept
familles de protocoles du propriétaire par couche et par dépendance, et il fixe le périmètre fermé du
protocole d'exemple qui prouvera qu'on ajoute un protocole sans toucher au cœur. Les structures citées
(`Manifeste`, `PointAcces`, `CanFrame`) sont celles des ADR et documents liés ; aucune n'est redéfinie ici.

## 1. Contexte

### 1.1 Décisions du propriétaire

- Q-14 : preuve seule. Un protocole d'exemple minimal et la carte des 7 familles en ADR. Aucun protocole
  réel n'est codé dans ce programme.
- OWN-03 : ISO-TP, UDS, OBD-II, KWP2000, DoIP, CANopen et J1939 sont des extensions composables, pas toutes à livrer.
- OWN-04 : ajouter un protocole = un crate, un manifeste, des dépendances, des tests, sans toucher au
  runtime, au cœur ni au CAN.
- OWN-05 : aucune interface physique ni adaptateur fournisseur ; CAN et transports virtuels seulement.
- C-03 : aucun port. Aucun protocole réel n'est codé, donc aucun port n'est ouvert ; tout port futur
  demande l'accord du propriétaire.
- Q-16 : le protocole d'exemple est fictif, en deux couches et deux crates : liaison (découpage en trames
  CAN) et application (requête et réponse).
- Q-12 : les packs sont intégrés au workspace, déclarés par manifeste ; ni signature ni chargement externe.
- Q-13 : parmi les livrables du SDK figurent un crate modèle de pack, un harnais de test virtuel avec
  conformité et un guide court. Le modèle (`packs/modele`) sert de point de départ au §6.

### 1.2 État du dépôt

- Le workspace compte trois crates : `crates/core`, `crates/app`, `crates/journal` (`Cargo.toml:3`).
- Le dossier `packs/` n'existe pas. Aucun pack, aucun manifeste, aucun registre n'existe.
- `CanFrame` est limitée au CAN classique : données de 8 octets au plus
  (`crates/core/src/lib.rs:32-69`, contrôle de longueur en `crates/core/src/lib.rs:47`). Le CAN FD vient d'ADR-0002 ; il n'est pas codé.
- Le contrat de backend `CanDriver` (`crates/core/src/lib.rs:135-140`) ne voit que des trames ; il ne
  connaît aucun protocole.
- Aucun contrat de flux d'octets ni d'accès IP n'existe. Le lien de messages bornés (`PointAcces`) est défini
  dans `docs/MODULE_CONTRACTS.md`, pas encore codé.

### 1.3 Ce que le plan impose à la carte

Le plan (§16.4.1) exige, avant toute parallélisation de moteurs de protocole, une carte des couches et une
matrice de dépendances des sept familles. Il précise que l'acceptation porte sur la justesse et la simplicité
des contrats d'extension, pas sur l'implémentation des sept protocoles (§16.4.1, dernier paragraphe).

## 2. Décision : quatre rôles

Chaque pack tient exactement un de ces rôles. Les rôles décrivent ce qu'un pack consomme et fournit ; ils ne
sont pas des types du runtime.

| Rôle | Consomme | Fournit | Exemples du plan |
|---|---|---|---|
| Pile CAN directe | `can.lire:<bus>`, `can.emettre:<bus>` | ses propres services, sans lien imposé | CANopen, J1939 |
| Pack de transport | `can.lire`/`can.emettre`, ou un accès générique | un lien de messages (`PointAcces`) | ISO-TP, DoIP |
| Pack d'application | un lien (`flux.abonner`/`flux.publier` sur ce lien) | des requêtes et réponses typées | UDS, KWP2000, OBD-II |
| Données de domaine | sans objet | sans objet | hors programme |

Règles :

- Le runtime et la Fabric ne connaissent aucun message de protocole (plan §2.4.1, couches « Core runtime
  services » et « CAN service »).
- Un pack d'application ne touche jamais un bus, un socket ni un descripteur : il reçoit un lien. Il ne peut
  donc pas distinguer le transport qui le porte.
- Les données de domaine (définitions de véhicule ou d'ECU, modèles de données industriels) sont hors
  programme (plan §2.4.1, dernière couche). Aucune base de véhicules n'est construite.
- Un pack n'ouvre ni n'embarque de pilote d'interface physique (OWN-05).

## 3. Carte des sept familles

Les capacités sont les huit d'ADR-0001 D5 ; aucune nouvelle n'est créée. Les éditions de norme citées sont
uniquement celles du plan §16.5 ; pour toute autre famille ou tout autre point : édition à fixer à l'implémentation.

| Famille | Couche | Consomme (D5) | Fournit | Dépendances de crate |
|---|---|---|---|---|
| ISO-TP (DoCAN ; ISO 15765-2:2024, §16.5) | transport | `can.lire:<bus>`, `can.emettre:<bus>` | un lien de messages | aucune |
| UDS (services de session ; ISO 14229-2:2021, §16.5) | application | `flux.abonner:<lien>`, `flux.publier:<lien>` sur un lien quelconque | requêtes et réponses typées | aucune vers un transport |
| OBD-II (communications CAN d'émissions : ISO 15765-4:2021 ; OBDonUDS : SAE J1979-2, §16.5) | application (profil) | un lien, comme UDS | requêtes et réponses du profil | UDS, optionnelle (profil OBDonUDS) |
| KWP2000 | application | un lien, avec ses propres liaisons | requêtes et réponses KWP2000 | aucune |
| DoIP (ISO 13400-2:2025, §16.5) | transport | un accès IP générique, non défini ici | un lien de messages | aucune |
| CANopen | pile CAN | `can.lire:<bus>`, `can.emettre:<bus>` | ses services | aucune |
| J1939 | pile CAN | `can.lire:<bus>`, `can.emettre:<bus>` | ses services | aucune |

Commentaires par famille :

- **ISO-TP** : premier fournisseur de lien au-dessus du CAN. Il consomme `can.*` directement.
- **UDS** : une seule logique d'application, écrite contre `PointAcces`. Le même pack s'assemble sur un lien
  ISO-TP ou sur un lien DoIP, sans duplication (plan §16.4.1, troisième point). Le choix du transport se fait
  dans l'assemblage de `app`, pas dans le pack.
- **OBD-II** : profil séparé, avec sa sémantique propre. Il réutilise UDS là où le profil le permet (OBDonUDS),
  sans copier la logique d'UDS ; le sous-ensemble exact est à fixer à l'implémentation.
- **KWP2000** : pack séparé avec ses propres liaisons ; il n'est pas un mode d'UDS (plan §2.4.1). La ligne K est
  une interface physique : hors programme (OWN-05). Les liaisons admissibles sont à fixer à l'implémentation.
- **DoIP** : fournit un lien. Il consomme un accès IP générique que cet ADR ne définit pas. Ce contrat
  demandera un flux d'octets, que le lien de messages bornés ne couvre pas, et aucune capacité D5 ne le
  couvre. Pour un vrai réseau, il faudra aussi l'accord du propriétaire sur un port (C-03). D'ici là : accès
  virtuel seulement, et aucun type réseau dans le cœur (plan §16.4.1, cinquième point).
- **CANopen** et **J1939** : piles indépendantes sur `can.*`. Elles ne passent ni par le lien ni par les
  abstractions de session d'UDS (plan §16.4.1, sixième point).

## 4. Matrice de dépendances

### 4.1 Dépendances de crate

Ligne = pack qui dépend ; colonne = pack dont il dépend. O = obligatoire, o = optionnelle, un tiret = aucune.

| De \ Vers | ISO-TP | UDS | OBD-II | KWP2000 | DoIP | CANopen | J1939 |
|---|---|---|---|---|---|---|---|
| ISO-TP | | - | - | - | - | - | - |
| UDS | - | | - | - | - | - | - |
| OBD-II | - | o | | - | - | - | - |
| KWP2000 | - | - | - | | - | - | - |
| DoIP | - | - | - | - | | - | - |
| CANopen | - | - | - | - | - | | - |
| J1939 | - | - | - | - | - | - | |

Une seule case est non vide : OBD-II vers UDS, optionnelle (réutilisation OBDonUDS). Aucune case n'est
obligatoire. Aucun protocole n'en tire un autre sans que l'application le demande.

### 4.2 Liens consommables à l'assemblage

Les packs d'application n'ont aucune dépendance de crate vers un transport : la liaison se fait dans `app`,
par le lien. Ce tableau dit quel lien chaque pack d'application peut recevoir. L = lien admis, - = non
prévu. Les cases marquées « à fixer » dépendent d'une édition ou d'un profil non cités au §16.5.

| Consomme \ Lien de | ISO-TP | DoIP | Lien virtuel (essai) | Autre |
|---|---|---|---|---|
| UDS | L | L | L | - |
| OBD-II | L | à fixer | L | - |
| KWP2000 | à fixer | à fixer | L | liaisons propres, à fixer |

### 4.3 Règles

- Un crate par pack. L'application choisit ses dépendances dans son `Cargo.toml` ; ajouter UDS ne tire pas
  ISO-TP, et inversement.
- Une dépendance optionnelle correspond à une fonction activée explicitement ; elle n'entre pas dans une
  application qui ne l'active pas (scénario 28, plan §8.3).
- Les dépendances de manifeste sont validées au démarrage (`ErreurRegistre`, `MODULE_CONTRACTS.md` MOD-09, MOD-10) ; les
  dépendances de crate le sont par cargo. Cycle, version incompatible et dépendance absente sont refusés de façon
  déterministe.
- Aucune cellule n'est « à définir plus tard » dans le tableau 4.1 : les cellules vides sont des « aucune » décidées.

## 5. Manifeste d'un pack

Le plan (§2.4.1) liste les champs qu'un pack déclare. Cet ADR ne modifie pas le `Manifeste` d'ADR-0003 :
il dit ce qu'il porte et ce qui reste de la documentation.

| Champ du plan | Porté par | Sinon |
|---|---|---|
| Identifiant stable | `Manifeste.id` | |
| Version sémantique | `Manifeste.version` | |
| Mainteneur et licence | | métadonnées du `Cargo.toml` du pack |
| Famille de protocole, couche | | documentation du pack (rôle du §2) |
| Éditions et profils pris en charge, sous-ensemble implémenté | | documentation du pack : édition de norme, sous-ensemble |
| Packs et services requis, dépendances optionnelles | `Manifeste.dependances` (`Dependance { id, version_min, optionnelle }`) | |
| Modes d'adressage et de trame, contraintes de taille de message | | documentation ; la taille d'un lien est lue à l'exécution par `taille_max` |
| Capacités requises (lecture, émission) | `Manifeste.besoins` | |
| Opérations qui changent l'état, opérations privilégiées | | aucune capacité D5 « change l'état » ; `privilegie.*` n'est accordée à aucun pack dans ce programme (ADR-0001 D5) |
| Compatibilité de l'API du runtime | `Manifeste.api` | |
| Compatibilité des schémas de données | | documentation du pack |
| Profil de ressources, limites de sessions | `Manifeste.budgets` | valeurs à mesurer (Q-06/Q-07) |
| Délais, reprises, annulation, comportement en surcharge | `Manifeste.delai_arret`, `Manifeste.battement_max` en partie | politique de reprises et de surcharge : documentation ; surcharge = refus explicite (ADR-0001 D7) |
| Liens offerts | `Manifeste.fournit` | |
| Identité et version de la suite de conformité, limites connues | | documentation du pack et rapport de conformité |
| Signature ou intégrité | | sans objet : modules intégrés au workspace (Q-12) |

Rien n'est ajouté au `Manifeste`. Si un champ descriptif (famille, couche, édition) devenait utile à la
validation, ce serait un changement de contrat à traiter par un ADR (`AGENTS.md` §9). Point ouvert au §9.

## 6. Chemin du développeur

Les sept étapes du plan (§2.4.1) écrites pour ce dépôt. Elles décrivent l'état visé en phase D ; rien n'est codé.

1. **Partir du modèle.** Copier `packs/modele`, qui dépend seulement des crates `fluxrust-core` et
   `fluxrust-runtime` (ADR-0003), et du lien de messages si le rôle l'exige.
2. **Un crate par couche réutilisable.** Le pack vit dans `packs/<nom>` ; s'il a une couche transport et une
   couche application réutilisables séparément, il a deux crates (cas de l'exemple, §7).
3. **Déclarer le manifeste.** Une valeur Rust statique dans le crate (Q-15) : identifiant, version, version
   d'API, besoins (un par rôle), dépendances, liens fournis, budgets. L'enregistrement dans `app` ajoute une
   inscription (manifeste, point d'entrée, liaisons des rôles) ; il ne modifie ni le runtime ni le cœur ni la Fabric.
4. **Lier les rôles dans `app`.** Chaque rôle déclaré est lié à une ressource réelle (`can.lire:moteur`,
   un lien). Le runtime refuse tout besoin non lié et toute liaison non déclarée.
5. **Essais de conformité par le harnais.** Bus et liens virtuels déterministes : messages valides et invalides,
   entrée mal formée, échéance, annulation, surcharge, ordre, compatibilité, confinement des pannes.
6. **Essais de droits.** Preuve qu'un accès non déclaré (bus, lien, stockage) est refusé et compté.
7. **Documenter.** Sous-ensemble, édition de norme, dépendances, essais, limites. Un passage en virtuel ne
   prouve rien sur un ECU ou un appareil réel (plan §2.4.1, étape 7).

Critère d'acceptation du plan : ajouter un pack sans modifier `fluxrust-core`, l'orchestration du runtime ni un
service CAN sans rapport.

## 7. Protocole d'exemple

### 7.1 Nom et nature

Le protocole d'exemple s'appelle **Pico**. Il est fictif et sans rapport avec une norme ou un protocole
existant ; il n'est pas une version réduite de l'un des sept. Il n'a aucun usage hors des essais du SDK. Deux
crates : `packs/pico-liaison` (écrit en D-08b) et `packs/pico-requete` (écrit en D-08c).

### 7.2 Couche liaison (`pico-liaison`)

Rôle : pack de transport. Il consomme `can.lire:<bus>` et `can.emettre:<bus>` sur un seul bus (rôle `bus`) et
fournit un lien de messages (`PointAcces`, bloc de `docs/MODULE_CONTRACTS.md`).

- Chaque message est découpé en trames CAN classiques de 8 octets au plus, construites par `CanFrame::new`
  (`crates/core/src/lib.rs:42`). Le FD n'est pas utilisé.
- **En-tête d'un octet** en tête de chaque trame :
  - bit 7 : début de message ;
  - bit 6 : fin de message ;
  - bits 5 à 0 : numéro de fragment, de 0 à 63, sans bouclage.
  Les 7 octets restants de la trame portent des données (de 0 à 7 octets). Un message d'une seule trame porte
  à la fois début et fin, au numéro 0. Un message vide est permis : une seule trame, en-tête seul (début et fin). Aucun bourrage : la dernière trame est plus courte.
- **Réassemblage** : une trame de début ouvre un message ; chaque trame suivante doit porter le numéro attendu.
  Un numéro inattendu, une trame sans début ouvert ou un message qui dépasse la limite abandonne le message en
  cours ; l'abandon est signalé par `ctx.log` et aucune erreur n'est inventée pour l'appelant
  autrement que par l'échéance de `recevoir`. Un nouveau début remplace un message ouvert incomplet.
- **Pas de contrôle de flux** : l'émetteur envoie toutes les trames sans attendre d'accusé. Le seul frein est la
  file d'émission bornée de la Fabric, qui refuse en cas de file pleine (`docs/CAN_FABRIC_SPEC.md`).
- **Taille maximale** : 64 fragments (numéros 0 à 63) × 7 octets de données par trame = **448 octets** par message.
  `taille_max()` renvoie 448. Un message de plus de 448 octets est refusé (`ErreurTransport::TropGrand`). Cette valeur découle du format ci-dessus ; ce n'est pas une mesure de performance.
- **Identifiants CAN** : `0x600` du côté A vers le côté B, `0x601` du côté B vers le côté A ; identifiants standard 11 bits pris
  dans la plage `0x600` à `0x60F` réservée à la démonstration (Q-42) ; valeurs d'exemple, sans lien avec un protocole réel.
  Le côté d'une instance (`Cote::A` ou `Cote::B`) est un réglage du point d'entrée ; le manifeste est le même des deux côtés.
  `0x602` à `0x60F` restent libres. Quand le demandeur de `pico-requete` est du côté A, les requêtes voyagent sous `0x600`
  et les réponses sous `0x601` ; `pico-requete` n'en connaît aucun.
- **Un message à la fois par sens** : pas de multiplexage ; deux messages simultanés dans le même sens ne sont pas pris en charge.
- Les erreurs du lien sont celles de `ErreurTransport` (`Echeance`, `Ferme`, `TropGrand`, `Refus`).
- **Entrées non prévues, fixées à l'implémentation (D-08b)** : une trame vide, FD ou distante, ou un début dont le numéro
  n'est pas 0, abandonne le message en cours. Une trame non finale de moins de 7 octets de données est acceptée. Une perte
  signalée par le bus (`Livraison::Perte`) abandonne le message ouvert. Un seul abandon est tracé par message cassé.

### 7.3 Couche application (`pico-requete`)

Rôle : pack d'application. Il consomme un lien (rôle `lien`) ; il ne voit ni trame ni bus.

- **Deux requêtes typées** :
  - `Echo` : le répondeur renvoie les octets reçus ;
  - `Compter` : le répondeur renvoie le nombre de messages qu'il a reçus depuis son démarrage, celui-ci compris, refus
    compris. Entier de 64 bits, grand-boutiste. Il repart de zéro à chaque relance.
- Une réponse est soit un succès typé, soit un refus explicite (type de requête inconnu, corps invalide).
- **Échéance** : chaque requête porte une échéance ; passé ce délai, l'appelant reçoit `Echeance` et la requête
  est considérée abandonnée.
- **Annulation** : l'appelant peut annuler une requête en cours ; l'annulation libère l'attente sans laisser de
  tâche ni d'état en suspens (annulation sûre aux points d'attente ; limite d'ADR-0001 D2).
- **Une requête en cours à la fois** par session : la réponse est associée à la requête sans identifiant de
  corrélation.
- **Format** (fixé en D-08c). Requête : un octet de type (`0x01` Echo, `0x02` Compter), puis le corps (0 à 447 octets pour
  Echo, vide pour Compter). Réponse : un octet d'état (`0x00` succès, `0x01` refus « type inconnu », `0x02` refus « corps
  invalide »), puis le corps (Echo : les octets reçus ; Compter : 8 octets ; refus : vide). Un message vide ou d'un autre
  type reçoit `0x01` ; un `Compter` avec un corps reçoit `0x02`. Une réponse vide, d'un autre état, un refus avec un corps,
  ou un compte qui n'a pas 8 octets : `ReponseInvalide` chez l'appelant.
- Une seule durée, donnée par l'appelant, borne le vidage du lien, l'envoi et l'attente de la réponse. Elle n'est pas
  transmise au répondeur.
- **Réponse tardive, limite gardée** : après une requête sans réponse (échéance, annulation), la session vide son lien avant
  la requête suivante. Une réponse tardive arrivée **après** l'envoi de la requête suivante est prise pour sa réponse (essai
  `reponse_tardive_apres_l_envoi_suivant_est_prise_pour_sa_reponse`). La fermer demande un identifiant de corrélation, donc
  un nouvel ADR (§7.4).
- **Taille** : un octet de type de requête précède le corps. Avec la limite de 448 octets de la liaison, le corps
  maximal d'un `Echo` est de 447 octets. Cette limite est tenue par l'appelant (`TropGrand`, rien ne part). Le répondeur
  renvoie ce qu'il reçoit ; l'appelant ne compare pas l'écho à sa requête.
- Droits : `flux.publier:<lien>` pour envoyer, `flux.abonner:<lien>` pour recevoir (ADR-0001 D5). Aucune capacité
  `can.*`.

### 7.4 Exclusions (périmètre fermé)

Ne font pas partie de l'exemple :

- tout contrôle de flux, toute fenêtre, tout accusé de réception, toute retransmission ;
- plus d'un message simultané par sens, toute priorité ;
- le CAN FD, la trame distante (RTR), la trame d'erreur ;
- toute sécurité (authentification, chiffrement, intégrité) ;
- toute session, tout état persistant, tout stockage, tout rejeu spécifique ;
- toute reprise automatique ; le seul comportement sur surcharge est le refus explicite ;
- tout type ou accès réseau, tout port, toute interface physique (C-03, OWN-05) ;
- toute donnée de véhicule ou d'ECU, tout scénario de diagnostic ;
- toute conformité à une norme.

Une demande d'ajout sort du périmètre : elle passe par un nouvel ADR.

### 7.5 Ce que la preuve doit montrer

| Preuve | Source du plan | Ce qu'elle établit | Essais qui la portent (D-08a à D-08c) |
|---|---|---|---|
| Un pack s'ajoute, se compose et se découvre sans modifier l'orchestration du runtime, `fluxrust-core` ni un service CAN sans rapport | §8.3 n° 27 ; §16.4 point 3 | `pico-liaison` et `pico-requete` sont de nouveaux crates dans `packs/` ; le diff du cœur est vide | `chaine_complete_sur_le_bus` ; `git diff --stat 3446587 a2b9e2a -- crates/` vide (fusion de D-08a à fusion de D-08c) |
| Le graphe de dépendances du pack est validé ; un conflit de version est refusé de façon déterministe ; une dépendance optionnelle n'entraîne aucun autre protocole | §8.3 n° 28 | `pico-requete` ne dépend pas de `pico-liaison` par crate ; un manifeste incompatible est refusé | `dependance_de_version_trop_haute_est_refusee`, `manifeste_d_api_incompatible_est_refuse` ; `cargo tree -p fluxrust-pack-pico-requete -e normal` sans `pico-liaison` |
| Un point d'accès virtuel remplace la liaison sans changer le pack ni l'orchestration | §8.3 n° 29 ; §16.4 point 4 | `pico-requete` tourne à l'identique sur le lien de `pico-liaison` et sur un lien virtuel en mémoire | `meme_scenario_sur_deux_liens`, `meme_pack_sur_un_lien_virtuel_sans_liaison` |
| Requête et réponse typées, filtrage, échéances, annulation, par le transport virtuel | §16.4 point 4 | essais de l'§7.3 | `echo_rend_les_octets`, `compter_compte_tous_les_messages_recus`, `refus_du_repondeur_est_type`, `echeance_sans_repondeur_a_l_instant_exact`, `echeance_borne_l_envoi_et_l_attente_ensemble`, `annulation_ne_laisse_rien` ; filtrage : trames `0x123`, `0x602`, `0x700` dans `chaine_complete_sur_le_bus` (filtre de `pico-liaison` ; `pico-requete` ne filtre rien) |
| Un module sans droit déclaré n'accède pas au bus ni au lien | §16.4 point 7 | essais de droits du §6 | `repondeur_sans_droit_est_refuse`, `le_pack_n_a_aucun_droit_sur_le_bus` |
| Un modèle de pack, des essais de conformité et un guide court existent ; un second pack d'exemple pourrait s'ajouter sans changer le runtime | §16.4 point 8 | `packs/modele`, harnais, guide | `packs/modele` (D-08a) ; `pico-requete` est le second pack ajouté sans changer le runtime |

Cette preuve ne montre aucune interopérabilité avec un ECU ou un appareil réel (plan §16.4, dernier paragraphe).

## 8. Alternatives rejetées

- **ISO-TP comme protocole d'exemple.** Contraire à Q-14 : ce serait coder un protocole réel et son
  contrôle de flux, avec le risque d'y figer une édition de norme.
- **Un cadre commun imposé aux sept familles.** CANopen et J1939 ne passent pas par un lien de messages ; UDS
  et KWP2000 diffèrent. Un cadre unique forcerait l'une d'elles (plan §2.4.1 et §16.4.1, sixième point). Seuls le
  manifeste et les capacités sont communs.
- **Un lien à flux d'octets dès maintenant.** Aucun protocole retenu pour la preuve ne l'exige ; DoIP seul le
  demandera. Le définir maintenant serait spéculatif et ouvrirait la porte aux types réseau (C-03).
- **Une dépendance de crate d'UDS vers ISO-TP.** Elle imposerait le transport et casserait la composition par
  l'assemblage (§4.2).
- **Un pack d'exemple en une seule couche.** Contraire à Q-16 : il ne prouverait pas la substitution du transport (scénario 29).

## 9. Conséquences et points ouverts

### 9.1 Conséquences

- Les sept familles sont classées ; aucun moteur n'est codé. La carte ne vaut que tant que le contrat de lien de
  messages d'ADR-0003 et de `docs/MODULE_CONTRACTS.md` reste inchangé.
- `packs/` est créé en phase D (modèle, puis `pico-liaison` et `pico-requete`). La phase C ne crée aucun crate.
- Aucun port n'est ouvert, aucune capacité nouvelle n'est créée, le `Manifeste` n'est pas modifié.
- Un pack futur qui demanderait un flux d'octets, un accès IP, une capacité nouvelle ou un champ de manifeste
  passe par un ADR et, pour un port, par l'accord du propriétaire.
- Le protocole Pico n'a pas de valeur hors essai : il est jetable, mais le modèle de pack et le harnais lui survivent.

### 9.2 Points ouverts

- **Compteurs propres à un pack** : non prévus au contrat (`ctx.compteurs()` ne lit que les budgets) ; un pack signale par `ctx.log`.
- **Accès IP générique** : contrat (flux d'octets, adressage, échéances), capacité D5 associée, et accord du
  propriétaire sur un port pour un vrai réseau. Hors de ce programme tant que DoIP n'est pas retenu.
- **Ordre des protocoles réels** : décision du propriétaire, après la preuve (plan §2.4.1, dernier paragraphe).
- **Champs descriptifs du manifeste** (famille, couche, édition) : utiles ou non à la validation ; si oui, ADR.
- **Liaisons d'OBD-II et de KWP2000** : transports admis et éditions retenues, à fixer à l'implémentation.
- **Opérations qui changent l'état** : D5 ne les distingue pas de l'émission ; à reprendre si un pack réel l'exige.
- **Identifiants CAN de Pico** : point levé en D-08b (`0x600` et `0x601`, §7.2, Q-42).
- **Réassemblage sous perte et duplication (limites constatées en D-08b, non fermées)** : le bus virtuel peut dupliquer ou
  réordonner (`docs/CAN_FABRIC_SPEC.md`). Une trame de suite dupliquée ou réordonnée abandonne le message ; un message d'une
  seule trame dupliqué est remis deux fois ; des pertes à cheval sur deux messages peuvent remettre un message mêlé (début de
  l'un, fin de l'autre), toujours de 448 octets au plus ; aucun accusé ni retransmission ; un autre émetteur sur le même
  identifiant peut insérer un message bien formé. Garanti : aucune panique sur une trame quelconque, tampon borné à
  448 octets, reprise au début suivant. Fermer ces limites (délai de réassemblage, identifiant de message, intégrité)
  demande un nouvel ADR (§7.4).
