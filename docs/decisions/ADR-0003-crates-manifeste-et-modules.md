# ADR-0003 : crates, manifeste de module et enregistrement statique

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-15, Q-20, Q-22, Q-23)
- Date : 21/12/2026
- Niveau d'audit : 2
- Références plan (`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`) : §2.1, §2.2, §2.2.1, §2.3, §2.7
- Décisions du propriétaire (`docs/SDK_REQUIREMENTS.md`) : Q-12, Q-13, Q-15, Q-20, OWN-04
- Backlog (`docs/PROJECT_STATUS.md`) : B-08 (cet ADR et `docs/MODULE_CONTRACTS.md`), B-13 (superviseur)
- Dépend de : ADR-0001 (D5, D7, D8), ADR-0002 (trame et enveloppe)

Cet ADR ne contient aucun code. Il fixe le découpage en crates et la forme du manifeste.
Le contrat détaillé des modules est dans [`docs/MODULE_CONTRACTS.md`](../MODULE_CONTRACTS.md).
Rien de ce qui est décidé ici n'est codé au 21/12/2026.

## 1. Contexte (faits du code)

Numéros de la forme fichier:ligne, vérifiés le 21/12/2026.

- Le workspace compte trois crates : `crates/core`, `crates/app`, `crates/journal` (`Cargo.toml:3`).
  `fluxrust-core` ne dépend que de `tokio` (`crates/core/Cargo.toml:7-8`).
- `superviser` vit dans le binaire `app` (`crates/app/src/main.rs:15-37`). Il relance une tâche
  tant qu'elle ne rend pas `Ok(())` (`crates/app/src/main.rs:26`) : attente de 100 ms doublée
  (`crates/app/src/main.rs:20`, `:35`), plafond de 30 s (`crates/app/src/main.rs:35`), remise
  à 100 ms après 60 s de marche (`crates/app/src/main.rs:31-33`).
- Un module est aujourd'hui une fonction `async fn() -> Result<(), String>`
  (`crates/app/src/main.rs:7`). Il n'a ni manifeste, ni identité, ni version, ni dépendance,
  ni droit, ni budget. Le binaire n'assemble que `module_exemple` (`crates/app/src/main.rs:41`).
- `journal` n'est pas une dépendance de `app` (`crates/app/Cargo.toml:7-9`). `enregistrer` rend
  `Result<(), String>` (`crates/journal/src/lib.rs:285`) et n'a aucun contexte injecté.
- Le flux entre modules est `canal` (`crates/core/src/lib.rs:75-78`), lu par `suivant`
  (`crates/core/src/lib.rs:82`). `signaler_pertes` garde trois statiques partagés par tous les
  modules (`crates/core/src/lib.rs:107-109`) ; le journal en garde un quatrième
  (`crates/journal/src/lib.rs:17`).
- Le contrat de backend est le trait `CanDriver` (`crates/core/src/lib.rs:135-140`).
- Le plan suggère environ 18 crates (§2.1) et exige un ADR pour tout écart (§2.1, dernier alinéa).
  Les décisions Q-15 et Q-20 du propriétaire tranchent la forme du manifeste et le découpage.

## 2. Décision

### D1. Un seul nouveau crate, `crates/runtime`

En phase D, un crate `crates/runtime` (`fluxrust-runtime`) est créé. Il porte : le registre,
le superviseur déplacé depuis `app`, `ModuleContext`, la Fabric CAN, les bus et liens virtuels
et le harnais d'essai. `fluxrust-core` garde les types et les traits. Les packs de protocole
vont dans `packs/<nom>`, un crate par pack. La phase C ne crée aucun crate. Aucune nouvelle
dépendance externe (Q-20).

### D2. Manifeste en valeur Rust (Q-15)

Le manifeste est une valeur statique fournie par le crate du module (type `Manifeste`, champs
dans `docs/MODULE_CONTRACTS.md` §3). Pas de fichier TOML. Le runtime la vérifie au démarrage
(identité, API, droits, rôles, dépendances, cycles, budgets). Le type `Manifeste` et ses types
associés sont définis dans `fluxrust-core` (le module et le runtime les partagent) ; la
vérification est dans `fluxrust-runtime`.

### D3. Enregistrement statique dans `app`

`app` tient une liste d'inscriptions. Chaque inscription réunit : le manifeste, le point d'entrée
du module, la liaison de chaque rôle à une ressource réelle et le nom de l'instance. `app` ne
contient plus de logique de supervision : il assemble, il appelle le runtime. Ajouter un
protocole ou un module = un crate, un manifeste, une ligne d'inscription dans `app`
(OWN-04 : ni `fluxrust-core`, ni `fluxrust-runtime`, ni la Fabric ne sont modifiés).

### D4. Aucune dépendance nouvelle

La comparaison de versions (majeur, mineur, correctif) et le générateur pseudo-aléatoire du bus
virtuel sont écrits à la main. Une dépendance (par exemple `semver`, `rand`) demande l'accord du
coordinateur (`AGENTS.md` §4).

### D5. Ce qui est conservé

- `CanDriver` reste le contrat de backend, inchangé (`crates/core/src/lib.rs:135-140`). Les
  modules ne le voient plus : ils reçoivent des poignées.
- `canal` et `suivant` restent pour la diffusion non critique (`crates/core/src/lib.rs:75`, `:82`).
  Les trames CAN passent par la Fabric (voir `docs/CAN_FABRIC_SPEC.md`).

### D6. Ce qui disparaît

Les statiques de `signaler_pertes` (`crates/core/src/lib.rs:107-109`) disparaissent au profit de
compteurs par module (ADR-0001 §4, plan §4.2). Le statique du journal
(`crates/journal/src/lib.rs:17`) suit la même voie.

### D7. Précision d'ADR-0001 D8

Avec la Fabric, l'enregistreur reçoit `can.lire:<bus>` (et non plus `flux.abonner` sur un flux
`canal`) et `stockage.ecrire:<espace>`. Le rejeu reçoit `stockage.lire:<espace>` et
`can.emettre:<bus>` sur un bus autre que celui enregistré (P6). Les 8 capacités de D5 d'ADR-0001
sont inchangées ; `flux.abonner` et `flux.publier` s'appliquent aux liens de messages.

## 3. Alternatives rejetées

- Le découpage du plan (§2.1, environ 18 crates) : coût de maintenance et de graphe de
  dépendances sans besoin mesuré (Q-20). Reprise possible par un ADR de scission.
- Manifeste en fichier TOML : demande un analyseur (dépendance nouvelle), sépare le manifeste du
  code qu'il décrit et rend la vérification à la compilation impossible (Q-15).
- Trait objet `dyn Module` : le point d'entrée est une fonction asynchrone prenant un contexte ;
  n'apporte rien : un module n'a qu'un point d'entrée, une fonction suffit.
- Chargement dynamique de bibliothèques : pas d'ABI Rust stable (plan §2.7, ADR-0001 §3).

## 4. Conséquences

- B-08 : `docs/MODULE_CONTRACTS.md` est le contrat ; son code vient en phase D.
- B-13 : le superviseur quitte `app` pour `fluxrust-runtime` et gagne états, limite de
  relances, quarantaine et historique (ADR-0001 D7).
- `journal` devra être adapté (contexte, droits, bilan JRN-22) : changement de contrat à traiter
  par la spec du journal, pas par cet ADR.
- Les 36 tests actuels (6 `app`, 6 `core`, 24 `journal`) doivent rester verts pendant le
  déplacement du superviseur.
- Coût accepté : un crate `runtime` volumineux ; la Fabric et le superviseur y cohabitent.
- La forme du manifeste est vérifiée à la compilation ; son contenu (droits, rôles, dépendances) ne l'est qu'au démarrage.

## 5. Points ouverts

- Fichier de configuration : aucun dans ce programme (Q-15). Si le propriétaire en veut un, un
  nouvel ADR fixe son format et son rapport avec les liaisons de rôles.
- Scission de `fluxrust-runtime` (supervisor, comms, can) : seulement sur besoin mesuré (Q-20).
- Forme exacte du type `Budgets` : fixée en phase D, après les mesures Q-06 et Q-07.
- Emplacement du harnais : fermé (D-06b). Module public `harnais` de `fluxrust-runtime`, toujours compilé, sans crate ni option cargo (Q-20).

## Précisions de la phase D (D-02, relu par Fable, 21/12/2026)

- `Budgets` : six champs (`file_entree`, `sessions`, `travaux`, `relances`, `fenetre_relances`, `disque_octets`), sans `Default` ; une valeur nulle vaut « non renseigné » et n'est exigée que pour les capacités qui consomment ce budget.
- `IdDuplique` : deux manifestes **différents** de même `id`. Le même manifeste sous deux noms d'instance est permis (MOD-03).
- Ressource d'un lien : `<instance>.<lien>` ; les noms de `fournit` suivent `nom_valide` (pas de point).
- `config.lire` n'a pas de liaison : sa ressource est l'instance.
- Une liaison vers une ressource inexistante, ou deux liaisons pour un même rôle, sont refusées (`RoleNonLie`, `LiaisonSansBesoin`).
- Compatibilité d'API : le runtime doit être au moins à la version visée par le module (`API.satisfait(manifeste.api)`).

## Précisions de la phase D (D-14a, nom sans date finale, niveau 2, 22/12/2026)

- `nom_valide` refuse un nom qui finit par `-AAAA-MM-JJ` (onze octets : tiret et chiffres ASCII, sans contrôle de calendrier : `x-9999-99-99` est refusé aussi).
- Pourquoi : `<nom>.db` porterait le même nom que le fichier du jour d'un autre flux, que la purge de D-12b (JRN-30) supprime et que le rejeu lit (D12B-02).
- Concernés : `id`, instance, `fournit`, bus, espace, `fichier` de l'enregistreur et du rejeu, `Dossier::fichier` (qui appelle désormais `nom_valide`, une seule règle). Seul `Dossier::fichier` produit `<nom>.db` ; pour les autres noms, la règle est la même par simplicité (une seconde règle recréerait les deux copies à l'origine de D12B-02).
- Limite : un chemin libre passé à `enregistrer`, `enregistrer_bus`, `rejouer`, `rejouer_bus` ou `Journal::ouvrir` n'est pas contrôlé ; l'assembleur garde un dossier par flux.
- Compatibilité : un assemblage dont un nom finit par une date est refusé au contrôle (`IdInvalide`, `NomInvalide`) ; aucun nom du dépôt n'est concerné.
