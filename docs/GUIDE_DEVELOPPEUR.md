# Guide du développeur : ajouter un pack

- Statut : `Proposé`
- Date : 21/12/2026
- Niveau d'audit : 0
- Tâche : D-10 ; §8 ajouté par D-12a
- Références : `docs/SDK_REQUIREMENTS.md` (OWN-04, Q-13) ; `docs/MODULE_CONTRACTS.md` (§3, §5, §6, §9, « Liste d'audit des packs ») ; `docs/decisions/ADR-0003-crates-manifeste-et-modules.md` ; `docs/decisions/ADR-0004-carte-des-protocoles-et-pack-exemple.md` ; `readmeIA.md` (§5, §6, §7, §8) ; `docs/reports/audits/2026-12-21-phase-d.md` (D-08c, « Exercice du développeur ») ; `docs/PROFILES_AND_VALUES.md` (D-09b, réponses du 22/12/2026).

Un seul chemin, du modèle de pack au pack assemblé dans `app`. Le catalogue de l'API est `readmeIA.md` ; la carte du dépôt est `docs/ARCHITECTURE.md` ; les comptes de tests sont dans `AGENTS.md` §5.

## 1. Ce que tu vas faire

Tu ajoutes un **pack** : un crate sous `packs/`, un manifeste, des dépendances, des essais. Tu ne modifies ni `fluxrust-core`, ni `fluxrust-runtime`, ni la Fabric (OWN-04). Seul l'assemblage, dans `crates/app`, change à la fin : une ligne de dépendance et des inscriptions (ADR-0003 D3, pas 8).

Un pack est intégré au workspace et déclaré par son manifeste ; il n'est ni signé ni chargé de l'extérieur (Q-12). Ce n'est pas un protocole réel : les packs Pico sont fictifs. Ce n'est pas un processus isolé : tous les modules tournent dans un seul processus, et la séparation des droits est une frontière d'API (Q-10, Q-33).

## 2. Avant de commencer

- Rust 1.89 ou plus récent, `cargo`, et un compilateur C (SQLite est embarqué dans `journal`, compilé avec le workspace).
- Dépôt sain : `cargo test --workspace --locked` (compte attendu : `AGENTS.md` §5).
- Le modèle est `packs/modele/` : `Cargo.toml`, `src/lib.rs`, `tests/conformite.rs`.
- À lire : `docs/MODULE_CONTRACTS.md` §3, §5, §6, §9 et la « Liste d'audit des packs ». Les valeurs chiffrées du modèle sont des exemples, pas des cibles (Q-43, OWN-08).

## 3. Les huit pas

### Pas 1. Copier le modèle
Commande : `cp -r packs/modele packs/<nom>`. Contrôle : `packs/<nom>/` contient `Cargo.toml`, `src/lib.rs`, `tests/conformite.rs`.

### Pas 2. Renommer le paquet et l'`id`
Dans `packs/<nom>/Cargo.toml` : `name = "fluxrust-pack-<nom>"` (et la description). Dans `src/lib.rs` : l'`id` du manifeste. Dans `tests/conformite.rs` : le chemin du crate (`fluxrust_pack_modele` devient `fluxrust_pack_<nom>`).
Contrôle : `grep -rn modele packs/<nom>` ne rend plus rien d'inattendu. Un `id` invalide ou déjà pris est refusé à l'assemblage (`ErreurRegistre::IdInvalide`, `IdDuplique`, MOD-05).

### Pas 3. Déclarer besoins et budgets
Le manifeste est une valeur Rust `static`, sans fichier de configuration (Q-15).

`packs/modele/src/lib.rs`, lignes 32 à 42 :
```rust
pub static MANIFESTE: Manifeste = Manifeste {
    id: "modele",
    version: Version::new(0, 1, 0),
    api: API,
    // Un seul rôle, utilisé par `can_lire`.
    besoins: &[Besoin {
        capacite: "can.lire",
        role: ROLE_BUS,
    }],
    dependances: &[],
    fournit: &[],
```

Un besoin lie une capacité à un **rôle**, local au manifeste ; l'assemblage lie ensuite le rôle à un bus ou à un lien réels, et le runtime refuse ce qui n'est pas à la fois déclaré et lié. Les budgets :
`packs/modele/src/lib.rs`, lignes 43 à 54 :
```rust
    budgets: Budgets {
        // Une file de `CAPACITE_FILE`, un abonnement.
        file_entree: CAPACITE_FILE,
        sessions: 1,
        // Aucune émission.
        travaux: 0,
        // Exigés non nuls par le registre.
        relances: 3,
        fenetre_relances: Duration::from_secs(60),
        // Aucun stockage.
        disque_octets: 0,
    },
```

Règles à retenir :
- chaque budget applicable à tes capacités est renseigné, sans valeur par défaut (MOD-11) ; une valeur nulle vaut « non renseigné » ; `relances` et `fenetre_relances` sont exigés non nuls par le registre ;
- `delai_arret` et `battement_max` ne dépassent pas 60 s ; pour un battement plus lent, `battement_max: None` (Q-40) ;
- `delai_demarrage` est obligatoire et non nul (Q-46) : c'est la durée entre le lancement et `ctx.pret()` ;
- un pack sans stockage ni émission met `disque_octets` et `travaux` à 0, comme le modèle.
Contrôle : `cargo check --offline -p fluxrust-pack-<nom>` compile ; un manifeste incomplet ne compile pas (MOD-04). Cette commande et celle du pas 5 ne marchent qu'une fois le paquet inscrit (pas 6) : avant, `cargo` répond « did not match any packages ». Pour compiler à chaque pas, fais le pas 6 dès maintenant.

### Pas 4. Écrire le point d'entrée
Le point d'entrée est `async fn(ctx: ModuleContext) -> Result<Bilan, ErreurModule>`, enveloppé par `point_entree`.

`packs/modele/src/lib.rs`, lignes 71 à 90 :
```rust
    let mut abo = ctx
        .can_lire(ROLE_BUS, &[FILTRE], Politique::Telemetrie, CAPACITE_FILE)
        .await?;
    ctx.pret();
    let (mut vues, mut perdues) = (0u64, 0u64);
    loop {
        // `suivante()` est sûre à l'annulation : l'abandon par `timeout` ne perd aucune trame.
        tokio::select! {
            biased;
            () = ctx.arret() => break,
            r = tokio::time::timeout(PERIODE, abo.suivante()) => match r {
                // Bus muet : on bat et on recommence.
                Err(_) => {}
                Ok(Ok(Livraison::Trame(_))) => vues = vues.saturating_add(1),
                Ok(Ok(Livraison::Perte(n))) => perdues = perdues.saturating_add(n),
                // Toute fin d'abonnement est relançable, sans distinguer les variantes.
                Ok(Err(_)) => return Err(ErreurModule::Dependance("abonnement fermé".to_string())),
            },
        }
        ctx.battement();
```

Ton pack doit garder :
- `ctx.pret()` s'appelle **après** l'obtention des ressources (ici l'abonnement) ; `delai_demarrage` borne cette attente ;
- `ctx.arret()` est la première branche d'un `select!` `biased` ;
- toute attente est bornée (`timeout`), et `ctx.battement()` s'appelle à chaque tour ;
- le `Bilan` ne contient que des nombres : jamais un identifiant ni un octet de trame (liste d'audit, point 9).

Contrôle : `docs/MODULE_CONTRACTS.md` §6 ; le pas 5 le vérifie.
### Pas 5. L'essayer sur le banc
Fichier réel : `packs/modele/tests/conformite.rs`, à garder et adapter. Le harnais (`fluxrust_runtime::harnais`) monte un banc : `Banc::monter(PlanEssai { .. })`, `module_essai(instance, &MANIFESTE, &[(role, bus)], entree())`, `banc.pair(bus)` pour jouer le monde extérieur, `banc.attendre(..)`, puis `banc.demonter()`. `ecarts_de_conformite(&rapport, instance)` doit être vide.
- L'horloge doit être en pause : `#[tokio::test(start_paused = true)]`. Le harnais ne le vérifie pas (`readmeIA.md` §8.8).
- Les essais vont dans `tests/` ou dans `src/tests.rs` sous `#[cfg(test)]` ; ils peuvent utiliser `Box::leak`, `Orchestre`, `verifier` (D08C-05).
- Contrôle, après le pas 6 : `cargo test -p fluxrust-pack-<nom> --offline --locked`. Recettes d'essai : `readmeIA.md` §7. Un passage sur le banc ne prouve rien sur du matériel (FAB-20).

### Pas 6. L'inscrire au workspace et au verrou
- Ajouter `"packs/<nom>"` à `members` du `Cargo.toml` racine. Rien dans `[workspace.dependencies]`.
- Dépendances permises dans `[dependencies]` : `fluxrust-core`, `fluxrust-runtime`, `tokio`, et les packs déclarés en `dependances` du manifeste. Rien d'autre sans accord. `[dev-dependencies]` : `tokio` avec `test-util` et, pour un essai d'assemblage, un autre pack du dépôt donné par `path` ; il n'entre dans aucune application (liste d'audit, point 2).
- Le verrou : une seule commande sans `--locked`, hors ligne : `cargo check --offline -p fluxrust-pack-<nom>`.
- Contrôle : `git diff Cargo.lock` ne montre que le bloc du paquet (`cargo metadata --offline` écrit le même bloc mais sort en erreur) ; puis `cargo test --workspace --locked`.
- Contrôle : `cargo tree -p fluxrust-pack-<nom> -e normal` ne montre, au premier niveau, ni un autre pack, ni rien de plus que les dépendances permises (les dépendances de `tokio` s'affichent en dessous : c'est attendu).

### Pas 7. Passer la liste d'audit
La « Liste d'audit des packs » de `docs/MODULE_CONTRACTS.md` compte quinze points ; elle est obligatoire avant la remise (Q-35, Q-49). Un point non tenu est un refus de l'audit, sauf accord écrit du propriétaire. Elle porte sur le code compilé dans le module : tout `src/` hors `#[cfg(test)]`. Le texte de la liste fait foi.
Contrôle : chaque point, par relecture et par recherche de motifs sur les fichiers hors essais ; aucun fichier sous `crates/` n'a changé jusqu'ici.

### Pas 8. L'assembler dans `app`
Fichiers réels : `crates/app/Cargo.toml` (une ligne : `fluxrust-pack-<nom> = { path = "../../packs/<nom>" }`, sous `[dependencies]`, jamais `[dev-dependencies]`) et `crates/app/src/main.rs`. Un `ModuleALancer` par instance réunit l'`Inscription` (instance, manifeste, liaisons), le point d'entrée et la configuration.

`crates/app/src/main.rs`, lignes 281 à 296 (`module` construit un `ModuleALancer` ; `liaison_pico`, lignes 298 à 313, l'appelle avec le `MANIFESTE` du pack et la liaison de son rôle `bus`) :
```rust
fn module(
    instance: &str,
    manifeste: &'static Manifeste,
    liaisons: Vec<Liaison>,
    entree: PointEntree,
) -> ModuleALancer {
    ModuleALancer {
        inscription: Inscription {
            instance: instance.to_string(),
            manifeste,
            liaisons,
        },
        entree,
        config: vec![],
    }
}
```

Les modules démarrent par `Orchestre::demarrer(Ressources { .. }, modules)` et s'arrêtent par `orchestre.arreter()`. Trois points pour le démonstrateur : la ligne de dépendance change `Cargo.lock` (une ligne dans le bloc de `fluxrust`), donc une seconde commande sans `--locked`, `cargo check --offline -p fluxrust` ; le nom de l'instance s'ajoute à `PHASE_1`, à la même place que dans `plan_phase_1`, sinon le relevé se décale et la démonstration finit en échec ; les essais d'`app` comptent les modules (`chaque_module_est_lance_une_fois_sans_refus`) et sont à adapter. Contrôles : `cargo test --workspace --locked` et `cargo run -p fluxrust --locked` (sortie : `AGENTS.md` §5).

## 4. Relier deux packs

Deux packs se relient par l'assemblage seul, sans dépendance de code (ADR-0004 §4.2, §7.5). Exemple : `pico-liaison` **fournit** un lien (`fournit: &[LIEN]`), `pico-requete` le **consomme** (besoins `flux.publier` et `flux.abonner` sous le rôle `lien`). `pico-requete` ne dépend de `pico-liaison` qu'en dépendance de test.

Le fournisseur appelle `ctx.pret()` **avant** d'attendre son lien : ses consommateurs ne sont lancés qu'ensuite (`readmeIA.md` §6, « Fournir un lien »). Deux lignes d'assemblage suffisent :

`crates/app/src/main.rs`, lignes 315 à 320 (la liaison du rôle `lien` du consommateur) :
```rust
fn lien_pico(instance: &str) -> Liaison {
    Liaison {
        role: requete::ROLE_LIEN,
        ressource: format!("{instance}.{}", liaison::LIEN),
    }
}
```

L'autre ligne est le lien lui-même : un `LienAssemble { ressource: "<instance>.pico", genre: GenreLien::Memoire(REGLAGES_LIEN) }` par instance fournisseuse, dans `Ressources.liens` (`crates/app/src/main.rs`, lignes 451 à 454). Le même pack tourne sur un autre lien sans être modifié : il suffit de changer le `genre` du `LienAssemble` (`GenreLien::Virtuel { .. }` au lieu de `GenreLien::Memoire(..)`, MOD-32 ; `readmeIA.md` §7).

## 5. Ce qui surprend

Cinq points tirés de l'ajout de `pico-requete` (registre d'audit, D-08c, « Exercice du développeur »).

1. **Le harnais veut un manifeste `'static`.** `module_essai` prend `&'static Manifeste`. Parade : un `static` par variante d'essai, ou `Box::leak` dans les essais seulement (jamais dans `src/` hors essais : liste d'audit, point 3).
2. **`travaux` est exigé pour `flux.publier`**, alors qu'un lien n'en consomme pas (écart de D-05b2, `MODULE_CONTRACTS.md`). Parade : déclarer un `travaux` non nul, même si le pack ne l'utilise pas.
3. **Rien ne dit à un pack que ses réglages doivent rester sous `delai_arret`.** Chaque pack écrit sa propre garde (D08B-01, D08C-01) : une échéance plus longue que `delai_arret` donne `Configuration`, sans relance. Parade : ajouter cette garde et l'essayer.
4. **Où mettre les essais, quelles dépendances de test.** Les essais vont dans `src/tests.rs` ou dans `tests/` ; une dépendance de test vers un autre pack est permise, à condition qu'elle ne figure pas dans `cargo tree -e normal` (D08C-05). Parade : le pas 6.
5. **Sans identifiant de corrélation, la réponse tardive est à la charge de l'appelant** (ADR-0004 §7.3, §7.4, D08C-09). Après une échéance, une réponse qui arrive après l'envoi de la requête suivante est prise pour sa réponse. Parade : laisser passer la latence du lien avant de redemander, ou ne pas se fier à une réponse qui suit un `Echeance`.

## 6. Quand ça ne marche pas

| Ce que tu vois | Cause | Où lire |
|---|---|---|
| Le module n'atteint jamais `EnMarche` ; ses dépendants sont écartés avec « prérequis … » | `pret()` non appelé dans `delai_demarrage` : arrêté pour de bon, sans relance | `readmeIA.md` §8.2 |
| `ErreurRegistre::DureeHorsBornes` | `delai_arret` ou `battement_max` au-delà de 60 s, ou `delai_demarrage` nul | `readmeIA.md` §8.5 |
| `BudgetEpuise` après une relance ou un `Ferme` | l'ancienne extrémité du lien n'est pas lâchée, ou `capacite` au-dessus de `file_entree` | `readmeIA.md` §8.4, §8.1 |
| `FilePleine` juste après un `Echeance` | `travaux` petit : la part reste prise tant que le bus n'a pas retiré la trame | `readmeIA.md` §8.5 |
| `Configuration` sans relance, sur un pack Pico | réglage du lien absent, `ecoute` nulle, échéance égale ou supérieure à `delai_arret` | `readmeIA.md` §8.7 |
| Un abonnement rend `Panne` pour toujours | le bus a été relancé après une panique : rappeler `abonner` | `readmeIA.md` §8.3 |
| Le module ne s'arrête pas, le battement ne le voit pas | boucle sans `.await` : l'interruption n'agit qu'à un point d'attente | `readmeIA.md` §6, « Superviser un module isolé » |
| `RessourceExclusive` avec « deux écrivains » | dossier refusé ou doublon d'espace ou de réglage de lien (le message est trompeur) | `readmeIA.md` §8.6 |
| Un essai ne finit pas ou donne des durées étranges | horloge non mise en pause, ou `attendre` sur un module jamais lancé | `readmeIA.md` §8.8 |
| Une réponse est prise pour celle de la requête suivante | pas d'identifiant de corrélation | § 5, point 5 |

## 7. Ce que ce guide ne prouve pas

- Rien sur du matériel : Pico est fictif, et un passage en virtuel ne prouve rien sur un appareil réel (ADR-0004 §7.1 ; FAB-20).
- Le chemin n'a pas été fait par un humain étranger au SDK (registre d'audit, D-08c, « Non fait »).
- Aucune valeur de performance : les nombres des packs et d'`app` sont des exemples (Q-43, OWN-08) ; les repères du §8 ne sont pas des seuils (QP-14).
- Aucune isolation promise : la frontière des droits ne vaut que si chaque pack est audité (Q-33, Q-35).

## 8. Repères mesurés

Ces nombres sont des repères validés par le propriétaire le 22/12/2026. Ce ne sont ni des seuils à tenir, ni des valeurs de réglage du SDK, et aucun test du dépôt ne les vérifie (QP-14). La source unique est `docs/PROFILES_AND_VALUES.md` : elle fait foi en cas d'écart.

### Limites

- Un seul poste : AMD Ryzen 5 3500U, 8 processeurs logiques, Linux 7.3.4, `rustc 1.100.1`, commit `9b88efb`. Réception et arrêt sur signal : même poste, commit `5ffdd30`, campagne du 22/12/2026.
- Bus et liens en mémoire : aucun pilote, aucun matériel.
- Un bus, un émetteur, un abonné, des trames de 8 octets, sans filtre.
- Essais courts : 1 s par répétition pour le bus, deux passes de trois répétitions. Aucun essai de longue durée.
- Machine plus calme, pas isolée : charge de 1,4 à 1,7 ; de 2,98 à 1,21 pour la campagne du 22/12/2026.
- Deux voies, deux jeux de repères : l'émission (C2) et la réception (C5, remesurée le 22/12/2026 après la correction D-11a, validée le même jour, QP-16). Un profil de même nom est huit fois plus haut en réception qu'en émission : ne compare pas les deux tables.
- Rien au-delà du profil stress.
- C2 : un émetteur, un abonné de télémétrie de capacité 1 024, `capacite_emission` 16, `delai_frein` nul, trame de 8 octets.
- C3 : `delai_frein` de 10 s, `enregistrer_bus`, émission en boucle fermée, SQLite `synchronous = FULL`, btrfs sur NVMe.
- C4 : chaîne Pico sous `pico_requete::MANIFESTE`, un bus.
- C5 : les trames viennent d'un second nœud du réseau virtuel (file de nœud de 1 024), un abonné de télémétrie de capacité 1 024, trame de 8 octets, offre par rafales d'un tic de 1 ms.
- C6 : `enregistrer_bus` arrêté par signal, base déjà ouverte, 10 000 ou 100 000 trames de 8 octets, signal aussitôt ou après 1 s de repos.

### Profils et latences (C2)

| Profil | Trames par seconde offertes | p50 (ns) | p95 (ns) | p99 (ns) |
|---|---|---|---|---|
| Léger (VAL-04, 09 à 11) | 2 000 | 26 730 | 69 231 | 72 890 (0,073 ms) |
| Nominal (VAL-03, 12 à 14) | 8 000 | 22 280 | 30 010 | 36 400 |
| Lourd (VAL-02, 15 à 17) | 16 000 | 19 810 | 24 120 | 30 421 |
| Stress (VAL-01, 18 à 20) | 32 000 | 19 891 | 24 440 | 31 140 (0,031 ms) |

La latence va de l'envoi à la lecture par l'abonné. Elle baisse quand le débit monte : l'effet est constaté, pas expliqué.

### Profils et latences en réception (C5)

| Profil | Trames par seconde offertes | p50 (ns) | p95 (ns) | p99 (ns) |
|---|---|---|---|---|
| Léger (VAL-08, 44 à 46) | 16 000 | 81 481 | 112 981 | 132 011 (0,13 ms) |
| Nominal (VAL-07, 47 à 49) | 64 000 | 127 731 | 246 492 | 268 862 |
| Lourd (VAL-06, 50 à 52) | 128 000 | 251 222 | 450 764 | 490 734 |
| Stress (VAL-05, 53 à 55) | 256 000 | 389 093 | 729 496 | 946 778 (0,95 ms) |

La latence va de l'envoi par le second nœud à la lecture par l'abonné : ce sont les pires valeurs mesurées, sans marge (QP-16). Ici elle monte avec le débit : l'offre arrive par rafales d'un tic de 1 ms, et la dernière trame d'une rafale attend la lecture des autres. Une part de ces latences tient donc à la forme de l'offre. À 512 000 trames par seconde, l'abonné ne perd rien mais le réseau simulé refuse des trames : ce palier n'est pas tenu.

### File d'un abonné (C2)

Pour un abonné de télémétrie, prévois 64 trames au moins (VAL-22). C'est un conseil, pas une valeur du code (QP-05). Six répétitions sans perte ne prouvent pas l'absence de perte. Une file de 16 a perdu 60 trames une fois sur six. La valeur 256 du démonstrateur tient à son scénario.

### Journal (C3)

Ces repères ont été mesurés en format v1, avec des trames classiques. Le journal écrit le format v2 depuis D-13. Le propriétaire les garde tels quels (QP-18, 22/12/2026). En v2, avec des trames CAN FD et sur un poste chargé (M7, charge de 3,1 à 3,4), les pires essais sont descendus à 38 366 trames par seconde en strict et à 31 447 en télémétrie, et 6 clôtures sur 93 ont dépassé 26,4 ms (32,8 ms au pire) : compte avec ces chiffres si ton poste est chargé. La mesure ne sépare pas le format v2, les trames FD et la charge du poste (`docs/PROFILES_AND_VALUES.md` §7.1). Pour le disque en v2, prends les tables v2 du §7.2 : environ 11 % de plus qu'en v1 pour des trames classiques.

- Débit d'écriture le plus bas constaté : 39 318 trames par seconde en strict (VAL-27), 44 386 en télémétrie (VAL-28).
- Le journal suit le profil stress (VAL-29). Il a été mesuré seul, pas pendant qu'un bus émet à ce débit.
- Plancher du délai d'arrêt : 26 355 663 ns, soit 26,4 ms (VAL-31), pour une clôture par `Ferme`. Le démonstrateur garde 2 s.
- Arrêt sur signal (C6) : 24 670 118 ns au pire, soit 24,7 ms, sur 48 arrêts (VAL-56). C'est sous le plancher de 26,4 ms, qui reste le plancher (QP-17) ; l'écart est mince, 1,7 ms. Session fermée proprement, ni perte ni trou comptés. Sous charge, de 1 à 220 trames acceptées sont restées en file sans être écrites dans 6 arrêts sur 24 : c'est le comportement prévu (JRN-23).
- La garde des captures est de 24 heures, au sens « au moins 24 heures » : chaque trame est gardée au moins 24 heures, donc le disque porte jusqu'à environ 48 heures. C'est le choix du propriétaire (QP-07, confirmé le 22/12/2026), pas une mesure. Pour l'ordre de grandeur du disque, vois `docs/PROFILES_AND_VALUES.md` §7.2.

### Échange Pico (C4)

p99 d'un échange, en ns :

| Requête | p99 (ns) |
|---|---|
| `echo_0` (VAL-36) | 56 210 |
| `echo_6` (VAL-37) | 57 311 |
| `echo_447` (VAL-38) | 1 380 140 |
| `compter` (VAL-39) | 65 880 |

Pico est un exemple fictif : ce sont de simples repères (QP-08). L'échéance d'une requête reste un choix d'usage (VAL-40, non proposé).

### Ce qui n'a pas de repère

Le reste est listé au §11 de `docs/PROFILES_AND_VALUES.md`.
