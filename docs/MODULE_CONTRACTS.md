# Contrat des modules (B-08)

Mis à jour : 21/12/2026. Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-22). Niveau d'audit : 3.
Références : ADR-0001 (D1 à D8), [`ADR-0003`](decisions/ADR-0003-crates-manifeste-et-modules.md),
plan §2.2, §2.2.1, §2.3, §8.3 ; décisions Q-10 à Q-13, Q-15, Q-20 de
[`SDK_REQUIREMENTS.md`](SDK_REQUIREMENTS.md).
Codes cités : C = `crates/core/src/lib.rs`, A = `crates/app/src/main.rs`, J = `crates/journal/src/lib.rs`.

## 1. Portée et statut

Ce document fixe le contrat d'un module : identité, manifeste, cycle de vie, contexte, arrêt,
erreurs, liens de messages, budgets, superviseur, essais de conformité.

**Rien de ce document n'est codé** au 21/12/2026. Aujourd'hui un module est une fonction
`async fn() -> Result<(), String>` (A:7) lancée par `superviser` (A:15-37). Chaque exigence
`MOD-xx` a trois champs : « Doit » (la règle), « État actuel » (une ligne de code ou
« n'existe pas »), « Essai » (ce qui la prouve).

Hors périmètre : Fabric CAN (`docs/CAN_FABRIC_SPEC.md`), protocoles, fichier de configuration,
processus séparés (ADR-0001 D3, conçus non codés), guide du développeur.
Aucune valeur chiffrée n'est fixée ici : elles sont « à mesurer (Q-06/Q-07) ».

## 2. Identité

**MOD-01 : identifiant de module.**
Doit : `id` suit la règle de `NomBus` : chaîne `[A-Za-z0-9_-]+`, non vide, même règle que `Dossier::fichier` (J:84-93). Il est unique dans le registre.
État actuel : n'existe pas ; seul le nom passé à `superviser` (A:15, `nom: &'static str`) sert d'étiquette de log (A:27).
Essai : id vide, avec `/` ou avec un accent : refusé. Deux modules de même id : refusé.

**MOD-02 : version du module et de l'API.**
Doit : `version` est la version du module, `api` la version du contrat de module qu'il vise. Trois entiers `majeur.mineur.correctif`.
État actuel : n'existe pas.
Essai : manifeste avec `api` d'un autre majeur : refusé (MOD-06).

**MOD-03 : instance.**
Doit : l'assemblage donne à chaque inscription un nom d'instance (règle de MOD-01), unique dans le registre. Deux instances peuvent partager un bus ou un lien. Seul `stockage.ecrire:<espace>` est exclusif : un espace n'a qu'un écrivain (`ErreurRegistre::InstanceDupliquee`, `RessourceExclusive`).
État actuel : n'existe pas ; `superviser` accepte plusieurs appels (A:41 en a un seul).
Essai : deux instances avec `stockage.ecrire` sur le même espace : refusé ; deux instances émettant sur le même bus : acceptées.

## 3. Manifeste

Le manifeste est une valeur Rust statique fournie par le crate du module (Q-15) :

```rust
pub struct Version { pub majeur: u16, pub mineur: u16, pub correctif: u16 }
pub struct Manifeste {                         // valeur Rust statique fournie par le crate du module (Q-15)
    pub id: &'static str, pub version: Version, pub api: Version,
    pub besoins: &'static [Besoin],            // Besoin { capacite: "can.lire", role: "liaison" }
    pub dependances: &'static [Dependance],    // Dependance { id, version_min, optionnelle }
    pub fournit: &'static [&'static str],      // liens de messages offerts
    pub budgets: Budgets, pub delai_arret: Duration, pub delai_demarrage: Duration, pub battement_max: Option<Duration>,
}
pub enum EtatModule { Arrete, Demarrage, EnMarche, Degrade, EnEchec, Relance, EnArret, Quarantaine }
pub enum ErreurModule { Transitoire(String), Permanente(String), Configuration(String), Dependance(String), Ressource(String) }
pub struct Bilan { pub complet: bool, pub resume: String }
// Point d'entrée d'un module : async fn(ctx: ModuleContext) -> Result<Bilan, ErreurModule>
// ModuleContext : pret(), arret() (futur), degrade(raison), retabli(), battement(), config(cle),
//   can_lire(role, &[Filtre], Politique, capacite), can_emettre(role), lien(role), lien_fourni(nom), stockage(role),
//   compteurs(), log(...)
```

| Champ | Sens |
|---|---|
| `id` | identité (MOD-01) |
| `version`, `api` | versions du module et du contrat (MOD-02, MOD-06) |
| `besoins` | un `Besoin` par rôle : nom de capacité parmi les 8 d'ADR-0001 D5 et nom du rôle (`liaison`, `bus`, …), local à son manifeste |
| `dependances` | `Dependance { id, version_min, optionnelle }` : module requis, version minimale, présence facultative |
| `fournit` | noms des liens de messages que le module offre (MOD-31) |
| `budgets` | limites déclarées (MOD-11, MOD-34) |
| `delai_arret` | durée accordée entre la demande d'arrêt et l'interruption (MOD-21) |
| `delai_demarrage` | durée accordée entre un passage en `Demarrage` (premier lancement et chaque relance) et `ctx.pret()` ; au-delà, le module est arrêté pour de bon (ADR-0006 D1) ; nul refusé, aucun plafond (Q-46) |
| `battement_max` | si présent, silence maximal toléré entre deux `battement()` (MOD-27) |

Le type `Budgets` regroupe les budgets d'ADR-0001 D7 (files d'entrée, sessions ouvertes,
travail en cours, relances sur une fenêtre, espace disque). Sa forme exacte est fixée en phase D
(§13). Les types `Besoin` et `Dependance` ont les champs écrits dans les commentaires ci-dessus.

L'assemblage (dans `app`, ADR-0003 D3) lie chaque rôle à une ressource réelle, par exemple le
rôle `bus` de la capacité `can.lire`, lié au bus `moteur`, donne `can.lire:moteur` ; un nom de rôle est local à son manifeste. Le runtime refuse tout ce qui
n'est pas à la fois déclaré (manifeste) et lié (assemblage). Aucun fichier de configuration (Q-15).

**MOD-04 : le manifeste est complet.**
Doit : tous les champs du tableau sont renseignés ; un champ absent est une erreur de compilation (pas de `Default`).
État actuel : n'existe pas.
Essai : un manifeste qui omet `budgets` ne compile pas.

**MOD-05 : validation de l'identité.**
Doit : au démarrage, le registre refuse un `id` invalide ou déjà pris (`ErreurRegistre::IdInvalide`, `IdDuplique`).
État actuel : n'existe pas.
Essai : voir MOD-01.

**MOD-06 : compatibilité de version.**
Doit : deux versions sont compatibles si elles ont le même majeur ; tant que le majeur est 0, le même mineur aussi. Le registre refuse un module dont `api` n'est pas compatible avec l'API du runtime (`ErreurRegistre::ApiIncompatible`). La comparaison est écrite à la main (ADR-0003 D4).
État actuel : n'existe pas.
Essai : API 1.x contre runtime 2.x : refus ; 0.2 contre 0.3 : refus ; 0.2.1 contre 0.2.4 : accepté.

**MOD-07 : capacités connues.**
Doit : chaque `Besoin.capacite` est l'une des 8 de D5 (`can.lire`, `can.emettre`, `flux.abonner`, `flux.publier`, `stockage.lire`, `stockage.ecrire`, `config.lire`, `privilegie.<operation>`). Pas de joker. Toute `privilegie.*` est refusée tant que le propriétaire n'en a pas accordé (ADR-0001 D5). Aucun nom de capacité nouveau n'est introduit ici.
État actuel : n'existe pas.
Essai : capacité `can.*`, `can.ecrire` ou `privilegie.x` : `ErreurRegistre::CapaciteInconnue` ou `Privilegie`.

**MOD-08 : tous les rôles sont liés.**
Doit : chaque rôle du manifeste est lié par l'assemblage à une ressource existante ; une liaison sans besoin correspondant est refusée aussi (`ErreurRegistre::RoleNonLie`, `LiaisonSansBesoin`).
État actuel : n'existe pas.
Essai : rôle déclaré non lié ; liaison vers un bus inexistant ; liaison sans besoin : trois refus.

**MOD-09 : dépendances présentes et compatibles.**
Doit : chaque dépendance non optionnelle est inscrite et compatible avec `version_min` (MOD-06) ; une dépendance optionnelle absente n'est pas une erreur (`ErreurRegistre::DependanceAbsente`, `DependanceIncompatible`). Une dépendance n'hérite d'aucun droit de l'appelant (ADR-0001 D5).
État actuel : n'existe pas.
Essai : dépendance absente, trop ancienne, optionnelle absente (acceptée) ; plan §8.3 n° 10.

**MOD-10 : absence de cycle.**
Doit : le graphe comprend les dépendances déclarées (obligatoires et optionnelles présentes) et les arêtes de lien (MOD-31) ; il est parcouru en profondeur ; un cycle est refusé avec le chemin trouvé (`ErreurRegistre::Cycle`).
État actuel : n'existe pas.
Essai : A→B→A et auto-dépendance ; plan §8.3 n° 10.

**MOD-11 : budgets renseignés.**
Doit : chaque budget de D7 applicable aux capacités du module est renseigné. Aucune valeur par défaut tant que rien n'est mesuré (Q-06/Q-07). Aucun plafond imposé sur le nombre de modules, d'instances, de bus ou d'abonnés (OWN-07, plan §2.3.1) (`ErreurRegistre::BudgetManquant`).
État actuel : n'existe pas.
Essai : module avec `can.lire` sans budget de file : refusé.

**MOD-12 : refus typés.**
Doit : chaque refus de MOD-03 et de MOD-05 à MOD-11 est une variante de `ErreurRegistre` (14 variantes depuis D-05d), jamais une chaîne ni une panique. Le démarrage échoue en entier avant de lancer un module (rien n'est lancé à moitié).
État actuel : n'existe pas.
Essai : manifeste invalide ; plan §8.3 n° 14 ; aucun module démarré.

## 4. Cycle de vie

États (plan §2.3, plus `Quarantaine` d'ADR-0001 D7) :

**MOD-13 : huit états.**
Doit : `Arrete`, `Demarrage`, `EnMarche`, `Degrade`, `EnEchec`, `Relance`, `EnArret`, `Quarantaine`. Un module est toujours dans un seul. La cause d'un `Arrete` (arrêt normal, dépendance non prête, opérateur) est conservée avec l'état.
État actuel : n'existe pas ; `superviser` ne tient aucun état (A:15-37, ADR-0001 §1.1).
Essai : à chaque transition, l'état observé change ; état inconnu impossible (énumération fermée).

| De | Vers | Déclencheur | Qui |
|---|---|---|---|
| `Arrete` | `Demarrage` | démarrage demandé, dépendances prêtes | opérateur (assemblage) puis superviseur |
| `Demarrage` | `EnMarche` | `ctx.pret()` | module |
| `Demarrage` | `EnEchec` | `Err`, panique, délai de démarrage dépassé (ADR-0006) | superviseur |
| `Demarrage` | `EnArret` | retour `Ok` avant `pret()` | module |
| `Demarrage` | `EnArret` | arrêt demandé avant `pret()` | superviseur |
| `EnMarche` | `Degrade` | `ctx.degrade(raison)`, ou un prérequis tombé (ADR-0006 D2) | module ; orchestre |
| `Degrade` | `EnMarche` | `ctx.retabli()` et aucun prérequis tombé | module ; orchestre |
| `EnMarche`, `Degrade` | `EnEchec` | `Err`, panique, battement manqué (MOD-27) | superviseur |
| `EnMarche`, `Degrade` | `EnArret` | arrêt demandé ; retour `Ok` (MOD-26) | opérateur ou superviseur ; module |
| `EnArret` | `Arrete` | tâche terminée, ou interrompue après `delai_arret` | superviseur |
| `EnEchec` | `Relance` | erreur relançable (MOD-24), limite non atteinte | superviseur |
| `EnEchec` | `Quarantaine` | limite de relances atteinte (B-13) | superviseur |
| `EnEchec` | `Arrete` | erreur `Permanente` ou `Configuration` : arrêt, cause conservée ; reste ainsi jusqu'à décision de l'opérateur | superviseur |
| `Relance` | `Demarrage` | attente de relance écoulée (MOD-36) | superviseur |
| `Relance` | `EnArret` | arrêt demandé pendant l'attente | superviseur |
| `Quarantaine` | `Arrete` | remise à zéro explicite | opérateur |

Toute transition absente du tableau est illégale et refusée par le superviseur.
Tout état figure comme source et comme destination : aucun état orphelin (`Quarantaine` n'est
atteint depuis `EnEchec` et quitté vers `Arrete` ; `EnEchec` est atteint depuis trois états).

**MOD-14 : transitions légales seulement.**
Doit : seul le déclencheur du tableau peut provoquer une transition ; un module ne peut ni se mettre en `EnEchec` lui-même ni quitter `Quarantaine`. Il ne peut pas non plus effacer la chute d'un prérequis : `ctx.retabli()` n'efface que la dégradation qu'il a lui-même demandée (ADR-0006 D2).
État actuel : n'existe pas.
Essai : essai de toutes les paires (état, état) : seules celles du tableau passent.

**MOD-15 : ordre de démarrage et d'arrêt.**
Doit : le démarrage suit l'ordre topologique du graphe des dépendances déclarées et des arêtes de lien (MOD-10, MOD-31) ; l'arrêt suit l'ordre inverse. Un module n'est lancé qu'après que ses dépendances obligatoires et les fournisseurs de ses liens ont atteint `EnMarche`.
État actuel : n'existe pas ; `tokio::join!` lance tout en même temps (A:41).
Essai : chaîne A→B→C : démarrage C, B, A ; arrêt A, B, C (journal des états).

**MOD-16 : dépendance qui n'est pas prête.**
Doit : si une dépendance obligatoire n'atteint pas `EnMarche`, ses dépendants restent `Arrete` avec la cause (nom de la dépendance, son état). Ils ne passent jamais par `Demarrage`. Une dépendance encore en `Demarrage` à l'expiration de son `delai_demarrage` est arrêtée définitivement (`EnEchec` puis `Arrete`, sans relance, erreur `Permanente` « délai de démarrage dépassé ») ; ses dépendants sont écartés avec la raison ``prérequis `<nom>` : <état> (<raison>)``, par exemple ``prérequis `b` : Arrete (erreur permanente : délai de démarrage dépassé)`` (ADR-0006 D1).
État actuel : n'existe pas.
Essai : dépendance en `EnEchec` : dépendants `Arrete`, cause lisible ; plan §8.3 n° 10. Délai dépassé : `prerequis_jamais_pret_ecarte_ses_dependants_avec_la_raison`.

## 5. Point d'entrée et `ModuleContext`

Le point d'entrée est `async fn(ctx: ModuleContext) -> Result<Bilan, ErreurModule>` (bloc du §3).
Le contexte ne contient que les services ci-dessous. Chaque ligne donne la capacité exigée
(ADR-0001 D5), l'erreur de refus et le budget consommé (ADR-0001 D7).

| Service | Capacité exigée | Refus | Budget consommé |
|---|---|---|---|
| `pret()`, `arret()`, `degrade(raison)`, `retabli()`, `battement()` | aucune : ils n'agissent que sur l'état du module lui-même | sans objet | aucun |
| `config(cle)` | `config.lire` (sa propre configuration seulement) | `ErreurService::DroitRefuse` | aucun |
| `can_lire(role, &[Filtre], Politique, capacite)` | `can.lire:<bus>` | `DroitRefuse`, `NonLie` ; capacité de file hors du budget : `BudgetEpuise` | file d'entrée |
| `can_emettre(role)` | `can.emettre:<bus>` | `DroitRefuse`, `NonLie` | travail en cours (émissions en file) |
| `lien(role)` | `flux.publier:<lien>` pour `envoyer`, `flux.abonner:<lien>` pour `recevoir` | `DroitRefuse`, `NonLie` | sessions ouvertes, file d'entrée |
| `lien_fourni(nom)` | aucune capacité : `nom` doit être dans `fournit` du manifeste (Q-31) | `DroitRefuse` ; `BudgetEpuise` | sessions ouvertes (une par `LiensFournis`, une par extrémité sortie), file d'entrée (par extrémité sortie) |
| `stockage(role)` | `stockage.lire:<espace>` ou `stockage.ecrire:<espace>` | `DroitRefuse`, `NonLie` | espace disque, sessions ouvertes |
| `compteurs()` | aucune : lecture de ses propres compteurs (MOD-34) | sans objet | aucun |
| `log(...)` | aucune : journal de diagnostic du module, sans contenu de trame | sans objet | aucun |

`ErreurService` (`DroitRefuse`, `NonLie`, `BudgetEpuise`, `Fermee`) est l'erreur typée de refus d'un
service (ADR-0001 D5). Elle se convertit en `ErreurModule` : `DroitRefuse` et `NonLie` en
`Configuration`, `BudgetEpuise` en `Ressource`.

**MOD-17 : signature du point d'entrée.**
Doit : exactement la signature du §3 ; un module qui rend `Ok(Bilan)` s'arrête (MOD-26).
État actuel : écart, les modules rendent `Result<(), String>` (A:7, A:18, J:285).
Essai : module d'essai compilé contre la signature ; adaptateur de MOD-38.

**MOD-18 : contrôle à l'obtention de la poignée.**
Doit : le droit est vérifié quand le module appelle le service, pas à chaque trame (ADR-0001 D5). La poignée porte sa portée (bus, espace, lien). Lire n'implique jamais émettre. Les droits sont figés au démarrage, sans révocation en marche (révoquer = arrêter le module ; report motivé du plan §2.2.1, ADR-0001 D5).
État actuel : n'existe pas.
Essai : droits non modifiables après démarrage ; `can_lire` sur un bus sans `can.lire:<bus>` : `DroitRefuse` ; poignée de lecture : aucune méthode d'émission ; plan §8.3 n° 25.

**MOD-19 : aucun service global, aucune découverte.**
Doit : un module n'obtient rien d'autre que ses poignées : pas d'accès statique à la Fabric, au registre ni à un autre module. Les statiques de `signaler_pertes` (C:107-109) et `TRAMES_PERDUES` (J:17) disparaissent au profit de compteurs par module (ADR-0003 D6).
État actuel : écart, ces statiques sont partagés par tous les modules (C:107-109, J:17).
Essai : aucune API publique du runtime ne rend une poignée sans contexte ; revue des statiques du workspace.

**MOD-20 : un refus est compté et tracé.**
Doit : chaque refus incrémente un compteur du module et laisse un événement sans contenu de trame ni valeur de configuration (ADR-0001 D5).
État actuel : n'existe pas.
Essai : refus provoqué : compteur à 1, événement présent, aucun octet de trame dedans.

## 6. Arrêt coopératif

**MOD-21 : `ctx.arret()` et `delai_arret`.**
Doit : `ctx.arret()` rend un futur qui se termine quand l'arrêt est demandé. Le module a `delai_arret` (manifeste) pour finir et rendre son `Bilan`. Au-delà, la tâche est interrompue et le bilan est marqué forcé (`Bilan { complet: false, resume }` avec la mention « arrêt forcé »).
État actuel : n'existe pas ; la seule fin est le `Ok(())` du module (A:26).
Essai : module qui ignore `arret()` : interrompu après `delai_arret`, `Arrete`, bilan forcé ; plan §8.3 n° 9.

**MOD-22 : limite de l'interruption.**
Doit : l'interruption n'agit qu'à un point d'attente (`.await`). Un module qui boucle sans `.await` ou qui bloque un thread ne s'arrête pas (ADR-0001 D2, cas 4) ; le contrat ne promet pas le contraire.
État actuel : même limite aujourd'hui (aucune interruption n'existe).
Essai : documenté ; un module bloquant d'essai démontre la limite sans la cacher.

**MOD-23 : signal d'arrêt.**
Doit : le signal passe par `tokio::sync` (déjà activé, `Cargo.toml:11`), sans dépendance nouvelle. La capture de Ctrl+C reste dans `app` et appartient à B-06 ; ce contrat ne la définit pas. Elle demandera peut-être la fonctionnalité `signal` de tokio : point ouvert du coordinateur.
État actuel : n'existe pas ; `main` n'attend aucun signal (A:39-43).
Essai : B-06 ; ici, `arret()` est déclenché par le harnais (MOD-39).

## 7. Erreurs, bilan et santé

**MOD-24 : classification et relance.**
Doit : `Transitoire`, `Dependance` et `Ressource` sont relancées (dans la limite de B-13). `Permanente` et `Configuration` passent par `EnEchec` puis `Arrete`, cause conservée, sans relance. Le superviseur lit la variante ; le texte n'est que du diagnostic.
État actuel : écart, toute erreur est une `String` relancée sans limite (A:27, A:34-35).
Essai : une erreur de chaque variante : relance pour trois d'entre elles, aucune pour les deux autres.

**MOD-25 : une panique est une relance.**
Doit : une panique de la fabrique ou du corps est attrapée à la frontière de tâche et comptée comme une relance `Transitoire` (domaine 1, ADR-0001 D1). `panic = "abort"` reste interdit (`readmeIA.md:21`).
État actuel : acquis, panique devenue erreur de `JoinHandle` (A:25, A:28), tests A:72 et A:78.
Essai : ces deux tests, conservés après le déplacement du superviseur ; plan §8.3 n° 8, n° 21.

**MOD-26 : `Ok` est un arrêt définitif.**
Doit : un `Ok(Bilan)` arrête le module sans relance, état `EnArret` puis `Arrete`. Le `Bilan` est conservé dans l'historique.
État actuel : acquis, `Ok(Ok(())) => break` (A:26).
Essai : module qui rend `Ok` : un seul appel, pas de relance.

**MOD-27 : battement facultatif.**
Doit : si `battement_max` est présent, `ctx.battement()` doit être appelé au moins une fois par `battement_max` ; sinon le superviseur compte une défaillance (`Transitoire`) et le module passe en `EnEchec`. Sans `battement_max`, aucun contrôle. Cette détection n'agit qu'à un point d'attente (MOD-22).
État actuel : n'existe pas.
Essai : horloge en pause : battement manquant détecté à l'instant exact ; module bien portant : aucun faux positif.

**MOD-28 : le bilan.**
Doit : `Bilan { complet, resume }` résume la fin d'un module. `complet = false` si des pertes ou une interruption forcée ont eu lieu ; jamais de succès nu après des pertes. Le détail (compteurs, trous, état) reste dans le journal ; son résumé va dans `Bilan` (JRN-22, `docs/JOURNAL_STORAGE_SPEC.md`).
État actuel : écart, `enregistrer` rend `Ok(())` même après des pertes (J:285, JRN-22).
Essai : après une perte injectée, le bilan de l'enregistreur est `complet: false`.

## 8. Liens de messages

Un module qui `fournit` un lien ou en consomme un utilise l'API de transport :

```rust
pub trait PointAcces: Send {
    fn taille_max(&self) -> usize;
    fn envoyer(&mut self, message: &[u8], echeance: Duration) -> impl Future<Output = Result<(), ErreurTransport>> + Send;
    fn recevoir(&mut self, echeance: Duration) -> impl Future<Output = Result<Vec<u8>, ErreurTransport>> + Send;
}
pub enum ErreurTransport { Echeance, Ferme, TropGrand, Refus }
```

**MOD-29 : messages bornés.**
Doit : seuls des messages bornés passent (pas de flux d'octets) ; l'adresse est fixée quand le module obtient `lien(role)`. `envoyer` refuse un message plus grand que `taille_max()` (`TropGrand`). Chaque attente a une échéance (`Echeance`) : aucune attente sans limite.
État actuel : n'existe pas.
Essai : message de `taille_max() + 1` : `TropGrand` ; échéance écoulée avec horloge en pause : `Echeance`.

**MOD-30 : droits des liens.**
Doit : `flux.publier:<lien>` autorise `envoyer` ; `flux.abonner:<lien>` autorise `recevoir`. Sans aucun des deux droits, `lien(role)` rend `ErreurService::DroitRefuse` ; avec un seul, l'opération non permise rend `ErreurTransport::Refus`. Sans lien lié : `NonLie`.
État actuel : n'existe pas.
Essai : poignée sans `flux.publier` : `envoyer` rend `ErreurTransport::Refus` ; sans aucun des deux droits, `lien(role)` rend `ErreurService::DroitRefuse`.

**MOD-31 : fournir un lien.**
Doit : un pack qui `fournit` un lien le déclare au manifeste ; l'assemblage câble ce lien vers les modules qui le consomment, par un rôle lié. Un lien câblé crée une arête d'ordre du fournisseur vers le consommateur. Les files du lien sont bornées (budget « file d'entrée »). File pleine : refus explicite, jamais d'attente sans borne. Aucun pack n'en tire un autre par code : seule la dépendance déclarée les relie.
État actuel : n'existe pas.
Essai : plan §8.3 n° 27 : un pack ajouté sans modifier le runtime ; file pleine : refus compté.

**MOD-32 : lien virtuel de remplacement.**
Doit : en essai, un lien virtuel remplace le lien réel sans changer le code du module ni l'orchestration. Un passage en virtuel ne prouve rien sur du matériel.
État actuel : n'existe pas.
Essai : même scénario sur deux implémentations de `PointAcces` ; plan §8.3 n° 29.

**MOD-33 : aucun type réseau.**
Doit : le contrat ne contient aucun type de socket, de descripteur ni d'adresse IP, et n'ouvre aucun port (`AGENTS.md` §4, C-03).
État actuel : acquis, rien de tel dans C, A ni J (aucun usage de `std::net`).
Essai : recherche de `std::net`, `TcpListener`, `UdpSocket` dans le workspace : aucune occurrence.

## 9. Budgets

**MOD-34 : trois compteurs par budget.**
Doit : chaque budget (ADR-0001 D7) a une limite déclarée au manifeste et trois compteurs : valeur courante, maximum atteint, refus. `ctx.compteurs()` donne un instantané de ses propres compteurs seulement ; l'instantané complet est réservé à l'assemblage.
État actuel : n'existe pas ; seuls des statiques globaux de pertes existent (C:107-109, J:17).
Essai : monter un budget jusqu'à la limite : courant, maximum et refus évoluent ; un module ne voit pas les compteurs d'un autre.

**MOD-35 : comportement à l'épuisement.**
Doit : comme ADR-0001 D7 : file télémétrie, le plus ancien est perdu, compté et marqué comme trou ; file strict, échec explicite (frein optionnel, voir `docs/CAN_FABRIC_SPEC.md`) ; sessions, travail en cours : nouvelle demande refusée (`BudgetEpuise`), l'existant continue ; relances : quarantaine ; espace disque : écriture refusée. Il n'y a pas de limite dure de mémoire ou de CPU (ADR-0001 D7).
État actuel : n'existe pas ; la file `canal` perd les plus anciens messages (C:71-74).
Essai : un essai par ligne du tableau d'ADR-0001 D7 ; plan §8.3 n° 6.

## 10. Superviseur

**MOD-36 : ce qui reste de `superviser`.**
Doit : l'attente de relance garde le comportement actuel : 100 ms au départ (A:20), doublée à chaque échec (A:35), plafond de 30 s (A:35), remise à 100 ms si le module a tourné plus de 60 s (A:31-33). Ces trois constantes sont celles du code ; toute autre valeur est « à mesurer (Q-06/Q-07) ».
État actuel : acquis dans `superviser` (A:15-37), tests A:94 (`relance_apres_erreur`), A:145, A:169.
Essai : les tests existants `attente_repart_a_100ms_apres_une_longue_marche` et `attente_plafonnee_a_30s`, conservés.

**MOD-37 : ce que B-13 ajoute.**
Doit : états (MOD-13), limite de relances sur une fenêtre, quarantaine (ADR-0001 D7), historique de relances et de santé par module, distinction entre santé du processus et santé du module (plan §2.3). Les valeurs de limite et de fenêtre sont « à mesurer (Q-06/Q-07) ».
État actuel : écart, relance sans limite (A:15-37, ADR-0001 §1.1).
Essai : au-delà de la limite : `Quarantaine`, plus de relance automatique ; historique consultable.

**MOD-38 : adaptation des modules actuels.**
Doit : un module actuel `Result<(), String>` se branche par un adaptateur : `Ok(())` devient `Ok(Bilan)` ; `Err(texte)` devient `ErreurModule::Transitoire(texte)` (comportement actuel : relance, A:27). L'adaptateur appelle `pret()` avant de lancer le module.
État actuel : écart, A:7, A:18, J:285.
Essai : `adaptateur_garde_le_comportement_ancien` (`crates/runtime/src/superviseur.rs`). `app` n'utilise plus `adapter` depuis D-08d (`module_exemple` retiré, Q-43).

## 11. Harnais et conformité (Q-13)

**MOD-39 : runtime d'essai.**
Doit : un runtime d'essai (phase D) démarre des modules avec des bus et des liens virtuels, horloge en pause, sans port ni système d'exploitation particulier.
État actuel : fait (D-06b). `fluxrust_runtime::harnais` : `Banc::monter(PlanEssai)` monte des bus virtuels, des liens, des espaces et des modules par le vrai `Orchestre` ; `demonter` rend un `RapportBanc`. Horloge en pause exigée de l'appelant, non vérifiée. Essai : `banc_demarre_et_arrete_un_module_vide`.
Essai : le harnais lui-même démarre et arrête un module vide.

**MOD-40 : essais de droits.**
Doit : pour chaque capacité de D5 : accès déclaré et lié accepté ; accès non déclaré refusé ; accès déclaré mais non lié refusé ; refus compté et tracé (MOD-20).
État actuel : fait (D-06b). Accordé : `chaque_capacite_declaree_et_liee_est_accordee`. Non déclaré : `chaque_service_sans_besoin_declare_est_refuse_compte_et_trace`. Déclaré non lié : `besoin_declare_non_lie_refuse_le_banc` (par le banc, un refus d'assemblage `RoleNonLie` ; `ErreurService::NonLie` reste couvert dans `contexte.rs`). Aussi : `droit_de_lire_ne_donne_pas_celui_d_ecrire`, `module_n_atteint_pas_les_ressources_d_un_autre`.
Essai : plan §8.3 n° 4, n° 25.

**MOD-41 : essais de manifeste invalide.**
Doit : un essai par variante de `ErreurRegistre` (MOD-03, MOD-05 à MOD-11) ; aucun module ne démarre.
État actuel : fait (D-06b). `chaque_variante_du_registre_refuse_le_banc` : un test à 14 cas, gardé par un `match` sans bras `_`.
Essai : plan §8.3 n° 10, n° 14.

**MOD-42 : essai d'arrêt sous délai.**
Doit : l'arrêt est traité dans chaque état où une tâche existe (`Demarrage`, `EnMarche`, `Degrade`, `Relance`). Un module qui répond à `arret()`, un qui l'ignore, un qui panique pendant l'arrêt : état final `Arrete`, dans le délai, bilan correct.
État actuel : fait (D-06b). `arret_dans_chaque_etat_rend_arrete_dans_le_delai`, `module_sourd_est_interrompu_au_delai`, `panique_pendant_l_arret_rend_arrete_avec_bilan_incomplet`.
Essai : plan §8.3 n° 9, n° 12.

**MOD-43 : panique contenue.**
Doit : une panique dans un module ne relance aucun autre module (domaine 1). La limite de D2 est écrite dans l'essai : un abort ou un blocage de thread ne sont pas couverts.
État actuel : fait (D-06b). `panique_d_un_module_ne_relance_pas_l_autre` (limite de D2 écrite dans l'essai), `panique_relance_avec_attente_croissante_puis_quarantaine`.
Essai : deux modules ; l'un panique ; l'autre n'est pas relancé ; plan §8.3 n° 8, n° 21.

**MOD-44 : scénarios du plan §8.3.**
Doit : le harnais couvre les scénarios n° 4 (accès non autorisé), 8 (panique, relance, backoff), 9 (arrêt non répondu), 10 (dépendance absente, cyclique, incompatible, en échec), 12 (annulation à chaque phase), 14 (manifeste invalide), 21 (panique isolée), 25 (accès à un autre module) et 27 (pack ajouté sans modifier le runtime).
État actuel : fait (D-06b). Table `TABLE` de `harnais.rs`, liée à la compilation ; essai `table_des_scenarios_sans_ligne_vide`. Noms : « Précisions de la phase D (D-06b) ».
Essai : une table scénario → essai du harnais, sans ligne vide.

## 12. Table de couverture

| Exigence du plan | MOD |
|---|---|
| §2.2 : identité et version stables | MOD-01, MOD-02 |
| §2.2 : manifeste et capacités déclarées | MOD-04, MOD-07 |
| §2.2 : dépendances et compatibilité | MOD-06, MOD-09, MOD-10 |
| §2.2 : configuration validée | MOD-08 (rôles liés), `config.lire` au §5 ; format de fichier : hors programme (Q-15) |
| §2.2 : `ModuleContext` avec services autorisés | MOD-17, MOD-18, MOD-19 |
| §2.2 : phases de cycle de vie explicites | MOD-13, MOD-14, MOD-15 |
| §2.2 : annulation et arrêt borné | MOD-42, MOD-21, MOD-22, MOD-23 |
| §2.2 : erreurs structurées et santé | MOD-24, MOD-27, MOD-28 |
| §2.2 : propriété des ressources et nettoyage | MOD-21 (bilan forcé), MOD-34 ; nettoyage des ressources d'une tâche interrompue : point ouvert §13 |
| §2.2.1 : identité, version, instance ; portée tenant/espace de travail | MOD-01, MOD-02, MOD-03 ; portée tenant : hors programme (un seul espace) |
| §2.2.1 : manifeste de capacités, refus par défaut, contrôle aux frontières | MOD-07, MOD-08, MOD-18 |
| §2.2.1 : services nommés, aucun accès global | MOD-19 |
| §2.2.1 : lecture n'implique pas écriture | MOD-18 |
| §2.2.1 : espaces de configuration et de stockage propres | MOD-08, MOD-18 (`stockage(role)`, ADR-0001 D5) |
| §2.2.1 : portée des abonnements et des sujets | MOD-18, MOD-30 |
| §2.2.1 : délégation explicite des dépendances | MOD-09 |
| §2.2.1 : refus auditables sans fuite | MOD-20 |
| §2.2.1 : révocation en marche | report motivé : MOD-18 (ADR-0001 D5 : révoquer = arrêter) |
| §2.3 : états et transitions légales | MOD-13, MOD-14 |
| §2.3 : politique de relance et backoff borné | MOD-36 |
| §2.3 : observation des paniques | MOD-25 |
| §2.3 : battements et délais | MOD-27 |
| §2.3 : classification des défaillances | MOD-24 |
| §2.3 : limite de relances et quarantaine | MOD-37 |
| §2.3 : démarrage et arrêt selon les dépendances | MOD-15, MOD-16 |
| §2.3 : arrêt sûr et escalade de délai | MOD-21 |
| §2.3 : historique par module | MOD-37 |
| §2.3 : santé du processus distincte de celle du module | MOD-37 |

## 13. Points ouverts

- Cascade quand une dépendance obligatoire tombe en marche : **fermé** (Q-28, ADR-0006 D2, D-05b3) : ses dépendants passent `Degrade`.
- Réserve d'exécution du superviseur et de l'arrêt (plan §2.2.3) : aucune garantie dans un seul
  runtime ; à étudier (ADR-0001 §5).
- Contrôle de D6 (un module n'appelle pas `std::fs`, `std::net`, `rusqlite`) : lints clippy
  `disallowed_types` et `disallowed_methods`, contrôle des dépendances des crates de modules.
- Forme exacte de `Budgets`, de `Besoin` et de `Dependance` : **fermé** pour la forme (D-02, `crates/core/src/manifeste.rs` ; `Budgets` : voir « Précisions de la phase D (D-02) » ci-dessous). Les valeurs des budgets restent à proposer après mesures (D-09b, Q-43).
- Échéance de `pret()` : **fermé** (Q-27, ADR-0006 D1, D-05b3) : champ `delai_demarrage` du manifeste.
- Nettoyage des ressources d'un module interrompu : le contrat repose sur `Drop` ; à vérifier avec le journal.
- Fonctionnalité `signal` de tokio pour Ctrl+C (B-06) : **fermé** (Q-25) : acceptée ; le `Cargo.toml` racine la porte.

## Précisions de la phase D (D-02, relu par Fable, 21/12/2026)

- `Budgets` : six champs (`file_entree`, `sessions`, `travaux`, `relances`, `fenetre_relances`, `disque_octets`), sans `Default` ; une valeur nulle vaut « non renseigné » et n'est exigée que pour les capacités qui consomment ce budget.
- `IdDuplique` : deux manifestes **différents** de même `id`. Le même manifeste sous deux noms d'instance est permis (MOD-03).
- Ressource d'un lien : `<instance>.<lien>` ; les noms de `fournit` suivent `nom_valide` (pas de point).
- `config.lire` n'a pas de liaison : sa ressource est l'instance.
- Une liaison vers une ressource inexistante, ou deux liaisons pour un même rôle, sont refusées (`RoleNonLie`, `LiaisonSansBesoin`).
- Compatibilité d'API : le runtime doit être au moins à la version visée par le module (`API.satisfait(manifeste.api)`).
- Erreur ou panique alors que l'arrêt est déjà demandé : traitée comme une erreur pendant l'arrêt, bilan incomplet, sans relance (D-03a).
- Le battement est surveillé dès le lancement, donc aussi en `Demarrage` : un module qui déclare `battement_max` et reste bloqué avant `pret()` est mis en échec (lève en partie le point ouvert « échéance de `pret()` »).
- `Reglages::du_manifeste` dérive les réglages du superviseur du manifeste ; l'historique des transitions est borné à 32 entrées.
- `Suivi::attendre(etat)` observe l'état courant : un état traversé brièvement peut ne pas être vu ; l'historique fait foi.

## Précisions de la phase D (D-03b, orchestration et arrêt ordonné)

- `Plan.prerequis` (`registre.rs`) : par inscription, les instances de ses dépendances obligatoires et les fournisseurs de ses liens. Une dépendance optionnelle pèse sur l'ordre du plan sans être un prérequis.
- Un module n'est lancé que si ses prérequis sont en marche (`EnMarche`) ou `Degrade`. Sinon il est écarté, avec la raison, et ne passe jamais par `Demarrage` (MOD-16). Un écartement se propage à ses dépendants.
- Un prérequis qui est passé par `EnMarche` puis a fini avant d'être vu compte comme en marche : l'historique de sa santé fait foi (`prerequis_en_marche`, `orchestre.rs`).
- Arrêt en ordre inverse du plan (D-05a), un module après l'autre ; les prérequis précédant toujours leurs dépendants dans le plan, un module est arrêté avant ses prérequis : le suivant n'est arrêté qu'une fois le précédent fini, avec le délai de son manifeste appliqué par son superviseur.
- Lancement non séquentiel (D-05a, corrige D03B-01) : chaque module attend ses propres prérequis, et seulement eux. Un module sans `battement_max` qui n'appelle jamais `pret()` retient seulement ceux qui en dépendent, jusqu'à l'expiration de son délai de démarrage (D-05b3). Les prérequis d'un même module sont attendus l'un après l'autre (D05A-02, limite connue). Aucun ordre de lancement n'est promis entre modules sans lien.
- Si l'`Orchestre` est lâché sans appeler `arreter`, les supervisions déjà lancées continuent (aucun `Drop` ne les arrête), et plus aucun module n'est lancé (D-05a, D03B-03).

## Précisions de la phase D (D-06a, liens de messages, relu par Fable, 21/12/2026)

- `PointAcces` et `ErreurTransport` sont dans `fluxrust-core` (ADR-0003 D1), comme `CanDriver` ; les packs les importent de `fluxrust_core`. `Lien`, `lien_memoire`, `lien_virtuel` sont dans le runtime (`liens.rs`).
- File pleine à l'envoi (Q-30, décidé par le propriétaire) : `envoyer` attend une place au plus `echeance`, puis rend `Echeance` et compte `files_pleines` ; une échéance nulle réussit si une place est libre. `Refus` reste réservé aux droits (MOD-30, D-05b) et n'est jamais rendu aujourd'hui.
- `Ferme` en réception n'arrive qu'une fois la file vidée ; à l'envoi, aussitôt.
- Un message vide est permis et occupe une place ; `taille_max` 0 est permis (seul le vide passe).
- Annulation : un `recevoir` abandonné ne perd aucun message (le colis retenu est rendu à l'appel suivant, une seule fois, après le seul reste de latence) ; un `envoyer` abandonné n'a rien envoyé et ne touche aucun compteur.
- Le lien virtuel ne simule que la latence fixe et la perte au pour-mille (graine, nom et côté de l'extrémité) ; ni gigue, ni duplication, ni réordonnancement, ni altération, ni coupure. Il ne prouve rien sur du matériel. Il retient jusqu'à `capacite + 1` messages par sens : mémoire au pire `(capacite + 1) × taille_max` par sens (`capacite × taille_max` en mémoire).
- Décidé pour D-05b : le fournisseur obtient son extrémité par `ctx.lien_fourni(nom)` (Q-31) ; un lien consommé par plusieurs modules donne une paire point à point par consommateur (Q-32).

## Précisions de la phase D (D-05b1, droits et budgets du CAN, niveau 3, 21/12/2026)

- `can_lire(role, filtres, politique, capacite)` est asynchrone et rend un `AbonnementModule` ; il n'a pas d'échéance propre (le module le borne par `ctx.arret()` ou son battement). Il consomme une `session` et `capacite` de `file_entree`. `can_emettre(role)` est synchrone, rend un `EmetteurModule` et ne prend aucun budget à l'obtention.
- Un rôle absent ou déclaré pour une autre capacité : `DroitRefuse` (lire n'implique jamais émettre). Un rôle déclaré sans ressource, lié à un bus absent, ou dont le droit ne correspond pas à la capacité du besoin : `NonLie`.
- Conversions : `Fermee` (lancement terminé, bus arrêté, `Fabric` lâchée, orchestre arrêté) → `ErreurModule::Dependance` (relançable) ; `DroitRefuse` et `NonLie` → `Configuration` (non relançable) ; `BudgetEpuise` → `Ressource` (relançable).
- `can_lire` refuse par `BudgetEpuise` plus de 32 filtres ou une capacité supérieure à 65 536 (plafonds de sûreté contre l'attaque A2 et l'avortement du processus A8 ; à revoir en D-09).
- Budget `travaux` épuisé : `ErreurEmission::FilePleine`, compté dans `travaux.refus` (Q-35). Sens de `travaux` : voir les précisions D-05d.
- `CompteursModule` : cinq `CompteurBudget` (limite, courant, maximum, refus) plus `refus_droits` et `indisponibles`. `disque_octets` n'a que sa limite jusqu'à D-05b2. `relances.courant` est la valeur vue au dernier échec (elle ne redescend pas quand la fenêtre glisse) ; `relances.refus` compte les quarantaines. Le maximum de `sessions` peut compter une demande ensuite refusée pour `file_entree`.
- `EvenementRefus` : service, rôle pris au manifeste (jamais le texte du module), erreur, instant ; 32 événements par module. Un contexte d'un lancement mort compte ses refus sans les tracer.
- Les poignées meurent à la fin du lancement qui les a obtenues et restent vivantes pendant `delai_arret`. Émettre sur une poignée morte : `DroitRefuse`, `refus_droits` compté ; lire : `Ferme`. Une émission déjà commencée quand le témoin s'éteint va au bout (bornée par `travaux`).
- Pas d'écho (un module ne relit jamais ses émissions), pas de filtre accordé (`accordes` vide, Q-35). `superviser` seul donne un contexte sans aucun droit.
- Frontière d'API, pas de sécurité : un module Rust du même processus peut la contourner par `unsafe`, un statique, `std::fs`, `std::net` ou `exit`. Elle ne vaut que si chaque pack est audité (Q-35, Q-49 : « Liste d'audit des packs », en fin de document).

## Précisions de la phase D (D-05d, 22/12/2026)

- `travaux` borne les émissions du module dont l'appel n'est pas revenu ou dont la demande est encore dans la file du bus ; il ne borne pas le débit. Après un `Echeance`, la part reste prise jusqu'à ce que le bus retire la demande : réémettre aussitôt peut rendre `FilePleine`, compté dans `travaux.refus` (Q-44).
- Plafonds de sûreté du manifeste (Q-40) : `delai_arret` ≤ 60 s et `battement_max` ≤ 60 s, borne incluse. Au-delà : `ErreurRegistre::DureeHorsBornes { id, champ }` (`"delai_arret"` nommé d'abord, puis `"battement_max"`). Battement plus lent que 60 s : `battement_max: None`. Durées nulles acceptées. MOD-12 : 14 variantes.
- A7b : `battement_max = Some(Duration::MAX)` faisait paniquer la supervision ; fermé pour tout manifeste par le plafond, corrigé en D-05b3 pour `superviser` appelé seul (`checked_add`).
- `can_lire` garde son contrat : il attend tant que la file de commandes du bus est pleine, rend `Fermee` si le bus tombe pendant l'attente. Un `can_lire` oublié laisse un abonnement ouvert jusqu'à la purge et garde sa `session` : il ne pénalise que son module.
- Un module dont un `Waker` panique perd son abonnement ou sa réponse, sans toucher le bus ni les autres modules.
- Reste : aucun contrôle de la somme des `travaux` contre `capacite_emission` ; aucun budget de débit ; une demande morte garde sa place et sa part jusqu'à son tour ; `std::mem::forget` du futur d'`emettre` perd la part du module pour toujours (lui seul).
- Liste d'audit des packs : points 12 à 15 ajoutés (Q-49), voir « Liste d'audit des packs ».

## Précisions de la phase D (D-05b2, liens, stockage, configuration, niveau 3, 22/12/2026)

- `ctx.lien(role)` est synchrone et rend un `LienModule` (`PointAcces`). Ses droits sont les capacités `flux.*` du rôle : `envoyer` exige `flux.publier`, `recevoir` exige `flux.abonner`. L'opération non permise rend `ErreurTransport::Refus`, comptée dans `compteurs().refus` de la poignée et dans `refus_droits` du module, sans événement ; rien n'est envoyé ni retiré. File pleine : `Echeance` (Q-30).
- Une seule extrémité ouverte par lien et par consommateur : un second `lien()` tant que la première vit rend `BudgetEpuise` (`sessions.refus`). Deux rôles d'un même consommateur liés au même lien partagent cette extrémité.
- `ctx.lien_fourni(nom)` (Q-31) rend un `LiensFournis` si `nom` est dans `fournit`, sinon `DroitRefuse`. Chaque `LiensFournis` ouvert prend une `session` du fournisseur (`BudgetEpuise` au-delà), rendue quand il est lâché. `consommateurs()` donne les instances consommatrices dans l'ordre des inscriptions (liste vide si personne ne consomme le lien). `suivant(echeance)` rend `(consommateur, LienModule)` pour chaque extrémité déposée (une paire par consommateur, Q-32), `Ok(None)` à l'échéance, `Fermee` si le lancement est terminé ; il est sûr à l'annulation. Le fournisseur a les deux sens. `BudgetEpuise` de `suivant` laisse l'extrémité en attente.
- Relances : un consommateur relancé dépose une nouvelle extrémité sous le même nom, et l'ancienne extrémité du fournisseur rend `Ferme`. Un fournisseur relancé ferme l'extrémité du consommateur (`Ferme`), qui doit la lâcher puis rappeler `lien(role)`. Une extrémité déposée puis lâchée avant d'être prise sort quand même chez le fournisseur, morte (`Ferme`), jusqu'au `lien()` suivant qui la remplace.
- Budgets : chaque `LienModule` prend 1 `session`, et `capacite` de `file_entree` s'il peut lire (toujours côté fournisseur). Le budget `sessions` d'un fournisseur couvre donc ses `LiensFournis` ouverts plus ses extrémités. `Stockage` prend 1 `session`. Un lien ne consomme pas `travaux`. Le lien virtuel retient `capacite + 1` messages par sens ; le budget compte `capacite`.
- Registre (`budgets_requis`) : `sessions` est exigé pour `can.lire`, `flux.abonner`, `flux.publier`, `stockage.lire`, `stockage.ecrire` ou un `fournit` non vide ; `file_entree` pour `can.lire`, `flux.abonner` ou un `fournit` non vide. Écart gardé : `travaux` reste exigé pour `flux.publier` alors qu'un lien n'en consomme pas.
- `ctx.stockage(role)` rend un `Stockage` : `dossier()` (chemin donné par l'assemblage), `ecriture()`, `limite_octets()` (budget `disque_octets`, 0 sans `stockage.ecrire`), `declarer_occupation(octets)`. Le runtime ne crée, ne lit et ne mesure rien sur le disque (Q-35) : l'occupation est la parole du module. `disque_octets` est un seul compteur par module, commun à tous ses `Stockage` : chaque déclaration remplace la précédente, le module déclare donc son total. Au-delà de la limite : `BudgetEpuise` et `disque_octets.refus` ; le module ne doit plus écrire (MOD-35). `courant` garde la dernière valeur quand le `Stockage` est lâché. Ferme le point « forme de la poignée de stockage » du §13.
- `ctx.config(cle)` rend `Ok(Some(valeur))`, `Ok(None)` si la clé n'existe pas, `DroitRefuse` sans besoin `config.lire`. Les valeurs sont données par instance dans `ModuleALancer.config` (Q-15). Ni clé ni valeur dans un événement, une trace ou une erreur.
- `EvenementRefus.service` prend aussi `"lien"`, `"lien_fourni"`, `"stockage"`, `"config"`. Pour `"lien_fourni"` et `"config"`, `role` vaut toujours `None` : le texte demandé n'est jamais comparé.
- Poignées d'un lancement terminé : `envoyer` et `recevoir` rendent `Refus` (un message arrivé pendant l'attente est jeté) ; `declarer_occupation`, `suivant` et les quatre services rendent `Fermee`. `dossier()` reste lisible. Une poignée de lien gardée après la fin de son lancement garde la case : le lancement suivant du même consommateur lit `BudgetEpuise`. Le module ne pénalise que lui.
- Assemblage : `Ressources.liens` porte un `LienAssemble { ressource: "<fournisseur>.<nom>", genre }` par lien consommé (`GenreLien::Memoire` ou `GenreLien::Virtuel`, MOD-32) ; les mêmes réglages servent à chaque paire du lien ; un réglage que personne ne consomme est ignoré. Contrôles de `Orchestre::demarrer`, avant tout lancement :
  - deux réglages du même lien : `RessourceExclusive` ;
  - lien consommé sans réglage, ou réglage invalide : `RoleNonLie` du premier consommateur ;
  - dossier d'espace relatif ou contenant `..`, deux espaces de même nom, deux dossiers égaux ou imbriqués : `RessourceExclusive` (nom de l'espace).
  Le message de `RessourceExclusive` (« a deux écrivains ») est inexact pour ces cas (Q-46). Les dossiers se comparent par leur texte, sans accès au disque : les liens symboliques ne sont pas vus (`app` est de confiance).
- Une table par lien fourni (un `watch` par ressource `<fournisseur>.<nom>`), sans `Mutex` : `lien()` ne réveille que les `LiensFournis` de son lien. Ce réveil est gardé : un `Waker` de fournisseur qui panique ne touche pas le consommateur du même lien, et les fournisseurs des autres liens ne sont pas concernés. La panique attrapée n'est pas comptée. Lâcher un `LienModule` ne réveille personne. Réveil piégé entre les deux bouts d'un même lien (files du lien) : classe D05D-11, couverte par le point 12 de la liste d'audit (Q-49).
- Limite connue (multi-thread) : un `LiensFournis` gardé par une sous-tâche détachée d'un lancement qui finit peut prendre une extrémité à l'instant où le témoin s'éteint ; la poignée obtenue est morte (`Refus`). Les effets restent entre les deux bouts du lien (liste d'audit, point 5).
- Un fournisseur appelle `pret()` avant d'attendre `suivant` : ses consommateurs ne sont lancés qu'une fois le fournisseur en marche (MOD-31).
- Types publics ajoutés sans ADR (services déjà au contrat §5, `lien_fourni` par Q-31) : `LienModule`, `LiensFournis`, `Stockage`, `GenreLien`, `LienAssemble`, champs `Ressources.liens` et `ModuleALancer.config`. `API` reste 0.1.0 (Q-46).
- À corriger dans `liens.rs` quand le fichier sera ouvert : le commentaire de `CompteursLien::refus` dit « toujours 0 dans ce paquet » ; un `LienModule` y met désormais ses `Refus` (MOD-30).

## Précisions de la phase D (D-05b3, délai de démarrage et cascade, niveau 2, ADR-0006, 21/12/2026)

- Le délai de démarrage est compté à chaque lancement, depuis le passage en `Demarrage` (premier lancement et relances). Après `pret()` il ne coûte plus rien. Délai et battement au même instant : le délai gagne, sans relance.
- Délai dépassé : tâche interrompue, poignées mortes, `Demarrage` → `EnEchec` → `Arrete`, raison « erreur permanente : délai de démarrage dépassé », pas de bilan, aucun échec compté dans la fenêtre. Le constat et le passage en `EnEchec` sont faits d'un seul geste : un `pret()` arrivé après l'échéance est refusé (D05B3-01).
- Le délai n'agit qu'à un point d'attente (MOD-22). La minuterie a une résolution d'une milliseconde : un `pret()` dans la dernière milliseconde n'est pas garanti.
- `Reglages.delai_demarrage` est une `Option` : `superviser` seul peut ne pas borner le démarrage (`None`). Par l'orchestre, c'est toujours `Some` (manifeste).
- Délai nul refusé à l'assemblage : `ErreurRegistre::DureeHorsBornes { id, champ: "delai_demarrage" }`, contrôlé après `delai_arret` et `battement_max`. Aucun plafond (à décider en D-09) ; un délai qui déborde vaut « pas de minuterie ». `API` reste 0.1.0 (Q-46). MOD-12 : toujours 14 variantes.
- Un prérequis est « tombé » s'il est en `Demarrage` (relance), `EnEchec`, `Relance`, `Quarantaine`, ou `Arrete` sans bilan. `EnMarche`, `Degrade`, `EnArret` et `Arrete` avec bilan (fin normale, arrêt demandé, erreur pendant l'arrêt) ne sont pas une chute (Q-34).
- Un dépendant en marche dont un prérequis est tombé est `Degrade`, raison `prérequis tombé : a, b`, suivie de ` ; <raison du module>` s'il a aussi demandé `degrade`. Il n'est ni arrêté ni relancé. La liste des prérequis tombés survit à sa propre relance (`Degrade` dès son `pret()`) ; sa raison demandée, non.
- Un prérequis `Degrade` n'est pas tombé : pas de propagation d'étage en étage.
- Prérequis en quarantaine, arrêté sur erreur, ou dont le délai est dépassé pendant une relance : ses dépendants restent `Degrade` jusqu'à une action de l'opérateur (Q-47).
- Un dépendant pas encore lancé dont un prérequis est déjà passé par `EnMarche` puis mort est lancé quand même (règle D-03b) et devient `Degrade` dès son `pret()`.
- Raison d'écartement : ``prérequis `<nom>` : <état>``, suivie de ` (<raison>)` si la santé du prérequis en porte une.
- Un second `ctx.degrade(raison)` en `Degrade` met la raison à jour. `degrade` avant `pret()` est sans effet.
- `Sante.raison` est un texte, pas une preuve : un module peut écrire lui-même « prérequis tombé : x ». La santé du prérequis fait foi. Il ne peut pas masquer une chute réelle.
- Les veilleurs (une tâche par prérequis qui a un dépendant) sortent dès l'arrêt demandé : pendant l'arrêt ordonné, plus rien n'est signalé. Ils sortent aussi si l'orchestre est lâché sans `arreter` : la santé des dépendants se fige alors (`Degrade` gardé à tort, ou chute non vue).
- Arrêt d'un prérequis seul par son `Suivi` alors qu'il est en panne : pendant l'attente de relance, ses dépendants restent `Degrade` ; pendant le `Demarrage` de la relance, ils reviennent `EnMarche`. À revoir avec la remise en marche par l'opérateur (Q-36).
- A7b : fermé aussi pour `superviser` seul. Un `battement_max` qui déborde vaut « aucune surveillance ».

## Précisions de la phase D (D-06b, harnais d'essai et de conformité, niveau 2, 22/12/2026)

- Le harnais est le module public `fluxrust_runtime::harnais`, toujours compilé, sans `pub use` : un pack écrit `fluxrust_runtime::harnais::…`, et seulement dans ses essais (A1, A2). Ferme le point ouvert d'ADR-0003 §5 : ni crate à part, ni option cargo (Q-20). Aucun ADR (A13).
- Types publics ajoutés : `BusEssai`, `PlanEssai`, `ErreurBanc`, `Banc`, `RapportModule`, `RapportBanc`, `Ecart`. Fonctions : `module_essai`, `ecarts_de_conformite`. `API` reste 0.1.0.
- `orchestre.rs` gagne un accesseur `pub(crate) compteurs_partages` (A8) : c'est le seul interne lu par le harnais. Les compteurs se lisent après l'arrêt.
- `Banc::monter` : `Fabric::new(Horloge::avec_epoque(0))`, un `ReseauVirtuel` par bus (non relançable, pas de pilote fautif, A4), puis `Orchestre::demarrer`. Erreurs : `ErreurBanc::Reseau`, `Bus` ou `Assemblage`. Toute sortie en erreur arrête la `Fabric` déjà montée avant de rendre : aucune tâche ne reste (essai `att_monter_en_erreur_ne_laisse_aucune_tache`). À appeler dans un runtime tokio.
- L'horloge doit être en pause (`#[tokio::test(start_paused = true)]`). Le harnais ne la met pas en pause et ne le vérifie pas (A3) : sans pause, tout marche en temps réel. Reproductible à un seul thread seulement.
- `BusEssai::neutre(nom, graine)` porte des données d'essai, pas des cibles (A12, Q-43, OWN-08) : `ReglagesVirtuels::neutres(64, false)`, `capacite_emission` 16, `delai_frein` nul, `attente_reconnexion` 10 ms, `seuil_degrade` 3, `backend_id` = `nom`.
- `Banc::attendre(instance, etat, limite)` voit l'état courant. Tant que le module n'est pas lancé, il sonde une fois par milliseconde simulée (A9). Instance inconnue ou module écarté : `false` à la limite ; supervision finie sans l'état : `false` aussitôt. Le sondage coûte du temps réel : environ 24 µs par milliseconde simulée (une mesure, en debug, sur le poste de relecture). La limite est ramenée à 3600 s simulées (`LIMITE_MAX`, constante de structure) : sans ce plafond, `Duration::MAX` ne tombait jamais, même en pause (D06B-02).
- `Banc::demonter` arrête les modules dans l'ordre inverse du lancement, puis lit les compteurs, puis les `Instantane` des bus, puis arrête la `Fabric`. Il dure au pire la somme des `delai_arret`. `fabric_arretee` est faux si la `Fabric` était encore partagée. `RapportBanc::modules` suit l'ordre de lancement de l'orchestre (prérequis d'abord), pas celui de `PlanEssai::modules`.
- `RapportModule::refus` vient du `Suivi` relevé juste avant l'arrêt. En multi-thread, un module lancé dans cet intervalle aurait une liste vide ; ses compteurs (`refus_droits`) restent exacts et l'écart `Refus` est quand même rendu. À un seul thread, le cas n'existe pas.
- `ecarts_de_conformite(rapport, instance)` est pure (A10) ; liste vide = conforme. Dans l'ordre : `Inconnu` (seul) ; `NonLance(raison)` (seul ; raison vide pour un rapport écrit à la main sans santé ni raison) ; `PasEnMarche` ; `Relance { lancements }` ; `PasArrete(etat)` ; `SansBilan` ou `BilanIncomplet` ; `Refus { droits, indisponibles }` ; `BudgetRefuse(nom)` pour `file_entree`, `sessions`, `travaux`, `disque_octets` ; `BudgetGarde(nom)` pour `file_entree`, `sessions`, `travaux`. `disque_octets.courant` n'est pas contrôlé : il garde sa dernière valeur par contrat.
- Ce que `ecarts_de_conformite` ne voit pas : un module qui finit de lui-même avant l'arrêt demandé (`Sante::raison` vaut « fin normale », admis par Q-34 ; pas d'écart `FinSpontanee`, décision du coordinateur) ; un passage par `Degrade` ; une tâche détachée (liste d'audit, point 5) ; un `abort`, un blocage de thread, une boucle sans `.await` (ADR-0001 D2, MOD-22) ; `fabric_arretee`, qui se lit sur le rapport. Elle vaut pour un passage court : l'historique garde 32 transitions.
- Un passage sur le banc ne prouve rien sur du matériel (MOD-32, plan §8.1).
- MOD-41 tient en un test à 14 cas (A6). MOD-40 « déclaré mais non lié » est un refus d'assemblage par le banc (A7).
- Scénario 27 : preuve partielle ici (A11). `module_s_ajoute_par_une_inscription_seule` montre qu'un module s'ajoute par un `ModuleALancer` et son `LienAssemble` ; le point d'entrée du premier module est le même dans les deux plans. Preuve complète : D-08a et D-08c.
- Hors périmètre, à demander par un pack : pilote fautif ou bus relançable sur le banc (D-08b), charge et endurance (D-09, phase E).

Table de MOD-44 (table `TABLE` de `harnais.rs`, liée à la compilation) :

| Scénario §8.3 | Essais de `harnais.rs` |
|---|---|
| 4 | `chaque_service_sans_besoin_declare_est_refuse_compte_et_trace`, `droit_de_lire_ne_donne_pas_celui_d_ecrire` |
| 8 | `panique_relance_avec_attente_croissante_puis_quarantaine` |
| 9 | `module_sourd_est_interrompu_au_delai` |
| 10 | `chaque_variante_du_registre_refuse_le_banc`, `dependance_en_echec_ecarte_le_dependant` |
| 12 | `arret_dans_chaque_etat_rend_arrete_dans_le_delai`, `panique_pendant_l_arret_rend_arrete_avec_bilan_incomplet` |
| 14 | `chaque_variante_du_registre_refuse_le_banc` |
| 21 | `panique_d_un_module_ne_relance_pas_l_autre` |
| 25 | `module_n_atteint_pas_les_ressources_d_un_autre` |
| 27 | `module_s_ajoute_par_une_inscription_seule` |

Les 29 scénarios du plan §8.3 (MOD-44 n'exige que les neuf ci-dessus ; noms hors harnais relevés par recherche, pas relus) :

| N° | Où |
|---|---|
| 1, 2 | `bus.rs` : `deux_bus_ne_se_melangent_pas`, `emission_ne_fuit_pas_vers_un_autre_bus` ; `contexte.rs` : `abonnement_ne_recoit_que_son_bus` ; harnais : `bus_du_banc_relie_le_pair_au_module` |
| 3 | `bus.rs` : `filtre_demande_restreint`, `plusieurs_filtres_se_combinent_en_ou` ; « beaucoup de modules » : D-08d |
| 4, 8, 9, 10, 12, 14, 21, 25, 27 | harnais, table de MOD-44 |
| 5 | `bus.rs` : `abonne_lent_en_telemetrie_ne_gene_pas_les_autres` |
| 6 | `bus.rs` : `telemetrie_signale_la_perte_et_continue`, `strict_sans_frein_ferme_au_debordement`, `strict_avec_frein_attend_puis_livre`, `file_d_emission_pleine_refuse_aussitot` |
| 7 | `bus.rs` : `deconnexion_puis_reconnexion`, `le_frein_d_un_bus_ne_retarde_pas_un_autre_bus` |
| 11, 16, 17 | pas encore : D-08d, D-09a, phase E |
| 13 | `journal` : `base_occupee_et_disque_plein_ont_leur_cause`, `strict_reessaie_puis_echoue`, `session_restee_ouverte_devient_interrompue_au_demarrage` |
| 15 | `registre.rs` : `refuse_une_capacite_inconnue`, `refuse_une_capacite_privilegiee`, `refuse_un_role_non_lie` ; harnais : `besoin_declare_non_lie_refuse_le_banc`, `chaque_variante_du_registre_refuse_le_banc` |
| 18 | règle de chaque cahier (« régressions à garder vertes ») |
| 19 | contrôles d'`AGENTS.md` §5 |
| 20 | phase E (accord du propriétaire pour installer la cible) |
| 22 | limite écrite, sans essai (MOD-22, ADR-0001 D2) |
| 23 | hors programme (Q-10) |
| 24 | D-08b |
| 26 | reporté (MOD-18 : révoquer = arrêter) |
| 28 | `registre.rs` : `refuse_une_dependance_incompatible`, `refuse_un_cycle_de_dependances` ; `pico-requete` : `dependance_de_version_trop_haute_est_refusee`, `manifeste_d_api_incompatible_est_refuse` |
| 29 | harnais : `liens_du_banc_relient_deux_modules` ; `contexte.rs` : `lien_virtuel_remplace_le_lien_memoire_sans_changer_le_module` ; `pico-requete` : `meme_scenario_sur_deux_liens`, `meme_pack_sur_un_lien_virtuel_sans_liaison` |

## Précisions de la phase D (D-08a, pack modèle, niveau 1 et liste d'audit, 21/12/2026)

- B1 : dossier `packs/modele`, paquet `fluxrust-pack-modele`, `id` de manifeste `modele`.
- B2 : le modèle compte les trames d'un bus. Un seul besoin, `can.lire`, rôle `bus` (`ROLE_BUS`). Ni émission, ni lien, ni stockage, ni configuration.
- B3 : il n'est pas inscrit dans `app`, qui n'en dépend pas. Il sert à être copié et essayé.
- B4 : budgets, durées et filtre sont des valeurs d'exemple, commentées comme telles ; ni valeurs par défaut du runtime (Q-43), ni cibles (OWN-08).
- B5 : filtre `FILTRE` = identifiants standard `0x700` à `0x70F` (`masque: 0x7F0`, `etendu: Some(false)`), hors de la plage réservée `0x600`–`0x60F` (Q-42).
- B6 : essais d'intégration dans `packs/modele/tests/conformite.rs`, par l'API publique du pack et `fluxrust_runtime::harnais` seulement ; un test unitaire dans `lib.rs`. Le harnais n'apparaît jamais sous `src/`.
- B7 : toute erreur de `suivante()` rend `ErreurModule::Dependance("abonnement fermé")`, relançable, sans distinguer les variantes de `FinAbonnement`. Chemin sans essai : le banc ne permet pas de fermer un abonnement (pas de pilote fautif, D-06b A4).
- B8 : `can_lire` n'a pas d'échéance dans le module ; `delai_demarrage` le borne (le superviseur arrête un module qui n'atteint pas `pret()`).
- B9 : ni `README` ni fichier d'audit dans le pack ; le commentaire de tête de `lib.rs` dit comment le copier et renvoie à la liste d'audit.
- B10 : `description` et `license = "MIT"` au `Cargo.toml` du pack ; pas de champ `authors`.
- B11 : `Cargo.lock` ne gagne que le bloc du paquet ; aucune dépendance nouvelle.
- B12 : le modèle n'écrit rien dans `ctx.log`.
- Boucle du modèle : `select!` `biased`, `ctx.arret()` d'abord, puis `timeout(PERIODE, abo.suivante())` ; `ctx.battement()` à chaque tour ; `PERIODE` 1 s pour un `battement_max` de 5 s. `suivante()` est sûre à l'annulation : l'abandon par `timeout` ne perd aucune trame.
- Bilan : `complet` est faux dès une perte (MOD-28) ; résumé `"{vues} trames vues, {perdues} perdues"`, des nombres seulement.
- Perte sur le banc (D08A-01) : une rafale de vingt trames pour une file de seize (`Politique::Telemetrie`) donne `Perte(4)` puis seize trames ; le bilan est incomplet et `ecarts_de_conformite` rend `[BilanIncomplet]`. Vérifié à un seul thread, comme tout le harnais.
- Première application de la liste d'audit : quinze points tenus (registre d'audit, D-08a).
- Preuve d'OWN-04 : le paquet n'a modifié aucun fichier sous `crates/`.
- Non essayé : B7, et le retrait de `biased` (équivalent à un seul thread).

## Précisions de la phase D (D-08b, `packs/pico-liaison`, niveau 2 et liste d'audit, 21/12/2026)

- Forme d'un pack de transport : un **relais**. Il n'écrit pas de `PointAcces` ; il prend l'extrémité créée par le runtime (`ctx.lien_fourni(nom)` puis `suivant`) et la relie au bus. `TropGrand` et `taille_max()` viennent du lien réglé par l'assemblage.
- Le pack publie le réglage de son lien (`REGLAGES_LIEN` : 448 octets, capacité 1). L'assemblage le met dans le `LienAssemble` de `<instance>.pico`. À la prise de l'extrémité, une autre `taille_max()` arrête le pack en `Configuration`, sans relance.
- Exactement un consommateur par instance : zéro ou plusieurs, `Configuration`.
- Budgets d'un relais à un lien : `sessions` 3 (l'abonnement, le `LiensFournis`, l'extrémité), `file_entree` = capacité de l'abonnement + capacité du lien (64 + 1), `travaux` 1. `can.emettre` ne prend pas de session.
- Réglages de l'instance (`ReglagesLiaison` : côté, `echeance_trame`, `echeance_remise`, `ecoute`) donnés par l'assemblage, sans valeur par défaut (Q-43). Refusés en `Configuration`, avant toute demande au bus : `ecoute` nulle (la boucle ne rendrait jamais la main), ou une échéance qui n'est pas plus courte que `delai_arret` du manifeste (5 s).
- Relances : le relais relancé ferme l'extrémité du consommateur (`Ferme`), qui la lâche puis rappelle `ctx.lien(role)`. Un consommateur relancé dépose une nouvelle extrémité, reprise au tour suivant. Un bus en panne termine l'abonnement : le relais rend `Dependance` et sa relance refait l'abonnement.
- Pendant une émission ou une remise, le bus n'est pas lu : les trames attendent dans la file de 64, puis sont perdues (télémétrie, le bus partagé n'est pas freiné). Si le consommateur ne lit pas, chaque message reçu retient le relais pendant `echeance_remise`, envois compris (D08B-04).
- Compteurs du pack : dans le `Bilan` seulement (émis, remis, abandons en réception, jetés ou abandonnés), des nombres. `complet` est faux dès un abandon ou un message jeté ; chaque abandon passe par `ctx.log` avec un texte fixe.
- Limites sous perte et duplication : ADR-0004 §9.2.
- Liste d'audit : quinze points tenus (registre d'audit, D-08b). Les tests du pack sont dans `src/tests.rs` (codec privé, `#[cfg(test)]`) ; la recherche de motifs porte sur `src/lib.rs`.
- Preuve d'OWN-04 : le paquet n'a modifié aucun fichier sous `crates/`.
- Non essayé : reprise de l'extrémité par `ctx.lien` sans relance du consommateur (D08B-08 : couverte en D-08c, essai `demandeur_reprend_un_lien_dans_le_meme_lancement`) ; lien `GenreLien::Virtuel` ; compteur des messages jetés sans extrémité ou sur `Ferme`.

## Précisions de la phase D (D-08c, `packs/pico-requete`, niveau 2 et liste d'audit, 21/12/2026)

- Forme d'un pack d'application : il consomme un lien (rôle `lien`, `flux.publier` et `flux.abonner`) et ne voit ni trame ni bus. Aucune capacité `can.*` : `ctx.can_emettre(ROLE_LIEN)` rend `DroitRefuse`.
- Un manifeste, deux rôles d'exécution : `MANIFESTE` sert au répondeur (point d'entrée `repondeur(ReglagesRepondeur)`) et à tout module demandeur, qui construit une `Session` sur `ctx.lien(ROLE_LIEN)` sous un autre nom d'instance (MOD-03).
- Le pack ne dépend d'aucun autre pack : `dependances` vide, `[dependencies]` sans `pico-liaison`. La liaison se fait à l'assemblage, par le lien. `pico-liaison` n'est qu'en `[dev-dependencies]`, pour l'essai `chaine_complete_sur_le_bus` (liste d'audit, point 2).
- Budgets : `sessions` 1, `file_entree` 1, `travaux` 1 (exigé par le registre pour `flux.publier`, non consommé par un lien). Un lien réglé à plus d'un message en file est refusé (`BudgetEpuise`).
- `ReglagesRepondeur` (`ecoute`, `echeance_reponse`) vient de l'assemblage, sans valeur par défaut (Q-43). Refusés en `Configuration`, avant `ctx.lien`, sans relance : `ecoute` nulle ; `echeance_reponse` qui n'est pas plus courte que `delai_arret` du manifeste (5 s). L'envoi d'une réponse en cours ne se coupe qu'à son échéance (D08C-01).
- Répondeur : lien fermé, à la lecture ou à l'envoi d'une réponse : `Dependance` ; le superviseur relance, le compte de `Compter` repart de zéro. Droit absent vu dans la boucle : `Configuration`. Une réponse que le lien ne prend pas (`Echeance`) est jetée, comptée, tracée par un texte fixe ; la boucle continue et le `Bilan` est incomplet. `Bilan` : deux nombres (messages reçus, réponses non remises).
- Demandeur : `Session::demander` borne par une seule durée le vidage, l'envoi et l'attente. Abandonné, il ne laisse ni tâche ni attente. Après `Ferme` : lâcher la `Session`, rappeler `ctx.lien(role)`, en construire une autre. Ce chemin est prouvé dans le même lancement, avec `pico-liaison` comme fournisseur (essai `demandeur_reprend_un_lien_dans_le_meme_lancement`, ferme D08B-08).
- Limite gardée, sans identifiant de corrélation : une réponse tardive arrivée après l'envoi de la requête suivante est prise pour sa réponse (ADR-0004 §7.3).
- La borne de temps de `demander` suppose un lien du runtime, qui rend la main (budget coopératif de tokio). Un `PointAcces` étranger et toujours prêt bloquerait le vidage (D08C-03).
- Format des octets, sens de `Compter`, ce que le répondeur et le demandeur ne contrôlent pas : ADR-0004 §7.3.
- Liste d'audit : quinze points tenus (registre d'audit, D-08c) ; le point 14 est sans objet. Les tests du pack sont dans `src/tests.rs` ; la recherche de motifs porte sur `src/lib.rs`.
- Preuve d'OWN-04 : le paquet n'a modifié aucun fichier sous `crates/` ; de la fusion de D-08a à celle de D-08c, `git diff --stat 3446587 a2b9e2a -- crates/` est vide. Elle ne dit rien d'un appareil réel.
- Non essayé : la place du vidage sous la borne commune (il faudrait du temps réel ; mesuré à la relecture) ; l'échange de `ecoute` et `echeance_reponse` ; `pret()` appelé avant `lien`.

## Précisions de la phase D (D-14a, nom sans date finale, niveau 2, 22/12/2026)

- `nom_valide` refuse un nom qui finit par `-AAAA-MM-JJ` (onze octets : tiret et chiffres ASCII, sans contrôle de calendrier : `x-9999-99-99` est refusé aussi).
- Pourquoi : `<nom>.db` porterait le même nom que le fichier du jour d'un autre flux, que la purge de D-12b (JRN-30) supprime et que le rejeu lit (D12B-02).
- Concernés : `id`, instance, `fournit`, bus, espace, `fichier` de l'enregistreur et du rejeu, `Dossier::fichier` (qui appelle désormais `nom_valide`, une seule règle). Seul `Dossier::fichier` produit `<nom>.db` ; pour les autres noms, la règle est la même par simplicité (une seconde règle recréerait les deux copies à l'origine de D12B-02).
- Limite : un chemin libre passé à `enregistrer`, `enregistrer_bus`, `rejouer`, `rejouer_bus` ou `Journal::ouvrir` n'est pas contrôlé ; l'assembleur garde un dossier par flux.
- Compatibilité : un assemblage dont un nom finit par une date est refusé au contrôle (`IdInvalide`, `NomInvalide`) ; aucun nom du dépôt n'est concerné.

## Liste d'audit des packs (Q-35, Q-49)

La frontière des droits est une frontière d'API : un module Rust du même processus peut la contourner. Elle ne vaut que si chaque pack est relu avec cette liste, obligatoire dès `packs/modele` (D-08a). Tout point non tenu est un refus de l'audit, sauf accord écrit du propriétaire.

1. `#![forbid(unsafe_code)]` en tête du crate. Aucun `extern`, `#[no_mangle]`, `#[link]`, ni `build.rs`.
2. Dépendances du `Cargo.toml`, section `[dependencies]` : `fluxrust-core`, `fluxrust-runtime`, `tokio`, et les packs déclarés en `dependances` du manifeste. Rien d'autre sans accord (aucune macro procédurale tierce). Section `[dev-dependencies]` : `tokio` avec `test-util`, et, pour un essai d'assemblage, un autre pack du dépôt donné par `path`. Elle n'entre dans aucune application : `cargo tree -p <paquet> -e normal` ne doit montrer ni cet autre pack ni rien de plus. Aucune `[build-dependencies]`.
3. Aucun état global : pas de `static` mutable ou à mutabilité intérieure (`Atomic*`, `Mutex`, `OnceLock`, `thread_local!`), pas de `Box::leak`, pas de `std::mem::forget` sur une poignée.
4. Aucun accès direct au système : `std::fs`, `std::net`, `std::process`, `std::env`, `std::thread`, `tokio::fs`, `tokio::net`, `tokio::process`. Les fichiers passent par le dossier de `ctx.stockage`.
5. Aucune tâche détachée : pas de `tokio::spawn` ni `spawn_blocking` dont la poignée n'est pas tenue et attendue par la tâche du module (un `JoinSet` lâché avec lui convient).
6. Aucun usage de `Fabric`, `Orchestre`, `superviser`, `lien_memoire`, `lien_virtuel` : un module ne reçoit ses ressources que de son `ModuleContext`. `fluxrust_runtime::harnais` n'apparaît que dans les essais du pack (`#[cfg(test)]` ou `tests/`), à vérifier par une recherche.
7. Chaque rôle du manifeste est utilisé, chaque service appelé a son rôle : pas de droit demandé « au cas où ».
8. Budgets du manifeste justifiés par le code (nombre d'abonnements, tailles de files, émissions simultanées).
9. Aucune trame, aucun message, aucune valeur de configuration dans `ctx.log`, dans un texte d'`ErreurModule` ni dans un `Bilan`.
10. Toute attente a une échéance ; aucune boucle sans `.await` ; aucun appel bloquant.
11. Le module appelle `pret()` quand il est vraiment prêt, répond à `ctx.arret()`, et rend ses poignées en finissant (il ne les range nulle part).
12. Aucun `Waker` écrit à la main (`impl Wake`, `RawWaker`) ni futur sondé à la main : on attend par `.await` (D-05d, N1–N4, P1).
13. Aucun `Drop` qui panique ni charge de panique choisie (`std::panic::panic_any`) : une double panique fait avorter le processus, aucune garde ne l'arrête (D05D-15, P2).
14. Aucun futur de `can_lire` ou d'`emettre` gardé sans être attendu jusqu'au bout ou lâché : ni `std::mem::forget`, ni futur rangé sans être sondé (V1, N6).
15. Aucun `std::process::abort` ni `std::process::exit` (déjà couvert par le point 4 pour `std::process`, rappelé ici parce qu'il fait tomber tous les modules).

La liste porte sur le code compilé dans le module : tout `src/` hors `#[cfg(test)]`. Les essais (`tests/`, ou un module `#[cfg(test)]` comme `src/tests.rs`) ne sont jamais compilés dans le module : ils peuvent fuir un manifeste d'essai `'static` par `Box::leak` et utiliser `Orchestre`, `verifier`, `lien_memoire`, `lien_virtuel`, `tokio::spawn` (D08A-05, D08C-05). La recherche de motifs se lance sur les fichiers hors essais.

Outils possibles, non décidés (point ouvert §13) : lints clippy `disallowed_methods` et `disallowed_types`, recherche de motifs. Aucun ne remplace la relecture : `unsafe` peut se cacher dans une dépendance.
