# ADR-0006 : délai de démarrage au manifeste et cascade `Degrade`

- Statut : `Accepté` (21/12/2026, règle Q-39 : traduction fidèle de Q-27, Q-28, Q-34, Q-47, vérifiée par relecture de Fable)
- Date : 21/12/2026
- Niveau d'audit : 2 (cycle de vie), changement de contrat (`AGENTS.md` §9)
- Décisions du propriétaire (`docs/SDK_REQUIREMENTS.md`) : Q-27, Q-28, Q-34 (un seul ADR pour les trois : Q-33, Q-39)
- Modifie : ADR-0003 D2 (forme du manifeste) ; `docs/MODULE_CONTRACTS.md` §3, §4 (MOD-13, MOD-14, MOD-16), §13
- Paquet : D-05b3 (`.claude/cahiers/cahier-D05b3.md`)
- Constat lié (`docs/reports/audits/2026-12-21-phase-d.md`) : D05A-02

Cet ADR ne décide rien de nouveau : il écrit Q-27, Q-28 et Q-34 dans le contrat. Le tableau du §6 donne,
pour chaque phrase de la décision, la question qui la porte. Numéros de ligne vérifiés sur le commit `5cfcb39`.

## 1. Contexte

- Un module passe `Demarrage` → `EnMarche` en appelant `ctx.pret()` (`crates/runtime/src/contexte.rs:447`).
  Le manifeste n'a aucun champ de délai (`crates/core/src/manifeste.rs:64-76`). Rien ne borne cette
  attente : un module sans `battement_max` qui n'appelle jamais `pret()` retient ses dépendants jusqu'à
  l'arrêt (`crates/runtime/src/orchestre.rs:254-256` ; `MODULE_CONTRACTS.md` §13 et précisions D-03b ;
  constat D05A-02).
- MOD-16 ne traite que le démarrage. Rien ne dit ce que deviennent les dépendants d'un prérequis qui
  tombe après avoir été en marche (`MODULE_CONTRACTS.md` §13, premier point ouvert).
- Le tableau des transitions (MOD-13, MOD-14) réserve `EnMarche` → `Degrade` et le retour au module
  lui-même (`contexte.rs:453-474`).

## 2. Décision

### D1. Délai de démarrage (Q-27, Q-34)

`Manifeste` gagne un champ obligatoire `delai_demarrage: Duration`. C'est la durée accordée à un module
entre un passage en `Demarrage` et `ctx.pret()`. Si le module est encore en `Demarrage` à son
expiration, il est arrêté **définitivement** : sa tâche est interrompue, il passe `EnEchec` puis
`Arrete`, sans relance, avec la cause « délai de démarrage dépassé ». Ses dépendants ne sont pas
lancés : ils sont écartés, et la raison nomme le prérequis, son état et sa cause (MOD-16).
Si le délai est dépassé lors d'une relance, les dépendants tournent déjà : ils ne peuvent plus être
écartés et suivent D2 (prérequis `Arrete` à la suite d'une erreur : `Degrade`, aucun arrêt en chaîne, Q-28).
Aucune valeur par défaut : la valeur est à mesurer (Q-06, Q-07).

### D2. Cascade `Degrade` (Q-28, Q-34)

Un prérequis est « tombé » quand, après avoir été en marche, il est en panne : `EnEchec`, `Relance`,
`Demarrage` (relance en cours), `Quarantaine`, ou `Arrete` à la suite d'une erreur. Une fin normale ou
un arrêt demandé n'est pas une chute.
Tant qu'un de ses prérequis est tombé, un module en marche est `Degrade`, avec une raison qui nomme
le prérequis. Il revient `EnMarche` quand le prérequis revient, c'est-à-dire quand aucun de ses
prérequis n'est tombé **et** qu'il n'a pas lui-même demandé `degrade`. Aucun module n'est arrêté ni
relancé à cause d'un prérequis.

Le tableau des transitions gagne des déclencheurs, sans transition nouvelle :

| De | Vers | Déclencheur | Qui |
|---|---|---|---|
| `Demarrage` | `EnEchec` | `Err`, panique, **délai de démarrage dépassé** | superviseur |
| `EnMarche` | `Degrade` | `ctx.degrade(raison)`, **ou un prérequis tombé** | module ; **orchestre** |
| `Degrade` | `EnMarche` | `ctx.retabli()` **et** aucun prérequis tombé | module ; **orchestre** |

`ctx.retabli()` n'efface que la dégradation demandée par le module. MOD-14 reste vrai : un module ne
peut ni se mettre en `EnEchec`, ni quitter `Quarantaine`, ni effacer la chute d'un prérequis.

## 3. Alternatives rejetées

- Garder la limite documentée (pas de délai) : un seul module muet bloque une branche de l'assemblage
  sans que rien ne le dise ; contraire à « toute attente a une limite » ; rejeté par Q-27.
- Délai facultatif (`Option`) : un module pourrait s'en dispenser ; Q-27 le veut au manifeste.
- Relancer un module dont le délai est dépassé : rejeté par Q-34 (arrêt définitif).
- Arrêt en chaîne des dépendants : une panne passagère d'un prérequis arrêterait toute une branche ;
  rejeté par Q-28.
- Dégrader les dépendants d'un prérequis qui finit sans erreur : rejeté par Q-34.
- Ne rien faire aux dépendants : ils resteraient `EnMarche` alors que leur prérequis est absent ;
  la santé affichée serait fausse.
- Un état nouveau (« en attente de prérequis ») : `Degrade` existe et dit la même chose ; un neuvième
  état changerait MOD-13 sans gain.

## 4. Conséquences

- Tous les manifestes du workspace gagnent une ligne ; un manifeste sans ce champ ne compile plus.
- Un module lent à démarrer doit déclarer un délai à sa mesure, ou appeler `pret()` plus tôt et se
  déclarer `degrade` le temps de finir.
- Le délai n'agit qu'à un point d'attente (MOD-22) : un module qui bloque un thread avant `pret()`
  n'est pas interrompu.
- L'état `Degrade` a deux causes ; `Sante.raison` les nomme.
- Un prérequis en quarantaine ou arrêté sur erreur laisse ses dépendants `Degrade` : rien ne le fait
  « revenir » tant que l'opérateur ne le remet pas en marche, et cette commande n'existe pas encore.
- Un prérequis lui-même `Degrade` n'est pas tombé (il compte comme en marche, précisions D-03b) : la
  dégradation ne se propage pas d'étage en étage.
- Une chute puis un retour du prérequis entre deux observations peuvent ne laisser aucun `Degrade`
  chez le dépendant : l'historique du prérequis fait foi.
- La limite D05A-02 est bornée par le délai déclaré : un prérequis jamais prêt finit arrêté.
- `superviser` appelé seul ne lit pas de manifeste : ses `Reglages` portent le délai en option
  (précision de D-05b3, comme `battement_max`).

## 5. Points ouverts (hors de cet ADR, aucun n'est décidé ici)

- Valeurs de `delai_demarrage` : à mesurer (Q-06, Q-07).
- Bornes de la valeur : Q-40 ne plafonne que `delai_arret` et `battement_max`. Q-46 : un délai nul est
  refusé à l'assemblage (variante `DureeHorsBornes` de Q-44), dans le paquet D-05b3 ; le plafond est à
  décider en D-09.
- Version de l'API du runtime (`API`) : reste 0.1.0 (Q-46).
- Remise en marche par l'opérateur d'un prérequis arrêté ou en quarantaine, et retour des dépendants :
  la commande n'existe pas encore (Q-36 : pas de levée de quarantaine sans redémarrage pour l'instant).

## 6. Correspondance avec les décisions (pour la relecture, Q-39)

| Phrase de l'ADR | Portée par |
|---|---|
| Champ `delai_demarrage` au manifeste, obligatoire | Q-27 (« ajouté au manifeste ») |
| Passé ce délai sans `pret()`, le module est arrêté | Q-27 |
| Arrêt définitif, sans relance | Q-34 |
| Dépendants écartés avec une raison lisible | Q-27, Q-34, MOD-16 |
| Dépendants d'un prérequis tombé en marche : `Degrade`, retour `EnMarche` quand il revient | Q-28 |
| Aucun arrêt en chaîne, aucune relance des dépendants | Q-28 |
| Seule une panne dégrade ; fin normale et arrêt demandé, non | Q-34 |

Trois lectures que les décisions ne disent pas mot pour mot ; le relecteur dit si elles restent des
traductions :

1. **Le délai court à chaque passage en `Demarrage`** (premier lancement et relances). Q-27 parle du
   délai « sans `pret()` » ; MOD-13 fait repasser une relance par `Demarrage`. Le compter une seule
   fois laisserait une relance sans borne, ce que Q-27 ferme.
2. **L'arrêt passe par `EnEchec`** (`Demarrage` → `EnEchec` → `Arrete`). C'est le seul chemin du
   tableau de MOD-13 qui mène à un arrêt définitif avec une cause d'erreur ; aucune transition n'est ajoutée.
   Le dépassement est traité comme une erreur `Permanente` (MOD-24) : la ligne `EnEchec` → `Arrete` du
   tableau le couvre telle quelle.
3. **« Tombé » couvre toute la panne**, de l'échec jusqu'au retour en marche (`EnEchec`, `Relance`,
   `Demarrage` de la relance, `Quarantaine`, `Arrete` sur erreur). Q-28 dit « revient » : tant que le
   prérequis n'est pas de nouveau en marche, il n'est pas revenu.
