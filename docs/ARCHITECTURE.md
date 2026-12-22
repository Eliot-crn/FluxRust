# Architecture de FluxRust

- Statut : `Proposé`
- Date : 21/12/2026
- Niveau d'audit : 0
- Tâche : D-10
- Références : `docs/SDK_REQUIREMENTS.md` ; `docs/decisions/ADR-0001` à `ADR-0007` ; `docs/MODULE_CONTRACTS.md` ; `docs/CAN_FABRIC_SPEC.md` ; `docs/JOURNAL_STORAGE_SPEC.md` ; `docs/DEMONSTRATOR_AND_BENCHMARKS.md`.

Ce document décrit le dépôt tel qu'il est et renvoie aux textes qui font foi. Il ne redit aucune exigence : les exigences vivent dans les spécifications et les ADR. Aucune ligne de code n'y est citée par numéro.

## 1. Ce que FluxRust est, et n'est pas

FluxRust est un socle runtime et SDK générique : des modules supervisés, dans un seul processus, lisent et émettent des trames CAN sur un bus logiciel et s'échangent des messages par des liens. Le diagnostic automobile sert de charge de référence ; le cœur reste neutre (OWN-01, OWN-02).

Ce n'est ni une application de diagnostic, ni un pilote : aucune interface physique ni adaptateur fournisseur, CAN et transports virtuels seulement (OWN-05, C-01). Aucun protocole réel n'est codé : le protocole Pico est fictif (Q-14).

Renvois : `docs/SDK_REQUIREMENTS.md` OWN-01, OWN-02, OWN-05, Q-14, C-01 ; `AGENTS.md` §1.

## 2. Carte des crates

| Chemin | Paquet | Rôle | Dépend de |
|---|---|---|---|
| `crates/core` | `fluxrust-core` | types et contrats partagés : trame, enveloppe, manifeste, `PointAcces`, `canal` | `tokio` |
| `crates/runtime` | `fluxrust-runtime` | registre, superviseur, orchestre, contexte de module, bus logiciel, bus virtuel, liens, harnais d'essai | `fluxrust-core`, `tokio` |
| `crates/journal` | `journal` | enregistrer, rejouer, handshake, deux modules (SQLite local), optionnel | `fluxrust-core`, `fluxrust-runtime`, `tokio`, `rusqlite` |
| `crates/app` | `fluxrust` | binaire : le démonstrateur, qui assemble les modules | `fluxrust-core`, `fluxrust-runtime`, `tokio`, `journal`, `fluxrust-pack-pico-liaison`, `fluxrust-pack-pico-requete` |
| `packs/modele` | `fluxrust-pack-modele` | modèle de pack à copier | `fluxrust-core`, `fluxrust-runtime`, `tokio` |
| `packs/pico-liaison` | `fluxrust-pack-pico-liaison` | pack de transport d'exemple (fictif) | `fluxrust-core`, `fluxrust-runtime`, `tokio` |
| `packs/pico-requete` | `fluxrust-pack-pico-requete` | pack d'application d'exemple (fictif) | `fluxrust-core`, `fluxrust-runtime`, `tokio` |

Sens des dépendances (normales, hors essais) :

```
app ──┬──> journal ──┬──> runtime ──> core
      │              └──> core
      ├──> pack-pico-liaison ──> runtime, core
      ├──> pack-pico-requete ──> runtime, core
      └──> runtime, core
pack-modele ──> runtime, core        (aucune application ne l'embarque)
```

- Un seul crate runtime ; les packs sont des crates sous `packs/`, un par pack (ADR-0003 D1, Q-20).
- `core` et `runtime` ne dépendent pas du journal ; `app`, qui assemble, en dépend (JRN-01).
- `app` dépend des deux packs Pico, pas de `packs/modele`. `pico-requete` ne dépend de `pico-liaison` qu'en dépendance de test.
- Le manifeste est une valeur Rust, l'assemblage est écrit en Rust dans `app` : pas de fichier de configuration (Q-15, ADR-0003 D2, D3).

Renvois : ADR-0003 D1 à D4 ; `docs/JOURNAL_STORAGE_SPEC.md` JRN-01 ; `docs/SDK_REQUIREMENTS.md` Q-15, Q-20 ; `readmeIA.md` §2.

## 3. Couches

1. **Cœur** (`core`) : les types et les contrats, sans métier. Une trame, un manifeste, le trait `PointAcces`.
2. **Runtime** (`runtime`) : le registre vérifie l'assemblage ; le superviseur tient un module (états, relances, quarantaine) ; l'orchestre lance et arrête un assemblage ; le contexte de module donne à chaque module ses seules poignées ; le bus logiciel (`Fabric`) porte les bus ; le bus virtuel est un backend en mémoire ; les liens portent les messages ; le harnais monte un banc d'essai.
3. **Journal** (`journal`), optionnel : enregistre et rejoue.
4. **Packs** (`packs/`) : un module ou un jeu de modules, un crate chacun, qui ne touche ni au cœur ni au runtime (OWN-04).
5. **Assemblage** (`app`) : liste les inscriptions, lie les rôles aux ressources, démarre l'orchestre.

Renvois : ADR-0003 D1 à D3 ; `docs/MODULE_CONTRACTS.md` §3 à §6, §10 ; `readmeIA.md` §5.

## 4. Trajet d'une trame

1. Une trame est un seul type, `CanFrame`, jusqu'à 64 octets de données, `Copy` (Q-18).
2. Un backend (aujourd'hui le bus virtuel, en mémoire) donne une trame à la tâche du bus : un bus logique a sa tâche. Le bus virtuel est reproductible par graine ; il ne simule ni arbitrage ni débit.
3. La tâche du bus date la trame et lui donne un numéro de séquence : elle devient une enveloppe (`TrameBus`). L'horodatage et la séquence sont pris à la source, par la `Fabric` ; la séquence est par bus.
4. La tâche distribue l'enveloppe aux abonnés du bus. Chaque abonné a une file bornée et ses filtres (accordé ET demandé), en politique télémétrie (le plus ancien est perdu, compté) ou strict (échec ; frein optionnel par bus, durée bornée, qui n'affecte que ce bus).
5. Le module lit par son abonnement (`can_lire`) : il reçoit des trames, ou une perte comptée. Un abonnement se termine par `Ferme` (arrêt demandé), `Debordement` (abonné strict débordé) ou `Panne` (tâche du bus tombée) ; il faut alors s'abonner de nouveau.
6. Dans l'autre sens, un module émet par un `EmetteurCan` (`can_emettre`) : la demande entre dans une file bornée, la tâche du bus l'envoie au backend, puis redistribue la trame aux abonnés avec le sens « émise ».

- Garanti : l'ordre de séquence d'un bus est l'ordre de passage dans sa tâche. Non garanti : tout ordre entre deux bus, et tout ordre entre un abonné et un fil physique.
- Un `Ok` d'émission ne prouve ni la remise à un pair, ni une présence sur un fil.
- Aucune garantie de temps réel. Le bus virtuel ne prouve rien sur du matériel.

Renvois : `docs/CAN_FABRIC_SPEC.md` §3 à §7 (FAB-09, FAB-16, FAB-19, FAB-20) ; ADR-0002 ; ADR-0007 ; `docs/SDK_REQUIREMENTS.md` Q-08, Q-18, Q-19, Q-36, Q-45.

## 5. Trajet d'un message

Un message ne passe pas par le bus : il passe par un lien, point à point et borné.

1. Un pack d'application (par exemple `pico-requete`) envoie par son extrémité de lien (`PointAcces`), sous les droits `flux.publier` et `flux.abonner`.
2. Le lien le rend au pack de transport qui fournit ce lien (par exemple `pico-liaison`), par l'extrémité qu'il a obtenue pour ce consommateur.
3. Le pack de transport découpe le message en trames CAN et les émet sur son bus ; son pair, de l'autre côté du bus, les relit et les rend sur son propre lien.

Une paire point à point par consommateur (Q-32). Une file pleine donne `Echeance`, jamais un refus de droit (Q-30). Le même pack d'application tourne sur un lien en mémoire ou sur un lien virtuel, sans être modifié.

Renvois : `docs/MODULE_CONTRACTS.md` §8 ; ADR-0004 §3, §7 ; `docs/SDK_REQUIREMENTS.md` Q-30 à Q-32.

## 6. Cycle de vie d'un module

- Huit états : `Arrete`, `Demarrage`, `EnMarche`, `Degrade`, `EnEchec`, `Relance`, `EnArret`, `Quarantaine`. Une transition absente du tableau de `MODULE_CONTRACTS.md` §4 est refusée par le superviseur.
- **Lancement par prérequis** : l'orchestre vérifie l'assemblage (rien n'est lancé à moitié s'il est refusé), puis lance chaque module dès que ses prérequis sont `EnMarche`. Un module qui n'appelle pas `pret()` dans son `delai_demarrage` est arrêté pour de bon et ses dépendants sont écartés avec la raison (ADR-0006 D1 ; Q-27, Q-34, Q-47).
- **Arrêt ordonné** : ordre inverse du plan, un module après l'autre, avec le `delai_arret` de chaque manifeste. L'arrêt est coopératif ; l'interruption n'agit qu'à un point d'attente.
- **Relance** : une erreur relançable ou une panique relance le module avec une attente qui double (100 ms, plafond 30 s, remise à 100 ms après 60 s de marche).
- **Quarantaine** : au-delà de la limite de relances sur la fenêtre déclarée, plus de relance automatique.
- **`Degrade`** : un module peut se déclarer dégradé ; la chute d'un prérequis met aussi ses dépendants en `Degrade`, sans arrêt en chaîne (Q-28).

Renvois : `docs/MODULE_CONTRACTS.md` §4, §6, §10 (MOD-13 à MOD-16, MOD-36, MOD-37) ; ADR-0006 ; `docs/SDK_REQUIREMENTS.md` Q-27, Q-28, Q-34, Q-47.

## 7. Droits et budgets

- **Droits** : huit capacités (`can.lire`, `can.emettre`, `flux.abonner`, `flux.publier`, `stockage.lire`, `stockage.ecrire`, `config.lire`, `privilegie.<operation>`). Un module déclare ses **besoins par rôle** ; l'assemblage lie chaque rôle à une ressource réelle (un bus, un lien, un espace). Le runtime refuse tout ce qui n'est pas à la fois déclaré et lié, au démarrage et à l'appel.
- **Budgets** : files, sessions, travaux, relances, disque. L'épuisement donne un refus explicite, jamais un blocage ; chaque refus est compté. Il n'y a pas de limite dure de mémoire ou de processeur.
- **Ce que la frontière vaut** : une frontière d'API dans un seul processus, pas de la sécurité. Un module Rust du même processus peut la contourner (`unsafe`, statique, `std::fs`, `std::net`, `exit`). Elle ne vaut que si chaque pack est audité par la liste d'audit des packs.

Renvois : ADR-0001 D5, D6, D7 ; `docs/MODULE_CONTRACTS.md` §3, §5, §9, « Liste d'audit des packs » ; `docs/SDK_REQUIREMENTS.md` Q-11, Q-22, Q-23, Q-33, Q-35.

## 8. Domaines de panne

| Domaine | Contenu | Panique ou panne |
|---|---|---|
| 1 | un module (tâche) | la panique est rattrapée à la frontière de tâche, devient une erreur ; le module est relancé, les autres ne bougent pas |
| 2 | un sous-système : enregistreur, rejeu, tâche d'un bus | la panne de l'un n'arrête ni un autre bus ni un autre module |
| 3 | le processus | tout le reste |
| 4 | l'hôte : disque, horloge, coupure | détecté et signalé, jamais contenu |

Ce qui n'est **pas** contenu : `abort`, débordement de pile, double panique, panique dans un `Drop` pendant un déroulement ; épuisement de la mémoire ; code `unsafe` ou natif fautif, SQLite compris ; une boucle sans `.await` ou un appel bloquant qui garde un thread du runtime (assez de tels threads figent aussi le superviseur) ; un `Mutex` empoisonné partagé ; `exit` appelé par un module. Un module qui bloque un thread n'est ni interrompu ni détecté par le battement.

Trois niveaux d'exécution : N1, un module dans le processus, est le seul codé ; N2, un processus de travail relançable, est conçu et pas codé (Q-10) ; N3, WASM, est hors programme. La séparation par tâches ne s'appelle jamais « isolation de processus ».

Renvois : ADR-0001 D1 à D3 ; `docs/SDK_REQUIREMENTS.md` Q-10.

## 9. Journal

- Place : `crates/journal`, optionnel. SQLite local (`rusqlite`, mode `bundled`), un fichier par jour UTC et par base, aucun serveur ni port.
- Format v2 (ADR-0008) : tables `sessions` et `trous` en plus des trames ; une perte vue par la capture est comptée et inscrite dans `trous` (limites : trames encore en file au signal d'arrêt, trames reçues pendant la panne d'un bus, `readmeIA.md` §8.1 et §8.3) ; l'ordre fait foi par l'identifiant dans le fichier, puis par la date du fichier.
- Deux niveaux : strict (échec à la première perte) et télémétrie (la capture continue, chaque perte est un trou) ; le niveau choisit la politique de l'abonnement.
- Deux modules supervisés : l'enregistreur (`can.lire` et `stockage.ecrire`) et le rejeu (`can.emettre` et `stockage.lire`). Le rejeu émet sur un autre bus que celui qui est enregistré.
- Une trame FD ou distante est enregistrée comme les autres. Chaque ligne porte la séquence du bus quand elle est connue, et la session de capture. Les fichiers v0 et v1 se relisent tels quels ; un fichier rouvert en écriture passe en v2, sans retour possible à un ancien binaire.

Renvois : `docs/JOURNAL_STORAGE_SPEC.md` §2, §7, §9 ; ADR-0005 ; ADR-0008 ; `docs/SDK_REQUIREMENTS.md` Q-08, Q-09, Q-17, Q-21, Q-23, Q-45 ; `readmeIA.md` §5.3.

## 10. Ce qui n'existe pas

- Un pilote d'interface (SocketCAN compris) : hors du dépôt, banc externe (C-01, OWN-05).
- Un protocole réel : la carte des sept familles (ISO-TP, UDS, OBD-II, KWP2000, DoIP, CANopen, J1939) est un ADR ; seul l'exemple Pico, en deux couches (liaison et requête), est codé (ADR-0004 §3, §7 ; Q-16).
- Des processus séparés (N2) ; un quota disque du journal (Q-41) ; un fichier de configuration d'assemblage.
- Windows au-delà de la compilation : jamais lancé ici (OWN-06 ; `AGENTS.md` §5).
- Le sens d'une trame (reçue ou émise) dans le journal (ADR-0008 §6).
- Une garantie d'isolation, de temps réel ou de « zéro perte » (`AGENTS.md` §4).
- **Des mesures du code actuel** : aucune à ce jour ; les cibles chiffrées ne sont pas choisies (OWN-08). Les relevés d'avant la phase D sont gardés, non refaits : `docs/reports/mesures/2026-12-19-mesures-anterieures.md`.

Le démonstrateur (`cargo run -p fluxrust`) montre les étapes 1 à 5 du plan §16.4 ; les étapes 6 à 8 (pannes injectées, module sans droit, conformité) sont prouvées par des essais, pas par le binaire. Un passage en virtuel ne prouve rien sur du matériel.

Ce qui reste ouvert : `docs/MODULE_CONTRACTS.md` §13 et `docs/PROJECT_STATUS.md`.

Renvois : `docs/DEMONSTRATOR_AND_BENCHMARKS.md` §1 (table « étape → preuve ») ; `docs/CAN_FABRIC_SPEC.md` FAB-20 ; `docs/SDK_REQUIREMENTS.md` OWN-06, OWN-08.

## 11. Où lire la suite

| Document | Ce qu'il porte |
|---|---|
| `docs/SDK_REQUIREMENTS.md` | décisions du propriétaire, qui font foi |
| ADR-0001 | domaines de panne, niveaux d'exécution, droits, budgets |
| ADR-0002 | trame CAN classique et FD, enveloppe horodatée |
| ADR-0003 | crates, manifeste en valeur Rust, enregistrement statique |
| ADR-0004 | carte des sept familles, protocole d'exemple Pico |
| ADR-0005 | API publique du journal v1 |
| ADR-0006 | délai de démarrage et cascade `Degrade` |
| ADR-0007 | fin d'un abonnement : `Ferme`, `Debordement`, `Panne` |
| ADR-0008 | format v2 du journal : CAN FD, trame distante, séquence, migration |
| `docs/MODULE_CONTRACTS.md` | contrat des modules (MOD-01 à MOD-44) et liste d'audit des packs |
| `docs/CAN_FABRIC_SPEC.md` | bus logiciel et bus virtuel (FAB-01 à FAB-26) |
| `docs/JOURNAL_STORAGE_SPEC.md` | durabilité du journal (JRN-01 à JRN-42) |
| `docs/DEMONSTRATOR_AND_BENCHMARKS.md` | démonstrateur et méthode de mesure |
| `docs/GUIDE_DEVELOPPEUR.md` | ajouter un pack |
| `readmeIA.md` | API par crate, recettes, pièges |
| `docs/INDEX.md` | ordre de lecture |
