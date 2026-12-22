# Spécification de la Fabric CAN (CAN_FABRIC_SPEC)

- Statut : `Accepté` (accord du propriétaire le 21/12/2026, Q-19, Q-24)
- Date : 21/12/2026
- Niveau d'audit : 2
- Backlog (`docs/PROJECT_STATUS.md`) : B-10 ; lève le report de JRN-09
- Références plan (`FLUXRUST_MASTER_DEVELOPMENT_v2.2.md`) : §2.4, §2.6, §8.1, §8.3
- Décisions (`docs/SDK_REQUIREMENTS.md`) : Q-08, Q-17 à Q-20, C-01, OWN-05, OWN-07. Documents liés : ADR-0001 (D1, D5, D7), ADR-0002, `docs/MODULE_CONTRACTS.md`

Rien de ce qui suit n'est codé : les blocs Rust sont des contrats proposés. Les `fichier:ligne` décrivent le dépôt
tel qu'il est (C = `crates/core/src/lib.rs`, J = `crates/journal/src/lib.rs`), vérifiés le 21/12/2026. Toute
capacité, durée ou seuil est « à mesurer (Q-06/Q-07) » sur la machine de référence (Q-05).

## 1. Portée et état actuel

La Fabric est le service central du CAN. Elle remplace l'usage direct de `canal` pour les trames CAN ; `canal`
reste pour les flux non critiques (diffusion sans garantie de livraison).

État actuel, tel que le dépôt le montre :

- un seul flux `broadcast` partagé, `canal` (C:75-78) ; l'émetteur n'attend jamais, l'abonné lent perd ses plus
  anciens messages (C:71-74, C:94) ;
- aucun bus logique, aucun registre, aucun backend dans le dépôt : le trait `CanDriver` existe (C:135-140) et
  rien ne l'implémente ;
- `CanFrame` ne porte que des trames classiques, 8 octets au plus (C:33-38, C:47-49) ;
- le journal lit un `broadcast` (J:346-349) et date ses trames à la sortie de la file (J:350, JRN-27).

Hors périmètre : SocketCAN et tout backend matériel (C-01, OWN-05), les protocoles, l'API de transport
(`docs/MODULE_CONTRACTS.md`), tout code. Format des exigences : **FAB-xx**, « Doit », « État actuel », « Essai ».

## 2. Contrat commun

Bloc de référence, repris à l'identique dans les documents liés.
```rust
pub enum Politique { Telemetrie, Strict }
pub enum Livraison { Trame(TrameBus), Perte(u64) }      // la perte est un marqueur dans le flux, avec son nombre
pub struct Filtre { pub id: u32, pub masque: u32, pub etendu: Option<bool> }
pub enum EtatBus { Arrete, Actif, Degrade, Deconnecte }
pub enum EtatEmission { EnFile, AccepteeBackend, LivreePairVirtuel, Echec }
// AbonnementCan::suivante(&mut self) -> Result<Livraison, FinAbonnement>
// EmetteurCan::emettre(&self, trame: CanFrame, echeance: Duration) -> Result<(), ErreurEmission>   // rend à AccepteeBackend
```

- Backend : le trait `CanDriver` existant (C:135-140) reste le contrat de backend, inchangé. Son `&str` est l'identifiant propre au backend. Les modules ne le voient plus : ils reçoivent des poignées. Exigence ajoutée : `recv` doit supporter l'annulation.
- Télémétrie : une file `broadcast` à abonné unique par abonnement (le plus ancien est perdu, `Lagged(n)` donne le nombre), conforme à ADR-0001 D7.
- Strict : une file `mpsc` bornée par abonnement. File pleine : échec immédiat par défaut (Q-19) ; frein optionnel par bus pendant au plus `delai_frein` (0 par défaut = échec immédiat), puis l'abonnement est fermé avec `FinAbonnement::Debordement`. Le frein ralentit tout le bus concerné, jamais un autre bus.

`TrameBus`, `IdBus`, `Sens` et `CanFrame` (trame de 64 octets au plus, `Copy`) sont définis par ADR-0002.
`NomBus` est une chaîne `[A-Za-z0-9_-]+`, même règle que `Dossier::fichier` (J:84-93) ; c'est le nom des
capacités `can.lire:<bus>`, `can.emettre:<bus>` (ADR-0001 D5) et de la colonne `flux` du journal.

Identifiants introduits ici, à confirmer à l'implémentation : `FinAbonnement` (`Debordement`, `Ferme`, `Panne` : ADR-0007),
`ErreurEmission` (`FilePleine`, `Echeance`, `BusDeconnecte`, `TrameInvalide`, `DroitRefuse`), `Instantane`.

## 3. Bus logiques et registre
**FAB-01 : bus logique et nom.**
Doit : un bus logique a un `NomBus` unique et un `IdBus` attribué par le registre, stable pendant la vie du
processus. L'`IdBus` n'est jamais écrit dans un fichier : le journal utilise le `NomBus`. L'identifiant du backend
(le `&str` de `CanDriver::open`, C:136) est distinct du nom logique.
État actuel : n'existe pas ; `open` accepte un nom libre (C:136, ADR-0001 1.4).
Essai : deux bus de même nom refusés ; nom hors règle refusé ; `IdBus` identiques pour deux lectures du registre.

**FAB-02 : configuration par bus.**
Doit : chaque bus déclare : son nom, son backend, `fd_autorise` (booléen), la capacité de sa file d'émission
(à mesurer), `delai_frein` (0 par défaut, Q-19). Aucune valeur par défaut chiffrée n'est fournie tant que rien
n'est mesuré (ADR-0001 D7). Une configuration incomplète est refusée au démarrage par une erreur typée.
État actuel : n'existe pas.
Essai : configuration sans capacité d'émission : refus nommant le champ ; `delai_frein` omis : valeur 0.

**FAB-03 : états du bus et transitions.**
Doit : `EtatBus` suit le tableau ci-dessous ; toute transition est comptée et tracée. Aucun état n'est orphelin.

| De | Vers | Déclencheur |
|---|---|---|
| `Arrete` | `Actif` | démarrage du bus : `open` réussi |
| `Arrete` | `Arrete` | `open` en échec : cause conservée, nouvelle tentative par l'assemblage |
| `Actif` | `Degrade` | échéances répétées du backend (seuil à mesurer) ou file d'émission saturée de façon durable |
| `Degrade` | `Actif` | retour à la normale observé (seuil à mesurer) |
| `Actif`, `Degrade` | `Deconnecte` | `DriverError::Disconnected` (C:11) |
| `Deconnecte` | `Actif` | reconnexion réussie (FAB-17) |
| tout état | `Arrete` | arrêt demandé, ou panique du travailleur du bus (FAB-04) |

État actuel : n'existe pas.
Essai : parcours de chaque ligne du tableau avec le backend virtuel ; une transition absente du tableau est impossible.

**FAB-04 : un travailleur par bus.**
Doit : chaque bus a son propre travailleur (tâche tokio). Une panique du travailleur est rattrapée à la frontière
de tâche (domaine 2, ADR-0001 D1) : le bus passe à `Arrete`, ses abonnements reçoivent `FinAbonnement::Panne` (ADR-0007 ; `Ferme` est réservé à l'arrêt demandé et au registre lâché), les
autres bus ne sont pas touchés. Le frein ou le blocage d'un bus (FAB-09) n'atteint pas un autre bus. Limite :
un backend qui bloque un thread du runtime sans `.await` n'est pas contenu (ADR-0001 D2 point 4). Après panique, le
runtime relance le travailleur avec la politique d'attente de MOD-36 (`MODULE_CONTRACTS.md`) ; limite et quarantaine : B-13.
État actuel : n'existe pas.
Essai : panique injectée dans le travailleur d'un bus : l'autre bus continue (plan §8.3 n° 1, 2, 7).

## 4. Réception et abonnements
**FAB-05 : abonnement par poignée.**
Doit : un module obtient un `AbonnementCan` par `ctx.can_lire(role, &[Filtre], Politique, capacite)`
(`docs/MODULE_CONTRACTS.md`). L'abonnement est propre à ce module et à ce rôle ; la politique est un paramètre
obligatoire, sans défaut (comme JRN-05). `suivante` rend `Livraison::Trame` ou `Livraison::Perte(n)`, et
`Err(FinAbonnement)` à la fin. `suivante` supporte l'annulation : annulée, aucune trame n'est consommée.
État actuel : n'existe pas ; le flux actuel est un `Receiver` partagé en forme (C:75-78).
Essai : `suivante` annulée par `select!` puis rappelée : même trame rendue, pas de trou.

**FAB-06 : filtres.**
Doit : `Filtre { id, masque, etendu }` retient une trame si `(trame.id & masque) == (id & masque)` et, quand
`etendu` vaut `Some(b)`, si le format de la trame est `b`. Une liste vide ne demande aucun filtre. Plusieurs
filtres demandés se combinent en OU. Le filtre effectif est le filtre accordé ET le filtre demandé : l'octroi
`can.lire:<bus>` (ADR-0001 D5) peut porter un filtre ; le module ne peut que le restreindre. Le filtrage a lieu
dans le travailleur, avant l'entrée dans la file de l'abonné : une trame filtrée n'occupe pas la file et n'est
pas une perte ; elle est comptée « filtrée ».
État actuel : n'existe pas ; le journal prend toutes les trames du flux (J:346).
Essai : octroi limité à un intervalle d'identifiants, demande plus large : seule l'intersection arrive.

**FAB-07 : ce que voit un abonné.**
Doit : un abonné voit les trames reçues (`Sens::Recue`) et celles émises par les autres modules du même bus
(`Sens::Emise`). Ses propres émissions ne lui reviennent que sur option explicite, désactivée par défaut. Aucune
trame d'un autre bus n'est jamais livrée (pas de fuite entre bus).
État actuel : n'existe pas.
Essai : deux bus, trafic indépendant : aucune trame de B chez un abonné de A (plan §8.3 n° 2) ; option d'écho
propre désactivée : l'émetteur ne se relit pas.

**FAB-08 : capacité et budget d'abonnement.**
Doit : la capacité de la file est choisie par l'abonné, dans le budget de son module (ADR-0001 D7). Un nombre
d'abonnements maximal par module est un budget du manifeste (abonnements ouverts = sessions ouvertes ; capacité des
files d'abonné = file d'entrée ; trames émises en attente = travail en cours : ADR-0001 D7, `MODULE_CONTRACTS.md` §5). Au-delà : refus explicite à l'obtention de la poignée,
compté. Valeurs : à mesurer (Q-06/Q-07).
État actuel : `canal` exige seulement une capacité ≥ 1 (C:76) ; aucun budget.
Essai : capacité demandée au-delà du budget : refus typé ; abonnements en trop : refus, les autres continuent.

Comportement par politique, en cas de contrainte (tableau de référence) :

| Situation | `Telemetrie` | `Strict` |
|---|---|---|
| File d'abonné pleine | le plus ancien est perdu ; `suivante` rend `Perte(n)` avant la trame suivante ; compté « perdue » | échec immédiat : l'abonnement est fermé, `Err(FinAbonnement::Debordement)` ; avec `delai_frein` > 0, le travailleur attend jusqu'à ce délai puis ferme de même |
| Abonné lent | n'affecte que lui ; les autres abonnés reçoivent tout | échec de cet abonnement ; avec frein, ralentit tout le bus (FAB-09) |
| Bus déconnecté | l'abonnement reste ouvert, aucune trame n'arrive ; état lisible par instantané (FAB-21) | idem ; rien n'est une perte connue : aucun trou n'est inventé |
| Arrêt du bus ou du runtime | trames déjà en file livrées, puis `Err(FinAbonnement::Ferme)` | idem |
| Panique du travailleur du bus | trames déjà en file livrées, puis `Err(FinAbonnement::Panne)` (ADR-0007) | idem |

## 5. Frein strict
**FAB-09 : règle du frein (Q-19).**
Doit : en `Strict`, file pleine : échec immédiat par défaut. Si le bus déclare `delai_frein` > 0, le travailleur
attend de la place pendant au plus ce délai (temps tokio), puis ferme l'abonnement par `Debordement`. Sans frein, le
travailleur n'attend jamais. L'effet est dit sans détour : avec frein, c'est un effet de tête de file. Le
travailleur est un seul consommateur du backend : tant qu'il attend un abonné strict, les trames suivantes du bus
ne sont distribuées à personne, y compris aux abonnés en `Telemetrie` du même bus. Aucun autre bus n'est touché.
État actuel : n'existe pas ; sur `broadcast`, freiner est impossible (JRN-09, C:71-78).
Essai : un abonné strict bloqué, un second abonné et un autre bus : avec frein, le bus freiné attend au plus le
délai puis ferme ; l'autre bus ne voit aucun retard (plan §8.3 n° 5, 6).

**FAB-10 : un bus physique ne se freine pas.**
Doit : la documentation écrit que le frein ne ralentit que la lecture par la Fabric. Pour un bus virtuel, les
trames en attente restent dans la file du backend virtuel, bornée, dont la saturation est un réglage (FAB-19) ;
l'émetteur virtuel est refusé ou perd selon ce réglage. Pour un futur bus physique, aucune trame en cours sur le
fil n'est retenue : le débordement survient en amont (pilote, noyau), hors de portée de la Fabric, et n'est pas
compté par elle. Le frein est donc une propriété des backends virtuels ; aucun autre usage n'est promis.
État actuel : sans objet.
Essai : backend virtuel saturé avec frein : émetteur refusé au-delà de sa file, aucune perte silencieuse.

**FAB-11 : lève le report de JRN-09.**
Doit : avec la Fabric, `Strict` signifie : aucune perte silencieuse ; frein réel si `delai_frein` > 0, sinon échec à
la première perte. `Livraison::Perte(n)` n'existe qu'en `Telemetrie`. En `Strict`, la fin d'abonnement par
`Debordement` porte l'échec ; l'enregistreur écrit alors le trou (cause `abonne_lent`, JRN-10) de nombre inconnu (`nombre` NULL) et marque la capture
`echouee` (JRN-06). Le flux `canal` actuel garde la règle de JRN-09 (échec explicite, pas de frein).
État actuel : JRN-09 : « strict » = échec au premier `Lagged` (C:94, J:346-348).
Essai : abonné strict lent, frein à 0 : première perte = fermeture par `Debordement`, aucune trame sautée sans signal.

## 6. Émission
**FAB-12 : file d'émission bornée par bus.**
Doit : chaque bus a une file d'émission bornée, FIFO, sans priorité entre modules ni entre identifiants (la
priorité d'arbitrage CAN n'est pas simulée, FAB-19). `emettre` met la trame en file ; file pleine : refus immédiat
par `ErreurEmission::FilePleine`, jamais d'attente sans borne, compté « rejetée ». Capacité : à mesurer.
État actuel : n'existe pas ; `CanDriver::send` prend une trame à la fois (C:137).
Essai : file d'émission saturée : refus immédiat, compteur « rejetée » incrémenté, autres bus intacts.

**FAB-13 : `emettre` et l'échéance.**
Doit : `emettre(trame, echeance)` rend `Ok` quand la trame atteint `AccepteeBackend`, c'est-à-dire quand
`CanDriver::send` a rendu `Ok` (C:137). Si l'échéance expire : `ErreurEmission::Echeance`. Si la trame est encore
en file à ce moment, le travailleur l'écarte quand il la dépile, sans l'envoyer ; si le travailleur l'a déjà donnée au backend, son sort est indéterminé : la
documentation et la métrique le disent (« échéance après remise »). `emettre` supporte l'annulation avec la même règle.
État actuel : n'existe pas.
Essai : échéance trop courte avec backend lent : `Echeance` ; trame retirée si elle n'était pas partie.

**FAB-14 : les quatre états d'émission.**
Doit : un état ne prouve que ce qu'il dit. Aucun succès n'est annoncé parce que la trame est entrée dans une file
applicative (plan §2.4).

| `EtatEmission` | Ce que cet état prouve | Ce qu'il ne prouve pas |
|---|---|---|
| `EnFile` | la file d'émission du bus a accepté la trame | rien sur le backend ni sur un pair |
| `AccepteeBackend` | `CanDriver::send` a rendu `Ok` | pas de remise à un pair, pas de présence sur un bus physique |
| `LivreePairVirtuel` | un nœud pair du bus virtuel a reçu la trame | rien sur du matériel (FAB-20) |
| `Echec` | la trame n'a pas atteint l'état suivant : file pleine, échéance, bus déconnecté, erreur du backend | l'absence de trame sur le fil si l'échec survient après remise |

Transitions : `EnFile` → `AccepteeBackend` → `LivreePairVirtuel` ; `EnFile` → `Echec` ; `AccepteeBackend` → `Echec`
(erreur tardive du backend). `emettre` rend à `AccepteeBackend` ; les états suivants sont observables par compteur
et par le harnais, pas par un futur rendu à l'appelant. `LivreePairVirtuel` n'existe que pour le backend virtuel ;
un futur backend physique définira sa propre sémantique de confirmation (plan §2.4).
État actuel : n'existe pas.
Essai : bus virtuel sans pair : l'état s'arrête à `AccepteeBackend` ; avec pair : `LivreePairVirtuel`.

**FAB-15 : erreurs d'émission typées.**
Doit : `ErreurEmission` distingue : `FilePleine` (FAB-12), `Echeance` (FAB-13), `BusDeconnecte` (état
`Deconnecte`, FAB-03), `TrameInvalide` (validation pour ce bus, par exemple une trame FD sur un bus `fd_autorise`
faux, ou une erreur `DriverError::Invalid`, C:13), `DroitRefuse` (FAB-23). Aucune erreur n'est un `panic!` (C:7).
État actuel : `DriverError` a trois variantes (C:9-16) ; aucune erreur d'émission.
Essai : un essai par variante, avec le compteur correspondant.

## 7. Horodatage et ordre
**FAB-16 : horloge, séquence, ordre.**
Doit : l'horodatage et la séquence sont pris à la source, par la Fabric (ADR-0002). Règle d'horloge : au démarrage,
le runtime relève une fois l'heure murale ; ensuite `horodatage_us` = cette heure + temps écoulé de
`tokio::time::Instant`. Il ne recule jamais sur un bus et se pilote en test (horloge en pause). La séquence est
par bus, croissante, repart à 1 à chaque démarrage du runtime. Pour une trame reçue, elle est attribuée quand le
travailleur sort la trame de `recv` ; pour une trame émise, quand `send` a rendu `Ok`, juste avant la distribution aux
abonnés. Une trame qui n'atteint pas `AccepteeBackend` ne consomme pas de numéro. Garanti : l'ordre de séquence d'un bus est l'ordre de passage dans son travailleur, pour tous
les abonnés de ce bus. Non garanti : tout ordre entre deux bus, et tout ordre entre un abonné et le fil physique.
Aucune garantie de temps réel : le système hôte et tokio n'en offrent pas sans mesure (plan §2.4).
État actuel : horodatage pris à la sortie de la file, `maintenant_us()` (J:350, J:96) ; aucune séquence.
Essai : deux abonnés, même bus : même suite de séquences, croissante ; horloge murale reculée : pas de recul.

## 8. Backend
**FAB-17 : contrat de backend et reconnexion.**
Doit : `CanDriver` reste inchangé (C:135-140). Le travailleur fait un `select` entre `recv` et la file d'émission.
Exigence ajoutée : `recv` supporte l'annulation, sans perte de trame quand le `select` choisit l'autre branche (le
futur `recv` perdu à l'annulation est un défaut du backend). Reconnexion : après `Disconnected`, le travailleur
rappelle `open` avec une attente bornée entre tentatives (valeur à mesurer) ; chaque tentative est comptée ; le
bus reste `Deconnecte` tant qu'elle échoue ; les files d'émission sont vidées en `Echec` (`BusDeconnecte`) à la
déconnexion, jamais gardées pour plus tard.
État actuel : le trait existe (C:135-140) ; aucune implémentation, aucune reconnexion.
Essai : déconnexion puis reconnexion virtuelle : état `Deconnecte` puis `Actif`, émissions pendant la coupure en `Echec`.

**FAB-18 : `DriverError` vers `EtatBus`.**
Doit : `Disconnected` (C:11) : `Deconnecte`. `Timeout` (C:15) : compté ; répété au-delà du seuil : `Degrade`
(FAB-03). `Invalid` (C:13) sur `send` : la trame est refusée (`TrameInvalide`), l'état du bus ne change pas ; sur
`open` : le bus reste `Arrete`, cause conservée. Les modules ne voient jamais `DriverError` : ils voient
`ErreurEmission` (FAB-15).
État actuel : `DriverError` existe (C:9-16) ; aucun mapping.
Essai : un essai par variante avec l'erreur de pilote virtuelle (FAB-19).

## 9. Bus virtuel déterministe
**FAB-19 : bus virtuel (plan §8.1).**
Doit : le dépôt fournit un backend virtuel en mémoire, sans root ni noyau (C-01) : plusieurs bus, plusieurs nœuds
par bus. Réglages par bus : latence et gigue (en temps tokio), perte, duplication, réordonnancement, altération
d'octets (la longueur reste valide), déconnexion et reconnexion, erreur de pilote injectée, saturation (file
bornée du backend). Un scénario scripté pilote ces réglages dans le temps. Tout réglage a une valeur nulle par
défaut ; aucune valeur chiffrée n'est imposée par ce document. Non simulés : l'arbitrage, le débit binaire, les
trames d'erreur du bus.
État actuel : n'existe pas ; aucun backend virtuel (`docs/reports/PHASE_A_BASELINE.md`).
Essai : un essai par réglage, vérifié sur les compteurs de FAB-21.

**FAB-20 : déterminisme.**
Doit : définition. Un scénario est déterministe si, pour la même graine `u64`, le même scénario et le même
code, l'exécution produit la même suite de livraisons (trames et pertes, avec séquences et horodatages), dans le
même ordre. Conditions : horloge tokio en pause, runtime à un seul thread, générateur pseudo-aléatoire écrit à la
main (algorithme à fixer à l'implémentation, aucune dépendance, Q-20), un flux de nombres propre à chaque bus
dérivé de la graine et de son `NomBus`, pour qu'ajouter un bus ne change pas les autres. En multi-thread, rien n'est
garanti. Un passage en virtuel ne prouve rien sur du matériel, un pilote fournisseur ou un véhicule (plan §8.1).
État actuel : n'existe pas ; l'horloge en pause est déjà utilisée par les tests (`test-util` en dépendance de
développement, `crates/app/Cargo.toml:13`, `crates/journal/Cargo.toml:14`) ; le futur crate runtime fera de même.
Essai : même graine, deux exécutions : suites identiques octet pour octet ; graine différente : suite différente.

## 10. Métriques
**FAB-21 : compteurs et instantané.**
Doit : compteurs par bus et par abonnement : reçues, émises, rejetées, perdues, filtrées, invalides, retardées.
« Perdue » : trame ou lot compté par `Perte(n)` ou par `Debordement`. « Rejetée » : refusée à l'émission.
« Invalide » : refusée par la validation (FAB-15, FAB-22). « Retardée » : dont la distribution a été différée par le
frein (FAB-09) ou par la latence virtuelle. Lecture par instantané copié (`Instantane`), aucune dépendance, pas
de verrou tenu pendant la lecture. Les compteurs remplacent le statique global `TRAMES_PERDUES` (J:17) et ceux de
`signaler_pertes` (C:107-109) pour les trames CAN (ADR-0003).
État actuel : compteurs globaux seulement (J:17, C:107-109), non par bus ni par abonné.
Essai : trafic connu : chaque compteur égal à la valeur attendue, par bus et par abonnement.

**FAB-22 : trames invalides.**
Doit : une trame FD sur un bus `fd_autorise` faux est refusée à l'émission (`TrameInvalide`) et, venue du backend,
écartée et comptée « invalide ». Une trame invalide ne perturbe ni la séquence ni un autre bus (plan §8.3 n° 24,
pour la part CAN ; l'analyse des messages d'un protocole relève des packs).
État actuel : `CanFrame::new` valide id et longueur (C:42-58) ; le bus n'existe pas.
Essai : trame FD sur bus classique : refusée, séquence du bus inchangée.

## 11. Droits et budgets
**FAB-23 : droits à la poignée.**
Doit : `can.lire:<bus>` et `can.emettre:<bus>` (ADR-0001 D5) sont vérifiés quand le module obtient sa poignée :
la poignée porte sa portée, aucun contrôle par trame. Lire n'implique pas émettre. Pas de joker. Un refus rend
une erreur typée (`DroitRefuse` à l'émission, erreur du contexte à l'abonnement), incrémente un compteur par
module et laisse un événement sans contenu de trame (ni identifiant, ni données). Les droits sont fixés au
démarrage ; pas de révocation en marche.
État actuel : n'existe pas (ADR-0001 1.4).
Essai : lecture ou émission non déclarée refusée, compteur et événement présents, trame absente de l'événement
(plan §8.3 n° 4).

**FAB-24 : budgets de la Fabric.**
Doit : les budgets liés au CAN (abonnements ouverts = sessions ouvertes ; capacité des files d'abonné = file d'entrée ; trames émises en attente =
travail en cours : ADR-0001 D7, `MODULE_CONTRACTS.md` §5) ont une
valeur courante, un maximum et un compteur de refus, lisibles par `ctx.compteurs()` (ADR-0001 D7). Il n'y a
aucune limite dure de mémoire ou de CPU (ADR-0001 D7, Q-11).
État actuel : n'existe pas.
Essai : budget épuisé : refus explicite, valeurs courante, maximale et de refus relues.

## 12. Effets sur le journal
**FAB-25 : l'enregistreur sur la Fabric.**
Doit : l'enregistreur est un abonné. Il reçoit `can.lire:<bus>` et `stockage.ecrire:<espace>` (précision d'ADR-0001 D8,
ADR-0003). Il s'abonne en `Strict` ou en `Telemetrie` selon son niveau (JRN-05). En `Telemetrie`, `Perte(n)` donne un
trou au nombre exact `n` (JRN-10). En `Strict`, `Debordement` donne la fin de capture en échec (JRN-06). L'horodatage
enregistré vient de l'enveloppe, plus de la sortie de la file (résout JRN-27, J:350). Le marqueur de trou dans le
flux rejoué (JRN-35) reste reporté : le rejeu émet des trames et ne peut pas injecter un `Livraison::Perte` ; les trous
restent au bilan du rejeu. Le rejeu republie sur un bus qui n'est pas celui enregistré (ADR-0001 D5, P6).
État actuel : le journal lit un `broadcast` (J:346-349) et date à la sortie de la file (J:350).
Essai : abonné `Telemetrie` lent : trou égal au nombre perdu ; abonné `Strict` : session `echouee`, trou présent.
Mise à jour D-13b (format v2, ADR-0008) : séquence écrite. L'enregistreur écrit la séquence de l'enveloppe (FAB-16) dans la colonne `seq`, sans calcul : un saut n'est pas un trou. Le sens n'est pas écrit (décision du propriétaire du 22/12/2026).

**FAB-26 : le format du journal ne change pas.** Levée le 22/12/2026 par l'ADR-0008 (format v2, D-13) ; le texte qui suit est gardé pour l'historique.
Doit : le format v1 du journal, accepté le 21/12, n'est pas modifié (Q-17 : plus tard). Les drapeaux FD, la séquence
et la longueur RTR n'ont pas de colonne : la Fabric ne les écrit pas dans le journal tant qu'une migration v2 n'est pas
décidée par ADR. Devant une trame FD ou RTR, l'enregistreur applique Q-21 : trou `non_representable` (ADR-0002 §7).
État actuel : colonnes de `trames` : `flux`, `horodatage_us`, `can_id`, `etendu`, `donnees` (J:126-134).
Essai : contrôle documentaire ; aucune colonne ajoutée dans le code du journal.
Depuis D-13 : `trames` porte `drapeaux`, `dlc_rtr`, `seq` et `session` ; les trames FD et distantes sont enregistrées ; le trou `non_representable` n'est plus écrit (`docs/JOURNAL_STORAGE_SPEC.md` §3, §4, JRN-39, JRN-40).

## 13. Table de couverture

Puces du plan §2.4 :

| Puce du plan §2.4 | Exigence |
|---|---|
| Plusieurs bus actifs simultanément | FAB-01, FAB-04 |
| Identifiants logiques distincts de ceux du backend | FAB-01 |
| Configuration, capacités, état, statistiques, santé par bus | FAB-02, FAB-03, FAB-21 |
| Chemins de réception et d'émission indépendants | FAB-04, FAB-12, FAB-17 |
| Travailleurs par bus, ordonnancement et contention documentés | FAB-04, FAB-09, FAB-16 ; équité : report (§14) |
| Plusieurs abonnés, files bornées indépendantes | FAB-05, FAB-08 |
| Filtres et abonnements limités aux bus autorisés | FAB-06, FAB-23 |
| Politique de débordement explicite par abonnement | FAB-05, FAB-08, FAB-09, FAB-11 |
| Limites de file d'émission, rejet observable ; priorité « là où justifié » | FAB-12, FAB-21 ; priorité : non retenue, FIFO (FAB-12) |
| Déconnexion, reconnexion, dégradation, reprise | FAB-03, FAB-17, FAB-18 |
| Bus virtuels déterministes | FAB-19, FAB-20 |
| CAN FD dans le modèle et l'API | FAB-02, FAB-15, FAB-22, ADR-0002 |
| États en file, acceptée, livrée au pair virtuel, échec | FAB-13, FAB-14 |
| Horodatage, ordre, source d'horloge | FAB-16 |
| Compteurs reçues, émises, rejetées, perdues, filtrées, malformées, retardées | FAB-21 |
| Pas de promesse de temps réel | FAB-16, FAB-20 |

Plan §2.6, éléments à documenter pour la Fabric :

| Élément | Où |
|---|---|
| Sémantique de livraison | FAB-05, FAB-14 |
| Ordre et portée | FAB-16 |
| Capacité des files | FAB-08, FAB-12 (valeurs à mesurer) |
| Comportement au débordement | tableau du §4, FAB-09, FAB-11 |
| Propagation du frein | FAB-09, FAB-10 |
| Annulation | FAB-05, FAB-13, FAB-17 |
| Reprise et doublons | aucune reprise automatique des trames ; doublons seulement par réglage virtuel (FAB-19) |
| Métriques et événements | FAB-21, FAB-23 |

Scénarios du plan §8.3 :

| N° | Scénario | Exigence |
|---|---|---|
| 1 | Plusieurs bus actifs | FAB-01, FAB-04 |
| 2 | Trafic indépendant, sans fuite | FAB-07 |
| 3 | Nombreux modules, filtres différents | FAB-06, FAB-08 |
| 4 | Lecture et émission non autorisées | FAB-23 |
| 5 | Abonné lent, les autres sains | FAB-08, FAB-09 |
| 6 | Files d'abonné et d'émission pleines, chaque politique | FAB-09, FAB-11, FAB-12 |
| 7 | Déconnexion et reconnexion d'un bus | FAB-17, FAB-18 |
| 16 | Fort volume, plusieurs modules et bus | FAB-21 ; volumes : à mesurer (Q-06) |
| 24 | Entrée malformée sans corruption d'une autre session ou d'un autre bus | FAB-22 |

## 14. Points ouverts

- Équité entre émetteurs d'un même bus : la file est FIFO ; le partage entre l'émission et la réception dans le
  `select` du travailleur n'est pas arbitré. À étudier avec mesures.
- Valeurs de capacité, de `delai_frein`, d'attente de reconnexion et seuils de `Degrade` : à mesurer (Q-06/Q-07).
- Horodatage fourni par un backend physique (hors programme) : la règle de FAB-16 suppose l'horloge de la Fabric.
- Le marqueur de trou dans le flux rejoué (JRN-35) reste reporté : voir FAB-25.

## Précisions de la phase D (D-04b1, relu par Fable, 21/12/2026)

- `CanDriver::recv` doit être sûr à l'annulation : la tâche de bus l'interrompt pour servir une commande ou l'arrêt. Vrai pour le bus virtuel ; à écrire dans le commentaire du trait en D-04b2.
- `open()` et `close()` d'un backend ne sont pas bornés par le bus logiciel : un backend qui ne rend jamais la main retient l'arrêt (l'arrêt interrompt `open` pendant une reconnexion, pas `close`). Délais à mesurer ; point ouvert.
- Après la panique de sa tâche, un bus passe `Arrete`, ses abonnements sont fermés et `Instantane.abonnements` vaut 0 ; la relance automatique (FAB-04) est reportée à D-05.
- Télémétrie : une perte est comptée quand l'abonné lit la marque `Perte(n)` (FAB-21) ; un abonné qui ne lit plus n'apparaît pas dans `perdues`.

## Précisions de la phase D (D-04b2, relu par Fable, 21/12/2026)

- FAB-15 gagne la variante `BusArrete` (arrêt demandé ou panique de la tâche du bus). `DroitRefuse` existe mais n'est jamais rendu par le bus : il est réservé au contexte des modules (D-05).
- Un `DriverError::Timeout` du pilote à l'émission est rendu `Echeance` à l'appelant ; son sort est indéterminé si la trame avait été remise.
- La « rejetée » de FAB-21 est répartie en `rejetees` (file pleine), `invalides` (FD sur bus classique ou `Invalid` du pilote) et `emissions_coupees` (bus déconnecté, y compris les demandes en file vidées à la coupure). Une demande dont l'appelant est déjà parti, écartée de la file sans être envoyée (échéance, abandon, coupure ou arrêt), est comptée dans `echeances`, jamais dans `emissions_coupees` (D04B2-02).
- `Degrade` n'est atteint que par des `Timeout` consécutifs (`seuil_degrade`), en réception comme en émission ; retour à `Actif` au premier succès ; compte remis à zéro à la déconnexion. La dégradation par saturation durable de la file d'émission (FAB-03) reste sans définition mesurée.
- Partage entre réception et émission : au plus une émission servie après chaque retour de `recv` (un pour un sous charge) ; aucune mesure ne le justifie encore (point ouvert §14).
- Pendant un `send`, la tâche du bus ne lit pas le backend et ne sert pas les commandes : effet de tête de file, borné par l'échéance de l'appelant.
- `LivreePairVirtuel` (FAB-14) se lit sur `CompteursVirtuels.livrees` du réseau virtuel, jamais sur le bus logiciel.
- Les transitions d'état sont comptées (`Instantane.transitions`) et tracées sur la sortie d'erreur (numéro de bus, ancien et nouvel état), sans contenu de trame.
- La file d'émission est vidée en trois points de la reconnexion (entrée, attente, après chaque `open`) : rien de ce qui a été demandé avant ou pendant la coupure ne part après. Fenêtre résiduelle entre le dernier vidage et le passage `Actif`, sans `.await` entre les deux, atteignable seulement en multi-thread par un appelant suspendu pendant toute la coupure (D04B2-05).
- L'exigence d'annulation sûre de `recv` et `send` est écrite dans le commentaire du trait `CanDriver` (`crates/core/src/lib.rs`).

## Précisions de la phase D (D-07b1, enregistreur sur le bus, relu par Fable, 21/12/2026)

- `AbonnementCan::suivante_sans_attente` : mêmes compteurs que `suivante` ; en strict, la file est rendue en entier avant `Debordement`.
- Côté enregistreur, au débordement : une perte comptée (`observees = commitees + perdues`, bilan non `complet()`) et un trou de nombre NULL (FAB-11) ; ce compte est un minimum connu. `Debordement` fait échouer la capture aux deux niveaux. `Ferme` (arrêt demandé, registre lâché) donne une fin normale ; une panique de la tâche du bus donne `Panne` (précisions D-07b2).
- Le sens et la séquence ne sont pas écrits (FAB-26). Depuis D-13b (ADR-0008), la séquence est écrite ; le sens ne l'est toujours pas. Un bus `Deconnecte` pendant la capture n'invente aucun trou.
- Horloges : trames et trous de lecture suivent l'horloge du bus ; début et fin de session, choix du fichier du jour au démarrage et fin d'un trou `panique_ecriture` restent à l'heure système, les deux peuvent s'écarter.
- D07B1-05 : le trou `Perte(n)` est daté à la lecture, donc après les trames qui le suivent dans la file ; à minuit, il peut tomber dans le fichier du lendemain (déclencheur de l'écart JRN-28).
- D07B1-06 : si la tâche d'écriture panique sur le lot qui porte la marque de débordement, le trou `panique_ecriture` a un nombre exact et le « nombre inconnu » disparaît ; la session reste `echouee`.

## Précisions de la phase D (D-05c, relance d'un bus après panique, relu par Fable, 21/12/2026)

- Entrée : `Fabric::ajouter_bus_relancable(config, ReglagesRelance, fabrique)`, fabrique `Fn() -> D + Send + Sync + 'static`, appelée à l'inscription puis à chaque relance, dans la tâche relancée (sa panique compte comme un échec). Erreurs : celles de `ajouter_bus`, plus `Config("fenetre_relances")` pour une fenêtre nulle. Un bus inscrit par `ajouter_bus` n'est jamais relancé (FAB-04 n'est tenu que par la nouvelle entrée).
- Attente de MOD-36 : 100 ms doublées à chaque échec, plafond 30 s, remise à 100 ms après plus de 60 s de marche. Un arrêt demandé interrompt l'attente et un `open` de relance ; une `Fabric` lâchée met fin au gardien.
- Limite : `ReglagesRelance { relances, fenetre_relances }`, échecs comptés sur une fenêtre glissante, sans valeur par défaut. Au-delà : quarantaine, le bus reste `Arrete` jusqu'au redémarrage du processus (Q-36) ; `Instantane.relances` et `Instantane.quarantaine`. `EtatBus` ne gagne pas d'état.
- Transitions (FAB-03) : panique `Actif` → `Arrete` ; relance réussie `Arrete` → `Actif` ; ouverture refusée ou fabrique qui panique : un échec compté, sans transition. Un pilote absent assez longtemps mène donc en quarantaine, alors qu'une coupure en marche (FAB-17) est réessayée sans fin.
- Poignées : `AbonnementCan` refermé (`Panne`, ADR-0007) après les trames déjà en file, pour toujours (le rattacher cacherait une perte de nombre inconnu en strict, FAB-11). `EmetteurCan` rattaché : `BusArrete` entre la panique et la relance, puis il refonctionne. `abonner` et `emetteur` rendent `Err(Arrete)` pendant ce temps.
- Rien de ce qui était en file ne part après la relance : émissions en file ou en cours → `BusArrete`, sans compteur ; abonnements en file → poignée `Panne`.
- Séquence (FAB-16) : elle continue, jamais remise à 1 ; un saut n'est pas une perte. Les trames reçues par le backend pendant la panne sont perdues sans être comptées.
- L'instance précédente du pilote est lâchée sans `close` : le pilote libère ses ressources à son `Drop` (écrit dans le commentaire de `CanDriver`).
- `open` et `close` restent non bornés (§14, Q-36 : après les mesures). Un `open` de relance qui ne rend jamais la main laisse le bus `Arrete`, sans échec compté, jusqu'à l'arrêt.
- `Instantane.abonnements` est juste après la relance, et un `abonner` abandonné avant le dépôt de sa commande n'est plus compté (garde, correction du constat relevé en D-05b). D05C-03 : en multi-thread, il peut rester à +1 si un `abonner` dépose sa commande juste après le vidage de la file par la tâche qui meurt ; jamais négatif.
- D05C-04 : selon les réglages, la quarantaine peut être inatteignable, car la fenêtre glisse pendant que l'attente double (exemple : `relances = 10`, fenêtre de 60 s, panique permanente : relance sans fin). Aucune inscription ne le contrôle : à l'appelant de choisir ses valeurs.
- Constantes de MOD-36 recopiées dans `bus.rs` (`shortcut:`), à réunir avec `superviseur.rs` après D-05b.

## Précisions de la phase D (D-05b1, accès des modules, 21/12/2026)

- Le `DroitRefuse` de FAB-15 est rendu par la poignée d'un lancement terminé.
- L'identité `qui` est donnée par l'orchestre (rang d'inscription + 1) et n'est jamais visible du module. `qui = 0` est réservé au code hors module : le code d'assemblage qui s'abonne directement à la `Fabric` doit l'utiliser, sinon il ne verrait pas les émissions d'un module. Précision (D-07b3) : les modules du journal passent par leur contexte et gardent le `qui` de l'orchestre ; l'enregistreur n'émet pas, donc il voit toutes les émissions (test `module_enregistreur_voit_les_emissions_d_un_module`).
- FAB-23 (« aucun contrôle par trame ») : le témoin de vie d'une poignée est relu par trame ; c'est un contrôle de vie, pas de droit.
- FAB-24 se lit par `ctx.compteurs()` et, côté assemblage, par `Orchestre::compteurs`.

## Précisions de la phase D (D-05d, budgets du bus, niveau 3, 22/12/2026)

- La part de budget `travaux` d'une émission de module vit avec la demande jusqu'à sa sortie de la file du bus : le bus porte un jeton opaque, lâché avant toute réponse. `EmetteurCan::emettre` ne change pas.
- Un abonnement lâché est retiré à la trame suivante, ou par une purge à la réception d'une commande. La purge est amortie : elle tourne quand la liste atteint le double de sa taille après la purge précédente, au moins 16 ; la liste ne dépasse jamais `max(2 × abonnements gardés, 16)`. Elle ne retire que des abonnés partis. `Instantane.abonnements` peut donc compter des abonnements déjà lâchés jusqu'à la purge ou la trame suivante.
- `Instantane.reveils_en_panique` : gestes de la tâche du bus (réveiller ou lâcher un abonné ou un appelant) dont la panique a été attrapée. Tout canal vers un module tenu par la tâche est dans une `Enveloppe` qui le lâche sous garde. Un `Waker` de module qui panique ne fait plus tomber le bus : l'abonné fautif est retiré (il lit `Ferme`, par une raison propre, `RAISON_REVEIL` ; pour lui seul, les trames passées après son retrait ne sont pas livrées : troisième cas de fermeture de la file d'un abonné vivant, avec le débordement et la fin de la tâche), l'appelant fautif est tenu pour servi, les autres ne voient rien.
- File de commandes d'abonnement : 8 places par génération de la tâche. Au-delà, une tâche relais attend la place puis dépose elle-même la commande ; l'appelant n'attend qu'une `oneshot` remplie par le relais. Aucun `Waker` d'appelant n'est réveillé par la tâche du bus (P1), et aucune place ne passe par le futur de l'appelant : un appel oublié (`std::mem::forget`) laisse un abonnement ouvert compté sur le seul budget `sessions` de son module, il ne vole aucune place (V1). Un appel abandonné avant d'avoir sa place arrête son relais. Si la tâche tombe pendant l'attente, l'appel rend `Arrete` ; la génération relancée a ses 8 places propres. `abonner` s'appelle dans le runtime tokio.
- Limites, non fermées (audit des packs) : un réveil qui bloque ou boucle (MOD-22) ; `panic = abort` ; un réveil piégé appelé hors de la tâche du bus (horloge de tokio à l'échéance d'un `emettre`, `tokio::time::sleep`, tâche relais) ; un réveil ou une charge de panique qui panique deux fois (même classe que `std::process::abort`).
- Sous une rafale d'abonnements, la tâche sert les commandes avant le pilote : coût amorti, pas nul. Aucun budget de rythme d'abonnement (à revoir en D-09).

## Précisions de la phase D (D-07b2, panne ou arrêt d'un abonnement, relu par Fable et Opus, 22/12/2026)

- `FinAbonnement` a trois variantes (ADR-0007). Ce que lit l'abonné, toujours après les trames restées en file, et à chaque appel suivant :

  | Fin | Abonné déjà servi | Abonné dont la commande était encore en file |
  |---|---|---|
  | Arrêt demandé (`Fabric::arreter`) ou registre lâché | `Ferme` | `Ferme` |
  | Panique dans la boucle de la tâche, bus relançable ou non | `Panne` | `Panne` |
  | Panique dans `close()` après un arrêt demandé | `Ferme` | `Ferme` |
  | Débordement strict, puis panique | `Debordement` | sans objet |
  | Réveil du fautif en panique, bus en marche (D-05d) | `Ferme` pour le fautif seul ; les autres ne voient rien | sans objet |

- Mécanisme : un drapeau par génération de la tâche, levé à la sortie de la boucle par l'arrêt, avant `close()`. Une file d'abonné vivant n'est fermée que par un débordement, par le retrait du fautif (raison propre) ou par la fin de la tâche. Toute cause future de fermeture doit avoir sa propre raison, sinon elle est lue `Panne`. Une panique survenue après la demande d'arrêt mais avant que la boucle la voie donne `Panne` (sens sûr, N2) ; une extinction du runtime tokio aussi.
- `Panne` est définitive pour la poignée et ne dit pas si le bus reviendra (relance ou quarantaine) : il faut s'abonner de nouveau. `AbonnementModule` la rend telle quelle ; « lancement terminé » reste `Ferme`.
- `AbonnementCan::fin_constatee() -> Option<FinAbonnement>` (ADR-0007 D6, Q-51) : `None` tant que le canal est ouvert, sinon la fin que `suivante` rendrait une fois la file vidée. Rien n'est consommé. `AbonnementModule::fin_constatee` délègue, et rend `Some(Ferme)` si le lancement qui a obtenu la poignée est terminé (D-07b3, Q-52 ; avant D-07b3, `AbonnementModule` ne l'exposait pas).
- Enregistreur (`enregistrer_bus`) : `Panne` donne un trou `relance` de nombre NULL à son rang, une perte comptée (ce « 1 » n'est pas un minimum connu), session `echouee`, `Err(ErreurCapture::Perte)` aux deux niveaux ; le superviseur le relance. Au signal d'arrêt, une fin déjà survenue (panne ou débordement cachés par plus d'un lot en file) est constatée sans lire la file : les trames encore en file ne sont ni lues ni comptées, le trou de nombre inconnu les couvre.
- Pendant le drain d'arrêt, l'enregistreur ne lit plus mais garde son abonnement jusqu'à son retour : un abonné strict dont la file se remplit fait attendre le bus une fois (`delai_frein`), puis est retiré par `Debordement`, sans effet sur la capture (D07B2-06).
- Rejeu : `rejouer_bus` émet par un `EmetteurCan`, avec une échéance par émission. `BusArrete` arrête le rejeu (`interrompu`), même s'il est passager (relance en cours). Toute autre erreur est comptée dans `BilanRejeu::non_emises`, sans nouvel essai (une `Echeance` après remise a pu partir, FAB-13). `Ok` ne prouve pas la remise à un pair (FAB-14). Ne pas rejouer sur le bus qu'on enregistre (FAB-25). Le détail par erreur se lit sur `Instantane` (`rejetees`, `echeances`, `emissions_coupees`, `invalides`).
