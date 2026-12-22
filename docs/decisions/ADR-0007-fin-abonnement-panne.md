# ADR-0007 : fin d'un abonnement, distinguer la panne du bus de son arrêt

- Statut : `Accepté` (21/12/2026, règle Q-39 : traduction fidèle de Q-36, Q-45, vérifiée par relecture de Fable)
- Date : 21/12/2026
- Niveau d'audit : 2 (API publique du runtime)
- Décision du propriétaire ([`docs/SDK_REQUIREMENTS.md`](../SDK_REQUIREMENTS.md)) : Q-36 (« Distinguer
  panne et arrêt d'un abonnement : nouvelle variante de `FinAbonnement` dans D-07b2, avec un ADR ») ;
  Q-45 (cause `relance`, précisions N1 à N6 du §3 acceptées) ; Q-39 pour le passage au statut `Accepté`.
  Décisions du coordinateur sous Q-50 : Q-51 (D6, `fin_constatee`) ; Q-52 (D6 amendé : la poignée de module l'expose)
- Spécifications touchées : [`docs/CAN_FABRIC_SPEC.md`](../CAN_FABRIC_SPEC.md) FAB-04, FAB-05, FAB-11,
  FAB-25 et les précisions D-07b1 et D-05c ; [`docs/JOURNAL_STORAGE_SPEC.md`](../JOURNAL_STORAGE_SPEC.md)
  JRN-06, JRN-10, JRN-16
- Paquet : D-07b2 (cahier `.claude/cahiers/cahier-D07b2.md`)

Cet ADR traduit Q-36 et Q-45. Ce qui n'est pas dans le texte de Q-36 est listé au §3, un par un ; Q-45 l'a accepté.
Numéros de la forme fichier:ligne, relevés sur le commit `dfeefd1`. `B` = `crates/runtime/src/bus.rs`,
`J` = `crates/journal/src/lib.rs`, `X` = `crates/runtime/src/contexte.rs`.

## 1. Contexte (faits du code)

- `FinAbonnement` a deux variantes, `Debordement` et `Ferme` (B:112-115).
- Un abonné lit `Ferme` quand sa file est fermée sans débordement (B:699, 709, 729, 742). Sa file se ferme
  quand la tâche du bus se termine, que ce soit par un arrêt demandé ou par une panique (FAB-04).
- Depuis D-05c, un bus inscrit avec une fabrique est relancé après une panique (B:950, `gardien`). Les
  abonnements d'avant la panique restent fermés pour toujours ; il faut s'abonner de nouveau (B:311-318).
  Les trames reçues par le pilote pendant la panne sont perdues sans être comptées.
- L'enregistreur traite `Ferme` comme une fin normale : session `close`, `Ok(bilan)`, aucun trou (J:1411,
  J:1483). Le superviseur prend ce `Ok` pour une fin définitive et ne le relance pas.
- Conséquence relevée dans le cahier de D-05c (question 1) : après une panne, le bus revient, pas
  l'enregistreur, et le fichier ne porte aucune trace de l'absence.

## 2. Décision

### D1. Nouvelle variante

```rust
pub enum FinAbonnement {
    /// Abonnement strict fermé parce que sa file était pleine (FAB-11).
    Debordement,
    /// Arrêt demandé du bus, ou registre lâché : fin normale.
    Ferme,
    /// La tâche du bus s'est terminée sans arrêt demandé (panique). Des trames ont pu passer
    /// sans être vues, en nombre inconnu. Il faut s'abonner de nouveau.
    Panne,
}
```

### D2. Quand chaque variante est rendue

| Fin de la tâche du bus | L'abonné lit |
|---|---|
| Arrêt demandé (`Fabric::arreter`) ou registre lâché | `Ferme` |
| Panique de la tâche, que le bus soit relançable ou non | `Panne` |
| Débordement d'un abonné strict (avant ou sans panique) | `Debordement` |

Dans les trois cas, les trames déjà dans la file de l'abonné sont rendues d'abord, et la même fin est
rendue à chaque appel suivant.

### D3. Ce qui ne change pas

- L'abonnement n'est pas rattaché au bus relancé (D-05c, FAB-11) : `Panne` est définitive pour cette poignée.
- `Panne` ne dit pas si le bus reviendra (relance) ou non (quarantaine, bus sans fabrique). Cela se lit sur
  `Fabric::etat` et `Instantane`. Pas de levée de quarantaine (Q-36).
- `EtatBus`, `Instantane`, `Livraison`, `EmetteurCan`, la relance et ses réglages.
- `AbonnementModule` (X:342-366) : il rend `Ferme` quand le lancement qui l'a obtenu est terminé, et sinon
  le résultat du bus tel quel. Un module voit donc `Panne` sans changement de `contexte.rs`.

### D4. Ce que doit faire un abonné

- `Ferme` : rien n'est perdu ; il s'arrête.
- `Debordement` : au moins une trame perdue (inchangé).
- `Panne` : il doit considérer qu'un nombre inconnu de trames est perdu, depuis sa dernière trame lue
  jusqu'à son prochain abonnement.

### D5. Enregistreur (`enregistrer_bus`)

Sur `Panne`, l'enregistreur écrit un trou de nombre inconnu à son rang, clôt la session `echouee` et rend
`Err(ErreurCapture::Perte)`, quel que soit le niveau. Le superviseur le relance ; la capture relancée
écrit le trou `relance` du démarrage (JRN-16, code existant). Le format du fichier ne change pas.

### D6. Lire la fin sans consommer (ajout du 22/12/2026, Q-51)

`AbonnementCan::fin_constatee(&self) -> Option<FinAbonnement>` rend `None` tant que le canal est ouvert, sinon la fin que
`suivante` rendrait une fois la file vidée ; les trames en file restent en file. `enregistrer_bus` l'appelle une fois, au
signal d'arrêt, si la lecture est encore ouverte. Une panne ou un débordement déjà survenus donnent alors le trou et
l'`Err(Perte)` de D5, même si des trames restent en file ; elles ne sont ni lues ni comptées, le trou de nombre inconnu
les couvre. La version d'API reste 0.1.0.

Amendement du 21/12/2026 (D-07b3, Q-52) : `AbonnementModule::fin_constatee(&self) -> Option<FinAbonnement>` délègue à
`AbonnementCan::fin_constatee` et rend `Some(Ferme)` si le lancement qui a obtenu la poignée est terminé, comme `suivante`.
`module_enregistreur` l'appelle par la même boucle de capture, une fois, au signal d'arrêt. Le texte d'origine disait
« `AbonnementModule` ne l'expose pas » : sans elle, la fin `Ok` sans trou de J1 revenait sur le chemin des modules
(constat D07B3-01 ; test `module_panne_avant_le_signal_cachee_par_un_lot_plein`). C'est un lecteur `&self` : aucun réveil,
aucun budget, aucun état modifié.

Pourquoi : sans elle, une panne survenue avant le signal et cachée par plus d'un lot en file donnait une fin `Ok` sans
trou (attaque J1 de la relecture de D-07b2). Ce point dépasse Q-36 et Q-45 : il est accepté par le coordinateur (Q-51),
sous la délégation Q-50.

## 3. Ce qui traduit Q-36, et ce qui est nouveau

| Point | Nature |
|---|---|
| Une variante de plus dans `FinAbonnement`, dans D-07b2, avec un ADR | Q-36, mot pour mot |
| L'enregistreur écrit un trou après une panne | Q-36 (c'est le défaut décrit par la question 1 de D-05c) |
| **N1.** Le nom `Panne` | **Nouveau**, inévitable (Q-36 ne nomme pas la variante) |
| **N2.** Frontière : « panne » = toute fin de la tâche sans arrêt demandé. Une panique survenue après la demande d'arrêt (dans `close`) reste `Ferme`. Une extinction du runtime tokio qui lâche la tâche donne `Panne` | **Nouveau** (précision ; va dans le sens sûr : un trou de trop plutôt qu'un trou manquant) |
| **N3.** Un bus non relançable (`ajouter_bus`) rend aussi `Panne` | **Nouveau** (Q-36 vient de la relance, D-05c ; la panique est la même) |
| **N4.** L'enregistreur échoue aux deux niveaux, télémétrie comprise | **Nouveau**, mais forcé par le but : un `Ok` n'est pas relancé, donc l'enregistreur ne reviendrait pas. Même règle que `Debordement` (ADR-0005 D6ter) |
| **N5.** Cause du trou : `relance`, réutilisée | **Nouveau.** Option la plus petite : aucun texte nouveau dans les fichiers, aucune variante de `Cause`. L'autre option, une cause `bus_en_panne`, est à décider avec la migration v2 (D-11) : Q-45 |
| **N6.** Le bilan compte une trame perdue pour une panne (nombre du trou : NULL) | **Nouveau.** Reprise de la règle de `Debordement`, mais ici « 1 » n'est pas un minimum connu : surestimation possible d'une trame, jamais de sous-estimation (cahier, question 2) |

N1 à N6 dépassaient le texte de Q-36 ; le propriétaire les a acceptés un par un (Q-45).

## 4. Alternatives rejetées

- **Rattacher l'abonnement au bus relancé.** Cacherait une perte de nombre inconnu, ce que `Strict`
  interdit (FAB-11). Déjà écarté en D-05c.
- **Une marque `Livraison::Perte` puis la suite des trames.** Même défaut : le nombre est inconnu, et
  `Perte(n)` promet un nombre exact (FAB-25).
- **Garder `Ferme` et laisser l'abonné lire `Fabric::etat`.** L'état lu après coup peut déjà être `Actif`
  (bus relancé) ; un module n'a pas accès à la `Fabric`.
- **`Ferme { panne: bool }`.** Casse tous les usages de `Ferme`, pour la même information.
- **Un état de plus dans `EtatBus`.** Ne dit rien à un abonnement déjà fermé ; D-05c a décidé que
  `EtatBus` ne gagne pas d'état.
- **Faire rendre `Ok` à l'enregistreur en télémétrie.** Voir N4.

## 5. Conséquences

- Changement de contrat public : tout `match` exhaustif sur `FinAbonnement` ne compile plus sans le bras
  `Panne`. Un seul dans le dépôt : `fin_du_bus` (J:1408).
- Tout code qui comparait à `Ferme` après une panique doit attendre `Panne` : cinq assertions de tests, dont une de D-05d
  dans `bus.rs` (B:1948, 3095, 3102, 3471). Aucun code hors tests.
- Textes à corriger à l'intégration : FAB-04 (« ses abonnements reçoivent `FinAbonnement::Ferme` »), la
  précision D-05c (« `AbonnementCan` refermé (`Ferme`) »), la précision D-07b1 (« `Ferme` […] ne distingue
  pas un arrêt demandé d'une panique »), `readmeIA.md` §8 (« Bus relancé »), ADR-0005 D6ter.
- JRN-16 : `relance` devient aussi la cause du trou écrit à la panne du bus (N5).
- Un fichier écrit après une panne porte deux trous `relance` de nombre inconnu qui se suivent : celui de
  la session `echouee`, puis celui du démarrage suivant.
- Mécanisme (détail d'implémentation, cahier §4.1) : un drapeau par génération de la tâche, levé à la
  sortie par arrêt. Une cause future de fermeture de la file d'un abonné vivant serait lue `Panne` tant
  qu'elle n'a pas sa propre raison.

## 6. Points ouverts

- Cause dédiée `bus_en_panne` dans le fichier : à décider avec la migration v2 (D-11), Q-45. Tranché le 22/12/2026 : la cause existe depuis le format v2 ([ADR-0008](ADR-0008-journal-v2-can-fd.md) D4, paquet D-13).
- Le recalage sur le code de D-05d est fait : la purge ne retire que des abonnés partis ; l'abonné fautif (réveil en
  panique) a sa propre raison, `RAISON_REVEIL`, et lit `Ferme` (D05D-10).
- Un abonné ne sait pas, par sa poignée, si le bus reviendra : inchangé (D3).
- Bornes sur `open` et `close`, levée de quarantaine : hors de cet ADR (Q-36).
