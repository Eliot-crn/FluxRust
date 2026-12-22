# Décisions attendues du propriétaire — valeurs de D-09b

- **Réponses données par le propriétaire le 22/12/2026.** Ce document est désormais la trace des réponses : chacune est écrite sous sa question. Elles sont consignées dans [`SDK_REQUIREMENTS.md`](SDK_REQUIREMENTS.md), « Réponses du propriétaire sur les valeurs (22/12/2026) ». Toutes suivent la recommandation de l'architecte, sauf QP-07, qui n'en avait pas.
- Le texte du 21/12/2026 est gardé tel quel ci-dessous. Ses phrases « rien n'est décidé » et « aucune commencée » décrivent l'état d'avant les réponses.
- **Plus aucune question n'attend votre réponse.** QP-18, posée le 22/12/2026, a reçu sa réponse le même jour (option C précisée : repères gardés, écart documenté) ; elle est écrite sous la question, en fin de document (« Question sur le journal en nouveau format »). QP-16 et QP-17, posées le 22/12/2026, ont reçu leur réponse le même jour (option A aux deux) ; elle est écrite sous chacune, en fin de document (« Nouvelles questions (22/12/2026) »).
- Le propriétaire a demandé le lancement immédiat des corrections acceptées : paquets D-11a (QP-15) et D-11b (QP-10). Les deux sont fusionnés depuis (22/12/2026), comme la rétention (D-12b) et la mesure de l'arrêt sur signal (D-12c). Les mentions « en cours, non fusionné » plus bas datent du matin du 22/12.
- Date : 21/12/2026. Résumé d'une page de [`PROFILES_AND_VALUES.md`](PROFILES_AND_VALUES.md), qui fait foi : chaque question `QP-nn` y est détaillée (options, conséquences, ligne `VAL-nn` qui la fonde).
- **Rien n'est dans le code, rien n'est décidé.** Toutes les valeurs sont au statut « Proposé » (Q-43). Les recommandations sont celles de l'architecte.

## Ce que vous avez devant vous

Des mesures faites sur ce seul poste, avec des bus simulés en mémoire, sur des essais courts. Le document en tire 27 valeurs proposées et dit pourquoi 16 autres ne peuvent pas l'être.

## À décider en premier

- **QP-14 — Ces chiffres sont-ils des seuils à tenir ou de simples repères ?** Recommandation : repères, tant qu'aucun essai de longue durée n'a tourné. Cette réponse fixe la portée de toutes les suivantes.
  - **Réponse du propriétaire (22/12/2026) :** repères, pas des seuils, tant qu'aucun essai de longue durée n'a tourné.

## Les valeurs

- **QP-01 — Débit maximal (« stress ») : 32 000 trames par seconde ?** C'est le plus haut débit tenu sans décrocher ni perdre de trame ; à 64 000, un essai sur six tombe à 38 000. Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui, 32 000.
- **QP-02 — Profils léger, nominal, lourd : 2 000, 8 000, 16 000 ?** Ce sont trois points réellement mesurés. Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui aux trois.
- **QP-03 — Latences : les pires valeurs mesurées, sans marge ?** Entre 0,02 et 0,07 ms de l'envoi à la lecture. Une marge serait votre choix, pas une mesure. Recommandation : sans marge.
  - **Réponse du propriétaire (22/12/2026) :** sans marge.
- **QP-05 — File d'un abonné de 64 trames : conseil du guide ou valeur du code ?** Recommandation : conseil du guide, sans toucher au code.
  - **Réponse du propriétaire (22/12/2026) :** conseil du guide ; le code n'est pas modifié.
- **QP-06 — Journal : accepter environ 39 000 trames écrites par seconde comme limite, et 26 ms comme plancher du délai d'arrêt ?** 39 000 est le chiffre le plus prudent ; sur des essais plus longs, on mesure 52 000. Le journal suit donc le profil stress. Recommandation : oui, et prévoir une mesure de l'arrêt sur signal.
  - **Réponse du propriétaire (22/12/2026) :** oui, avec une mesure de l'arrêt sur signal à prévoir. Chiffres exacts : 39 318 (strict) et 44 386 (télémétrie) trames par seconde, plancher de 26,4 ms.
- **QP-07 — Combien de temps garder les captures ?** Vous seul pouvez le dire. Ordre de grandeur pour un bus : 0,4 Go par heure au léger, 6,8 Go par heure au stress, soit 10 à 163 Go par jour ; ces chiffres sont plutôt bas (§7.2 du document). Pas de recommandation.
  - **Réponse du propriétaire (22/12/2026) :** 24 heures.
  - **Précision confirmée par le propriétaire (22/12/2026) : « garde au moins 24 heures ».** 24 heures veut dire au moins 24 heures : chaque trame est gardée au moins 24 heures. Les fichiers étant rangés par jour, un fichier n'est supprimé que quand toutes ses trames ont plus de 24 heures : le disque porte donc jusqu'à environ 48 heures de captures. C'est fait (paquet D-12b).
- **QP-08 — Durées des échanges de l'exemple Pico (0,06 à 1,4 ms) : simples repères ?** Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui, repères.

## Trois corrections de code proposées, aucune commencée

- **QP-09 — Journal lent à l'ouverture quand un fichier contient beaucoup de sessions.** 0,7 ms pour 1 000 sessions, 6,6 ms pour 10 000. Recommandation : laisser, sauf si vous prévoyez plus de 1 000 lancements de capture par jour.
  - **Réponse du propriétaire (22/12/2026) :** laisser. Aucun paquet ; le constat D07A1-04 est clos.
- **QP-10 — Le programme d'essai s'arrête net entre 8 000 et 16 000 modules inscrits.** Recommandation : corriger (parcours itératif), ce qui évite de choisir un plafond.
  - **Réponse du propriétaire (22/12/2026) :** corriger par un parcours itératif. Paquet D-11b lancé, en cours, non fusionné.
- **QP-15 — La mesure en réception est fausse.** Le bus simulé ajoute lui-même 1 ms d'attente. Recommandation : corriger le bus simulé, puis refaire la mesure ; sans cela, aucun profil de réception.
  - **Réponse du propriétaire (22/12/2026) :** corriger, puis refaire la mesure. Paquet D-11a lancé, en cours, non fusionné. Les profils et latences de réception restent non proposés jusqu'à la nouvelle mesure.

## Organisation

- **QP-04 — Frein du niveau strict : le laisser à zéro tant qu'il n'est pas mesuré ?** Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui.
- **QP-11 — Garder les plafonds de sûreté actuels, faute de mesure contraire ?** Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui.
- **QP-12 — Ordre des prochaines campagnes de mesure : celui déjà accepté ?** Recommandation : oui.
  - **Réponse du propriétaire (22/12/2026) :** oui.
- **QP-13 — Où ranger les valeurs validées ?** Recommandation : dans l'application et le guide, pas dans les bibliothèques.
  - **Réponse du propriétaire (22/12/2026) :** dans l'application (`crates/app`) et le guide, pas dans les bibliothèques.

## Comment répondre

Une réponse par question (la lettre de l'option suffit). Le coordinateur les consigne dans `SDK_REQUIREMENTS.md` ; alors seulement les statuts de `PROFILES_AND_VALUES.md` changent, ligne par ligne. L'application au code est un autre paquet.

Fait le 22/12/2026 : réponses consignées, statuts changés. Restent à venir : l'application des valeurs validées dans `crates/app`, la rétention de 24 heures, la mesure de l'arrêt sur signal, M1 en réception refaite après D-11a.

## Nouvelles questions (22/12/2026)

Deux corrections que vous avez demandées sont faites, et les mesures qui les suivaient ont tourné le 22/12/2026. Elles amènent deux questions. **Répondu le 22/12/2026 : A aux deux ; les valeurs sont désormais « Validé (repère, QP-14) ». Le texte ci-dessous est gardé tel quel.** Rien n'est décidé : les valeurs ci-dessous sont au statut « Proposé ». Comme pour les autres, ce seraient des repères, pas des seuils (QP-14). Détail : [`PROFILES_AND_VALUES.md`](PROFILES_AND_VALUES.md) §4, §5.1 et §7.1 ; mesures : [`reports/mesures/2026-12-22-reception-arret-registre.md`](reports/mesures/2026-12-22-reception-arret-registre.md).

- **QP-16 — Profils et latences en réception : 16 000, 64 000, 128 000 et 256 000 trames par seconde ?** Le bus simulé n'ajoute plus sa milliseconde d'attente (QP-15, fait). La réception tient maintenant jusqu'à 256 000 trames par seconde sans rien perdre ; à 512 000, le réseau simulé refuse des trames. Avec la règle que vous avez acceptée pour l'émission, cela donne : stress 256 000, lourd 128 000, nominal 64 000, léger 16 000. Latences, pires valeurs mesurées, sans marge : de 0,13 ms (léger) à 0,95 ms (stress) pour le 99e centile.
  - À savoir : ces débits sont huit fois plus hauts que ceux de l'émission pour le même nom de profil (stress : 256 000 contre 32 000).
  - Options : A, accepter ces quatre profils et leurs latences. B, garder en réception les débits de l'émission (2 000, 8 000, 16 000, 32 000) : ils tiennent tous, et les latences sont déjà lues. C, compter 512 000 comme tenu. D, attendre une campagne plus longue.
  - Recommandation : A, par cohérence avec la règle déjà acceptée.
  - **Réponse du propriétaire (22/12/2026) :** A, la même règle qu'en émission. Léger 16 000, nominal 64 000, lourd 128 000, stress 256 000 trames par seconde ; latences : pires valeurs mesurées, sans marge. Ce sont des repères (QP-14).
- **QP-17 — Arrêt de la capture sur signal : garder 26,4 ms comme plancher du délai d'arrêt ?** La mesure prévue par QP-06 est faite : sur 48 arrêts, la capture s'arrête en 14,6 à 24,7 ms, sans perte comptée, et le fichier est fermé proprement. C'est sous le plancher de 26,4 ms déjà validé, de peu (1,7 ms).
  - À savoir : quand le signal tombe en pleine émission, quelques trames encore en file ne sont pas écrites (220 au plus sur 100 000). C'est le comportement prévu, pas une perte comptée.
  - Options : A, garder 26,4 ms ; 24,7 ms devient un repère du guide ; aucun code ne change. B, un plancher avec une marge que vous donnez. C, attendre d'autres mesures.
  - Recommandation : A.
  - **Réponse du propriétaire (22/12/2026) :** A, garder 26,4 ms comme plancher. Aucun code ne change ; 24,7 ms devient un repère du guide.

Pour information, sans question :

- **QP-10, fait.** Le programme ne s'arrête plus net avec beaucoup de modules. La limite est maintenant le temps du contrôle : 5 s pour 16 000 modules, plus de 30 s pour 32 000 ; 12 à 14 ms pour 1 000.
- **QP-07, fait.** Les captures sont gardées au moins 24 heures (voir la précision sous QP-07).
- **Contrôle du registre, accéléré (D-14b, 22/12/2026).** Suite de QP-10 : le contrôle d'un assemblage n'est plus lent avec beaucoup de modules. De 0,8 à 1,75 ms pour 1 000 modules (25 ms avant), environ 4 s pour un million. Le résultat est le même qu'avant, vérifié sur dix millions d'assemblages tirés au hasard. Ce sont des mesures du paquet, pas une campagne.
- **Noms finissant par une date, refusés (D-14a, 22/12/2026).** Un nom de module, de bus ou de fichier de capture qui finit par `-AAAA-MM-JJ` est maintenant refusé : il pouvait être pris pour le fichier du jour d'une autre capture, que la purge supprime.
- **Purge à minuit (M8) : non mesurée.** L'outil est livré (D-15). Vous avez répondu « pas maintenant » le 22/12/2026 à la campagne (environ 113 Gio écrits) : elle attend votre accord.

## Question sur le journal en nouveau format (22/12/2026)

Le journal écrit un nouveau format depuis D-13 (format v2, qui enregistre les trames CAN FD). Vos repères du journal (QP-06) avaient été mesurés avec l'ancien format. La mesure a été refaite le 22/12/2026 avec le nouveau format et des trames CAN FD (trois lancements, 93 essais). **Répondu le 22/12/2026 : option C, précisée ; vos repères restent tels quels et l'écart est écrit dans la documentation. Le texte ci-dessous est gardé tel quel.** **Rien n'est décidé ni validé.** Détail : [`PROFILES_AND_VALUES.md`](PROFILES_AND_VALUES.md) §7.1 et §7.2 ; mesures : [`reports/mesures/2026-12-22-journal-v2-fd.md`](reports/mesures/2026-12-22-journal-v2-fd.md).

- **QP-18 — Journal en nouveau format : refaire la mesure au calme avant de toucher à vos repères, ou les réviser tout de suite ?** Pendant la mesure, le poste était chargé par d'autres programmes (charge de 3,1 à 3,4, contre environ 1,4 pour vos repères). Aucune trame n'a été perdue. Le débit habituel reste de 50 000 à 58 700 trames écrites par seconde. Mais les pires essais passent sous vos repères :
  - niveau strict : 38 366 trames par seconde au plus bas, pour un repère de 39 318 ;
  - niveau télémétrie : 31 447 au plus bas, pour un repère de 44 386. C'est aussi sous le profil stress de 32 000 que le journal est dit suivre ;
  - fermeture de la capture : 6 essais sur 93 dépassent le plancher de 26,4 ms ; le pire vaut 32,8 ms. Le démonstrateur garde 2 s, largement au-dessus.
  - À savoir : la mesure ne dit pas si ces écarts viennent du nouveau format, des trames CAN FD ou de la charge du poste. Les essais bas sont presque tous dans le premier des trois lancements (7 sur 8, aucun dans le deuxième).
  - Options : A, refaire la mesure sur un poste au calme (environ 3 minutes, autres programmes arrêtés), puis décider ; vos repères restent tels quels d'ici là. B, réviser tout de suite : 38 366 et 31 447 trames par seconde, le journal ne suit plus que le profil lourd (16 000), plancher de fermeture à 32,8 ms (un petit changement dans l'application). C, ne rien changer : vos repères décrivent alors l'ancien format.
  - Recommandation : aucune n'est écrite ici.
  - **Réponse du propriétaire (22/12/2026) :** « Laisse comme ça on précisera dans la documentation ». C'est l'option C, précisée : vos repères (VAL-27 à VAL-29 et VAL-31) restent tels quels, et aucune nouvelle mesure au calme n'est prévue. La documentation dit maintenant trois choses : ces repères ont été mesurés avec l'ancien format (v1) et des trames classiques ; avec le nouveau format, sur un poste chargé (charge de 3,1 à 3,4), les pires essais sont descendus à 38 366 trames par seconde en strict et à 31 447 en télémétrie, et 6 fermetures sur 93 ont dépassé 26,4 ms (la pire : 32,8 ms) ; la mesure ne sépare pas le nouveau format, les trames CAN FD et la charge du poste. Aucun code ne change.

Pour information, sans question : avec le nouveau format, une trame classique de 8 octets prend environ 65 octets sur le disque au lieu de 59 (environ 11 % de plus), et une trame CAN FD de 64 octets en prend 124. Garder 24 heures de captures (QP-07) demande donc plus de disque : de 11 à 180 Go par jour et par bus en trames classiques, au lieu de 10 à 163 ; jusqu'à 344 Go par jour pour un bus qui n'émettrait que des trames CAN FD pleines au débit stress. Votre choix de 24 heures ne change pas.
