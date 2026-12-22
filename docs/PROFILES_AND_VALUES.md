# D-09b — profils, latences et valeurs proposés

- **Statut : répondu par le propriétaire le 22/12/2026 (QP-01 à QP-18). Plus aucune question n'attend. QP-18, posée le 22/12/2026 après la mesure du journal en format v2 (M7, machine chargée), a reçu sa réponse le même jour : option C précisée : repères gardés, écart documenté ; VAL-27 à VAL-29 et VAL-31 gardent leur statut. Les valeurs validées sont des repères, pas des seuils (QP-14). QP-16 (profils et latences de réception) et QP-17 (arrêt sur signal), posées et répondues le 22/12/2026 : leurs 17 valeurs sont au statut « Validé (repère, QP-14) ».**
- Décompte au 22/12/2026 : 60 lignes `VAL` ; 42 validées comme repères, 6 proposées (VAL-32, VAL-33, VAL-57 à VAL-60), 1 décidée pour la durée (VAL-34), 11 non proposées. Réponses consignées dans `SDK_REQUIREMENTS.md`, « Réponses du propriétaire sur les valeurs (22/12/2026) ».
- Date : 21/12/2026 ; statuts mis à jour le 22/12/2026, sans recalcul ; complété le 22/12/2026 après les fusions de D-11a, D-11b et D-12a à D-12c (VAL-05 à VAL-08 proposées, VAL-44 à VAL-56 ajoutées) ; statuts de VAL-05 à VAL-08 et VAL-44 à VAL-56 mis à jour le 22/12/2026 après les réponses à QP-16 et QP-17, sans recalcul ; complété le 22/12/2026 après les fusions de D-14a, D-14b et D-15 et la campagne M7 (VAL-57 à VAL-60 proposées, QP-18 posée, tables v2 au §7.2) ; QP-18 répondue le 22/12/2026 (option C précisée) : notes ajoutées à VAL-27 à VAL-29 et VAL-31, sans recalcul ni changement de statut. Tâche D-09b, niveau d'audit 0. Documentation seule.
- Sources, et elles seules : [`reports/mesures/2026-12-21-d09a-campagne-calme.md`](reports/mesures/2026-12-21-d09a-campagne-calme.md) (le rapport) et [`reports/mesures/2026-12-21-d09a-campagne-calme-sortie-brute.txt`](reports/mesures/2026-12-21-d09a-campagne-calme-sortie-brute.txt) (la sortie brute ; commit `9b88efb`, charge d'environ 1,4). La première campagne (`2026-12-21-d09a-premiere-courbe.md`, machine chargée) n'a fourni aucune valeur. Pour la réception (VAL-05 à VAL-08, VAL-44 à VAL-55), l'arrêt sur signal (VAL-56) et le §10.2 : [`reports/mesures/2026-12-22-reception-arret-registre.md`](reports/mesures/2026-12-22-reception-arret-registre.md) et [sa sortie brute](reports/mesures/2026-12-22-reception-arret-registre-sortie-brute.txt) (commit `5ffdd30`, charge de 3,0 à 1,2). Pour le journal en format v2 (VAL-57 à VAL-60, QP-18, tables v2 du §7.2) : [`reports/mesures/2026-12-22-journal-v2-fd.md`](reports/mesures/2026-12-22-journal-v2-fd.md) et [sa sortie brute](reports/mesures/2026-12-22-journal-v2-fd-sortie-brute.txt) (commit `426eb9d`, **machine chargée : 3,1 à 3,4**). Exigences : Q-05 à Q-09, Q-41, Q-43 (`SDK_REQUIREMENTS.md`) ; `DEMONSTRATOR_AND_BENCHMARKS.md` §4, §5, §7.
- **Dans le code depuis D-12a et D-12b, dans l'assemblage seulement (`crates/app/src/main.rs`, QP-13) : VAL-31 (`PLANCHER_ARRET_CAPTURE`, 26 355 663 ns, gardé par une assertion de compilation) et la rétention de 24 heures de VAL-34 (`RETENTION_CAPTURES`). Les autres valeurs validées sont dans le guide (`GUIDE_DEVELOPPEUR.md` §8), pas dans le code ; aucune n'est dans une bibliothèque. Aucune n'est une cible à tenir : une valeur « Validé » est un repère pour ce poste, tant qu'aucun essai de longue durée n'a tourné (QP-14).** Seul le propriétaire change un statut.
- Les numéros de ligne cités (« l98 ») sont ceux de la sortie brute du 21/12. Pour VAL-05 à VAL-08, VAL-44 à VAL-56 et la table de réception du §4, ce sont ceux de la sortie brute du 22/12. Pour VAL-57 à VAL-60, QP-18 et le paragraphe « Journal en format v2 » du §7.1, ce sont ceux de la sortie brute de M7.

## 1. Ce qu'il faut décider

Dix-huit questions. Toutes ont reçu leur réponse le 22/12/2026 (QP-01 à QP-18 ; QP-16 à QP-18, posées après les campagnes du même jour, sont en fin de table). Plus aucune question n'attend. Pour chacune : l'énoncé, les options, ce que chaque option entraîne, la recommandation de l'architecte et la ligne qui la fonde. Les chiffres sont ceux des sections suivantes. QP-14 dit ce que valent les réponses aux autres : la lire d'abord. Le propriétaire a répondu le 22/12/2026 : sa réponse est en gras à la fin de chaque question.

| N° | Question | Options | Ce que chaque option entraîne | Recommandation | Fondée sur |
|---|---|---|---|---|---|
| QP-01 | Le profil « stress » est-il le plus haut débit que le bus a tenu, soit 32 000 trames par seconde ? « Tenu » : au moins 90 % du débit demandé et aucune trame perdue, dans les six répétitions. Au palier suivant, 64 000, une répétition tombe à 38 078. **Réponse du propriétaire (22/12/2026) : A : stress à 32 000 trames par seconde.** | A : oui. B : un autre critère (lequel). | A : les quatre profils et leurs latences sont ceux de ce document. B : les sections 4, 5 et 7.2 sont refaites avec votre critère ; nouvelle mesure s'il sort des paliers mesurés. | A. | VAL-01 |
| QP-02 | Léger, nominal et lourd sont-ils le seizième, le quart et la moitié du stress, soit 2 000, 8 000 et 16 000 trames par seconde ? Ce sont trois paliers mesurés. **Réponse du propriétaire (22/12/2026) : A : léger 2 000, nominal 8 000, lourd 16 000.** | A : oui. B : d'autres paliers mesurés (1 000, 4 000). C : des débits hors paliers. | A : rien à refaire. B : les latences sont relues dans la sortie brute, sans nouvelle mesure. C : une nouvelle mesure avant toute proposition. | A : chaque profil est un point lu, pas interpolé. | VAL-02 à VAL-04 |
| QP-03 | Les latences proposées sont-elles les pires valeurs mesurées, sans marge (99e centile : 72 890 ns au léger, soit 0,073 ms ; 31 140 ns au stress, soit 0,031 ms), ou voulez-vous une marge ? Une seule étape est mesurée : de l'envoi à la lecture par l'abonné, en émission. Si une autre étape compte d'abord pour vous, dites laquelle : elle n'est pas mesurée. **Réponse du propriétaire (22/12/2026) : A : pires valeurs mesurées, sans marge.** | A : pires valeurs mesurées. B : avec une marge que vous donnez. C : aucune latence avant la campagne d'endurance. | A : les douze valeurs VAL-09 à VAL-20, telles quelles ; la machine n'était pas isolée, une prochaine mesure peut les dépasser. B : la marge est votre choix, pas une mesure. C : VAL-09 à VAL-20 restent en attente. | A pour l'émission ; aucune latence au-delà du stress ; aucune en réception (QP-15). | VAL-09 à VAL-20 |
| QP-04 | Le frein du niveau strict reste-t-il nul tant que la campagne « éventail d'abonnés » n'a pas tourné (Q-35) ? Aucune mesure derrière cette question. **Réponse du propriétaire (22/12/2026) : A : frein laissé à zéro tant qu'il n'est pas mesuré.** | A : oui. B : lancer d'abord cette campagne. | A : la recommandation de Q-35 reste ; aucune valeur de frein n'est proposée. B : une campagne de plus (famille 3) avant toute valeur de frein. | A. | VAL-25 |
| QP-05 | Une file d'abonné de 64 trames est la plus petite qui n'a rien perdu en six répétitions (16 a perdu 60 trames une fois sur six). Est-ce un conseil du guide ou une valeur du code ? **Réponse du propriétaire (22/12/2026) : A : conseil du guide, le code n'est pas modifié.** | A : conseil du guide. B : valeur d'une bibliothèque. | A : une phrase dans le guide, aucun code. B : un changement de contrat, donc un ADR et un paquet de code. | A. | VAL-22 |
| QP-06 | (a) Le débit d'écriture mesuré est-il accepté comme limite du journal sur ce poste : 39 318 trames par seconde en strict, 44 386 en télémétrie ? Ce sont les plus bas constatés, sur les essais de 10 000 trames (0,16 à 0,25 s, ouverture et clôture de la base comprises) ; sur les essais de 100 000 trames et plus, les plus bas sont 52 437 et 52 776. (b) Le délai d'arrêt de la capture a-t-il pour plancher 26,4 ms (2 s aujourd'hui dans `app`) ? **Réponse du propriétaire (22/12/2026) : A aux deux, avec C : une mesure de l'arrêt sur signal est à prévoir.** | A : oui aux deux. B : exiger plus. C : mesurer d'abord l'arrêt sur signal. | A : le journal est dit suivre le profil stress (32 000, soit 81 % de 39 318) ; le délai d'arrêt ne descend pas sous 26,4 ms. B : un chantier d'optimisation du journal, avec vos chiffres. C : une mesure de plus avant toute valeur de délai. | A, avec C à planifier : la clôture mesurée est une fin par `Ferme`, pas par signal. | VAL-27 à VAL-31 |
| QP-07 | Combien de temps voulez-vous garder les captures ? Le quota disque est cette durée multipliée par une ligne de la table du §7.2 (de 0,42 à 6,79 Go par heure selon le profil, un bus, trames de 8 octets). Quel espace libre minimal ? **Réponse du propriétaire (22/12/2026) : 24 heures (choix du propriétaire). Espace libre minimal : pas de réponse, il attend la mesure de disque plein.** | durée : libre. Espace libre : après une mesure de disque plein. | Sans durée, ni quota ni rétention ne sont proposés (VAL-34). Sans mesure de disque plein, aucun seuil d'espace libre (VAL-35). | Aucune : c'est votre choix (Q-09, Q-41). | VAL-32 à VAL-35 |
| QP-08 | Les durées d'un échange Pico (99e centile : de 0,056 ms à 1,38 ms selon la requête) restent-elles de simples repères ? **Réponse du propriétaire (22/12/2026) : A : repères seulement.** | A : repères seulement. B : valeurs dans les manifestes des packs d'exemple. | A : quatre repères dans le guide ; les packs ne changent pas. B : un paquet de code sur les packs, avec audit de pack. | A : Pico est un exemple. | VAL-36 à VAL-41 |
| QP-09 | À chaque ouverture d'une capture, le journal relit toutes les sessions du fichier du jour pour trouver la dernière (D07A1-04). Faut-il corriger ? Mesuré : 0,67 ms pour 1 000 sessions, 6,6 ms pour 10 000 ; l'écriture d'un lot de 256 trames prend de 4,9 à 6,5 ms. **Réponse du propriétaire (22/12/2026) : A : laisser. Aucun paquet.** | A : laisser. B : corriger. | A : rien ne change ; le coût croît avec le nombre de sessions et dépasse un lot entre 1 000 et 10 000 (point non mesuré). B : un paquet de code du journal, niveau d'audit 2 ; le coût ne dépend plus du nombre de sessions. | A, par la règle du §10.1 ; B si vous attendez plus de 1 000 sessions dans un fichier du jour. | §10.1 |
| QP-10 | Le contrôle du registre s'appelle lui-même une fois par module inscrit (D02-05). Mesuré : 8 000 inscriptions en ordre inverse passent (0,85 s) ; à 16 000 le programme d'essai s'arrête net (pile de 2 Mio débordée, SIGABRT). Que faire ? **Réponse du propriétaire (22/12/2026) : B : parcours itératif. Fait : paquet D-11b fusionné le 22/12/2026 (`a29c9f2`).** | A : laisser. B : parcours itératif. C : plafonner les inscriptions. | A : rien ne change ; un assemblage de plusieurs milliers de modules peut arrêter le programme. B : un paquet de code du registre, niveau 3 ; plus de limite due à la pile. C : un plafond, donc une valeur de plus à mesurer et à justifier. | B : aucune valeur à choisir. | §10.2 |
| QP-11 | Les plafonds de sûreté actuels (65 536, 32 filtres, 60 s, bornes de `open` et `close`) restent-ils, faute de mesure contraire ? **Réponse du propriétaire (22/12/2026) : A : plafonds actuels gardés.** | A : oui. B : les mesurer d'abord. | A : rien ne change. B : des campagnes de plus (familles 7 et 8) avant de les confirmer. | A. | VAL-23, VAL-42 ; 32 filtres : aucune ligne, non mesuré |
| QP-12 | Quelles campagnes lancer ensuite : éventail d'abonnés, isolation multi-bus, isolation des pannes, échelle, capacité, endurance ? Chacune débloque des lignes « Non proposé » (§11). **Réponse du propriétaire (22/12/2026) : A : ordre déjà accepté gardé.** | A : l'ordre du §7 de `DEMONSTRATOR_AND_BENCHMARKS.md`, en phase E. B : un autre ordre. | A : l'ordre déjà accepté (Q-24). B : vous donnez l'ordre. | A. | VAL-24, VAL-25, VAL-26, VAL-43 |
| QP-13 | Où vont les valeurs que vous validerez ? **Réponse du propriétaire (22/12/2026) : A : dans l'application (`crates/app`) et le guide, pas dans les bibliothèques.** | A : dans `app` (assemblage) et dans le guide. B : valeurs de bibliothèque. | A : un paquet sur `app` (niveau 1) ; les bibliothèques ne changent pas. B : un ADR par valeur, changement de contrat. | A (Q-15 ; A4 de D-07b3). | §13 |
| QP-14 | Des mesures sur ce seul poste, en mémoire, sur des essais courts (1 s par répétition pour le bus), avec une charge de 1,4 à 1,7 pour 8 processeurs logiques, suffisent-elles pour poser des seuils à tenir ? **Réponse du propriétaire (22/12/2026) : B : repères, pas des seuils, tant qu'aucun essai de longue durée n'a tourné.** | A : oui, pour ce poste. B : non, les valeurs restent des repères. | A : vos réponses à QP-01 à QP-08 deviennent des seuils pour ce poste et ce commit. B : elles valent comme repères jusqu'à la campagne d'endurance. | B tant qu'aucune endurance n'a tourné. | §2 |
| QP-15 | La mesure du bus en réception est inutilisable : le bus simulé ajoute lui-même environ 1 ms d'attente à chaque trame reçue (1,09 ms dès 1 000 trames par seconde), même quand aucune latence n'est demandée (D09A-10, `NoeudVirtuel::recv`, `crates/runtime/src/virtuel.rs:388-393`). Faut-il le corriger, puis refaire la mesure ? **Réponse du propriétaire (22/12/2026) : B : corriger, puis refaire M1 en réception. Fait : paquet D-11a fusionné le 22/12/2026 (`016b34c`), M1 en réception refaite le même jour ; la proposition est QP-16.** | A : laisser. B : corriger, puis mesurer. | A : rien ne change ; aucun profil ni latence de réception (VAL-05 à VAL-08). B : un paquet de code du runtime (ne pas attendre quand l'échéance de la trame est déjà passée), contrôle des essais en horloge en pause (FAB-20), puis nouvelle mesure et nouvelle proposition. | B. À décider ; rien n'est codé ici. | VAL-05 à VAL-08 |
| QP-16 | Nouvelle, 22/12/2026. La réception est remesurée après la correction du bus simulé. Les profils de réception sont-ils 16 000 (léger), 64 000 (nominal), 128 000 (lourd) et 256 000 (stress) trames par seconde, avec pour latences les pires valeurs mesurées, sans marge (99e centile : 0,13 ms au léger, 0,95 ms au stress) ? C'est la règle déjà acceptée pour l'émission (QP-01 à QP-03). À 512 000, l'abonné ne perd rien mais le réseau simulé refuse de 16 000 à 28 000 trames par seconde : ce palier n'est pas compté comme tenu. **Réponse du propriétaire (22/12/2026) : A : même règle qu'en émission. Léger 16 000, nominal 64 000, lourd 128 000, stress 256 000 trames par seconde ; latences : pires valeurs mesurées, sans marge ; comme repères (QP-14).** | A : oui, la même règle. B : les débits de l'émission (2 000, 8 000, 16 000, 32 000), lus en réception. C : stress à 512 000, en ne regardant que l'abonné. D : attendre une campagne plus longue. | A : 16 valeurs proposées deviennent des repères (VAL-05 à VAL-08, VAL-44 à VAL-55) ; un profil de même nom vaut alors huit fois plus en réception qu'en émission. B : un seul débit par nom de profil ; les latences sont celles de la table « pour mémoire » du §5, déjà lues, sans nouvelle mesure ; le léger porte alors une valeur isolée de 1,08 ms. C : les sections 4 et 5 sont refaites pour la réception ; un profil « tenu » laisserait alors le réseau refuser des trames. D : VAL-05 à VAL-08 et VAL-44 à VAL-55 restent « Proposé ». | A, comme repères (QP-14) : chaque profil est un point lu, avec la règle que vous avez déjà acceptée. | VAL-05 à VAL-08, VAL-44 à VAL-55 |
| QP-17 | Nouvelle, 22/12/2026. L'arrêt de la capture sur signal est mesuré (suite de QP-06) : 24,7 ms au pire sur 48 arrêts, sous le plancher de 26,4 ms déjà validé (mesuré sur une fin sans signal). Garde-t-on 26,4 ms comme plancher du délai d'arrêt ? **Réponse du propriétaire (22/12/2026) : A : 26,4 ms reste le plancher (VAL-31) ; 24,7 ms devient un repère du guide (VAL-56). Aucun code ne change.** | A : oui, 26,4 ms reste le plancher ; 24,7 ms devient un repère du guide. B : un plancher avec une marge que vous donnez. C : attendre d'autres mesures (signal pendant l'ouverture, autres tailles de trame). | A : aucun code ne change (`PLANCHER_ARRET_CAPTURE` vaut déjà 26,4 ms ; le démonstrateur garde 2 s) ; l'écart entre les deux mesures est mince, 1,7 ms. B : la marge est votre choix, pas une mesure ; un paquet sur `app`, niveau 1. C : VAL-56 reste « Proposé ». | A : le plancher est la plus haute des deux mesures. | VAL-56 |
| QP-18 | Nouvelle, 22/12/2026. Le journal écrit le format v2 depuis D-13 ; il est mesuré pour la première fois en v2 et avec des trames CAN FD (M7, trois lancements, 93 points, aucune trame perdue). **La machine était chargée** : 3,1 à 3,4, contre environ 1,4 pour les repères. Les médianes restent de 50 000 à 58 700 trames écrites par seconde. Mais les plus bas débits passent sous vos repères : 38 366 en strict (VAL-27 : 39 318) et 31 447 en télémétrie (VAL-28 : 44 386) ; ce dernier est sous le profil stress de 32 000 que le journal est dit suivre (VAL-29). Et 6 clôtures sur 93 dépassent le plancher de 26,4 ms (VAL-31) ; la pire vaut 32,8 ms. Faut-il refaire M7 au calme avant de réviser ces repères, ou les réviser tout de suite ? **Réponse du propriétaire (22/12/2026) : « Laisse comme ça on précisera dans la documentation ». Option C, précisée : VAL-27 à VAL-29 et VAL-31 restent tels quels ; aucune remesure au calme n'est prévue ; la documentation dit que ces repères sont mesurés en v1 avec des trames classiques, donne l'écart constaté en v2 sous charge (§7.1) et dit que la mesure ne sépare pas le format v2, les trames FD et la charge du poste. Aucun code ne change.** | A : refaire M7 sur une machine au calme, puis décider. B : réviser tout de suite, avec les chiffres de cette campagne. C : ne rien changer. | A : VAL-27 à VAL-29 et VAL-31 restent validés, avec la mention « mesurés en v1 » ; une campagne de plus (environ 3 minutes de mesure, les autres programmes du poste arrêtés) ; nouvelle proposition ensuite. B : VAL-27 passerait à 38 366 et VAL-28 à 31 447 ; le journal ne serait plus dit suivre le profil stress (31 447 < 32 000) mais le lourd (16 000) ; VAL-31 passerait à 32 789 973 ns (32,8 ms), ce qui change `PLANCHER_ARRET_CAPTURE` dans `crates/app` (paquet de niveau 1 ; les 2 s du démonstrateur restent au-dessus). Ces chiffres porteraient la charge du poste, que la mesure ne sépare pas du format. C : les repères décrivent un format que le journal n'écrit plus. | Aucune : question posée sans recommandation. | §7.1 « Journal en format v2 » ; VAL-27 à VAL-29, VAL-31 |

## 2. Portée et limites

- Ces valeurs ne valent que pour **ce poste** (Q-05 : AMD Ryzen 5 3500U, 8 processeurs logiques, Linux 7.3.4, `rustc 1.100.1`), **le commit `9b88efb`**, des **bus et des liens en mémoire** (aucun pilote, aucun port), **un seul bus, un seul abonné, un seul émetteur**, des trames de 8 octets, sans filtre. Conditions complètes : §1 du rapport. Elles ne se transportent pas.
- La machine était **plus calme, pas isolée** : charge de 1,4 à 1,7 pour 8 processeurs, processus présents non relevés, gouverneur et mémoire non relevés.
- Deux passes de trois répétitions par point (une seule répétition pour 1 000 000 de trames, M4, M5). Aucun intervalle de confiance.
- Étapes du circuit (plan §16.2) : **accepté** (`acceptees`, l'émission a rendu la main), **livré** (`livrees`, l'abonné a lu la trame), **commité** (`commitees`, le journal l'a écrite et validée). La latence de M1 va de l'envoi réel à la lecture par l'abonné ; elle est sous-estimée au-delà du décrochage (§7 du rapport).
- Conditions réutilisées dans les tables : **C1** = ce poste, ce commit, bus en mémoire, deux passes de trois répétitions. **C2** = C1 + M1 : un émetteur, un abonné de télémétrie de capacité 1 024, `capacite_emission` 16, `delai_frein` nul, trame de 8 octets. **C3** = C1 + M2 : `delai_frein` de 10 s, `enregistrer_bus`, émission en boucle fermée, SQLite `synchronous = FULL`, btrfs sur NVMe. **C4** = C1 + M3 : chaîne Pico sous `pico_requete::MANIFESTE`, un bus.
- « Débit » est un nombre de trames par seconde du logiciel, pas une charge de bus (aucun arbitrage ni débit binaire).
- **Campagne du 22/12/2026** (réception, arrêt sur signal, M5b) : même poste, **commit `5ffdd30`**, charge de 2,98 au départ et 1,21 à la fin ; processeur, noyau et version de Rust non relevés par la sortie brute. **C5** = ce poste, commit `5ffdd30`, bus en mémoire, deux passes de trois répétitions + M1 en réception : les trames viennent d'un second nœud du réseau virtuel (file de nœud de 1 024), un abonné de télémétrie de capacité 1 024, trame de 8 octets, offre par rafales d'un tic de 1 ms. **C6** = ce poste, commit `5ffdd30`, deux passes de trois répétitions + M6 : `enregistrer_bus` arrêté par signal, base déjà ouverte, 10 000 ou 100 000 trames de 8 octets, signal aussitôt ou après 1 s de repos, délai d'arrêt de 10 s jamais atteint.
- **Campagne M7 du 22/12/2026** (journal en format v2, trames FD) : même poste, **commit `426eb9d`**, **machine chargée (3,1 à 3,4)** ; commit et charge donnés par le coordinateur, la sortie brute ne les porte pas. **C7** = ce poste, commit `426eb9d`, trois lancements de trois répétitions (une par lancement à 1 000 000 de trames) + M7 : le point de M2 (C3) en format v2, trames FD avec BRS de 8, 32 et 64 octets et témoin classique de 8 octets, 10 000 à 1 000 000 de trames.

## 3. Règles de lecture

Ce sont des règles de lecture écrites ici ; le propriétaire les a acceptées le 22/12/2026 (QP-01, QP-03).

- **A5. Profils = paliers mesurés.** Stress : le dernier palier tenu de `m1_bus_emission_par_paliers`. Lourd, nominal, léger : les paliers mesurés au moitié, au quart et au seizième du stress. Les paliers doublent, donc chaque profil est un point lu.
- **A6. « Tenu ».** Un palier est tenu si, dans les deux passes et les trois répétitions, le débit obtenu vaut au moins 90 % de l'offert et aucune trame n'est perdue (`perdues=0`).
- **A7. Latences.** p50, p95, p99 d'un profil = la plus haute valeur constatée à son palier, répétitions et passes confondues. Aucune marge.
- **A8. Mesure trop dispersée.** Si, pour un point, les médianes des deux passes diffèrent de plus du double, la ligne devient « Non proposé : mesure instable ». Appliquée au débit obtenu et aux trois centiles de chaque point utilisé.
- **Écart au cahier, appliqué au plus près.** (1) La sortie brute n'a pas de « seize paliers » : la courbe d'émission s'arrête au premier palier dont la médiane passe sous 90 % (passe 1 : 128 000, huit paliers ; passe 2 : 64 000, sept paliers). A6 est donc appliquée palier par palier, à toutes les répétitions des deux passes ; le palier de 128 000 n'existe qu'en passe 1 et échoue. (2) M1 en réception ne donnait aucune ligne le 21/12 (D09A-01) ; elle est refaite le 22/12 après D-11a, voir (5). (3) M2 ne varie la capacité de l'abonnement que d'un niveau à l'autre (1 024 en strict, 65 536 en télémétrie). (4) Débit soutenu du journal : la règle « plus bas débit constaté » tombe sur N = 10 000, des essais de 0,16 à 0,25 s où l'ouverture et la clôture de la base pèsent. Elle est appliquée à la lettre ; le plus bas à N ≥ 100 000 est donné sur la même ligne. Ce choix est prudent pour VAL-29 ; il ne l'est pas pour le §10.1, qui donne les deux calculs. (5) Réception : A6 est lue avec une condition de plus, `reseau_saturees=0`. En réception, une trame refusée par la file du réseau virtuel n'arrive jamais à l'abonné, qui ne la compte donc pas dans `perdues`. À la lettre (`perdues=0` et 90 % de l'offert), le palier de 512 000 serait tenu (minimum 483 730, seuil 460 800) alors que le réseau y refuse de 16 459 à 28 084 trames par seconde. Il est compté comme non tenu ; QP-16, option C, permet de revenir à la lettre. (6) Arrêt sur signal : VAL-56 suit la règle de VAL-31 (pire durée constatée), sur les 48 points de M6.

## 4. Profils de trafic (Q-06)

Voie d'émission, `m1_bus_emission_par_paliers`, 8 paliers en passe 1 (1 000 à 128 000 offertes, l63 à l116) et 7 en passe 2 (1 000 à 64 000, l423 à l469). Aucune perte sur toute la courbe. Palier par palier, A6 :

| Offert (trames/s) | Passe 1, min / médiane / max obtenu | Passe 2, min / médiane / max obtenu | Seuil 90 % | Tenu |
|---|---|---|---|---|
| 16 000 | 15 977 / 15 979 / 15 986 | 15 977 / 15 981 / 15 984 | 14 400 | oui |
| 32 000 | 31 941 / 31 962 / 31 964 | 31 935 / 31 970 / 31 983 | 28 800 | oui |
| 64 000 | 59 031 / 61 038 / 63 584 | 38 078 / 53 927 / 59 675 | 57 600 | **non** (passe 2) |
| 128 000 | 38 528 / 39 874 / 65 494 | non atteint | 115 200 | non |

Les paliers de 1 000 à 8 000 sont tenus de la même façon (minimum au moins égal à 99,7 % de l'offert).

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-01 | Profil stress, voie d'émission | 32 000 | trames/s offertes | Validé (repère, QP-14) | campagne calme, M1 émission, palier 32 000, `obtenu_par_s`, passes 1 et 2 | min 31 935 (l462), médianes 31 962 et 31 970, `perdues=0` | A5, A6 : dernier palier tenu ; 64 000 échoue en passe 2 (min 38 078 < 57 600) | C2 | guide ; table de profils dans `app` (paquet d'application) | QP-01 |
| VAL-02 | Profil lourd, voie d'émission | 16 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 16 000 | min 15 977 (l451), `perdues=0` | A5 : 32 000 ÷ 2, palier mesuré | C2 | idem | QP-02 |
| VAL-03 | Profil nominal, voie d'émission | 8 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 8 000 | min 7 985 (l88), `perdues=0` | A5 : 32 000 ÷ 4, palier mesuré | C2 | idem | QP-02 |
| VAL-04 | Profil léger, voie d'émission | 2 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 2 000 | min 1 997 (l70), `perdues=0` | A5 : 32 000 ÷ 16, palier mesuré | C2 | idem | QP-02 |
| VAL-05 | Profil stress, voie de réception | 256 000 | trames/s offertes | Validé (repère, QP-14) | campagne du 22/12, M1 réception, palier 256 000, `obtenu_par_s`, passes 1 et 2 | min 255 662 (l96), médianes 255 783 et 255 679, `perdues=0`, `reseau_saturees=0` | A5, A6 (§3, écart 5) : dernier palier tenu ; 512 000 échoue (`reseau_saturees` de 16 459 à 28 084) ; A8 : 1,00 | C5 | guide | QP-16 |
| VAL-06 | Profil lourd, voie de réception | 128 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 128 000 | min 127 770 (l93), `perdues=0`, `reseau_saturees=0` | A5 : 256 000 ÷ 2, palier mesuré ; A8 : 1,00 | C5 | guide | QP-16 |
| VAL-07 | Profil nominal, voie de réception | 64 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 64 000 | min 63 899 (l24), `perdues=0`, `reseau_saturees=0` | A5 : 256 000 ÷ 4, palier mesuré ; A8 : 1,00 | C5 | guide | QP-16 |
| VAL-08 | Profil léger, voie de réception | 16 000 | trames/s offertes | Validé (repère, QP-14) | idem, palier 16 000 | min 15 979 (l83), `perdues=0`, `reseau_saturees=0` | A5 : 256 000 ÷ 16, palier mesuré ; A8 : 1,00 | C5 | guide | QP-16 |

Voie de réception, `m1_bus_reception_par_paliers`, campagne du 22/12/2026 après D-11a (QP-15 : B) : 11 paliers dans les deux passes (1 000 à 1 024 000 offertes, l6 à l38 et l71 à l103). L'abonné ne compte aucune perte sur toute la courbe. Palier par palier, A6 avec l'écart 5 du §3 :

| Offert (trames/s) | Passe 1, min / médiane / max obtenu | Passe 2, min / médiane / max obtenu | Seuil 90 % | `reseau_saturees` (min à max des 6) | Tenu |
|---|---|---|---|---|---|
| 128 000 | 127 807 / 127 818 / 127 852 | 127 770 / 127 813 / 127 825 | 115 200 | 0 | oui |
| 256 000 | 255 715 / 255 783 / 255 816 | 255 662 / 255 679 / 255 731 | 230 400 | 0 | oui |
| 512 000 | 492 082 / 494 427 / 495 399 | 483 730 / 483 826 / 493 387 | 460 800 | 16 459 à 28 084 | **non** (réseau saturé) |
| 1 024 000 | 631 074 / 631 984 / 675 790 | 596 598 / 665 151 / 699 327 | 921 600 | 323 632 à 426 764 | non |

Les paliers de 1 000 à 64 000 sont tenus de la même façon (minimum au moins égal à 99,8 % de l'offert, aucune trame saturée). Les profils de réception ne valent que pour la réception : un profil de même nom y est huit fois plus haut qu'en émission (256 000 contre 32 000 au stress). Les quatre débits de l'émission (2 000 à 32 000) sont tous tenus en réception : c'est l'option B de QP-16, non retenue (réponse : A).

## 5. Latences (Q-07)

Voie d'émission, de l'envoi réel à la lecture par l'abonné (étape « livré »). A7 : la plus haute valeur sur les six répétitions (3 par passe). A8 : rapport des médianes des deux passes, au plus 1,74 (p95 du léger) ; tous les points des profils sont stables. Le p50 du léger est plus haut que celui du stress : la latence baisse quand le débit monte, effet constaté et non expliqué (§5 du rapport).

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-09 | Léger (2 000), p50 | 26 730 | ns | Validé (repère, QP-14) | M1 émission, palier 2 000, `lat_p50_ns` | max des 6 : 26 730 (l70) ; médianes 23 240 et 24 251 | A7 ; A8 : 1,04 | C2 | guide | QP-03 |
| VAL-10 | Léger (2 000), p95 | 69 231 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 69 231 (l70) ; médianes 54 141 et 31 061 | A7 ; A8 : 1,74 | C2 | guide | QP-03 |
| VAL-11 | Léger (2 000), p99 | 72 890 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 72 890 (l72) ; médianes 70 250 et 50 211 | A7 ; A8 : 1,40 | C2 | guide | QP-03 |
| VAL-12 | Nominal (8 000), p50 | 22 280 | ns | Validé (repère, QP-14) | palier 8 000, `lat_p50_ns` | 22 280 (l444) ; médianes 20 300 et 21 570 | A7 ; A8 : 1,06 | C2 | guide | QP-03 |
| VAL-13 | Nominal (8 000), p95 | 30 010 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 30 010 (l84) ; médianes 28 380 et 28 710 | A7 ; A8 : 1,01 | C2 | guide | QP-03 |
| VAL-14 | Nominal (8 000), p99 | 36 400 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 36 400 (l84) ; médianes 32 780 et 33 930 | A7 ; A8 : 1,04 | C2 | guide | QP-03 |
| VAL-15 | Lourd (16 000), p50 | 19 810 | ns | Validé (repère, QP-14) | palier 16 000, `lat_p50_ns` | 19 810 (l93) ; médianes 19 170 et 19 270 | A7 ; A8 : 1,01 | C2 | guide | QP-03 |
| VAL-16 | Lourd (16 000), p95 | 24 120 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 24 120 (l93) ; médianes 23 690 et 23 001 | A7 ; A8 : 1,03 | C2 | guide | QP-03 |
| VAL-17 | Lourd (16 000), p99 | 30 421 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 30 421 (l93) ; médianes 29 410 et 28 040 | A7 ; A8 : 1,05 | C2 | guide | QP-03 |
| VAL-18 | Stress (32 000), p50 | 19 891 | ns | Validé (repère, QP-14) | palier 32 000, `lat_p50_ns` | 19 891 (l460) ; médianes 18 940 et 19 501 | A7 ; A8 : 1,03 | C2 | guide | QP-03 |
| VAL-19 | Stress (32 000), p95 | 24 440 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 24 440 (l460) ; médianes 22 411 et 23 900 | A7 ; A8 : 1,07 | C2 | guide | QP-03 |
| VAL-20 | Stress (32 000), p99 | 31 140 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 31 140 (l460) ; médianes 28 090 et 29 270 | A7 ; A8 : 1,04 | C2 | guide | QP-03 |
| VAL-21 | Latence au-delà du stress | Non proposé | ns | Non proposé : mesure manquante | M1 émission, paliers 64 000 et 128 000 | décrochage : l'envoi prend du retard, le retard n'entre pas dans la latence | Limite de la méthode (§7 du rapport) : au-delà du décrochage la latence est sous-estimée. Mesure à faire : famille 8 (montée en capacité), avec un instant d'offre distinct de l'instant d'envoi | C2 | — | — |

### 5.1 Latences de réception (campagne du 22/12/2026)

Voie de réception, de l'envoi réel par le second nœud à la lecture par l'abonné. A7 : la plus haute valeur sur les six répétitions. A8 : rapport des médianes des deux passes, au plus 1,30 (p95 du léger) ; tous les points sont stables. La latence monte avec le débit, à l'inverse de l'émission : l'offre arrive par rafales d'un tic de 1 ms (256 trames par rafale au stress), et la dernière trame d'une rafale attend la lecture des autres. Une part de ces latences tient donc à la forme de l'offre (§4 du rapport du 22/12).

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-44 | Réception, léger (16 000), p50 | 81 481 | ns | Validé (repère, QP-14) | M1 réception, palier 16 000, `lat_p50_ns` | max des 6 : 81 481 (l18) ; médianes 44 321 et 47 041 | A7 ; A8 : 1,06 | C5 | guide | QP-16 |
| VAL-45 | Réception, léger (16 000), p95 | 112 981 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 112 981 (l18) ; médianes 112 161 et 86 081 | A7 ; A8 : 1,30 | C5 | guide | QP-16 |
| VAL-46 | Réception, léger (16 000), p99 | 132 011 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 132 011 (l83) ; médianes 119 381 et 97 501 | A7 ; A8 : 1,22 | C5 | guide | QP-16 |
| VAL-47 | Réception, nominal (64 000), p50 | 127 731 | ns | Validé (repère, QP-14) | palier 64 000, `lat_p50_ns` | 127 731 (l26) ; médianes 126 321 et 118 541 | A7 ; A8 : 1,07 | C5 | guide | QP-16 |
| VAL-48 | Réception, nominal (64 000), p95 | 246 492 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 246 492 (l91) ; médianes 239 372 et 238 432 | A7 ; A8 : 1,00 | C5 | guide | QP-16 |
| VAL-49 | Réception, nominal (64 000), p99 | 268 862 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 268 862 (l26) ; médianes 259 243 et 258 193 | A7 ; A8 : 1,00 | C5 | guide | QP-16 |
| VAL-50 | Réception, lourd (128 000), p50 | 251 222 | ns | Validé (repère, QP-14) | palier 128 000, `lat_p50_ns` | 251 222 (l94) ; médianes 223 352 et 251 103 | A7 ; A8 : 1,12 | C5 | guide | QP-16 |
| VAL-51 | Réception, lourd (128 000), p95 | 450 764 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 450 764 (l92) ; médianes 394 504 et 434 764 | A7 ; A8 : 1,10 | C5 | guide | QP-16 |
| VAL-52 | Réception, lourd (128 000), p99 | 490 734 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 490 734 (l92) ; médianes 431 334 et 479 354 | A7 ; A8 : 1,11 | C5 | guide | QP-16 |
| VAL-53 | Réception, stress (256 000), p50 | 389 093 | ns | Validé (repère, QP-14) | palier 256 000, `lat_p50_ns` | 389 093 (l30) ; médianes 357 823 et 340 633 | A7 ; A8 : 1,05 | C5 | guide | QP-16 |
| VAL-54 | Réception, stress (256 000), p95 | 729 496 | ns | Validé (repère, QP-14) | idem, `lat_p95_ns` | 729 496 (l95) ; médianes 724 626 et 705 806 | A7 ; A8 : 1,03 | C5 | guide | QP-16 |
| VAL-55 | Réception, stress (256 000), p99 | 946 778 | ns | Validé (repère, QP-14) | idem, `lat_p99_ns` | 946 778 (l95) ; médianes 817 667 et 843 017 | A7 ; A8 : 1,03 | C5 | guide | QP-16 |

Pour mémoire, option B de QP-16, non retenue (les débits de l'émission lus en réception ; aucune ligne `VAL`, aucune valeur proposée). A7 sur les six répétitions, en ns ; A8 au plus 1,49 (p50 à 8 000) :

| Débit offert | p50 | p95 | p99 |
|---|---|---|---|
| 2 000 | 68 590 (l9) | 115 371 (l10) | 1 083 699 (l10 ; valeur isolée, les cinq autres répétitions vont de 75 290 à 89 311) |
| 8 000 | 73 201 (l17) | 90 071 (l82) | 107 871 (l80) |
| 16 000 | 81 481 (l18) | 112 981 (l18) | 132 011 (l83) |
| 32 000 | 71 220 (l21) | 151 631 (l88) | 185 311 (l88) |

## 6. Bus

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-22 | Capacité de file d'un abonné de télémétrie | 64 | trames | Validé (repère, QP-14) | `m1_bus_capacite_de_file`, `perdues` | capacité 64 : 6 répétitions à 0 perte (l26 à l30, l386 à l390) ; capacité 16 : 60 perdues en passe 2 (l379), 0 dans les cinq autres | Plus petite capacité mesurée sans perte, toutes répétitions | C2 en boucle fermée, 1 s par répétition, abonné qui lit en parallèle ; six répétitions sans perte ne prouvent pas l'absence de perte | guide (conseil) ; `CAPACITE_ABONNEMENT` de `crates/app/src/main.rs` (256 aujourd'hui) | QP-05 |
| VAL-23 | Plafond de capacité de lecture (65 536, Q-37) | Non proposé | trames | Non proposé : aucune valeur nouvelle à régler (plafond actuel : QP-11) | `m1_bus_capacite_de_file`, point 65 536 | le point a tourné dans les deux passes, `perdues=0` (l54 à l58, l414 à l418) ; crête `VmHWM` 14 528 512 (l59) et 14 434 304 (l419) octets après M1 capacité, contre 4 128 768 (l15) et 4 030 464 (l375) au départ | Constat : la crête monte d'environ 10,4 Mo sur l'ensemble des points de capacité ; elle n'isole pas le point 65 536 | C2 | — | QP-11 |
| VAL-24 | `capacite_emission` d'un bus | Non proposé | trames | Non proposé : mesure manquante | aucune : D-09a ne la fait pas varier (16 fixe, `m0_environnement`) | `capacite_emission=16` (l14) | Famille 1, mesure à ajouter | — | `ConfigBus` | QP-12 |
| VAL-25 | `delai_frein` (niveau strict) | Non proposé | ms | Non proposé : mesure manquante | aucune : pas d'abonné strict lent (famille 3) | — | Rappel Q-35 : frein nul recommandé sur un bus partagé | — | `ConfigBus` | QP-04 |
| VAL-26 | `seuil_degrade`, `attente_reconnexion`, relances et quarantaine | Non proposé | divers | Non proposé : mesure manquante | aucune (famille 7, isolation des pannes) | — | — | — | `ConfigBus`, manifestes | QP-12 |

## 7. Journal (Q-09, Q-41)

Niveau strict et niveau télémétrie, `m2_enregistreur_debit_et_taille`, 38 points (l193 à l230 en passe 1, l546 à l583 en passe 2, l211 et l564 pour 1 000 000 de trames en strict). Aucune perte, aucun trou, aucune émission refusée, session `close`, `wal_present=false` après clôture. A8 : rapport des médianes des deux passes, au plus 1,29.

### 7.1 Valeurs

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-27 | Débit soutenu d'écriture, strict | 39 318 | trames commitées/s | Validé (repère, QP-14) | M2, `ecrites_par_s`, strict | plus bas : 39 318 (l193, N = 10 000, passe 1) ; plus bas à N ≥ 100 000 : 52 437 | Plus bas débit constaté, toutes répétitions ; N = 10 000 gardé (§3, écart 4) | C3 ; inclut l'ouverture de la base et de la session (D09A-06) et la clôture (`total_ns` = `emission_ns` + `cloture_ns` ; l193 : 20,1 ms sur 254,3 ms), qui pèsent surtout à N = 10 000 ; mesuré en v1 ; en v2 sous charge, voir QP-18 | guide ; `ReglagesEnregistreur` | QP-06 |
| VAL-28 | Débit soutenu d'écriture, télémétrie | 44 386 | trames commitées/s | Validé (repère, QP-14) | idem, télémétrie | plus bas : 44 386 (l218, N = 10 000, passe 1) ; à N ≥ 100 000 : 52 776 | idem | C3 ; idem ; mesuré en v1 ; en v2 sous charge, voir QP-18 | guide | QP-06 |
| VAL-29 | Profil le plus haut que le journal suit | stress (32 000) | trames/s | Validé (repère, QP-14) | M1 et M2 | 32 000 < 39 318, soit 81 % du plus bas débit soutenu | Le plus haut profil dont le débit est sous le débit soutenu d'écriture ; aucune valeur nouvelle | C3 ; le journal a été mesuré seul, pas pendant qu'un bus émet à ce débit ; mesuré en v1 ; en v2 sous charge, voir QP-18 | guide | QP-06 |
| VAL-30 | Capacité de file de l'enregistreur (JRN-08) | Non proposé | trames | Non proposé : mesure manquante | M2 ne l'a pas fait varier : 1 024 (strict) et 65 536 (télémétrie) | `perdues=0` partout aux deux capacités | Une capacité par niveau : pas de courbe. Mesure à faire : famille 5 avec une capacité qui varie | C3 | `ReglagesCapture` | QP-06 |
| VAL-31 | Délai d'arrêt de la capture (JRN-24), plancher | 26 355 663 (26,4 ms) | ns | Validé (repère, QP-14) | M2, `cloture_ns` | plus haute : 26 355 663 (l228, télémétrie, N = 100 000, 0 octet utile) ; strict : 22 937 549 (l207) | Pire durée de clôture constatée, donnée comme **plancher** ; A8 : 1,36 | C3 ; fin par `Ferme`, pas par arrêt sur signal (arrêt sur signal : VAL-56) ; mesuré en v1 ; en v2 sous charge, voir QP-18 | guide ; dans le code depuis D-12a : `PLANCHER_ARRET_CAPTURE` de `crates/app/src/main.rs`, gardé par une assertion de compilation sous `DELAI_ARRET_CAPTURE` (2 s) | QP-06 |
| VAL-56 | Durée d'arrêt de la capture sur signal (JRN-23, JRN-24), pire constatée | 24 670 118 (24,7 ms) | ns | Validé (repère, QP-14) | campagne du 22/12, M6, `arret_ns`, 48 points | plus haute : 24 670 118 (l57, télémétrie, repos, 10 000 trames) ; strict : 21 936 165 (l110) ; plus basse : 14 576 294 (l112) ; `etat_session=close`, `perdues=0`, `trous=0` partout | Pire durée constatée (règle de VAL-31, §3 écart 6) ; A8 : au plus 1,40. Elle vaut 93,6 % de VAL-31 : le plancher de 26,4 ms n'est pas contredit et reste la plus haute des deux mesures | C6 ; sous charge, de 1 à 220 trames acceptées sont restées en file sans être écrites dans 6 arrêts sur 24 (JRN-23, comportement prévu, ni perte ni trou comptés) | guide (repère) ; `PLANCHER_ARRET_CAPTURE` inchangé | QP-17 |
| VAL-32 | Octets par trame sur disque, charge utile de 0 octet | 50,34 | octets/trame | Proposé ; sert au calcul de la rétention de 24 heures (QP-07), non validé à part | M2, `taille_db_octets` ÷ `commitees` | 5 033 984 ÷ 100 000 (l205) ; l'outil écrit 50 (quotient entier) | Valeur constatée, N = 100 000 | C3 ; base fermée, sans `-wal` | guide | QP-07 |
| VAL-33 | Octets par trame sur disque, charge utile de 8 octets | 58,96 | octets/trame | Proposé ; sert au calcul de la rétention de 24 heures (QP-07), non validé à part | idem | 57,75 à N = 10 000 (577 536, l193), 58,37 à 100 000 (5 836 800, l199), 58,96 à 1 000 000 (58 961 920, l211) ; l'outil écrit 57 et 58 | Valeur constatée au plus grand N. Elle croît avec N : 58,44 octets par trame ajoutée de 10 000 à 100 000, 59,03 de 100 000 à 1 000 000 ; non stabilisée, cause non mesurée | C3 ; N ≤ 1 000 000 | guide | QP-07 |
| VAL-34 | Quota disque et rétention (JRN-30, JRN-31, Q-41) | Rétention : 24 heures, au sens « au moins 24 heures » (confirmé par le propriétaire le 22/12/2026 : chaque trame est gardée au moins 24 heures, donc jusqu'à environ 48 heures sur disque). Quota en octets : non fixé | octets, jours | Décidé pour la durée : choix du propriétaire, 22/12/2026 (QP-07). Livré en D-12b (`ReglagesCapture.retention`, `RETENTION_CAPTURES` dans l'assemblage ; JRN-30, ADR-0005 D6quinquies). Quota non fixé : il dépend du profil et du nombre de bus retenus à l'application (une ligne « Octets/jour » du §7.2 par bus) | M2 et profils | table du §7.2 | Le quota est le produit d'une durée par les octets par heure ; la durée n'est pas une mesure | C3 | `ReglagesEnregistreur` | QP-07 |
| VAL-35 | Seuil d'espace libre (JRN-31) | Non proposé | octets | Non proposé : mesure manquante | aucune : pas de mesure de disque plein | — | Mesure à faire : disque plein injecté (`JOURNAL_STORAGE_SPEC.md`, essais JRN-11, JRN-14, JRN-31, JRN-32) | — | `ReglagesEnregistreur` | QP-07 |
| VAL-57 | Octets par trame sur disque, format v2, trame classique de 8 octets | 65,25 | octets/trame | Proposé ; sert au calcul du disque (§7.2), non validé à part | campagne M7 du 22/12, `taille_db_octets` ÷ `commitees` | 6 524 928 ÷ 100 000 (l34 ; même taille aux 18 répétitions, deux niveaux) ; l'outil écrit 65 | Valeur constatée, N = 100 000 : M7 n'a pas de point classique à 1 000 000. En v1 au même N : 58,37 ; le format v2 ajoute 6,88 octets par trame (colonnes `drapeaux`, `dlc_rtr`, `seq`, `session`) | C7 ; base fermée, sans `-wal` ; la taille ne dépend pas de la charge du poste | guide | — |
| VAL-58 | Octets par trame sur disque, format v2, trame FD de 8 octets | 66,27 | octets/trame | Proposé ; idem | idem | 6 627 328 ÷ 100 000 (l180 ; même taille aux 18 répétitions) ; l'outil écrit 66 | Valeur constatée, N = 100 000 | C7 ; idem | guide | — |
| VAL-59 | Octets par trame sur disque, format v2, trame FD de 32 octets | 90,23 | octets/trame | Proposé ; idem | idem | 9 023 488 ÷ 100 000 (l170 ; même taille aux 18 répétitions) ; l'outil écrit 90 | Valeur constatée, N = 100 000 | C7 ; idem | guide | — |
| VAL-60 | Octets par trame sur disque, format v2, trame FD de 64 octets | 124,31 | octets/trame | Proposé ; idem | idem | 123,70 à N = 10 000 (1 236 992), 123,82 à 100 000 (12 382 208), 124,31 à 1 000 000 (124 305 408, l38) ; l'outil écrit 123 et 124 | Valeur constatée au plus grand N. Elle croît avec N, comme VAL-33 : 123,83 octets par trame ajoutée de 10 000 à 100 000, 124,36 de 100 000 à 1 000 000 ; non stabilisée | C7 ; N ≤ 1 000 000, strict seulement à 1 000 000 | guide | — |

**Journal en format v2 (campagne M7 du 22/12/2026, machine chargée).** VAL-27 à VAL-31, VAL-32 et VAL-33 ont été mesurées en format v1 avec des trames classiques (M2, commit `9b88efb`). Le journal écrit le format v2 depuis D-13 (ADR-0008). M7 le mesure en v2, avec des trames FD et un témoin classique : 93 points, aucune perte, aucun trou, session `close`, pas de `-wal` après clôture ([rapport](reports/mesures/2026-12-22-journal-v2-fd.md)). **Rien de ce qui suit n'est validé ; les débits et les clôtures portent la charge du poste (3,1 à 3,4).**

- Octets par trame : VAL-57 à VAL-60 ci-dessus, « Proposé ». VAL-32 (0 octet utile) n'a pas d'équivalent v2 : M7 n'a pas ce point. VAL-32 et VAL-33 restent les valeurs de la v1.
- Débit, médianes des neuf répétitions : de 49 981 à 58 692 trames écrites par seconde selon le point ; à 100 000 trames, de 52 840 à 58 692.
- Débit, plus bas constatés : **38 366 en strict** (l34, témoin classique, 100 000 trames), sous VAL-27 (39 318) ; **31 447 en télémétrie** (l41, FD 64 octets, 10 000 trames), sous VAL-28 (44 386) et sous le profil stress de 32 000 (VAL-29). 8 points sur 93 sont sous le repère de leur niveau : 7 dans le premier lancement, 1 dans le troisième, aucun dans le deuxième.
- Clôture (`cloture_ns`) : 6 sur 93 dépassent le plancher VAL-31 (26 355 663 ns) ; la plus haute vaut 32 789 973 ns (l142, télémétrie, témoin classique). `DELAI_ARRET_CAPTURE` (2 s) reste environ 61 fois au-dessus.
- La mesure ne sépare pas trois causes : le format v2, les trames FD, la charge du poste. Aucune valeur de débit ni de clôture n'est proposée ici, et VAL-27 à VAL-31 ne changent pas de statut : c'était la question **QP-18**. Répondue le 22/12/2026 (option C précisée) : les repères restent tels quels, aucune remesure au calme n'est prévue, et l'écart est documenté par ce paragraphe.

### 7.2 Table octets par heure et par jour (calcul, pas une valeur)

**Format v1** (la table sur laquelle QP-07 a été répondue ; le journal écrit le format v2 depuis D-13, voir plus bas). Calcul : débit du profil (VAL-01 à VAL-04) × 58,961 92 octets (58 961 920 ÷ 1 000 000, l211 ; VAL-33 en est l'arrondi) × 3 600 s (ou 86 400 s). Octets décimaux, base seule (aucun `-wal` en régime d'arrêt propre), un seul flux de trames de 8 octets. Au moment de la mesure le dossier d'essai avait 194 Go libres. Un fichier d'un jour compte bien plus de 1 000 000 de trames (172,8 millions au léger) : les octets par trame y sont hors mesure et VAL-33 croît avec N. La table est un ordre de grandeur, plutôt bas.

| Profil | Trames/s | Octets/s | Octets/heure | Octets/jour |
|---|---|---|---|---|
| Léger | 2 000 | 117 924 | 424 525 824 (0,42 Go) | 10 188 619 776 (10,19 Go) |
| Nominal | 8 000 | 471 695 | 1 698 103 296 (1,70 Go) | 40 754 479 104 (40,75 Go) |
| Lourd | 16 000 | 943 391 | 3 396 206 592 (3,40 Go) | 81 508 958 208 (81,51 Go) |
| Stress | 32 000 | 1 886 781 | 6 792 413 184 (6,79 Go) | 163 017 916 416 (163,02 Go) |

**Les mêmes tables en format v2 (calcul, pas une valeur ; campagne M7 du 22/12/2026).** Même calcul, mêmes débits de profil (VAL-01 à VAL-04, mesurés avec des trames classiques de 8 octets). La rétention de 24 heures (VAL-34, déjà décidée) ne change pas ; **le disque à prévoir par jour grossit**, et il faut le prévoir pour 48 heures (VAL-34).

Trames classiques de 8 octets, format v2 : 65,249 28 octets par trame (6 524 928 ÷ 100 000 ; VAL-57 en est l'arrondi). C'est la valeur à 100 000 trames, faute de point à 1 000 000 : en v1 la valeur montait de 58,37 à 58,96 entre ces deux points. La table est donc plutôt basse, comme la précédente. Elle vaut 10,7 % de plus que celle de la v1.

| Profil | Trames/s | Octets/s | Octets/heure | Octets/jour |
|---|---|---|---|---|
| Léger | 2 000 | 130 499 | 469 794 816 (0,47 Go) | 11 275 075 584 (11,28 Go) |
| Nominal | 8 000 | 521 994 | 1 879 179 264 (1,88 Go) | 45 100 302 336 (45,10 Go) |
| Lourd | 16 000 | 1 043 988 | 3 758 358 528 (3,76 Go) | 90 200 604 672 (90,20 Go) |
| Stress | 32 000 | 2 087 977 | 7 516 717 056 (7,52 Go) | 180 401 209 344 (180,40 Go) |

Trames FD de 64 octets, format v2 : 124,305 408 octets par trame (124 305 408 ÷ 1 000 000, l38 ; VAL-60 en est l'arrondi). Les débits de profil n'ont pas été mesurés avec des trames FD : cette table applique les débits des trames classiques à la taille des trames FD, c'est un majorant d'ordre de grandeur pour un bus qui n'émettrait que des trames FD pleines.

| Profil | Trames/s | Octets/s | Octets/heure | Octets/jour |
|---|---|---|---|---|
| Léger | 2 000 | 248 611 | 894 998 938 (0,89 Go) | 21 479 974 502 (21,48 Go) |
| Nominal | 8 000 | 994 443 | 3 579 995 750 (3,58 Go) | 85 919 898 010 (85,92 Go) |
| Lourd | 16 000 | 1 988 887 | 7 159 991 501 (7,16 Go) | 171 839 796 019 (171,84 Go) |
| Stress | 32 000 | 3 977 773 | 14 319 983 002 (14,32 Go) | 343 679 592 038 (343,68 Go) |

## 8. Liens et transactions

### 8.1 Valeurs

`m3_chaine_pico`, un échange par requête (1 000 échanges ; 200 pour l'écho de 447 octets, donc un p99 sur 200 échantillons). Aucun échec, aucune réponse fausse. A8 : rapport des médianes du p99 entre les passes, au plus 1,31.

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-36 | Durée d'un échange `echo_0`, p99 | 56 210 | ns | Validé (repère, QP-14) | `m3_chaine_pico`, `echange_p99_ns` | plus haut : 56 210 (l235) ; médianes 55 830 et 46 481 | Pire p99 constaté par requête (A7) ; A8 : 1,20 | C4 | guide (repère) | QP-08 |
| VAL-37 | Durée d'un échange `echo_6`, p99 | 57 311 | ns | Validé (repère, QP-14) | idem | 57 311 (l254) ; médianes 56 600 et 43 290 | idem ; A8 : 1,31 | C4 | guide (repère) | QP-08 |
| VAL-38 | Durée d'un échange `echo_447`, p99 | 1 380 140 | ns | Validé (repère, QP-14) | idem | 1 380 140 (l273) ; médianes 1 230 269 et 1 348 860 | idem ; A8 : 1,10 | C4 ; 128 trames par échange | guide (repère) | QP-08 |
| VAL-39 | Durée d'un échange `compter`, p99 | 65 880 | ns | Validé (repère, QP-14) | idem | 65 880 (l298) ; médianes 63 421 et 58 160 | idem ; A8 : 1,09 | C4 ; 3 trames par échange | guide (repère) | QP-08 |
| VAL-40 | Échéance de requête conseillée à un appelant | Non proposé | ms | Non proposé : une échéance est un choix d'usage | idem | pire maximum constaté : 99 300 ns (`echo_0`, l235), 90 850 (`echo_6`, l613), 1 444 551 (`echo_447`, l626), 86 170 (`compter`, l304) | Repère donné, pas une valeur | C4 | `ECHEANCE_REQUETE` de `crates/app/src/main.rs` (5 s) | QP-08 |
| VAL-41 | Budgets `file_entree`, `sessions`, `travaux` des packs | Non proposé | — | Non proposé : maximum égal à la limite, ou compteur non relevé | `m3_chaine_pico_module` | `file_entree_maximum` 65 pour `liaison-a` et `liaison-b` (limite 65 du manifeste, l236 et l237) et 1 pour `demandeur` et `repondeur` (limite 1) ; `travaux_maximum` 1 (limite 1) et 0 (limite 1) ; `sessions` : non imprimé par l'outil | Le maximum atteint la limite que le code impose : rien à proposer. Mesure à faire : imprimer le maximum de `sessions` | C4 | manifestes des packs | QP-08 |

### 8.2 Repères du lien seul (aucune valeur à régler)

Médianes de `m3_lien_memoire`, 8 octets (§4.4 du rapport). Aller simple, capacité 1 : 369 596 (passe 1) et 608 255 (passe 2) messages par seconde ; capacité 16 : 1 110 457 et 1 171 237. Aller-retour, toutes tailles : durée médiane d'un échange de 11 à 12 µs ou de 21 à 27 µs selon la répétition, deux valeurs non expliquées. Dispersion grande : ces chiffres sont des repères, pas des valeurs.

## 9. Plafonds de sûreté

| ID | Sujet | Valeur proposée | Unité | Statut | Mesure | Chiffre mesuré | Règle de dérivation | Vaut pour | Emplacement futur | Question |
|---|---|---|---|---|---|---|---|---|---|---|
| VAL-42 | Plafonds `delai_arret` et `battement_max` (60 s, Q-40), `delai_demarrage` (Q-46), bornes de `open` et `close` (Q-36) | Non proposé | s | Non proposé : mesure manquante | aucune (§9 du rapport : non mesurés) | — | Les plafonds actuels restent (QP-11) | — | — | QP-11 |
| VAL-43 | Coût de copie de `CanFrame` (Q-18) | Non proposé | ns | Non proposé : mesure manquante | aucune ; seule la taille est relevée : `taille_canframe_octets=76` (l14) | — | Mesure à faire : famille 6 | — | — | QP-12 |

## 10. Constats repris

### 10.1 D07A1-04 : `derniere_session` (règle A12)

- Durée d'un lot d'écriture : 256 ÷ 39 318 trames par seconde (VAL-27) = 6,511 ms. Avec le plus bas débit à N ≥ 100 000 (52 437, l207) : 4,882 ms. Le premier calcul allonge le lot, donc favorise « laisser » ; les deux sont donnés.
- `derniere_session` à `S` = 1 000 sessions : 671 415 ns (passe 1, l352) et 667 784 ns (passe 2, l705), soit 10,3 % du lot de 6,511 ms et 13,8 % de celui de 4,882 ms. À 10 000 sessions : 6 628 158 ns (l353) et 6 549 667 ns (l706), soit 1,02 et 1,01 fois le premier lot, 1,36 et 1,34 fois le second. Rapport 10 000 à 1 000 : 9,87 et 9,81 (proportionnalité approchée).
- **Recommandation : laisser** (A12, `S` = 1 000 : en dessous du lot, dans les deux calculs). Le seuil du lot est franchi entre 1 000 et 10 000 sessions ; le point exact n'est pas mesuré. Un fichier du jour reçoit une session par lancement de capture (§8 du rapport). Au-delà de 1 000 sessions par fichier, seul le point 10 000 est mesuré, et il dépasse un lot : l'option B (une requête qui ne lit que la dernière ligne, paquet du journal de niveau 2) devient alors la bonne. Question : QP-09.
- **Décision du propriétaire (22/12/2026, QP-09) : laisser.** Aucun paquet. D07A1-04 est clos.

### 10.2 D02-05 : parcours récursif du registre (règle A13)

- M5b du 21/12, avant D-11b (l727 à l735) : 8 000 inscriptions en ordre inverse réussies en 846 290 204 ns (l734) ; 16 000 tentées sans `reussie`, puis `stack overflow`, SIGABRT (pile de 2 Mio, code 101).
- **Recommandation : parcours itératif** (aucune valeur à choisir), dans un paquet du registre, niveau 3. Un plafond d'inscriptions est l'autre option, non recommandée : une valeur de plus à justifier. La pile du fil principal d'`app` (8 Mio) n'est pas mesurée. Question : QP-10.
- **Décision du propriétaire (22/12/2026, QP-10) : parcours itératif.** Fait : paquet D-11b fusionné le 22/12/2026 (`a29c9f2`). D02-05 est clos.
- **M5b refait le 22/12/2026** (commit `5ffdd30`, §3.3 du rapport du 22/12) : plus de débordement de pile. 16 000 inscriptions en ordre inverse passent en 5,02 s ; à 32 000, l'essai s'arrête sur sa limite de 30 s, code 0. La limite est maintenant le temps : `verifier` reste quadratique (D11B-03, accepté avec justification ; 1 000 modules : 12 à 14 ms). Suivi possible, non lancé : un index des inscriptions par identifiant. Aucune valeur à proposer, aucun plafond d'inscriptions.
- Pour mémoire, M5a : `verifier` à 1 000 modules : de 12,2 à 13,5 ms en médiane (l'ordre d'inscription change peu).
- **Depuis D-14b (fusion `426eb9d`, 22/12/2026, niveau 3) : `verifier` est linéaire.** Un index est construit une fois ; le résultat est identique à l'ancien code (comparaison à une copie figée sur 21 000 tirages, fuzz du relecteur sur 10 000 000 de tirages, aucun écart). D11B-03 est clos. Mesures du paquet, en release, machine non isolée, hors campagne (aucune sortie brute déposée) : M5 à 1 000 modules, p50 de 24,6 ms avant, 1,75 ms après chez le codeur, 0,8 à 0,94 ms chez le relecteur ; M5b finit sur `etat=borne_atteinte_sans_debordement` à 1 024 000 inscriptions, en 4,1 s (codeur) et 3,65 s (relecteur), crête mémoire d'environ 1,2 Go, dont 511 Mo propres à `verifier`. Les deux lignes ci-dessus (« reste quadratique », 12 à 14 ms) décrivent l'état d'avant. Aucune valeur à proposer.

### 10.3 D09A-10

Voir QP-15. Aucun code n'est écrit ici.

**Décision du propriétaire (22/12/2026, QP-15) : corriger, puis refaire la mesure.** Fait : le bus virtuel n'attend plus la minuterie quand l'échéance de la trame est déjà passée (paquet D-11a, fusionné le 22/12/2026, `016b34c`). M1 en réception a été refaite le même jour (commit `5ffdd30`) : p50 de 28 à 71 µs à 1 000 offertes, contre 1,09 ms le 21/12. D09A-10 est clos. VAL-05 à VAL-08 et VAL-44 à VAL-55 (§4, §5.1) sont validées comme repères depuis le 22/12/2026 (QP-16 : A).

## 11. Ce qui n'est pas proposé

VAL-05 à VAL-08 ont quitté cette table le 22/12/2026 : la mesure est refaite, elles sont validées comme repères (§4, QP-16 : A). Restent 12 lignes sans valeur : 11 « Non proposé » et VAL-34, dont seule la durée est décidée.

| ID | Raison | Mesure qui manque (famille de `DEMONSTRATOR_AND_BENCHMARKS.md` §3) |
|---|---|---|
| VAL-21 | Latence sous-estimée au-delà du décrochage | Montée en capacité avec instant d'offre (famille 8) |
| VAL-23 | Aucune valeur à régler ; le plafond actuel est gardé (QP-11 : A) | — (mesure de la mémoire isolée du point 65 536 : famille 8) |
| VAL-24 | Capacité d'émission non variée | Famille 1, balayage de `capacite_emission` |
| VAL-25 | Pas d'abonné strict lent | Famille 3, éventail d'abonnés |
| VAL-26 | Pas de mesure de panne | Famille 7, isolation des pannes |
| VAL-30 | Une capacité par niveau | Famille 5, capacité de file qui varie |
| VAL-34 | Durée choisie le 22/12/2026 : 24 heures (QP-07). Quota en octets non fixé | Aucune : choix du profil et du nombre de bus, à l'application |
| VAL-35 | Aucune mesure de disque plein | Famille 5, disque plein injecté |
| VAL-40 | Choix d'usage | Aucune : repère donné |
| VAL-41 | Maximum égal à la limite ; `sessions` non relevé | Imprimer le maximum de `sessions` (famille 4) |
| VAL-42 | Non mesurés | Plafonds de durée : famille 7 |
| VAL-43 | Non mesuré | Famille 6 |

## 12. Fiches d'exigence

Gabarit du §5 de `DEMONSTRATOR_AND_BENCHMARKS.md`. Depuis le 22/12/2026, les valeurs validées des fiches sont des repères (QP-14) ; aucun seuil à tenir n'est fixé avant la campagne d'endurance.

### EXG-D09B-01 : bus, débit et latence par profil

| Champ | Valeur |
|---|---|
| ID et capacité | EXG-D09B-01 : bus virtuel, voie d'émission, profils de trafic |
| Charge | un bus classique, un émetteur, un abonné de télémétrie (capacité 1 024), trames de 8 octets, 2 000 / 8 000 / 16 000 / 32 000 trames par seconde, 1 s par répétition |
| Métrique | trames livrées ; latence p50 / p95 / p99 de l'envoi à la lecture par l'abonné (VAL-09 à VAL-20) |
| Cible | repères validés par le propriétaire le 22/12/2026 (QP-01 à QP-03) ; pas un seuil à tenir (QP-14) ; réception : repères validés le 22/12/2026 (QP-16 : A ; VAL-05 à VAL-08, VAL-44 à VAL-55, `m1_bus_reception_par_paliers`, commit `5ffdd30`) |
| Mesure | `m1_bus_emission_par_paliers`, deux passes de trois répétitions, graine 1 |
| Preuve | campagne calme, commit `9b88efb`, `rustc 1.100.1`, Linux 7.3.4, charge de 1,4 |
| Comportement en échec | au-delà du stress, le débit obtenu décroche sans perte comptée (64 000 : médiane 53 927 en passe 2) |
| Priorité | Fondation |
| Statut | DECIDED (repères, QP-14, 22/12/2026) ; seuils OPEN |

### EXG-D09B-02 : journal, débit d'écriture

| Champ | Valeur |
|---|---|
| ID et capacité | EXG-D09B-02 : enregistreur du journal, débit d'écriture et arrêt |
| Charge | un bus, `enregistrer_bus`, N de 10 000 à 1 000 000 trames, 0 ou 8 octets utiles, émission en boucle fermée |
| Métrique | trames commitées par seconde (VAL-27, VAL-28), durée de clôture (VAL-31), octets par trame (VAL-32, VAL-33), pertes et trous |
| Cible | repères validés par le propriétaire le 22/12/2026 (QP-06) ; rétention de 24 heures (QP-07) ; pas un seuil à tenir (QP-14) ; arrêt sur signal mesuré le 22/12/2026 : 24,7 ms, repère validé (VAL-56, QP-17 : A) ; le plancher reste 26,4 ms (VAL-31). Ces repères sont mesurés en format v1 ; mesure en v2 et en FD faite le 22/12/2026 sur machine chargée (`m7_journal_v2_trames_fd`), non validée ; QP-18 répondue le 22/12/2026 (option C précisée : repères gardés, écart documenté) |
| Mesure | `m2_enregistreur_debit_et_taille` |
| Preuve | idem fiche 01 ; btrfs sur NVMe |
| Comportement en échec | non mesuré (disque plein, arrêt sur signal) |
| Priorité | Fondation |
| Statut | DECIDED (repères, QP-14, 22/12/2026) ; seuils OPEN |

### EXG-D09B-03 : transaction Pico

| Champ | Valeur |
|---|---|
| ID et capacité | EXG-D09B-03 : échange demandeur-répondeur de `pico-requete` sur un bus |
| Charge | un bus, deux liaisons, 1 000 échanges (200 pour l'écho de 447 octets) |
| Métrique | durée d'un échange p99 par requête (VAL-36 à VAL-39) ; repères du maximum (VAL-40) |
| Cible | repères seulement (QP-08 : A, 22/12/2026) |
| Mesure | `m3_chaine_pico` |
| Preuve | idem fiche 01 |
| Comportement en échec | non mesuré ; aucun échec ni réponse fausse constaté |
| Priorité | Plus tard (protocole d'exemple) |
| Statut | DECIDED (repères, QP-14, 22/12/2026) ; seuils OPEN |

## 13. Après la validation

Décision du propriétaire (22/12/2026, QP-13 : A), conforme à la recommandation : les valeurs validées vont dans l'assemblage (`crates/app`, bloc « valeurs de démonstration » de `main.rs` : `CAPACITE_RESEAU`, `CAPACITE_EMISSION`, `CAPACITE_ABONNEMENT`, `DELAI_ARRET_CAPTURE`, `ECHEANCE_EMISSION`, `ECHEANCE_REQUETE`) et dans le guide, pas dans `core`, `runtime`, `journal` ni les packs. Une valeur de bibliothèque change un contrat : ADR. Ce paquet ne remplace aucune valeur de démonstration. L'application au code est faite depuis D-12a (fusion `50c5c5e`, niveau d'audit 1 pour `app`) : les valeurs de démonstration ont été confrontées aux repères et aucune ne change ; `PLANCHER_ARRET_CAPTURE` (VAL-31) est ajouté et gardé par une assertion de compilation ; les repères sont dans le guide (`GUIDE_DEVELOPPEUR.md` §8). D-12b (fusion `9320fe7`) ajoute `RETENTION_CAPTURES` (24 heures).

Suites des réponses du 22/12/2026 :
- D07A1-04 (journal) : laissé (QP-09), pas de paquet.
- D02-05 (registre, niveau 3) : fait, D-11b fusionné (`a29c9f2`, QP-10) ; M5b refait (§10.2).
- D09A-10 (runtime) : fait, D-11a fusionné (`016b34c`, QP-15) ; M1 en réception refaite, VAL-05 à VAL-08 et VAL-44 à VAL-55 validées comme repères (QP-16 : A, 22/12/2026).
- Rétention de 24 heures (QP-07) : faite, D-12b fusionné (`9320fe7`) ; « au moins 24 heures », confirmé par le propriétaire le 22/12/2026.
- Arrêt de la capture sur signal (QP-06) : outil livré (D-12c, fusion `22c7644`), mesuré le 22/12/2026 ; VAL-56 validée comme repère, plancher de 26,4 ms gardé, aucun code changé (QP-17 : A, 22/12/2026).

Suite, au 22/12/2026 :
- QP-16 et QP-17 : répondues le 22/12/2026 (A aux deux). Fait : statuts de VAL-05 à VAL-08 et VAL-44 à VAL-56 changés, repères de réception et d'arrêt sur signal entrés dans le guide (`GUIDE_DEVELOPPEUR.md` §8).
- QP-18 : répondue le 22/12/2026 (option C précisée : repères gardés, écart documenté). Fait : VAL-27 à VAL-29 et VAL-31 gardent leur valeur et leur statut, avec la note « mesuré en v1 ; en v2 sous charge, voir QP-18 » ; aucune remesure au calme n'est prévue ; précision entrée dans le guide (`GUIDE_DEVELOPPEUR.md` §8). VAL-57 à VAL-60 sont « Proposé ».
- Campagne de purge : durée de suppression d'un gros fichier du jour à la rotation (D12B-09). Outil livré en D-15 (M8, fusion `aead914`). **Campagne non lancée : décision du propriétaire du 22/12/2026, « pas maintenant »** (environ 113 Gio écrits). Aucune valeur.
- D12B-02 : fermé par D-14a (fusion `947c517`). `nom_valide` refuse un nom qui finit par `-AAAA-MM-JJ`, et `Dossier::fichier` suit la même règle.
- D11B-03 : fermé par D-14b (fusion `426eb9d`). `verifier` est linéaire (§10.2).
