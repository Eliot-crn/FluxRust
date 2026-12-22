# Journal v2 et trames CAN FD — campagne M7 du 22/12/2026

- **Statut : Mesuré, non validé, machine chargée.**
- Date : 22/12/2026. Commit `426eb9d` (branche `main`, après les fusions de D-14a, D-15 et D-14b). Une seule mesure : M7 (`m7_journal_v2_trames_fd`, outil de D-15), lancée trois fois. C'est la première mesure du journal en format v2 (ADR-0008) et avec des trames CAN FD. Les autres mesures n'ont pas été relancées ; M8 (purge à la rotation) n'a pas tourné : le propriétaire a répondu « pas maintenant » le 22/12/2026.
- Sortie brute : [`2026-12-22-journal-v2-fd-sortie-brute.txt`](2026-12-22-journal-v2-fd-sortie-brute.txt). C'est la copie mot pour mot des trois fichiers de la campagne (`m7-1.txt`, `m7-2.txt`, `m7-3.txt`), mis bout à bout. Seule retouche : une ligne `# m7-N.txt …` ajoutée en tête de chacun (l1, l76, l151). Les numéros de ligne cités (« l41 ») sont ceux de cette copie.
- **Ces chiffres ne valent que pour ce poste, ce commit et un bus en mémoire. Aucun n'est une cible, une valeur décidée ou une valeur par défaut (Q-43).** Les propositions qui en sont tirées sont dans `docs/PROFILES_AND_VALUES.md` (statut « Proposé », VAL-57 à VAL-60, question QP-18) ; ce rapport n'en fait aucune.
- **La machine n'était PAS au calme.** Charge de 3,1 à 3,4 pendant la campagne, pour 8 processeurs logiques, due à d'autres processus de l'utilisateur, hors du projet, que le coordinateur ne peut pas arrêter (voir §1). C'est plus que la campagne de référence du journal (21/12, environ 1,4). **Tout débit de ce rapport est à lire avec cette réserve.** Les tailles sur disque n'en dépendent pas.
- Ce rapport ne remplace aucun rapport : les valeurs validées du journal (VAL-27 à VAL-31) restent celles de M2 en v1 (`2026-12-21-d09a-campagne-calme.md`). Le propriétaire l'a confirmé le 22/12/2026 (QP-18, option C précisée : repères gardés, écart documenté).

## 1. Conditions

| Champ (`DEMONSTRATOR_AND_BENCHMARKS.md` §2) | Valeur relevée |
|---|---|
| Processeur et mémoire | Non relevés par la sortie brute (M0 n'a pas été lancé). Même poste que les campagnes précédentes (AMD Ryzen 5 3500U, 8 processeurs logiques d'après ces rapports) |
| Système et noyau | Non relevés par la sortie brute (même poste : Linux 7.3.4-3-MANJARO x86_64) |
| Version de Rust | Non relevée par la sortie brute |
| Commit et état de l'arbre | `426eb9d` d'après le coordinateur ; la sortie brute ne le porte pas. Le binaire d'essai est le même dans les trois lancements (`mesures-6c956f36659d13f1`, l3, l78, l153) |
| Profil de compilation | `release` (`Finished release profile [optimized]`, l2, l77, l152) ; l'outil refuse de tourner en débogage. Aucune ligne ne porte `reduit=1` : ce n'est pas le mode réduit |
| Backend virtuel et réglages | `ReseauVirtuel` en mémoire, aucun pilote, aucun port. Réglages de M2 (`point_journal` est partagé entre M2 et M7) |
| Configuration du bus | Un bus `mesure` par point, FD pour les trames FD. Abonné strict de capacité 1 024 ou de télémétrie de capacité 65 536, comme en M2. Trame `0x100` |
| Graine | Non relevée (M0 non lancé) ; réseau neutre : elle ne tire rien |
| Commande exacte | Non écrite dans la sortie brute, voir ci-dessous |

Commande. La sortie brute ne la contient pas. Elle montre que M7 a été lancé seul, trois fois : chaque bloc finit par `1 passed … 15 filtered out` (le binaire `tests/mesures.rs` compte 16 essais, dont 13 `#[ignore]`). Le gabarit est celui d'`AGENTS.md` §5 (« M7 seul »).

Durées (lignes `test result`) : 67,06 s (l74), 61,97 s (l149), 66,22 s (l224). Fin des trois fichiers, d'après leur date de modification : 11:21:12, 11:22:14, 11:23:21. Les lancements se sont donc suivis sans pause, d'environ 11:20:05 à 11:23:21.

Compléments :

- **Charge.** 3,1 à 3,4 d'après le coordinateur, qui a lancé la campagne ; la sortie brute ne la porte pas (pas de ligne `# … charge`, à la différence des campagnes précédentes). Relevé du rédacteur à 11:24:39, 78 s après la fin : 3,05 / 3,60 / 4,10 (1, 5, 15 minutes). La liste des processus n'a pas été relevée. Cause donnée par le coordinateur : d'autres processus de l'utilisateur, hors du projet.
- Dossier d'essai : non relevé (M0 non lancé) ; le binaire vient de `.claude/worktrees/adr5/t-main` (l3), le volume des campagnes précédentes (btrfs sur NVMe d'après ces rapports).
- Gouverneur, fréquence, mémoire : non relevés.
- `VmHWM` (crête du processus d'essai, lue de façon approchée) : 26 337 280 (l71), 26 587 136 (l146), 26 234 880 octets (l221).

## 2. Méthode

M7 est le point de M2 (`point_journal`, `crates/app/tests/mesures.rs`) avec d'autres trames. La méthode de M2 vaut donc ici (§2 du rapport du 21/12) : un bus, un abonné, `enregistrer_bus`, émission de `n` trames en boucle fermée, puis arrêt de la `Fabric` (fin par `Ferme`, pas par signal), base relue fermée.

1. Trames. FD avec BRS (`CanFrame::new_fd`, `fd=true;brs=true`) de 64, 32 et 8 octets utiles ; un **témoin classique** de 8 octets (`fd=false`) dans le même lancement. `esi` faux.
2. Plan d'un lancement, pour chaque niveau (strict puis télémétrie), après un échauffement non compté : FD 64 octets, 10 000 puis 100 000 trames ; FD 32 octets, 100 000 ; FD 8 octets, 100 000 ; classique 8 octets, 100 000 ; en strict seulement, FD 64 octets, 1 000 000 de trames, une fois. Trois répétitions par point, sauf le dernier.
3. Trois lancements : 9 répétitions par point, 3 pour le point à 1 000 000. 93 lignes de point et 3 lignes `vmhwm_octets`, soit 96 lignes `MESURE`.
4. `ecrites_par_s` = `commitees` ÷ `total_ns`, et `total_ns` = `emission_ns` + `cloture_ns` : le débit compte l'ouverture de la base et de la session et la clôture, comme en M2 (D09A-06).
5. `octets_par_trame` imprimé = `taille_db_octets` ÷ `commitees`, quotient entier (65, 66, 90, 123, 124). Les valeurs à deux décimales de ce rapport sont recalculées à partir de `taille_db_octets`. La taille est celle du `.db` fermé, tables de sessions et pages comprises.
6. Contrôle sur les 93 points : `emises_acceptees` = `commitees` = `n`, `emissions_refusees=0`, `perdues=0`, `trous=0`, `etat_session=close`, `observees_egal_commitees_plus_perdues=true`, `wal_present=false`, `shm_present=false` partout.

Ce qui diffère de M2 du 21/12 (à lire avant toute comparaison) : le format (v2 au lieu de v1), le commit, la charge du poste (3,1 à 3,4 au lieu d'environ 1,4), trois lancements de trois répétitions au lieu de deux passes de trois, pas de point à 0 octet utile, pas de point classique à 10 000 ni à 1 000 000 de trames.

Lecture des tableaux : chaque cellule est « minimum / médiane / maximum » des trois répétitions d'un lancement. Durées en nanosecondes (`_ns`), débits en trames écrites par seconde, tailles en octets.

## 3. Résultats

### 3.1 Par lancement

| niveau | trame | octets_utiles | n | lancement | n rép. | ecrites_par_s | emission_ns | cloture_ns | taille_db_octets |
|---|---|---|---|---|---|---|---|---|---|
| strict | FD, BRS | 64 | 10000 | 1 | 3 | 38 813 / 49 981 / 57 751 | 155 337 198 / 182 473 662 / 233 478 636 | 17 598 563 / 17 818 844 / 24 164 442 | 1 236 992 |
| strict | FD, BRS | 64 | 10000 | 2 | 3 | 44 655 / 46 208 / 52 828 | 169 671 433 / 197 249 143 / 205 940 499 | 17 998 417 / 19 159 486 / 19 619 239 | 1 236 992 |
| strict | FD, BRS | 64 | 10000 | 3 | 3 | 44 750 / 50 269 / 53 586 | 167 423 649 / 177 254 485 / 198 199 346 | 19 191 468 / 21 672 167 / 25 261 864 | 1 236 992 |
| strict | FD, BRS | 64 | 100000 | 1 | 3 | 55 599 / 57 529 / 58 959 | 1 682 188 695 / 1 722 015 190 / 1 780 067 002 | 13 895 394 / 16 235 682 / 18 523 530 | 12 382 208 |
| strict | FD, BRS | 64 | 100000 | 2 | 3 | 56 349 / 56 603 / 60 499 | 1 637 864 181 / 1 748 580 481 / 1 756 881 389 | 15 045 295 / 17 758 686 / 18 082 777 | 12 382 208 |
| strict | FD, BRS | 64 | 100000 | 3 | 3 | 45 317 / 48 000 / 48 946 | 2 017 087 165 / 2 063 073 364 / 2 186 900 374 | 19 766 482 / 20 230 936 / 25 967 670 | 12 382 208 |
| strict | FD, BRS | 64 | 1000000 | 1 | 1 | 53 112 / 53 112 / 53 112 | 18 804 821 061 / 18 804 821 061 / 18 804 821 061 | 22 983 014 / 22 983 014 / 22 983 014 | 124 305 408 |
| strict | FD, BRS | 64 | 1000000 | 2 | 1 | 57 098 / 57 098 / 57 098 | 17 493 810 505 / 17 493 810 505 / 17 493 810 505 | 19 660 231 / 19 660 231 / 19 660 231 | 124 305 408 |
| strict | FD, BRS | 64 | 1000000 | 3 | 1 | 55 551 / 55 551 / 55 551 | 17 982 250 395 / 17 982 250 395 / 17 982 250 395 | 19 152 228 / 19 152 228 / 19 152 228 | 124 305 408 |
| strict | FD, BRS | 32 | 100000 | 1 | 3 | 48 054 / 56 720 / 63 389 | 1 561 691 636 / 1 745 134 033 / 2 063 785 575 | 15 850 439 / 17 185 619 / 17 881 645 | 9 023 488 |
| strict | FD, BRS | 32 | 100000 | 2 | 3 | 59 185 / 60 233 / 61 267 | 1 617 673 931 / 1 640 692 373 / 1 673 303 838 | 14 520 871 / 16 305 285 / 19 512 839 | 9 023 488 |
| strict | FD, BRS | 32 | 100000 | 3 | 3 | 42 690 / 52 028 / 58 692 | 1 686 173 897 / 1 901 772 837 / 2 322 675 507 | 17 611 966 / 19 757 512 / 20 251 106 | 9 023 488 |
| strict | FD, BRS | 8 | 100000 | 1 | 3 | 55 807 / 56 847 / 58 515 | 1 688 803 917 / 1 741 636 301 / 1 774 463 009 | 17 408 622 / 17 458 752 / 20 148 512 | 6 627 328 |
| strict | FD, BRS | 8 | 100000 | 2 | 3 | 55 146 / 57 820 / 58 483 | 1 690 281 610 / 1 712 768 625 / 1 793 344 203 | 16 707 328 / 19 609 300 / 20 022 103 | 6 627 328 |
| strict | FD, BRS | 8 | 100000 | 3 | 3 | 43 630 / 49 196 / 52 812 | 1 872 151 236 / 2 013 846 615 / 2 263 218 415 | 18 832 185 / 21 339 385 / 28 730 281 | 6 627 328 |
| strict | classique | 8 | 100000 | 1 | 3 | 38 366 / 49 988 / 56 565 | 1 745 210 392 / 1 978 084 854 / 2 583 300 616 | 22 383 989 / 22 645 581 / 23 116 065 | 6 524 928 |
| strict | classique | 8 | 100000 | 2 | 3 | 53 966 / 55 335 / 61 931 | 1 590 766 557 / 1 787 549 775 / 1 832 645 684 | 19 593 840 / 20 364 996 / 23 919 653 | 6 524 928 |
| strict | classique | 8 | 100000 | 3 | 3 | 45 237 / 48 227 / 53 328 | 1 857 789 618 / 2 050 082 479 / 2 182 717 989 | 17 386 405 / 23 432 211 / 27 815 955 | 6 524 928 |
| telemetrie | FD, BRS | 64 | 10000 | 1 | 3 | 31 447 / 41 474 / 45 506 | 194 130 192 / 218 060 934 / 295 870 824 | 22 116 208 / 23 050 495 / 25 618 135 | 1 236 992 |
| telemetrie | FD, BRS | 64 | 10000 | 2 | 3 | 52 290 / 52 674 / 53 094 | 163 588 525 / 169 554 341 / 170 228 036 | 19 617 171 / 21 685 286 / 24 753 560 | 1 236 992 |
| telemetrie | FD, BRS | 64 | 10000 | 3 | 3 | 45 359 / 55 044 / 60 670 | 139 104 898 / 164 290 513 / 194 530 088 | 17 381 965 / 25 720 299 / 25 933 051 | 1 236 992 |
| telemetrie | FD, BRS | 64 | 100000 | 1 | 3 | 44 171 / 49 184 / 56 923 | 1 737 281 215 / 2 006 115 589 / 2 242 350 265 | 19 453 798 / 21 574 633 / 27 051 176 | 12 382 208 |
| telemetrie | FD, BRS | 64 | 100000 | 2 | 3 | 56 000 / 57 907 / 60 714 | 1 627 310 310 / 1 703 857 560 / 1 762 777 546 | 19 755 311 / 22 912 856 / 23 022 697 | 12 382 208 |
| telemetrie | FD, BRS | 64 | 100000 | 3 | 3 | 43 750 / 57 707 / 60 098 | 1 644 874 121 / 1 709 753 687 / 2 266 662 871 | 19 041 618 / 19 049 858 / 23 121 099 | 12 382 208 |
| telemetrie | FD, BRS | 32 | 100000 | 1 | 3 | 48 020 / 54 517 / 56 112 | 1 757 810 340 / 1 815 502 815 / 2 054 775 577 | 18 756 382 / 24 338 676 / 27 683 260 | 9 023 488 |
| telemetrie | FD, BRS | 32 | 100000 | 2 | 3 | 56 194 / 57 855 / 61 647 | 1 599 338 983 / 1 711 850 049 / 1 763 403 730 | 16 143 294 / 16 607 348 / 22 797 605 | 9 023 488 |
| telemetrie | FD, BRS | 32 | 100000 | 3 | 3 | 58 873 / 59 215 / 60 776 | 1 623 062 778 / 1 668 161 496 / 1 677 655 906 | 20 592 660 / 20 897 432 / 22 299 614 | 9 023 488 |
| telemetrie | FD, BRS | 8 | 100000 | 1 | 3 | 38 843 / 40 098 / 58 790 | 1 682 863 361 / 2 478 127 794 / 2 547 413 115 | 15 726 719 / 18 093 618 / 27 012 975 | 6 627 328 |
| telemetrie | FD, BRS | 8 | 100000 | 2 | 3 | 44 457 / 57 079 / 59 782 | 1 653 402 508 / 1 734 498 065 / 2 232 011 995 | 17 302 463 / 17 437 904 / 19 337 239 | 6 627 328 |
| telemetrie | FD, BRS | 8 | 100000 | 3 | 3 | 51 963 / 54 183 / 58 317 | 1 698 293 563 / 1 824 068 632 / 1 900 573 520 | 16 451 617 / 21 515 057 / 23 847 065 | 6 627 328 |
| telemetrie | classique | 8 | 100000 | 1 | 3 | 52 840 / 56 049 / 57 853 | 1 705 923 061 / 1 768 944 625 / 1 875 748 790 | 15 182 316 / 16 755 277 / 22 585 022 | 6 524 928 |
| telemetrie | classique | 8 | 100000 | 2 | 3 | 48 210 / 50 126 / 50 540 | 1 945 811 014 / 1 972 675 646 / 2 057 767 511 | 16 479 287 / 22 261 331 / 32 789 973 | 6 524 928 |
| telemetrie | classique | 8 | 100000 | 3 | 3 | 52 731 / 53 835 / 55 092 | 1 793 017 502 / 1 834 899 445 / 1 875 474 826 | 20 914 263 / 22 118 512 / 22 624 715 | 6 524 928 |

`taille_db_octets` est la même dans toutes les répétitions d'un point : une seule valeur est donnée.

### 3.2 Les neuf répétitions de chaque point

Trois lancements confondus. « Octets par trame (calcul) » = `taille_db_octets` ÷ `n`.

| Trame | Niveau | n | n rép. | Débit min | Débit médian | Débit max | Clôture max (ms) | Taille de la base (octets) | Octets par trame (calcul) | Ligne du minimum |
|---|---|---|---|---|---|---|---|---|---|---|
| Classique 8 o | strict | 100 000 | 9 | 38 366 | 53 328 | 61 931 | 27,8 | 6 524 928 | 65,25 | l34 |
| Classique 8 o | télémétrie | 100 000 | 9 | 48 210 | 52 840 | 57 853 | 32,8 | 6 524 928 | 65,25 | l145 |
| FD 8 o | strict | 100 000 | 9 | 43 630 | 55 807 | 58 515 | 28,7 | 6 627 328 | 66,27 | l180 |
| FD 8 o | télémétrie | 100 000 | 9 | 38 843 | 54 183 | 59 782 | 27,0 | 6 627 328 | 66,27 | l64 |
| FD 32 o | strict | 100 000 | 9 | 42 690 | 58 692 | 63 389 | 20,3 | 9 023 488 | 90,23 | l170 |
| FD 32 o | télémétrie | 100 000 | 9 | 48 020 | 57 855 | 61 647 | 27,7 | 9 023 488 | 90,23 | l53 |
| FD 64 o | strict | 10 000 | 9 | 38 813 | 49 981 | 57 751 | 25,3 | 1 236 992 | 123,70 | l10 |
| FD 64 o | strict | 100 000 | 9 | 45 317 | 56 349 | 60 499 | 26,0 | 12 382 208 | 123,82 | l168 |
| FD 64 o | strict | 1 000 000 | 3 | 53 112 | 55 551 | 57 098 | 23,0 | 124 305 408 | 124,31 | l38 |
| FD 64 o | télémétrie | 10 000 | 9 | 31 447 | 52 290 | 60 670 | 25,9 | 1 236 992 | 123,70 | l41 |
| FD 64 o | télémétrie | 100 000 | 9 | 43 750 | 56 923 | 60 714 | 27,1 | 12 382 208 | 123,82 | l201 |

Plus bas débit des 93 points : 31 447 (l41, télémétrie, FD 64 octets, 10 000 trames, lancement 1, répétition 0 : `emission_ns` de 295 870 824, contre 194 130 192 et 218 060 934 aux deux autres répétitions). Plus bas en strict : 38 366 (l34, classique 8 octets, 100 000 trames, lancement 1). Plus haut : 63 389 (strict, FD 32 octets, lancement 1).

Plus haute clôture (`cloture_ns`) des 93 points : 32 789 973 ns (l142, télémétrie, classique 8 octets, 100 000 trames, lancement 2). En strict : 28 730 281 ns (l180, FD 8 octets, lancement 3). Plus basse : 13 895 394 ns.

## 4. Lecture

- **Rien n'est perdu.** Aux 93 points, toutes les trames émises sont écrites, sans trou, session fermée, sans `-wal` ni `-shm` après la clôture. Le journal v2 écrit les trames FD de 8, 32 et 64 octets aux deux niveaux.
- **Octets par trame, classique 8 octets, v2 contre v1.** 65,25 octets par trame en v2 (6 524 928 ÷ 100 000), contre 58,37 en v1 au même nombre de trames (5 836 800 ÷ 100 000, M2 du 21/12) : **6,88 octets de plus par trame**. Ce sont les quatre colonnes ajoutées par le format v2 (`drapeaux`, `dlc_rtr`, `seq`, `session`). VAL-33 (58,96) est lue à 1 000 000 de trames : M7 n'a pas ce point en trame classique, la comparaison se fait donc à 100 000. La taille est identique dans les neuf répétitions et aux deux niveaux : elle ne dépend pas de la charge du poste.
- **Octets par trame, FD.** FD 8 octets : 66,27 (1,02 de plus que la trame classique de même charge utile). FD 32 octets : 90,23. FD 64 octets : 123,70 à 10 000 trames, 123,82 à 100 000, 124,31 à 1 000 000 (124 305 408 octets). De 8 à 32 octets utiles : 23,96 octets de plus pour 24 ; de 32 à 64 : 33,59 de plus pour 32. Le coût par octet utile n'est donc pas constant ; la cause (pages de débordement de SQLite, par exemple) n'est pas mesurée.
- **Octets par trame et nombre de trames.** Comme en v1 (VAL-33), la valeur croît avec `n` : FD 64 octets, 123,83 octets par trame ajoutée de 10 000 à 100 000, 124,36 de 100 000 à 1 000 000. Non stabilisée.
- **Débit, médianes.** De 49 981 à 58 692 trames écrites par seconde selon le point. À 100 000 trames, les médianes vont de 52 840 à 58 692 : le format v2 et les trames FD, même de 64 octets, n'abaissent pas l'ordre de grandeur du débit mesuré en v1 (M2 du 21/12, 100 000 trames et plus : plus bas constatés 52 437 et 52 776). Le témoin classique n'est pas plus rapide que les trames FD dans cette campagne (médianes de 53 328 et 52 840 contre 54 183 à 58 692).
- **Débit, minimums : sous les repères validés.** Les repères VAL-27 et VAL-28 sont les plus bas débits constatés en v1 : 39 318 (strict) et 44 386 (télémétrie). Ici, 8 points sur 93 sont dessous : 2 en strict (38 366, l34 ; 38 813, l10) et 6 en télémétrie (31 447, l41 ; 38 843, l64 ; 40 098, l59 ; 41 474, l45 ; 43 750, l201 ; 44 171, l51). Sept des huit sont dans le lancement 1, le huitième dans le lancement 3, aucun dans le lancement 2. Un point, 31 447, est sous le profil stress de 32 000 trames par seconde que VAL-29 dit suivi par le journal.
- **Cet écart ne se lit pas seul.** Trois causes possibles ne sont pas séparées : le format v2, les trames FD, la charge du poste. Trois indices pour la charge : les points bas sont groupés dans un lancement ; le plus bas débit en strict est celui du témoin classique, pas d'une trame FD ; et pour un même point, les trois lancements donnent des médianes très différentes (FD 8 octets en télémétrie : 40 098, 57 079 et 54 183). Ce ne sont pas des preuves. Une campagne au calme les séparerait : c'était la question QP-18. Répondue le 22/12/2026 (option C précisée) : aucune remesure au calme n'est prévue ; les repères restent ceux de la v1 et l'écart est documenté.
- **Clôture et plancher VAL-31.** Le plancher validé du délai d'arrêt est 26 355 663 ns (26,4 ms) : la pire clôture de M2 en v1. Ici, 6 clôtures sur 93 le dépassent : 32 789 973 (l142), 28 730 281 (l180), 27 815 955 (l186), 27 683 260 (l53), 27 051 176 (l47), 27 012 975 (l64). La pire vaut 124 % du plancher. Le démonstrateur garde 2 s (`DELAI_ARRET_CAPTURE`), soit environ 61 fois cette pire valeur : aucun code n'est contredit, mais le repère l'est, sous cette charge. Même réserve que pour le débit.

## 5. Limites de la méthode

- Celles du §7 du rapport du 21/12 valent ici : pas d'outil statistique, un seul abonné, un seul bus, un seul émetteur, pas de filtre, bus sans arbitrage ni débit binaire, `VmHWM` approché.
- **Machine chargée** (3,1 à 3,4), par des processus non relevés. Les débits et les durées de clôture ne sont pas ceux d'un poste au calme.
- Conditions peu relevées : M0 n'a pas été lancé ; la sortie brute ne donne ni le commit, ni la charge, ni l'heure, ni la commande, ni le processeur. Commit et charge viennent du coordinateur.
- Le débit compte l'ouverture et la clôture de la base : elles pèsent surtout à 10 000 trames (l41 : 22,1 ms de clôture sur 318,0 ms).
- La capacité d'abonnement change avec le niveau (1 024 en strict, 65 536 en télémétrie) : l'effet du niveau et celui de la capacité ne sont pas séparés.
- Pas de point classique à 1 000 000 de trames : l'octet par trame du témoin n'est connu qu'à 100 000. Pas de point à 0 octet utile : VAL-32 n'a pas d'équivalent v2. Pas de trame FD sans BRS, pas de trame distante, pas de longueurs 12, 16, 20, 24, 48.
- Le journal est mesuré seul, pas pendant qu'un bus émet à un débit de profil.
- 1 000 000 de trames : trois répétitions en tout (une par lancement), en strict seulement.

## 6. Constats repris

- **ADR-0008 §5 et §7** (QP-06 et QP-07 mesurés en v1 avec des trames classiques ; à remesurer en v2 avec des trames FD). Mesuré ici ; rien n'est validé.
- **D15-01 à D15-06** : constats de la relecture de D-15 (registre d'audit). Aucun ne touche M7 ; D15-01, D15-04 et D15-05 portent sur M8, qui n'a pas tourné.
- **D12B-09** (durée de la purge d'un gros fichier à la rotation) : outil livré (M8), campagne en attente du propriétaire. Aucune mesure ici.

## 7. Ce qui reste à mesurer

- M7 au calme, M0 lancé d'abord, charge et commit écrits dans la sortie brute : pour séparer l'effet de la charge de celui du format et des trames.
- Le témoin classique à 10 000 et à 1 000 000 de trames, et à 0 octet utile, pour comparer à VAL-27, VAL-28, VAL-32 et VAL-33 au même nombre de trames.
- M8 (purge à la rotation) : environ 113 Gio écrits ; décision du propriétaire.
- Tout ce que le §7 du rapport de réception du 22/12 liste reste à faire.

## 8. Matière pour les propositions

| Sujet | Mesure | Où c'est proposé |
|---|---|---|
| Octets par trame en v2 (classique 8 octets ; FD 8, 32 et 64 octets) | M7, `taille_db_octets` (§3.2) | `PROFILES_AND_VALUES.md` §7.1, VAL-57 à VAL-60 ; tables v2 du §7.2 |
| Débit d'écriture en v2, face à VAL-27, VAL-28 et VAL-29 | M7, `ecrites_par_s` (§3.2, §4) | aucune valeur proposée ; `PROFILES_AND_VALUES.md` §7.1 ; QP-18 répondue le 22/12/2026 : repères gardés, écart documenté |
| Clôture en v2, face au plancher VAL-31 | M7, `cloture_ns` (§3.2, §4) | aucune valeur proposée ; QP-18 répondue le 22/12/2026 : repères gardés, écart documenté |
