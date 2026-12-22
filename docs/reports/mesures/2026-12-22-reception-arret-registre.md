# Réception, arrêt sur signal et registre — campagne du 22/12/2026

- **Statut : Mesuré, non validé, campagne au calme.**
- Date : 22/12/2026. Commit `5ffdd30` (branche `docs/phase-a`, qui contient les fusions de D-11a, D-11b, D-12a, D-12b et D-12c). Trois mesures seulement : M1 en réception refaite après D-11a (QP-15), M6 (arrêt de l'enregistreur sur signal, outil de D-12c, QP-06) et M5b refait après D-11b (QP-10). Les autres mesures (M1 émission et capacité, M2, M3, M4, M5a) n'ont pas été relancées : pour elles, [`2026-12-21-d09a-campagne-calme.md`](2026-12-21-d09a-campagne-calme.md) reste le rapport en cours.
- Sortie brute : [`2026-12-22-reception-arret-registre-sortie-brute.txt`](2026-12-22-reception-arret-registre-sortie-brute.txt), copie mot pour mot de la sortie de la campagne. Les tableaux en sont tirés ; rien n'y est retouché. Les numéros de ligne cités (« l57 ») sont ceux de la sortie brute.
- **Ces chiffres ne valent que pour ce poste, ce commit et des bus en mémoire. Aucun n'est une cible, une valeur décidée ou une valeur par défaut (Q-43).** Les propositions qui en sont tirées sont dans `docs/PROFILES_AND_VALUES.md` (statut « Proposé », QP-16 et QP-17) ; ce rapport n'en fait aucune.
- **La machine était au calme, pas isolée** : charge de 2,98 au départ, 1,21 à la fin, pour 8 processeurs logiques (voir §1). C'est un peu plus que la campagne du 21/12 (environ 1,4).
- Ce rapport remplace, pour M1 en réception et pour M5b, les §4.1 et §4.8 des deux rapports du 21/12/2026.

## 1. Conditions

| Champ (`DEMONSTRATOR_AND_BENCHMARKS.md` §2) | Valeur relevée |
|---|---|
| Processeur et mémoire | Non relevés par la sortie brute. Même poste que les campagnes du 21/12 (AMD Ryzen 5 3500U, 8 processeurs logiques d'après ces rapports) ; `available_parallelism=8` (ligne `m0_environnement`, l3) |
| Système et noyau | Non relevés par la sortie brute (même poste : Linux 7.3.4-3-MANJARO x86_64 d'après les rapports du 21/12) |
| Version de Rust | Non relevée par la sortie brute |
| Commit et état de l'arbre | `5ffdd30` (l1) ; état de l'arbre non relevé |
| Profil de compilation | `debug_assertions=false` (l3) : l'outil refuse de tourner autrement ; la ligne de commande n'est pas dans la sortie brute |
| Backend virtuel et réglages | `ReseauVirtuel` neutre, liens en mémoire, aucun pilote, aucun port. `capacite_reseau=1024`, `capacite_emission=16` (l3). Depuis D-11a (`016b34c`), `NoeudVirtuel::recv` n'attend plus la minuterie quand l'échéance de la trame est passée |
| Configuration des bus | Celle de la campagne du 21/12 (§1 de son rapport) : un bus classique `mesure` par point, abonné d'identité 2, émetteur d'identité 1, trame `0x100`, 8 octets utiles. M6 : `delai_frein` de 10 s, comme M2 |
| Graine | 1 (`graine=1`, l3 ; réseaux neutres : elle ne tire rien) |
| Commande exacte | Non écrite dans la sortie brute, voir ci-dessous |

Commandes. La sortie brute ne les contient pas. Elle montre que chaque mesure a été lancée seule : chaque bloc finit par `1 passed … 12 filtered out` (le binaire `tests/mesures.rs` compte 13 essais). Ordre : M0, M1 en réception, M6 (passe 1), les mêmes (passe 2), puis M5b seul. Les commandes de `AGENTS.md` §5 donnent le gabarit ; la forme exacte utilisée ici (filtre par nom) n'a pas été relevée.

Durées (lignes `test result`) : M1 en réception 45,29 s dans les deux passes ; M6 34,74 s puis 34,98 s ; M5b 36,36 s. Toute la campagne : de 08:27:54 à 08:31:11, soit 3 min 17 s.

Compléments :

- Charge (moyennes sur 1, 5, 15 minutes) : au départ 2,98 / 2,67 / 3,66 (l1) ; avant la passe 2 : 1,51 / 2,26 / 3,42 (l67) ; avant M5b : 1,39 / 2,01 / 3,24 (l132) ; à la fin : 1,21 / 1,90 / 3,15 (l147). La passe 1 a donc tourné sur une machine plus chargée que la passe 2. La liste des processus n'a pas été relevée.
- Dossier d'essai : `cargo_target_tmpdir=/home/erepar/IA/FluxRust/.claude/worktrees/adr5/t-main/tmp` (l3), le même volume que le 21/12 (btrfs sur NVMe d'après ces rapports ; non relevé ici).
- Gouverneur, fréquence, mémoire : non relevés.
- `VmHWM` (crête du processus d'essai, lue de façon approchée) : M0 4 067 328 et 4 182 016 octets ; M1 en réception 24 514 560 et 17 588 224 ; M6 25 997 312 et 25 497 600 ; M5b 31 068 160.
- Code de sortie de M5b : 0 (l147).

## 2. Méthode

La méthode est celle de la campagne du 21/12 (§2 de son rapport) ; seuls les points suivants changent.

1. Le fichier `crates/app/tests/mesures.rs` porte une mesure de plus, M6 (`m6_enregistreur_arret_sur_signal`, D-12c).
2. M1 en réception : même essai que le 21/12, aucun changement de l'outil. Le code mesuré a changé (D-11a). Contrôle sur les 66 points (11 paliers, 2 passes, 3 répétitions) : `fin_abonnement=Ferme` et `drain=true` partout, `vues_bus_moins_livrees_et_perdues=0` partout, aucune erreur d'émission (`err_*` tous à 0).
3. M6. Un point : un bus, un abonné (strict de capacité 1 024, ou télémétrie de capacité 65 536), `enregistrer_bus` avec un signal d'arrêt et un délai d'arrêt de 10 s (`delai_arret_ns`, entrée de mesure). L'outil attend que la capture soit ouverte, émet `n` trames de 8 octets en boucle fermée, puis envoie le signal : aussitôt (cas « charge ») ou après 1 s de repos (cas « repos »). `arret_ns` va de l'envoi du signal au retour de la tâche de capture. Il ne compte pas l'ouverture de la base (D12C-01). `restees_en_file` = trames acceptées par le bus moins trames observées par l'enregistreur : ce sont les trames encore en file au signal, que l'enregistreur n'écrit pas (JRN-23). Un échauffement non compté précède chaque niveau. 48 points : 2 niveaux, 2 cas, `n` de 10 000 et 100 000, 2 passes, 3 répétitions.
4. M5b. Même essai que le 21/12 (fil de 2 Mio de pile, ordre inverse, `N` doublé depuis 1 000, limite de 30 s par appel). Le code mesuré a changé (D-11b, parcours itératif). L'essai n'est plus destructif : il finit sur `etat=limite_de_temps` et rend le code 0.

Lecture des tableaux : chaque cellule est « minimum / médiane / maximum » des trois répétitions ; deux lignes par point, une par passe. Durées en nanosecondes (`_ns`), débits par seconde (`_par_s`), tailles en octets.

## 3. Résultats

### 3.1 M1, réception (`m1_bus_reception_par_paliers`)

Les trames viennent d'un second nœud du réseau ; l'abonné est celui de la voie d'émission (télémétrie, capacité 1 024). Arrêt au palier de 1 024 000 offertes (onzième), dans les deux passes. Le 21/12, l'arrêt était au palier de 512 000.

| offert_par_s | passe | n rép. | obtenu_par_s | reseau_saturees | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | 3 | 998 / 998 / 999 | 0 / 0 / 0 | 999 / 999 / 1 000 | 0 / 0 / 0 | 28 180 / 66 900 / 71 080 | 73 801 / 75 010 / 75 910 | 83 631 / 85 681 / 90 371 | 91 501 / 95 121 / 251 522 |
| 1000 | 2 | 3 | 998 / 998 / 999 | 0 / 0 / 0 | 999 / 999 / 1 000 | 0 / 0 / 0 | 28 070 / 42 100 / 66 491 | 71 421 / 74 101 / 76 221 | 74 621 / 78 560 / 91 441 | 99 821 / 108 221 / 246 292 |
| 2000 | 1 | 3 | 1 996 / 1 997 / 1 997 | 0 / 0 / 0 | 1 998 / 1 998 / 1 998 | 0 / 0 / 0 | 23 541 / 39 130 / 68 590 | 69 351 / 78 521 / 115 371 | 75 290 / 89 311 / 1 083 699 | 96 291 / 102 321 / 2 854 084 |
| 2000 | 2 | 3 | 1 996 / 1 996 / 1 998 | 0 / 0 / 0 | 1 998 / 1 998 / 2 000 | 0 / 0 / 0 | 40 570 / 46 140 / 63 890 | 74 211 / 75 321 / 76 000 | 81 590 / 84 501 / 86 901 | 93 261 / 113 051 / 134 971 |
| 4000 | 1 | 3 | 3 995 / 3 995 / 3 997 | 0 / 0 / 0 | 4 000 / 4 000 / 4 000 | 0 / 0 / 0 | 46 931 / 66 630 / 67 890 | 76 630 / 77 671 / 79 170 | 85 910 / 87 041 / 87 370 | 117 351 / 140 391 / 563 274 |
| 4000 | 2 | 3 | 3 995 / 3 996 / 3 997 | 0 / 0 / 0 | 4 000 / 4 000 / 4 000 | 0 / 0 / 0 | 28 671 / 64 270 / 68 330 | 72 711 / 76 521 / 82 291 | 91 241 / 92 581 / 94 061 | 127 012 / 161 711 / 268 972 |
| 8000 | 1 | 3 | 7 990 / 7 990 / 7 992 | 0 / 0 / 0 | 8 000 / 8 000 / 8 000 | 0 / 0 / 0 | 30 591 / 32 800 / 73 201 | 86 171 / 87 390 / 88 121 | 93 700 / 93 861 / 94 191 | 126 611 / 260 873 / 1 047 159 |
| 8000 | 2 | 3 | 7 990 / 7 993 / 7 997 | 0 / 0 / 0 | 7 992 / 8 000 / 8 000 | 0 / 0 / 0 | 46 331 / 48 960 / 69 781 | 87 511 / 89 201 / 90 071 | 104 951 / 105 571 / 107 871 | 117 781 / 146 621 / 157 811 |
| 16000 | 1 | 3 | 15 983 / 15 984 / 15 994 | 0 / 0 / 0 | 15 984 / 16 000 / 16 000 | 0 / 0 / 0 | 43 280 / 44 321 / 81 481 | 99 651 / 112 161 / 112 981 | 119 181 / 119 381 / 119 771 | 133 511 / 243 802 / 890 477 |
| 16000 | 2 | 3 | 15 979 / 15 983 / 15 988 | 0 / 0 / 0 | 15 984 / 16 000 / 16 000 | 0 / 0 / 0 | 43 570 / 47 041 / 48 650 | 81 971 / 86 081 / 108 341 | 96 901 / 97 501 / 132 011 | 116 341 / 197 472 / 314 612 |
| 32000 | 1 | 3 | 31 956 / 31 967 / 31 975 | 0 / 0 / 0 | 31 968 / 32 000 / 32 000 | 0 / 0 / 0 | 69 291 / 69 721 / 71 220 | 122 661 / 123 571 / 132 281 | 129 201 / 129 541 / 165 962 | 153 472 / 184 081 / 197 932 |
| 32000 | 2 | 3 | 31 958 / 31 965 / 31 973 | 0 / 0 / 0 | 31 968 / 31 968 / 32 000 | 0 / 0 / 0 | 65 770 / 66 481 / 69 981 | 130 901 / 138 371 / 151 631 | 149 951 / 160 311 / 185 311 | 174 181 / 196 881 / 203 001 |
| 64000 | 1 | 3 | 63 899 / 63 944 / 63 952 | 0 / 0 / 0 | 63 936 / 64 000 / 64 000 | 0 / 0 / 0 | 117 591 / 126 321 / 127 731 | 228 682 / 239 372 / 244 862 | 255 842 / 259 243 / 268 862 | 293 693 / 309 372 / 327 233 |
| 64000 | 2 | 3 | 63 914 / 63 937 / 63 940 | 0 / 0 / 0 | 63 936 / 64 000 / 64 000 | 0 / 0 / 0 | 118 151 / 118 541 / 125 141 | 236 692 / 238 432 / 246 492 | 257 333 / 258 193 / 259 342 | 294 793 / 295 442 / 296 282 |
| 128000 | 1 | 3 | 127 807 / 127 818 / 127 852 | 0 / 0 / 0 | 127 872 / 127 872 / 127 872 | 0 / 0 / 0 | 215 981 / 223 352 / 227 012 | 375 823 / 394 504 / 394 944 | 419 684 / 431 334 / 440 454 | 483 174 / 496 594 / 530 935 |
| 128000 | 2 | 3 | 127 770 / 127 813 / 127 825 | 0 / 0 / 0 | 127 872 / 127 872 / 127 872 | 0 / 0 / 0 | 240 952 / 251 103 / 251 222 | 401 674 / 434 764 / 450 764 | 465 394 / 479 354 / 490 734 | 517 255 / 522 164 / 593 505 |
| 256000 | 1 | 3 | 255 715 / 255 783 / 255 816 | 0 / 0 / 0 | 255 744 / 256 000 / 256 000 | 0 / 0 / 0 | 324 133 / 357 823 / 389 093 | 619 725 / 724 626 / 729 246 | 686 736 / 817 667 / 837 047 | 837 507 / 943 898 / 1 162 079 |
| 256000 | 2 | 3 | 255 662 / 255 679 / 255 731 | 0 / 0 / 0 | 255 744 / 255 744 / 256 000 | 0 / 0 / 0 | 334 073 / 340 633 / 354 413 | 703 046 / 705 806 / 729 496 | 783 857 / 843 017 / 946 778 | 924 678 / 1 014 189 / 1 052 039 |
| 512000 | 1 | 3 | 492 082 / 494 427 / 495 399 | 16 459 / 17 394 / 19 782 | 492 218 / 494 606 / 495 541 | 0 / 0 / 0 | 1 477 963 / 1 516 363 / 1 556 823 | 2 216 789 / 2 237 299 / 2 241 089 | 2 464 811 / 2 470 671 / 2 517 662 | 2 781 424 / 2 805 243 / 5 287 785 |
| 512000 | 2 | 3 | 483 730 / 483 826 / 493 387 | 18 490 / 27 722 / 28 084 | 483 766 / 483 916 / 493 510 | 0 / 0 / 0 | 1 620 534 / 1 623 723 / 1 635 364 | 2 267 750 / 2 393 031 / 2 402 190 | 2 526 121 / 2 610 992 / 2 615 343 | 2 868 744 / 3 023 746 / 3 237 537 |
| 1024000 | 1 | 3 | 631 074 / 631 984 / 675 790 | 347 708 / 390 948 / 391 420 | 631 075 / 632 580 / 675 791 | 0 / 0 / 0 | 1 071 979 / 1 238 690 / 1 306 911 | 2 420 150 / 2 492 682 / 2 549 942 | 2 698 703 / 2 735 313 / 2 807 504 | 3 125 796 / 3 136 447 / 3 151 637 |
| 1024000 | 2 | 3 | 596 598 / 665 151 / 699 327 | 323 632 / 357 722 / 426 764 | 597 236 / 665 254 / 699 344 | 0 / 0 / 0 | 951 488 / 1 055 879 / 1 426 842 | 2 458 051 / 2 653 062 / 2 739 283 | 2 719 353 / 2 847 014 / 2 908 734 | 2 983 725 / 3 144 187 / 3 198 207 |

Les deux colonnes de perte ne disent pas la même chose. `perdues` est le compte de l'abonné : 0 partout. `reseau_saturees` est le compte des trames refusées par la file du nœud du réseau virtuel (capacité 1 024), avant le bus : 0 jusqu'à 256 000 offertes, puis de 16 459 à 28 084 à 512 000 et de 323 632 à 426 764 à 1 024 000. Ces trames n'arrivent jamais à l'abonné.

### 3.2 M6, arrêt de l'enregistreur sur signal (`m6_enregistreur_arret_sur_signal`)

Les 48 points finissent avec `etat_session=close`, `perdues=0`, `trous=0`, `emissions_refusees=0`, `observees_egal_commitees_plus_perdues=true`, `wal_present=false` et `shm_present=false`.

| niveau | cas | n | passe | n rép. | arret_ns | restees_en_file | observees | commitees | perdues | trous | taille_db_octets |
|---|---|---|---|---|---|---|---|---|---|---|---|
| strict | charge | 10000 | 1 | 3 | 15 037 867 / 15 744 263 / 17 284 766 | 0 / 0 / 1 | 9 999 / 10 000 / 10 000 | 9 999 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| strict | charge | 10000 | 2 | 3 | 17 651 709 / 18 324 495 / 18 687 178 | 0 / 0 / 7 | 9 993 / 10 000 / 10 000 | 9 993 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| strict | charge | 100000 | 1 | 3 | 14 998 088 / 15 282 470 / 15 393 500 | 0 / 0 / 65 | 99 935 / 100 000 / 100 000 | 99 935 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 832 704 / 5 836 800 / 5 836 800 |
| strict | charge | 100000 | 2 | 3 | 14 576 294 / 15 838 275 / 18 903 541 | 0 / 0 / 0 | 100 000 / 100 000 / 100 000 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 836 800 / 5 836 800 / 5 836 800 |
| strict | repos | 10000 | 1 | 3 | 18 103 883 / 19 665 117 / 19 997 449 | 0 / 0 / 0 | 10 000 / 10 000 / 10 000 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| strict | repos | 10000 | 2 | 3 | 19 308 883 / 19 776 268 / 21 936 165 | 0 / 0 / 0 | 10 000 / 10 000 / 10 000 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| strict | repos | 100000 | 1 | 3 | 18 194 554 / 20 343 892 / 20 792 006 | 0 / 0 / 0 | 100 000 / 100 000 / 100 000 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 836 800 / 5 836 800 / 5 836 800 |
| strict | repos | 100000 | 2 | 3 | 16 635 961 / 17 236 026 / 18 613 278 | 0 / 0 / 0 | 100 000 / 100 000 / 100 000 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 836 800 / 5 836 800 / 5 836 800 |
| telemetrie | charge | 10000 | 1 | 3 | 15 482 321 / 17 484 608 / 18 760 039 | 0 / 0 / 0 | 10 000 / 10 000 / 10 000 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| telemetrie | charge | 10000 | 2 | 3 | 16 243 578 / 17 235 406 / 18 956 120 | 0 / 0 / 1 | 9 999 / 10 000 / 10 000 | 9 999 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| telemetrie | charge | 100000 | 1 | 3 | 15 662 483 / 16 673 751 / 18 977 321 | 0 / 0 / 220 | 99 780 / 100 000 / 100 000 | 99 780 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 824 512 / 5 836 800 / 5 836 800 |
| telemetrie | charge | 100000 | 2 | 3 | 14 834 886 / 15 006 677 / 15 536 452 | 0 / 0 / 92 | 99 908 / 100 000 / 100 000 | 99 908 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 832 704 / 5 836 800 / 5 836 800 |
| telemetrie | repos | 10000 | 1 | 3 | 19 718 347 / 20 092 310 / 24 670 118 | 0 / 0 / 0 | 10 000 / 10 000 / 10 000 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| telemetrie | repos | 10000 | 2 | 3 | 20 083 130 / 20 411 994 / 20 651 225 | 0 / 0 / 0 | 10 000 / 10 000 / 10 000 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 | 577 536 / 577 536 / 577 536 |
| telemetrie | repos | 100000 | 1 | 3 | 15 773 733 / 20 944 458 / 22 193 598 | 0 / 0 / 0 | 100 000 / 100 000 / 100 000 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 836 800 / 5 836 800 / 5 836 800 |
| telemetrie | repos | 100000 | 2 | 3 | 14 932 026 / 14 965 606 / 15 531 921 | 0 / 0 / 0 | 100 000 / 100 000 / 100 000 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 | 5 836 800 / 5 836 800 / 5 836 800 |

Sur les six répétitions de chaque cas (deux passes confondues), en millisecondes :

| Niveau | Cas | n | arret min | arret max | restees_en_file max |
|---|---|---|---|---|---|
| strict | charge | 10 000 | 15,0 | 18,7 | 7 |
| strict | charge | 100 000 | 14,6 | 18,9 | 65 |
| strict | repos | 10 000 | 18,1 | 21,9 | 0 |
| strict | repos | 100 000 | 16,6 | 20,8 | 0 |
| télémétrie | charge | 10 000 | 15,5 | 19,0 | 1 |
| télémétrie | charge | 100 000 | 14,8 | 19,0 | 220 |
| télémétrie | repos | 10 000 | 19,7 | 24,7 | 0 |
| télémétrie | repos | 100 000 | 14,9 | 22,2 | 0 |

Plus haute durée des 48 points : 24 670 118 ns (l57, télémétrie, repos, 10 000 trames, passe 1). En strict : 21 936 165 ns (l110). Plus basse : 14 576 294 ns (l112).

### 3.3 M5b (`m5_registre_profondeur_limite`, lancé seul)

Fil de 2 Mio de pile, ordre inverse, `N` doublé depuis 1 000. Sortie brute de la commande, sans retouche (l133 à l147) :

```
MESURE;m5_profondeur;tentee=1000
MESURE;m5_profondeur;reussie=1000;duree_ns=14408412;resultat_ok=true
MESURE;m5_profondeur;tentee=2000
MESURE;m5_profondeur;reussie=2000;duree_ns=41834935;resultat_ok=true
MESURE;m5_profondeur;tentee=4000
MESURE;m5_profondeur;reussie=4000;duree_ns=184984178;resultat_ok=true
MESURE;m5_profondeur;tentee=8000
MESURE;m5_profondeur;reussie=8000;duree_ns=1062392586;resultat_ok=true
MESURE;m5_profondeur;tentee=16000
MESURE;m5_profondeur;reussie=16000;duree_ns=5023100990;resultat_ok=true
MESURE;m5_profondeur;tentee=32000
MESURE;m5_profondeur;tentee=32000;etat=limite_de_temps
MESURE;m5_registre_profondeur_limite;vmhwm_octets=31068160
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out; finished in 36.36s
# code M5b 0 ; fin 2026-12-22T08:31:11+01:00 ; charge 1.21 1.90 3.15
```

16 000 inscriptions en ordre inverse passent, en 5,02 s. À 32 000, l'appel dépasse la limite de 30 s de l'outil : l'essai s'arrête là, sans erreur, code 0. Une seule répétition par point.

## 4. Lecture

- **Réception, débit.** Le débit obtenu suit l'offert jusqu'à 256 000 trames par seconde : minimum de 255 662 sur six répétitions, soit 99,87 % de l'offert, sans trame saturée ni perdue. Ensuite il décroche. À 512 000 offertes il vaut de 483 730 à 495 399 (94,5 à 96,8 %), et le réseau virtuel refuse de 16 459 à 28 084 trames par seconde. À 1 024 000 il vaut de 596 598 à 699 327 (58 à 68 %). L'abonné, lui, ne compte aucune perte à aucun palier.
- **Réception, latence.** p50 de 23 à 73 µs de 1 000 à 8 000 offertes, avec deux valeurs selon la répétition (autour de 30 µs ou autour de 67 µs ; non expliqué). Elle monte ensuite avec le débit : p50 de 118 à 128 µs à 64 000, de 216 à 251 µs à 128 000, de 324 à 389 µs à 256 000. p99 de 75 à 132 µs jusqu'à 16 000, de 687 à 947 µs à 256 000. Une valeur isolée : p99 de 1 083 699 ns à 2 000 offertes (l10, passe 1, une répétition sur six ; les cinq autres vont de 75 290 à 89 311 ns). Au-delà du décrochage, p50 de 1,0 à 1,6 ms.
- **Réception, avant et après D-11a.** Le 21/12, la latence p50 valait 1,09 ms dès 1 000 offertes et le dernier palier atteint était 512 000 (obtenu : de 362 290 à 374 461). Ici p50 vaut de 28 à 71 µs à 1 000 offertes, le dernier palier atteint est 1 024 000 et l'obtenu à 512 000 est de 483 730 à 495 399. C'est cohérent avec la cause donnée par D09A-01 et corrigée par D-11a (l'attente de la minuterie d'une milliseconde). La charge du poste et le commit diffèrent aussi entre les deux campagnes.
- **Latence qui monte avec le débit.** L'outil émet par rafales d'un tic d'une milliseconde (`offert / 1000` trames par tic). À 256 000 offertes, une rafale compte 256 trames : la dernière attend que les 255 autres soient lues. Une part de la latence mesurée vient donc de la forme de l'offre, pas du bus seul. L'outil ne sépare pas les deux.
- **Arrêt sur signal.** Les 48 arrêts durent de 14,6 à 24,7 ms. Le niveau (strict ou télémétrie) et le nombre de trames (10 000 ou 100 000) ne changent pas l'ordre de grandeur. Le cas « repos » n'est pas plus court que le cas « charge » : il est du même ordre, plutôt un peu plus long (de 14,9 à 24,7 ms contre 14,6 à 19,0 ms).
- **Arrêt sur signal et plancher VAL-31.** Le plancher validé est de 26 355 663 ns (26,4 ms) : c'est la pire clôture de M2, une fin par `Ferme`. La pire durée d'arrêt sur signal mesurée ici, 24 670 118 ns, vaut 93,6 % de ce plancher ; les 48 points sont dessous. Le plancher n'est pas contredit. L'écart est mince : 1,7 ms. Le démonstrateur garde 2 s (`DELAI_ARRET_CAPTURE`), soit environ 80 fois la pire durée mesurée.
- **Arrêt sous charge : des trames restent en file.** Dans 6 des 24 répétitions du cas « charge », des trames acceptées par le bus n'ont pas été écrites : de 1 à 220 (l61 : 220, télémétrie, 100 000 trames). C'est le comportement prévu (JRN-23 : au signal, l'enregistreur n'écrit pas les trames encore en file) ; ces trames ne sont comptées ni comme perdues ni comme trou. Après 1 s de repos, aucune ne reste.
- **M5b.** L'essai ne s'arrête plus sur la pile : plus de `stack overflow`, plus de `SIGABRT`, code 0. Le 21/12, la pile de 2 Mio débordait entre 8 000 et 16 000 inscriptions. Il s'arrête maintenant sur le temps : `verifier` prend 14 ms pour 1 000 inscriptions, 42 ms pour 2 000, 185 ms pour 4 000, 1,06 s pour 8 000, 5,02 s pour 16 000, et plus de 30 s pour 32 000. D'un doublement à l'autre, la durée est multipliée par 2,9, 4,4, 5,7 puis 4,7 : c'est l'ordre d'un coût quadratique (×4 par doublement), cohérent avec le constat D11B-03 (quatre passes en O(n²) dans `verifier`, accepté avec justification). Une seule répétition : la loi n'est pas établie ici.
- **M5b, avant et après D-11b.** Les durées sont du même ordre que le 21/12 aux points communs (1 000 : 16,8 ms alors, 14,4 ms ici ; 8 000 : 846 ms alors, 1 062 ms ici). D-11b a retiré la limite de pile, pas le coût en temps.

## 5. Limites de la méthode

- Celles du §7 du rapport du 21/12 valent ici : pas d'outil statistique, trois répétitions par passe, un seul abonné, un seul bus, un seul émetteur, trames de 8 octets, pas de filtre, bus sans arbitrage ni débit binaire, `VmHWM` approché.
- Conditions peu relevées : la sortie brute ne donne ni le processeur, ni le noyau, ni la version de Rust, ni la commande. Elles sont reprises des rapports du 21/12, sur la foi du même poste.
- Charge inégale entre les passes (2,98 puis 1,51).
- **D09A-05** vaut toujours : en réception, `obtenu_par_s` compte des trames tirées pendant le drain, après la fenêtre d'émission (biais d'au plus 1 024 trames par seconde, la capacité de file du réseau).
- Latence de réception : elle inclut l'attente dans la rafale d'un tic (voir §4). Elle est comptée depuis l'envoi réel, donc sous-estimée au-delà du décrochage.
- M6 : la base est ouverte avant la première émission ; `arret_ns` ne dit rien d'un signal reçu pendant l'ouverture. Charge utile de 8 octets seulement. Le délai d'arrêt de 10 s n'a jamais été atteint : son effet n'est pas mesuré. Le signal est un `oneshot` de l'essai, pas un Ctrl+C du système.
- M6 : la capacité d'abonnement change avec le niveau (1 024 en strict, 65 536 en télémétrie), comme en M2 : l'effet du niveau et celui de la capacité ne sont pas séparés.
- M5b : une seule répétition par point ; chaîne de dépendance simple ; limite de 30 s par appel, entrée de mesure. Le point exact entre 16 000 et 32 000 où l'appel dépasse 30 s n'est pas mesuré.

## 6. Constats repris

- **D09A-10** (`NoeudVirtuel::recv` attendait la minuterie même à latence nulle). Corrigé par D-11a (fusion `016b34c`). Mesuré de nouveau ici : la latence de 1,09 ms au premier palier a disparu (§3.1). FIXED.
- **D09A-01** (M1 en réception mesurait la minuterie, pas le bus). La mesure est refaite ; elle est exploitable pour une proposition (`PROFILES_AND_VALUES.md`, VAL-05 à VAL-08).
- **D02-05** (parcours récursif du registre). Corrigé par D-11b (fusion `a29c9f2`). Mesuré de nouveau ici : plus de débordement de pile jusqu'à 16 000 inscriptions, arrêt sur la limite de temps à 32 000 (§3.3). FIXED.
- **D11B-03** (`verifier` quadratique). Mesuré ici en M5b (§3.3, §4). Accepté avec justification ; suivi possible : un index des inscriptions par identifiant.
- **QP-06** (une mesure de l'arrêt sur signal était à prévoir). Faite : §3.2.

## 7. Ce qui reste à mesurer

- Durée de la suppression d'un gros fichier du jour à la rotation (rétention, D12B-09) : aucune mesure.
- M5b : plusieurs répétitions ; le point où `verifier` dépasse 30 s.
- M6 : signal pendant l'ouverture de la base ; autres charges utiles ; délai d'arrêt court, pour voir ce qui se passe quand il est atteint.
- Réception : une offre sans rafale d'un tic, pour séparer la latence du bus de celle de l'offre ; le décrochage entre 256 000 et 512 000.
- Tout ce que le §9 du rapport du 21/12 liste reste à faire (familles 2, 3, 6, 7, 8, 9).
- Une campagne sur un poste isolé, conditions relevées (processeur, noyau, `rustc`, commande, processus).

## 8. Matière pour les propositions

| Sujet | Mesure | Où c'est proposé |
|---|---|---|
| Profils et latences de réception (Q-06, Q-07 ; VAL-05 à VAL-08) | M1 en réception (§3.1) | `PROFILES_AND_VALUES.md` §4 et §5, QP-16 |
| Délai d'arrêt de la capture sur signal (JRN-23, JRN-24 ; plancher VAL-31) | M6 (§3.2) | `PROFILES_AND_VALUES.md` §7.1, QP-17 |
| Parcours du registre (D02-05, D11B-03) | M5b (§3.3) | aucune valeur à proposer |
