# D-09a — campagne au calme

- **Statut : Mesuré, non validé, campagne au calme.**
- Date : 21/12/2026. Tâche D-09a, niveau d'audit 1. Commit `9b88efb` (branche `docs/phase-a`, qui contient la fusion de D-09a et celle de D-10). Le propriétaire a relancé la campagne de la première courbe ([`2026-12-21-d09a-premiere-courbe.md`](2026-12-21-d09a-premiere-courbe.md)) avec le même outil de mesure, complété depuis par `taille_wal_octets` (M2, M4) et la ligne M4 `base_close=true`.
- Sortie brute : [`2026-12-21-d09a-campagne-calme-sortie-brute.txt`](2026-12-21-d09a-campagne-calme-sortie-brute.txt), copie mot pour mot de la sortie de la campagne. Les tableaux en sont tirés ; rien n'y est retouché. Aucun ajout manuel.
- **Ces chiffres ne valent que pour ce poste, ce commit et des bus en mémoire. Aucun n'est une cible, une valeur proposée ou une valeur par défaut (Q-43).**
- **La machine était plus calme que lors de la première campagne, pas isolée** : charge de 1,69 avant et d'environ 1,4 pendant, pour 8 processeurs logiques (contre 8 à 12 la première fois, voir §1). Le bruit reste présent : les écarts d'une répétition à l'autre en portent la trace. Ce rapport remplace, pour les grandeurs qu'il couvre, les chiffres de la première campagne ; le §6 les compare.

## 1. Conditions

| Champ (`DEMONSTRATOR_AND_BENCHMARKS.md` §2) | Valeur relevée |
|---|---|
| Processeur et mémoire | AMD Ryzen 5 3500U with Radeon Vega Mobile Gfx, 8 processeurs logiques (`lscpu`, `CPU(s)` 8 ; 4 cœurs et 2 fils par cœur d'après le rapport de la première campagne, même poste) ; `CPU(s) scaling MHz` 39 % au départ. Mémoire : non relevée (la commande `free` de l'en-tête a échoué : « Des options d'unités multiples n'ont aucun sens ») |
| Système et noyau | Linux 7.3.4-3-MANJARO x86_64 (même poste que la première campagne ; la sortie brute ne relève pas le noyau) |
| Version de Rust | `rustc 1.100.1 (20ddd0171 2026-11-25)` ; la version de `cargo` n'est pas dans la sortie brute |
| Commit et état de l'arbre | `9b88efb` ; état de l'arbre non relevé par la sortie brute |
| Profil de compilation | `--release`, profil par défaut de cargo ; `debug_assertions=false` (ligne `m0_environnement`). Le binaire d'essai est déjà compilé (cargo : `Finished` en 0,03 s en passe 1, 0,05 s en passe 2) |
| Backend virtuel et réglages | Inchangés depuis la première campagne : `ReseauVirtuel` neutre (`ReglagesVirtuels::neutres(1024, false)`), liens en mémoire, aucun pilote, aucun port. La ligne `m0_environnement` donne `capacite_reseau=1024`, `capacite_emission=16` |
| Configuration des bus | Inchangée : un bus classique `mesure` par point, `capacite_emission` 16, `delai_frein` nul (10 s pour M2), `attente_reconnexion` 100 ms, `seuil_degrade` 3 ; abonné d'identité 2, émetteur d'identité 1 ; trame `0x100`, identifiant standard, 8 octets utiles sauf mention |
| Graine | 1 (`graine=1`, ligne `m0_environnement` ; réseaux neutres : elle ne tire rien) |
| Commande exacte | voir ci-dessous |

Commandes. La sortie brute montre : le binaire `tests/mesures.rs` en release, 9 essais lancés par passe (`9 passed … 3 filtered out`, deux passes), puis M5b seul avec les arguments `--ignored --nocapture --exact m5_registre_profondeur_limite`. La ligne de commande complète des deux premières passes n'y est pas écrite ; c'est celle de la première campagne :

```
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --test-threads=1 --skip m5_registre_profondeur_limite     # deux passes
cargo test -p fluxrust --release --locked --offline --test mesures -- --ignored --nocapture --exact m5_registre_profondeur_limite
```

Durées (cargo, et horloge des lignes `uptime`) : passe 1 : 176,20 s ; passe 2 : 170,82 s ; M5b : environ 5 s (fin par signal, code 101). La première campagne avait pris 359 s et 357 s par passe.

Compléments (6.1) :

- Système de fichiers du dossier d'essai (`cargo_target_tmpdir=/home/erepar/IA/FluxRust/.claude/worktrees/adr5/t-main/tmp`) : `/dev/nvme0n1p2`, `btrfs`, monté sur `/home` (239 G, 194 G libres) ; NVMe d'après le rapport de la première campagne (même volume).
- Gouverneur et fréquence : non relevés (seul `scaling MHz` 39 % figure en tête de la sortie brute).
- Fils du runtime des essais `multi_thread` : 8 (`available_parallelism=8`).
- Charge (`uptime`, moyennes sur 1, 5, 15 minutes) : avant 1,69 / 5,55 / 8,42 ; après la passe 1 : 1,53 / 3,64 / 7,16 ; après la passe 2 : 1,42 / 2,62 / 6,17 ; après M5b : 1,38 / 2,60 / 6,14. La moyenne sur 15 minutes du départ (8,42) garde la trace de la charge d'avant la campagne ; celle sur 1 minute, 1,4 à 1,7, est la charge pendant les passes. La liste des processus (`ps`) n'a pas été relevée : on ne sait pas quels processus portaient cette charge. Deux utilisateurs connectés. Aucun réglage du poste n'a été changé.
- `VmHWM` est la crête du processus d'essai entier, cumulée d'une mesure à la suivante et lue de façon approchée (elle peut baisser de quelques centaines de kilo-octets d'une lecture à l'autre ; exemple de la sortie brute, passe 1 : 32 735 232 après M2 puis 32 178 176 après M3). Crête de la passe 1 : 32 735 232 octets ; de la passe 2 : 28 381 184 octets.

## 2. Méthode

La méthode est celle de la première campagne ; seuls les points suivants changent.

1. Un seul fichier d'essais, `crates/app/tests/mesures.rs`, bibliothèque standard seule. Depuis la première campagne il imprime en plus `taille_wal_octets` (M2 et M4, avec `wal_present` et `shm_present`) et, en fin de M4, une ligne `base_close=true` qui donne la taille de la base après sa fermeture.
2. Chaque mesure est un essai `#[ignore]` qui refuse de tourner si `debug_assertions` est actif ; `--test-threads=1`, une mesure à la fois ; runtime `multi_thread` sans réglage.
3. Montage neuf par point (réseau, `Fabric`, bus, abonnement) : aucun état ne passe d'un point au suivant.
4. Latence (A6) : l'instant d'envoi (nanosecondes depuis un `Instant` de base du processus, 8 octets petit-boutistes) voyage dans la charge ; le lecteur calcule l'écart à la réception. Elle est comptée depuis l'envoi réel.
5. Centiles (A7) : rang le plus proche, `ceil(p × n / 100)`, sur l'échantillon complet trié ; p50, p95, p99, maximum, `n`. Aucun échantillonnage.
6. Débit offert (M1) : un `tokio::time::interval` d'une milliseconde, `offert / 1000` émissions par tic ; échéance d'une seconde par émission. Débit obtenu : émissions acceptées par seconde (émission), `recues` du bus par seconde (réception), émissions acceptées par seconde en boucle fermée (capacité).
7. Paliers (A8) : débit offert doublé depuis 1 000 trames par seconde ; arrêt au premier palier dont la médiane du débit obtenu passe sous 90 % de l'offert, ou après 16 paliers. Cette règle est celle de l'outil, pas un seuil du produit. Les deux passes peuvent donc s'arrêter à des paliers différents (c'est le cas en émission, §3).
8. Répétitions (A9) : 3 par point, présentées en minimum / médiane / maximum. Un échauffement non compté précède chaque série.
9. Fin d'un point M1 : l'émetteur s'arrête, `Fabric::arreter`, l'abonné lit jusqu'à la fin de son abonnement. Contrôle sur les 141 points de M1 (45 en émission, 60 en réception, 36 en capacité) : `fin_abonnement=Ferme` et `drain=true` partout, `vues_bus_moins_livrees_et_perdues=0` partout, aucune erreur d'émission (`err_*` tous à 0).
10. Enregistreur (A10, A11) : `journal::enregistrer_bus`, fin par l'arrêt de la `Fabric` (`Ferme`), base sous `CARGO_TARGET_TMPDIR`.

Entrées de mesure (ni cibles, ni seuils) : `PALIER_DEPART` 1 000 trames par seconde, `PALIERS_MAX` 16, `DUREE_PALIER` 1 s, `REPETITIONS` 3, `LIMITE_MESURE` 120 s ; capacité de file de nœud du réseau 1 024 ; abonné d'émission et de réception de capacité 1 024 ; échéance d'émission 1 s (30 s pour M2) ; échéance d'un appel de lien 1 s. `size_of::<CanFrame>()` = 76 octets (`taille_canframe_octets=76`).

Lecture des tableaux : chaque cellule est « minimum / médiane / maximum » des répétitions (une seule valeur quand il n'y en a qu'une) ; deux lignes par point, une par passe. Durées en nanosecondes (`_ns`), débits par seconde (`_par_s`), tailles en octets.

## 3. Courbe M1, émission (`m1_bus_emission_par_paliers`)

Un émetteur du bus (identité 1), un abonné de télémétrie de capacité 1 024 (identité 2), trame de 8 octets. **Les deux passes ne s'arrêtent pas au même palier** : la passe 1 va jusqu'à 128 000 trames par seconde offertes (huit paliers) ; la passe 2 s'arrête à 64 000 (sept paliers), dont la médiane obtenue (53 927) passe sous 90 % de l'offert alors que celle de la passe 1 (61 038) reste au-dessus.

| offert_par_s | passe | n rép. | obtenu_par_s | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | 3 | 998 / 999 / 999 | 1 000 / 1 000 / 1 000 | 0 / 0 / 0 | 30 260 / 30 871 / 31 500 | 33 870 / 70 850 / 73 071 | 42 630 / 73 061 / 74 841 | 58 420 / 87 431 / 91 091 |
| 1000 | 2 | 3 | 998 / 999 / 999 | 1 000 / 1 000 / 1 000 | 0 / 0 / 0 | 28 790 / 33 370 / 67 040 | 76 091 / 77 521 / 78 481 | 81 241 / 87 350 / 87 760 | 97 571 / 103 131 / 258 672 |
| 2000 | 1 | 3 | 1 997 / 1 998 / 1 999 | 1 998 / 2 000 / 2 000 | 0 / 0 / 0 | 21 920 / 23 240 / 26 730 | 27 400 / 54 141 / 69 231 | 32 900 / 70 250 / 72 890 | 72 621 / 90 661 / 121 941 |
| 2000 | 2 | 3 | 1 997 / 1 998 / 1 999 | 1 998 / 2 000 / 2 000 | 0 / 0 / 0 | 24 010 / 24 251 / 24 710 | 29 360 / 31 061 / 31 080 | 42 261 / 50 211 / 54 250 | 69 070 / 89 861 / 238 982 |
| 4000 | 1 | 3 | 3 995 / 3 996 / 3 997 | 3 996 / 4 000 / 4 000 | 0 / 0 / 0 | 21 241 / 21 390 / 21 540 | 26 211 / 26 870 / 27 250 | 30 430 / 30 800 / 55 240 | 38 470 / 53 651 / 73 810 |
| 4000 | 2 | 3 | 3 992 / 3 995 / 3 995 | 3 996 / 3 996 / 4 000 | 0 / 0 / 0 | 22 140 / 22 550 / 23 000 | 29 830 / 29 870 / 30 740 | 34 991 / 68 750 / 69 330 | 80 580 / 85 151 / 99 621 |
| 8000 | 1 | 3 | 7 985 / 7 989 / 7 991 | 7 992 / 7 992 / 8 000 | 0 / 0 / 0 | 20 030 / 20 300 / 21 890 | 25 690 / 28 380 / 30 010 | 32 520 / 32 780 / 36 400 | 73 071 / 97 091 / 278 292 |
| 8000 | 2 | 3 | 7 990 / 7 991 / 7 992 | 7 992 / 7 992 / 8 000 | 0 / 0 / 0 | 19 370 / 21 570 / 22 280 | 26 981 / 28 710 / 29 380 | 31 300 / 33 930 / 34 420 | 71 451 / 79 691 / 98 380 |
| 16000 | 1 | 3 | 15 977 / 15 979 / 15 986 | 15 980 / 15 984 / 16 000 | 0 / 0 / 0 | 18 700 / 19 170 / 19 810 | 23 230 / 23 690 / 24 120 | 28 010 / 29 410 / 30 421 | 47 930 / 66 161 / 531 734 |
| 16000 | 2 | 3 | 15 977 / 15 981 / 15 984 | 15 978 / 15 984 / 16 000 | 0 / 0 / 0 | 18 550 / 19 270 / 19 301 | 22 180 / 23 001 / 23 840 | 27 440 / 28 040 / 29 000 | 75 561 / 79 540 / 86 111 |
| 32000 | 1 | 3 | 31 941 / 31 962 / 31 964 | 31 942 / 31 963 / 31 968 | 0 / 0 / 0 | 18 840 / 18 940 / 19 450 | 22 120 / 22 411 / 24 140 | 27 920 / 28 090 / 29 490 | 57 751 / 81 391 / 165 002 |
| 32000 | 2 | 3 | 31 935 / 31 970 / 31 983 | 31 968 / 31 971 / 31 984 | 0 / 0 / 0 | 18 940 / 19 501 / 19 891 | 23 560 / 23 900 / 24 440 | 29 140 / 29 270 / 31 140 | 66 051 / 179 741 / 1 199 108 |
| 64000 | 1 | 3 | 59 031 / 61 038 / 63 584 | 59 032 / 61 039 / 63 585 | 0 / 0 / 0 | 10 010 / 10 350 / 10 650 | 19 100 / 20 590 / 21 141 | 20 050 / 23 080 / 23 230 | 61 680 / 65 700 / 68 381 |
| 64000 | 2 | 3 | 38 078 / 53 927 / 59 675 | 38 079 / 53 928 / 59 676 | 0 / 0 / 0 | 10 410 / 11 220 / 19 610 | 20 691 / 21 060 / 23 730 | 22 440 / 23 800 / 29 580 | 64 520 / 74 740 / 108 911 |
| 128000 | 1 | 3 | 38 528 / 39 874 / 65 494 | 38 529 / 39 875 / 65 495 | 0 / 0 / 0 | 9 951 / 19 341 / 20 480 | 18 520 / 24 060 / 24 910 | 20 940 / 29 100 / 29 190 | 46 831 / 69 731 / 123 981 |

## 4. Résultats

### 4.1 M1, réception (`m1_bus_reception_par_paliers`)

Les trames viennent d'un second nœud du réseau ; l'abonné est le même. Arrêt au palier de 512 000 offertes (dixième), dans les deux passes.

| offert_par_s | passe | n rép. | obtenu_par_s | reseau_saturees | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | 3 | 998 / 998 / 999 | 0 / 0 / 0 | 999 / 999 / 1 000 | 0 / 0 / 0 | 1 091 608 / 1 091 698 / 1 092 128 | 1 102 488 / 1 104 548 / 1 104 728 | 1 119 668 / 1 120 389 / 1 145 418 | 1 139 219 / 1 145 839 / 2 368 727 |
| 1000 | 2 | 3 | 998 / 999 / 999 | 0 / 0 / 0 | 999 / 1 000 / 1 000 | 0 / 0 / 0 | 1 090 708 / 1 091 408 / 1 091 858 | 1 105 838 / 1 115 608 / 1 119 048 | 1 126 958 / 1 145 349 / 1 147 089 | 1 147 018 / 1 190 049 / 1 749 162 |
| 2000 | 1 | 3 | 1 996 / 1 997 / 1 998 | 0 / 0 / 0 | 1 998 / 1 998 / 2 000 | 0 / 0 / 0 | 1 090 558 / 1 091 328 / 1 092 148 | 1 137 479 / 1 141 628 / 1 144 979 | 1 163 318 / 1 163 809 / 1 181 818 | 1 688 932 / 1 705 033 / 1 715 813 |
| 2000 | 2 | 3 | 1 997 / 1 998 / 1 998 | 0 / 0 / 0 | 1 998 / 2 000 / 2 000 | 0 / 0 / 0 | 1 087 358 / 1 088 448 / 1 088 748 | 1 104 668 / 1 104 768 / 1 107 498 | 1 123 388 / 1 124 519 / 1 136 938 | 1 152 988 / 1 169 119 / 1 202 719 |
| 4000 | 1 | 3 | 3 994 / 3 994 / 3 995 | 0 / 0 / 0 | 3 996 / 3 996 / 3 996 | 0 / 0 / 0 | 1 089 028 / 1 089 098 / 1 089 618 | 1 110 488 / 1 114 758 / 1 149 968 | 1 129 849 / 1 148 519 / 1 185 009 | 1 165 908 / 1 528 051 / 1 678 313 |
| 4000 | 2 | 3 | 3 993 / 3 994 / 3 995 | 0 / 0 / 0 | 3 996 / 3 996 / 4 000 | 0 / 0 / 0 | 1 087 568 / 1 088 888 / 1 089 098 | 1 107 918 / 1 108 318 / 1 111 538 | 1 119 918 / 1 120 838 / 1 145 649 | 1 187 098 / 1 205 509 / 1 629 732 |
| 8000 | 1 | 3 | 7 990 / 7 992 / 7 992 | 0 / 0 / 0 | 7 992 / 7 993 / 8 000 | 0 / 0 / 0 | 1 097 748 / 1 107 418 / 1 112 548 | 1 148 358 / 1 186 289 / 1 196 509 | 1 187 098 / 1 223 309 / 1 540 632 | 1 765 783 / 1 797 643 / 1 881 553 |
| 8000 | 2 | 3 | 7 984 / 7 991 / 7 993 | 0 / 0 / 0 | 7 992 / 7 992 / 8 000 | 0 / 0 / 0 | 1 103 649 / 1 103 698 / 1 130 338 | 1 152 019 / 1 154 378 / 1 207 029 | 1 169 478 / 1 205 849 / 1 645 732 | 1 674 642 / 1 814 563 / 1 832 344 |
| 16000 | 1 | 3 | 15 970 / 15 973 / 15 984 | 0 / 0 / 0 | 15 984 / 15 984 / 16 000 | 0 / 0 / 0 | 1 133 359 / 1 153 529 / 1 161 499 | 1 186 669 / 1 202 969 / 1 206 669 | 1 223 439 / 1 249 559 / 1 252 540 | 1 272 959 / 1 744 992 / 1 859 814 |
| 16000 | 2 | 3 | 15 977 / 15 982 / 15 985 | 0 / 0 / 0 | 15 984 / 15 984 / 16 000 | 0 / 0 / 0 | 1 084 168 / 1 110 368 / 1 143 168 | 1 160 598 / 1 185 849 / 1 219 869 | 1 187 129 / 1 240 780 / 1 271 919 | 1 593 022 / 1 713 933 / 1 717 273 |
| 32000 | 1 | 3 | 31 948 / 31 968 / 31 976 | 0 / 0 / 0 | 31 968 / 32 000 / 32 000 | 0 / 0 / 0 | 1 221 309 / 1 226 670 / 1 229 059 | 1 300 899 / 1 305 550 / 1 307 980 | 1 317 499 / 1 323 970 / 1 325 939 | 1 345 720 / 1 348 870 / 1 362 500 |
| 32000 | 2 | 3 | 31 945 / 31 952 / 31 984 | 0 / 0 / 0 | 31 968 / 31 968 / 31 985 | 0 / 0 / 0 | 1 164 728 / 1 231 769 / 1 247 389 | 1 280 899 / 1 315 340 / 1 323 629 | 1 310 480 / 1 334 970 / 1 337 170 | 1 353 800 / 1 368 850 / 1 411 940 |
| 64000 | 1 | 3 | 63 904 / 63 909 / 63 995 | 0 / 0 / 0 | 63 936 / 63 936 / 64 000 | 0 / 0 / 0 | 1 381 470 / 1 383 600 / 1 392 470 | 1 536 401 / 1 553 092 / 1 562 902 | 1 572 602 / 1 577 522 / 1 579 321 | 1 604 322 / 1 607 792 / 1 633 942 |
| 64000 | 2 | 3 | 63 909 / 63 945 / 63 958 | 0 / 0 / 0 | 63 936 / 64 000 / 64 000 | 0 / 0 / 0 | 1 376 040 / 1 376 080 / 1 376 260 | 1 537 511 / 1 540 232 / 1 542 531 | 1 567 471 / 1 567 901 / 1 593 902 | 1 591 372 / 1 595 511 / 1 639 561 |
| 128000 | 1 | 3 | 127 821 / 127 826 / 127 867 | 0 / 0 / 0 | 127 872 / 127 872 / 128 000 | 0 / 0 / 0 | 1 607 822 / 1 621 832 / 1 629 912 | 1 889 254 / 1 946 875 / 1 954 505 | 1 973 254 / 2 118 176 / 2 121 675 | 2 124 206 / 2 134 606 / 2 144 955 |
| 128000 | 2 | 3 | 127 829 / 127 912 / 127 980 | 0 / 0 / 0 | 127 872 / 127 913 / 127 981 | 0 / 0 / 0 | 1 606 601 / 1 621 092 / 1 653 462 | 1 867 534 / 1 868 663 / 1 885 003 | 1 966 564 / 1 972 335 / 1 974 054 | 2 014 635 / 2 121 465 / 2 133 845 |
| 256000 | 1 | 3 | 255 599 / 255 695 / 255 901 | 0 / 0 / 0 | 255 600 / 255 902 / 256 000 | 0 / 0 / 0 | 1 793 453 / 1 873 934 / 1 880 163 | 2 597 529 / 2 644 649 / 2 653 280 | 2 831 531 / 2 845 432 / 2 856 351 | 3 136 624 / 3 142 113 / 3 169 063 |
| 256000 | 2 | 3 | 255 640 / 255 912 / 255 986 | 0 / 0 / 0 | 255 641 / 256 000 / 256 000 | 0 / 0 / 0 | 1 861 254 / 1 886 544 / 1 890 124 | 2 625 039 / 2 647 639 / 2 677 100 | 2 799 850 / 2 893 602 / 2 898 901 | 3 088 663 / 3 131 143 / 3 237 643 |
| 512000 | 1 | 3 | 362 290 / 363 299 / 368 855 | 142 538 / 148 571 / 149 319 | 362 681 / 363 429 / 368 950 | 0 / 0 / 0 | 2 404 437 / 2 459 238 / 2 471 108 | 2 923 141 / 2 974 982 / 3 100 463 | 3 278 824 / 3 308 495 / 3 343 875 | 3 745 568 / 3 847 148 / 3 854 649 |
| 512000 | 2 | 3 | 362 579 / 367 672 / 374 461 | 137 092 / 143 436 / 149 221 | 362 580 / 368 052 / 374 462 | 0 / 0 / 0 | 2 365 858 / 2 420 568 / 2 468 888 | 2 959 392 / 3 011 162 / 3 033 223 | 3 287 014 / 3 300 374 / 3 346 914 | 3 681 467 / 3 852 869 / 4 203 921 |

### 4.2 M1, capacité de file de l'abonné (`m1_bus_capacite_de_file`)

Boucle fermée (une émission après l'autre, sans pause), 1 s par répétition. Le débit obtenu est celui de l'émetteur seul, abonné lisant en parallèle.

| capacite_abonne | passe | n rép. | obtenu_par_s | livrees | perdues | lat_p50_ns | lat_p95_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| 16 | 1 | 3 | 44 176 / 48 367 / 58 429 | 44 177 / 48 368 / 58 430 | 0 / 0 / 0 | 10 090 / 17 590 / 17 640 | 18 880 / 20 790 / 21 000 | 20 860 / 26 421 / 29 070 | 61 011 / 64 391 / 2 971 932 |
| 16 | 2 | 3 | 41 106 / 55 226 / 69 233 | 41 107 / 55 227 / 69 174 | 0 / 0 / 60 | 8 660 / 15 750 / 19 470 | 19 630 / 19 910 / 21 270 | 23 400 / 23 820 / 28 150 | 71 271 / 85 191 / 218 672 |
| 64 | 1 | 3 | 42 884 / 49 169 / 72 339 | 42 885 / 49 170 / 72 340 | 0 / 0 / 0 | 10 070 / 19 350 / 19 430 | 18 610 / 22 501 / 23 640 | 20 270 / 28 260 / 28 810 | 90 831 / 236 652 / 371 823 |
| 64 | 2 | 3 | 42 689 / 44 384 / 52 356 | 42 690 / 44 385 / 52 357 | 0 / 0 / 0 | 12 240 / 18 140 / 18 931 | 21 111 / 21 190 / 21 290 | 25 150 / 27 580 / 27 710 | 65 091 / 119 280 / 122 181 |
| 256 | 1 | 3 | 43 032 / 52 359 / 72 563 | 43 033 / 52 360 / 72 564 | 0 / 0 / 0 | 9 140 / 10 470 / 17 660 | 18 280 / 19 300 / 21 110 | 20 920 / 21 420 / 26 770 | 56 431 / 67 040 / 70 801 |
| 256 | 2 | 3 | 55 976 / 65 925 / 68 395 | 55 977 / 65 926 / 68 396 | 0 / 0 / 0 | 9 910 / 10 180 / 10 970 | 18 810 / 19 670 / 19 970 | 21 100 / 22 960 / 23 480 | 74 680 / 117 891 / 647 204 |
| 1024 | 1 | 3 | 41 474 / 53 397 / 62 257 | 41 475 / 53 398 / 62 258 | 0 / 0 / 0 | 10 150 / 11 360 / 19 031 | 18 800 / 21 720 / 23 130 | 20 260 / 24 101 / 28 351 | 51 751 / 71 391 / 101 131 |
| 1024 | 2 | 3 | 45 490 / 57 406 / 61 584 | 45 491 / 57 407 / 61 585 | 0 / 0 / 0 | 9 940 / 10 910 / 18 470 | 21 060 / 21 480 / 22 450 | 23 730 / 23 830 / 28 500 | 67 800 / 77 130 / 82 671 |
| 4096 | 1 | 3 | 43 686 / 64 589 / 65 925 | 43 687 / 64 591 / 65 926 | 0 / 0 / 0 | 10 210 / 10 210 / 17 540 | 19 590 / 19 710 / 20 930 | 21 410 / 23 150 / 27 000 | 50 331 / 62 140 / 77 710 |
| 4096 | 2 | 3 | 57 859 / 60 111 / 65 251 | 57 860 / 60 112 / 65 252 | 0 / 0 / 0 | 9 850 / 10 010 / 11 890 | 18 810 / 19 850 / 19 960 | 21 580 / 21 720 / 24 261 | 52 651 / 65 981 / 80 510 |
| 65536 | 1 | 3 | 42 571 / 45 536 / 59 360 | 42 572 / 45 537 / 59 361 | 0 / 0 / 0 | 11 350 / 17 790 / 18 800 | 20 490 / 21 341 / 23 110 | 24 220 / 26 780 / 27 970 | 79 601 / 84 330 / 86 701 |
| 65536 | 2 | 3 | 56 501 / 60 641 / 65 352 | 56 502 / 60 642 / 65 354 | 0 / 0 / 0 | 10 250 / 10 760 / 11 540 | 19 950 / 20 220 / 20 880 | 22 140 / 22 650 / 24 551 | 54 851 / 76 510 / 344 003 |

### 4.3 M2, enregistreur (`m2_enregistreur_debit_et_taille`)

Bus à `delai_frein` de 10 s, capture par `enregistrer_bus` (strict : abonnement de capacité 1 024 ; télémétrie : 65 536), émission en boucle fermée. `ecrites_par_s` = `commitees / (t2 − t0)`. Les 38 points ont `observees = commitees + perdues`, session `close`, aucune émission refusée, et, après la clôture, `wal_present=false`, `taille_wal_octets=0`, `shm_present=false` (aucun `-wal` ni `-shm`). Aucun point n'a de trou ni de perte (`perdues` et `trous` à 0 partout). Le débit dépend du disque, du système de fichiers et de `synchronous = FULL` ; la durée de clôture est celle d'une fin par `Ferme`, pas celle d'un arrêt sur signal (JRN-24).

| niveau | n | octets_utiles | passe | n rép. | ecrites_par_s | emission_ns | cloture_ns | taille_db_octets | octets_par_trame | commitees | perdues | trous |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| strict | 10000 | 8 | 1 | 3 | 39 318 / 39 481 / 45 618 | 202 327 141 / 234 221 006 / 236 174 490 | 16 880 055 / 17 109 656 / 20 109 488 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 10000 | 8 | 2 | 3 | 41 269 / 47 289 / 51 690 | 176 687 751 / 196 017 492 / 225 553 968 | 15 445 613 / 16 755 982 / 16 771 453 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 8 | 1 | 3 | 56 228 / 60 482 / 64 393 | 1 537 196 585 / 1 639 398 498 / 1 764 685 753 | 13 757 182 / 13 960 682 / 15 749 117 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 8 | 2 | 3 | 56 548 / 59 926 / 60 767 | 1 627 041 424 / 1 651 066 582 / 1 755 290 042 | 13 114 846 / 17 652 819 / 18 566 575 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 0 | 1 | 3 | 52 437 / 52 799 / 58 193 | 1 700 992 390 / 1 877 633 478 / 1 884 106 708 | 16 338 351 / 17 416 269 / 22 937 549 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 100000 | 0 | 2 | 3 | 59 033 / 60 988 / 63 744 | 1 550 189 651 / 1 625 323 080 / 1 677 610 433 | 14 339 175 / 16 334 629 / 18 581 086 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| strict | 1000000 | 8 | 1 | 1 | 58 810 | 16 986 487 995 | 17 379 228 | 58 961 920 | 58 | 1 000 000 | 0 | 0 |
| strict | 1000000 | 8 | 2 | 1 | 60 376 | 16 545 775 433 | 17 047 624 | 58 961 920 | 58 | 1 000 000 | 0 | 0 |
| telemetrie | 10000 | 8 | 1 | 3 | 44 386 / 44 911 / 48 816 | 187 167 207 / 202 833 292 / 203 001 383 | 17 683 270 / 19 827 796 / 22 293 054 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 10000 | 8 | 2 | 3 | 52 546 / 57 764 / 62 495 | 141 175 830 / 154 164 744 / 172 140 546 | 18 167 423 / 18 836 877 / 18 953 209 | 577 536 / 577 536 / 577 536 | 57 / 57 / 57 | 10 000 / 10 000 / 10 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 8 | 1 | 3 | 56 739 / 59 677 / 64 629 | 1 527 758 028 / 1 655 985 110 / 1 744 583 025 | 17 862 361 / 19 524 594 / 19 701 045 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 8 | 2 | 3 | 58 183 / 60 373 / 60 817 | 1 627 430 246 / 1 635 312 282 / 1 700 427 657 | 16 838 263 / 18 267 053 / 21 049 944 | 5 836 800 / 5 836 800 / 5 836 800 | 58 / 58 / 58 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 0 | 1 | 3 | 57 827 / 65 940 / 66 378 | 1 480 157 575 / 1 494 356 748 / 1 713 381 151 | 15 898 627 / 22 172 443 / 26 355 663 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |
| telemetrie | 100000 | 0 | 2 | 3 | 52 776 / 54 187 / 58 019 | 1 709 035 588 / 1 828 247 436 / 1 878 473 493 | 14 515 466 / 16 314 669 / 17 211 076 | 5 033 984 / 5 033 984 / 5 033 984 | 50 / 50 / 50 | 100 000 / 100 000 / 100 000 | 0 / 0 / 0 | 0 / 0 / 0 |

### 4.4 M3, lien en mémoire (`m3_lien_memoire`)

Aller simple (100 000 messages, latence par message) :

| forme | taille_octets | capacite | passe | n rép. | messages_par_s | octets_par_s | lat_p50_ns | lat_p99_ns | lat_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| aller_simple | 8 | 1 | 1 | 3 | 345 294 / 369 596 / 450 060 | 2 762 355 / 2 956 768 / 3 600 480 | 2 990 / 3 070 / 3 260 | 7 860 / 8 580 / 9 440 | 35 471 / 38 200 / 58 171 |
| aller_simple | 8 | 1 | 2 | 3 | 400 579 / 608 255 / 649 888 | 3 204 636 / 4 866 040 / 5 199 111 | 1 520 / 1 530 / 2 930 | 6 040 / 7 290 / 9 320 | 39 831 / 40 181 / 49 500 |
| aller_simple | 8 | 16 | 1 | 3 | 1 097 204 / 1 110 457 / 1 161 142 | 8 777 636 / 8 883 658 / 9 289 136 | 7 110 / 7 120 / 7 130 | 16 590 / 16 670 / 16 930 | 35 420 / 59 501 / 75 641 |
| aller_simple | 8 | 16 | 2 | 3 | 1 105 662 / 1 171 237 / 1 226 435 | 8 845 298 / 9 369 903 / 9 811 481 | 6 050 / 7 180 / 7 240 | 16 820 / 17 930 / 18 360 | 32 130 / 35 930 / 48 340 |
| aller_simple | 64 | 1 | 1 | 3 | 364 484 / 439 204 / 539 402 | 23 327 004 / 28 109 061 / 34 521 773 | 1 430 / 2 970 / 3 050 | 8 920 / 8 920 / 8 930 | 35 520 / 35 870 / 56 781 |
| aller_simple | 64 | 1 | 2 | 3 | 314 533 / 388 728 / 411 850 | 20 130 131 / 24 878 614 / 26 358 448 | 2 880 / 2 940 / 3 080 | 8 060 / 8 550 / 9 140 | 53 061 / 57 730 / 60 401 |
| aller_simple | 64 | 16 | 1 | 3 | 1 537 287 / 2 511 783 / 2 541 587 | 98 386 387 / 160 754 125 / 162 661 595 | 3 020 / 3 700 / 4 470 | 7 140 / 7 800 / 19 130 | 13 610 / 17 480 / 102 280 |
| aller_simple | 64 | 16 | 2 | 3 | 1 090 744 / 1 149 886 / 1 323 067 | 69 807 617 / 73 592 710 / 84 676 334 | 6 170 / 7 200 / 7 230 | 16 380 / 16 800 / 17 570 | 32 670 / 53 750 / 56 880 |
| aller_simple | 448 | 1 | 1 | 3 | 504 759 / 585 479 / 587 012 | 226 132 089 / 262 295 011 / 262 981 801 | 1 620 / 1 640 / 1 790 | 6 180 / 8 620 / 9 280 | 35 570 / 64 901 / 66 041 |
| aller_simple | 448 | 1 | 2 | 3 | 421 459 / 499 255 / 639 921 | 188 813 754 / 223 666 311 / 286 684 882 | 1 470 / 1 570 / 2 890 | 5 940 / 8 680 / 9 860 | 23 061 / 25 890 / 28 190 |
| aller_simple | 448 | 16 | 1 | 3 | 1 033 934 / 1 510 470 / 1 590 217 | 463 202 486 / 676 690 578 / 712 417 628 | 3 950 / 4 310 / 8 030 | 18 180 / 18 260 / 20 250 | 37 870 / 38 281 / 71 520 |
| aller_simple | 448 | 16 | 2 | 3 | 887 030 / 1 073 859 / 1 187 754 | 397 389 710 / 481 088 967 / 532 114 196 | 7 910 / 8 170 / 9 821 | 19 050 / 20 840 / 22 680 | 42 581 / 46 261 / 52 151 |

Aller-retour (10 000 échanges, durée de chaque échange) :

| forme | taille_octets | capacite | passe | n rép. | echanges_par_s | echange_p50_ns | echange_p95_ns | echange_p99_ns | echange_max_ns |
|---|---|---|---|---|---|---|---|---|---|
| aller_retour | 8 | 1 | 1 | 3 | 44 614 / 45 339 / 47 378 | 20 831 / 21 420 / 21 480 | 21 320 / 24 280 / 27 240 | 28 710 / 30 671 / 31 671 | 45 810 / 53 500 / 74 200 |
| aller_retour | 8 | 1 | 2 | 3 | 45 578 / 79 620 / 83 208 | 11 280 / 11 380 / 23 510 | 17 990 / 18 860 / 28 320 | 18 800 / 20 270 / 34 070 | 31 750 / 43 810 / 55 300 |
| aller_retour | 8 | 16 | 1 | 3 | 77 087 / 77 606 / 86 762 | 11 390 / 11 670 / 11 800 | 16 180 / 18 070 / 18 410 | 18 530 / 19 150 / 19 160 | 32 450 / 34 170 / 35 090 |
| aller_retour | 8 | 16 | 2 | 3 | 72 133 / 82 355 / 84 404 | 12 070 / 12 150 / 14 691 | 12 700 / 12 710 / 15 810 | 14 970 / 15 540 / 18 440 | 32 151 / 32 881 / 42 610 |
| aller_retour | 64 | 1 | 1 | 3 | 36 587 / 36 888 / 52 986 | 15 970 / 27 190 / 27 520 | 31 230 / 32 121 / 32 291 | 32 810 / 42 480 / 42 600 | 75 581 / 83 201 / 93 111 |
| aller_retour | 64 | 1 | 2 | 3 | 79 547 / 89 368 / 89 930 | 11 080 / 11 160 / 11 220 | 12 200 / 12 250 / 16 430 | 14 280 / 14 301 / 19 090 | 23 580 / 29 380 / 54 490 |
| aller_retour | 64 | 16 | 1 | 3 | 65 738 / 71 037 / 84 028 | 11 650 / 12 270 / 15 970 | 14 110 / 17 160 / 19 181 | 15 190 / 20 250 / 22 620 | 31 890 / 34 081 / 49 260 |
| aller_retour | 64 | 16 | 2 | 3 | 78 242 / 88 363 / 88 457 | 11 130 / 11 140 / 12 050 | 11 850 / 11 870 / 16 110 | 14 610 / 14 760 / 18 500 | 25 290 / 37 080 / 48 310 |
| aller_retour | 448 | 1 | 1 | 3 | 46 639 / 51 716 / 78 875 | 11 190 / 21 530 / 23 140 | 18 970 / 25 920 / 26 110 | 19 960 / 30 890 / 32 271 | 40 370 / 45 760 / 81 041 |
| aller_retour | 448 | 1 | 2 | 3 | 88 050 / 88 937 / 89 058 | 10 970 / 11 110 / 11 130 | 12 330 / 12 340 / 17 240 | 14 080 / 14 471 / 18 950 | 30 661 / 49 400 / 264 782 |
| aller_retour | 448 | 16 | 1 | 3 | 42 344 / 73 110 / 83 846 | 10 750 / 11 840 / 23 380 | 12 360 / 23 720 / 26 620 | 15 380 / 25 090 / 34 200 | 43 011 / 51 731 / 58 241 |
| aller_retour | 448 | 16 | 2 | 3 | 42 725 / 43 941 / 80 626 | 10 490 / 22 960 / 23 590 | 18 910 / 26 630 / 27 980 | 19 931 / 33 120 / 34 850 | 40 450 / 64 590 / 72 001 |

### 4.5 M3, chaîne Pico (`m3_chaine_pico`)

Demandeur de mesure, deux liaisons sur un bus, répondeur, sous `pico_requete::MANIFESTE` ; 1 000 échanges par requête (200 pour l'écho de 447 octets). Trames émises sur le bus par échange : 2 (écho de 0 et de 6 octets), 3 (`Compter`, d'après 3 000 trames pour 1 000 échanges), 128 (écho de 447 octets : 64 par sens). Aucun échec d'échange, aucune réponse fausse (24 lignes `m3_chaine_pico`), chaque module lancé une seule fois, aucun refus de budget ni de droit, aucun accès indisponible (96 lignes `m3_chaine_pico_module` de la sortie brute).

| requete | passe | n rép. | echanges_reussis | echanges_par_s | echange_p50_ns | echange_p95_ns | echange_p99_ns | echange_max_ns | bus_emises |
|---|---|---|---|---|---|---|---|---|---|
| echo_0 | 1 | 3 | 1 000 / 1 000 / 1 000 | 26 018 / 26 574 / 28 216 | 33 340 / 39 200 / 39 311 | 44 350 / 44 550 / 44 731 | 55 440 / 55 830 / 56 210 | 67 060 / 88 610 / 99 300 | 2 000 / 2 000 / 2 000 |
| echo_0 | 2 | 3 | 1 000 / 1 000 / 1 000 | 29 283 / 32 343 / 46 365 | 24 710 / 29 590 / 35 720 | 30 340 / 39 590 / 40 090 | 38 230 / 46 481 / 49 910 | 50 801 / 63 771 / 64 551 | 2 000 / 2 000 / 2 000 |
| echo_6 | 1 | 3 | 1 000 / 1 000 / 1 000 | 25 466 / 25 813 / 32 637 | 29 560 / 39 481 / 39 580 | 35 070 / 44 670 / 45 240 | 46 430 / 56 600 / 57 311 | 58 831 / 59 931 / 60 531 | 2 000 / 2 000 / 2 000 |
| echo_6 | 2 | 3 | 1 000 / 1 000 / 1 000 | 29 645 / 35 605 / 36 547 | 26 270 / 27 640 / 31 220 | 31 550 / 33 780 / 42 080 | 40 341 / 43 290 / 56 380 | 49 860 / 68 941 / 90 850 | 2 000 / 2 000 / 2 000 |
| echo_447 | 1 | 3 | 200 / 200 / 200 | 945 / 956 / 1 080 | 852 466 / 1 102 568 / 1 161 009 | 1 174 709 / 1 209 519 / 1 235 239 | 1 197 219 / 1 230 269 / 1 380 140 | 1 241 209 / 1 261 759 / 1 403 630 | 25 600 / 25 600 / 25 600 |
| echo_447 | 2 | 3 | 200 / 200 / 200 | 861 / 1 020 / 1 080 | 850 376 / 1 196 459 / 1 199 828 | 1 252 509 / 1 289 279 / 1 333 270 | 1 313 230 / 1 348 860 / 1 360 080 | 1 331 340 / 1 369 619 / 1 444 551 | 25 600 / 25 600 / 25 600 |
| compter | 1 | 3 | 1 000 / 1 000 / 1 000 | 21 976 / 24 511 / 26 548 | 39 081 / 40 140 / 45 050 | 52 031 / 52 360 / 56 621 | 60 321 / 63 421 / 65 880 | 70 481 / 77 171 / 86 170 | 3 000 / 3 000 / 3 000 |
| compter | 2 | 3 | 1 000 / 1 000 / 1 000 | 25 576 / 27 031 / 28 570 | 33 350 / 34 570 / 36 450 | 53 571 / 53 871 / 54 921 | 57 860 / 58 160 / 59 431 | 69 000 / 72 070 / 74 270 | 3 000 / 3 000 / 3 000 |

### 4.6 M4, sessions du journal (`m4_derniere_session_selon_le_nombre_de_sessions`)

Une session = `ouvrir_session` puis `clore_session` (deux validations). Durées de `derniere_session` et de `sessions` : médiane et maximum sur 100 appels. **Le palier de 10 000 sessions est atteint dans les deux passes** (la création cumulée dure 31,0 s en passe 1 et 30,7 s en passe 2, sous la limite de 120 s) ; la première campagne s'était arrêtée à 4 059 et 4 181 sessions. `taille_db_octets` est la taille du seul fichier `.db`, lue base ouverte ; `taille_wal_octets` est celle du `-wal` au même moment (`wal_present=true` et `shm_present=true` à tous les points). La somme des deux est l'espace occupé base ouverte ; le tableau suivant donne la taille après fermeture.

| sessions | passe | n rép. | creation_cumulee_ns | derniere_session_p50_ns | derniere_session_max_ns | sessions_p50_ns | sessions_max_ns | taille_db_octets | taille_wal_octets |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 2 869 781 | 12 821 | 68 890 | 12 780 | 22 490 | 4 096 | 28 872 |
| 1 | 2 | 1 | 4 251 591 | 13 760 | 79 951 | 13 710 | 19 910 | 4 096 | 28 872 |
| 10 | 1 | 1 | 26 878 827 | 18 660 | 49 940 | 18 570 | 25 370 | 4 096 | 103 032 |
| 10 | 2 | 1 | 34 422 801 | 17 350 | 48 450 | 17 280 | 29 290 | 4 096 | 103 032 |
| 100 | 1 | 1 | 308 354 176 | 81 230 | 109 361 | 79 420 | 90 731 | 4 096 | 844 632 |
| 100 | 2 | 1 | 335 828 879 | 80 810 | 117 201 | 79 071 | 104 971 | 4 096 | 844 632 |
| 1000 | 1 | 1 | 3 038 037 987 | 671 415 | 891 487 | 653 595 | 757 365 | 61 440 | 4 120 032 |
| 1000 | 2 | 1 | 3 168 658 135 | 667 784 | 730 196 | 650 014 | 684 764 | 61 440 | 4 120 032 |
| 10000 | 1 | 1 | 31 021 902 484 | 6 628 158 | 7 539 445 | 6 436 997 | 7 044 102 | 401 408 | 4 120 032 |
| 10000 | 2 | 1 | 30 703 654 336 | 6 549 667 | 7 346 024 | 6 361 836 | 6 585 628 | 401 408 | 4 120 032 |

Taille après fermeture de la base à 10 000 sessions (lignes `base_close=true`, `wal_present=false`, `shm_present=false`) :

| sessions | passe | n rép. | taille_db_octets | taille_wal_octets |
|---|---|---|---|---|
| 10000 | 1 | 1 | 405 504 | 0 |
| 10000 | 2 | 1 | 405 504 | 0 |

Base ouverte, à 10 000 sessions, le `.db` fait 401 408 octets et le `-wal` 4 120 032 octets, soit 4 521 440 octets au total ; après fermeture, le `.db` fait 405 504 octets (4 096 de plus) et le `-wal` n'existe plus. Le `-wal` vaut 4 120 032 octets à 1 000 comme à 10 000 sessions : sa taille ne grandit pas entre ces deux points ; la raison n'est pas examinée ici.

### 4.7 M5, registre (`m5_registre_duree_selon_la_profondeur`)

`verifier` sur une chaîne de `N` modules (chacun dépend du précédent) ; ordre « chaine » = inscrits du premier au dernier, « inverse » = du dernier au premier ; médiane et maximum sur 5 appels ; le résultat est `ok` partout.

| modules | ordre | passe | n rép. | verifier_p50_ns | verifier_max_ns |
|---|---|---|---|---|---|
| 10 | chaine | 1 | 1 | 9 360 | 25 510 |
| 10 | chaine | 2 | 1 | 9 750 | 26 150 |
| 10 | inverse | 1 | 1 | 9 650 | 10 880 |
| 10 | inverse | 2 | 1 | 9 960 | 11 521 |
| 100 | chaine | 1 | 1 | 368 983 | 393 063 |
| 100 | chaine | 2 | 1 | 362 663 | 378 503 |
| 100 | inverse | 1 | 1 | 338 852 | 350 733 |
| 100 | inverse | 2 | 1 | 338 723 | 353 703 |
| 1000 | chaine | 1 | 1 | 12 199 810 | 20 692 052 |
| 1000 | chaine | 2 | 1 | 12 319 300 | 20 607 650 |
| 1000 | inverse | 1 | 1 | 12 622 012 | 12 949 615 |
| 1000 | inverse | 2 | 1 | 13 507 809 | 13 802 690 |

### 4.8 M5b (`m5_registre_profondeur_limite`, destructif, lancé seul)

> **Note du 22/12/2026 : caduc depuis D-11b, voir le rapport du 22/12** ([`2026-12-22-reception-arret-registre.md`](2026-12-22-reception-arret-registre.md) §3.3). Le parcours du registre est itératif depuis la fusion `a29c9f2` : la pile ne déborde plus, l'essai n'est plus destructif. Le texte ci-dessous est gardé tel quel.

Fil de 2 Mio de pile, ordre inverse, `N` doublé depuis 1 000. Sortie brute de la commande, sans retouche :

```
MESURE;m5_profondeur;tentee=1000
MESURE;m5_profondeur;reussie=1000;duree_ns=16785042;resultat_ok=true
MESURE;m5_profondeur;tentee=2000
MESURE;m5_profondeur;reussie=2000;duree_ns=38550591;resultat_ok=true
MESURE;m5_profondeur;tentee=4000
MESURE;m5_profondeur;reussie=4000;duree_ns=188807525;resultat_ok=true
MESURE;m5_profondeur;tentee=8000
MESURE;m5_profondeur;reussie=8000;duree_ns=846290204;resultat_ok=true
MESURE;m5_profondeur;tentee=16000

thread '<unknown>' (2058514) has overflowed its stack
fatal runtime error: stack overflow, aborting
(signal: 6, SIGABRT: process abort signal)
```

La dernière ligne `tentee` sans `reussie` est 16 000 : la pile de 2 Mio déborde entre 8 000 et 16 000 inscriptions en ordre inverse, comme à la première campagne. Le processus d'essai est mort par `SIGABRT` (signal 6) ; `cargo` a rendu le code 101. La limite de 30 s par appel n'a pas été atteinte (846 ms au plus). Le fil principal d'`app` a une autre pile (8 Mio par défaut sous Linux) : non mesurée.

## 5. Lecture

- **Émission.** Le débit obtenu suit l'offert jusqu'à 32 000 par seconde (écart de l'ordre de 0,1 %). À 64 000 offertes il vaut 61 038 (passe 1) et 53 927 (passe 2) en médiane, avec un minimum de 38 078 ; à 128 000 (passe 1 seule) 39 874 en médiane, de 38 528 à 65 494. La boucle fermée de M1 capacité donne de 41 106 à 72 563 par seconde. Aucune perte n'est comptée sur la courbe : toutes les trames émises sont livrées. Le décrochage est celui de l'émission seule, sans que l'outil distingue l'émetteur du bus (aucun crochet, A17).
- **Latence d'émission.** p50 de 31 à 33 µs au premier palier à 10 µs aux paliers de 64 000 et 128 000 ; p99 en médiane de 87 µs au plus (1 000 offertes) jusqu'à 23 µs au palier de 64 000 ; maximum de 38 µs à 1,2 ms, sans tendance lisible. La latence médiane baisse quand le débit monte, comme à la première campagne ; cet effet n'est pas expliqué ici.
- **Réception.** Le débit obtenu suit l'offert jusqu'à 256 000 par seconde ; à 512 000 offertes il vaut de 362 290 à 374 461, avec de 137 092 à 149 321 trames saturées dans la file du réseau. L'abonné ne perd rien (`perdues` à 0). La latence p50 est de 1,09 ms dès le premier palier (1 091 698 et 1 091 408 ns en médiane), contre quelques dizaines de microsecondes en émission : c'est la cause établie à la première campagne (D09A-01), voir §7 ; elle ne dépend pas de la charge du poste.
- **Capacité de file.** Seule la capacité de 16 compte des pertes, et une seule fois : 60 trames au maximum, en passe 2 ; de 64 à 65 536, aucune perte en boucle fermée. Le débit obtenu ne varie pas de façon lisible avec la capacité, à ce bruit.
- **Enregistreur.** Le débit d'écriture est de 39 318 à 66 378 trames par seconde pour toutes les formes mesurées. L'écart entre strict et télémétrie a disparu : l'émission de 100 000 trames dure de 1,48 à 1,88 s dans les deux niveaux, la clôture de 13 à 27 ms dans les deux niveaux. Aucune perte, aucun trou. Taille par trame : 50 octets pour 0 octet utile, 57 à 58 pour 8 octets, stable d'un point à l'autre ; tailles de base identiques à celles de la première campagne point par point. Les 1 000 000 de trames en strict ont duré de 16,5 à 17,0 s d'émission.
- **Lien.** En aller simple, la dispersion est grande : la capacité 1 va de 314 533 à 649 888 messages par seconde et la capacité 16 de 887 030 à 2 541 587 ; le rapport entre les deux capacités n'est plus stable (de 1,9 à 5,7 fois sur les médianes, selon la taille et la passe). En aller-retour, la durée médiane d'un échange se range en deux valeurs : de 11 à 12 µs (par exemple 11 380 ns pour 8 octets, capacité 1, passe 2) ou de 21 à 27 µs (21 420 ns pour la même forme en passe 1) ; un même point change de valeur d'une répétition ou d'une passe à l'autre. Cette séparation n'est pas expliquée ici.
- **Chaîne Pico.** Un échange de 0, de 6 octets ou `Compter` coûte de 28 à 40 µs en p50 médian selon la passe, soit de 24 500 à 35 600 échanges par seconde en médiane (valeurs extrêmes de 21 976 à 46 365) ; l'écho de 447 octets (64 trames par sens) coûte environ 1 ms et donne près de 1 000 échanges par seconde. Les liaisons Pico sont sur la même `Fabric`, sans `recv`.
- **Ce qui varie beaucoup d'une répétition à l'autre.** Les maxima de latence (facteur 2 à 10), le débit de l'aller simple du lien, la durée d'échange de l'aller-retour (deux valeurs), le palier de 64 000 en émission (de 38 078 à 63 584), le palier de 128 000 (de 38 528 à 65 494).
- **M4.** La durée de `derniere_session` croît à peu près proportionnellement au nombre de sessions : de 12,8 µs (1 session) à 6,6 ms (10 000 sessions) en médiane ; de 1 000 à 10 000 sessions, ×9,9. La création d'une session (deux validations, `synchronous = FULL`) coûte environ 3 ms (31,0 s pour 10 000 sessions) ; elle en coûtait de 25 à 29 ms à la première campagne.
- **M5.** `verifier` croît plus vite que le nombre de modules : environ 10 µs pour 10, 0,34 à 0,37 ms pour 100, 12 à 14 ms pour 1 000. Les deux ordres d'inscription donnent le même ordre de grandeur.

## 6. Comparaison avec la première campagne

Les chiffres de la première campagne sont ceux de [`2026-12-21-d09a-premiere-courbe.md`](2026-12-21-d09a-premiere-courbe.md) (charge 8 à 12, commit `01f5fa7`) ; ceux-ci viennent de la campagne au calme (charge environ 1,4, commit `9b88efb`). Médianes par passe (passe 1, passe 2) sauf mention ; la comparaison s'arrête à la description, aucun écart n'est expliqué. Deux choses ont changé en même temps : la charge du poste et le commit (D-09a puis D-10 fusionnés, outil de mesure complété). Aucune mesure ne les sépare.

| Grandeur | Première campagne | Campagne au calme |
|---|---|---|
| M1 émission, dernier palier atteint | 64 000 offertes, dans les deux passes (sept paliers) | 128 000 (passe 1, huit paliers) et 64 000 (passe 2, sept paliers) |
| M1 émission, obtenu à 32 000 offertes | 31 965 ; 31 937 | 31 962 ; 31 970 |
| M1 émission, obtenu à 64 000 offertes | 45 603 ; 41 995 (de 38 387 à 47 276) | 61 038 ; 53 927 (de 38 078 à 63 584) |
| M1 émission, latence p50 à 1 000 et à 64 000 offertes | 29 000 et 29 490 ; 15 790 et 16 320 ns | 30 871 et 33 370 ; 10 350 et 11 220 ns |
| M1 émission, latence maximum (valeurs extrêmes de la courbe) | de 0,4 à 2,3 ms | de 38 µs à 1,2 ms |
| M1 réception, dernier palier atteint | 512 000, dans les deux passes | 512 000, dans les deux passes |
| M1 réception, obtenu à 512 000 offertes | 401 824 ; 377 151 | 363 299 ; 367 672 |
| M1 réception, trames saturées à 512 000 | 109 551 ; 134 346 | 148 571 ; 143 436 |
| M1 réception, latence p50 à 1 000 offertes | 1 089 858 ; 1 090 868 ns | 1 091 698 ; 1 091 408 ns |
| M1 capacité, obtenu (plage des médianes) | de 39 291 à 47 841 | de 44 384 à 65 925 |
| M1 capacité, perdues au maximum (capacité 16) | 82 ; 254 | 0 ; 60 |
| M2, `ecrites_par_s` (plage de toutes les médianes) | de 11 125 à 18 469 (valeurs extrêmes 7 641 à 19 320) | de 39 481 à 65 940 (valeurs extrêmes 39 318 à 66 378) |
| M2, 1 000 000 de trames en strict | 16 571 ; 17 289 par seconde ; émission 60,2 s ; 57,6 s | 58 810 ; 60 376 par seconde ; émission 17,0 s ; 16,5 s |
| M2, émission de 100 000 trames de 8 octets (médianes) | strict 5,65 s ; 5,46 s ; télémétrie 2,29 s ; 2,58 s | strict 1,64 s ; 1,65 s ; télémétrie 1,66 s ; 1,64 s |
| M2, clôture à 100 000 trames de 8 octets (médianes) | strict 0,15 s ; télémétrie 3,4 s ; 3,2 s | strict 14 ms ; 18 ms ; télémétrie 20 ms ; 18 ms |
| M2, trames perdues | 22 195 en une répétition (télémétrie, passe 2) | 0 |
| M3, lien, aller simple, 8 octets, capacité 1 / capacité 16 (messages par seconde) | 430 236 ; 410 170 / 1 403 308 ; 1 350 057 | 369 596 ; 608 255 / 1 110 457 ; 1 171 237 |
| M3, lien, aller-retour, p50 d'un échange (plage) | de 17,2 à 20,0 µs | de 11,1 à 27,2 µs |
| M3, Pico, `echo_0` (échanges par seconde) | 38 146 ; 34 480 | 26 574 ; 32 343 |
| M3, Pico, `echo_447` (échanges par seconde) | 993 ; 951 | 956 ; 1 020 |
| M3, Pico, `compter` (échanges par seconde) | 31 308 ; 30 084 | 24 511 ; 27 031 |
| M4, plus haut palier atteint | 4 059 sessions ; 4 181 (palier de 10 000 non terminé, limite de 120 s) | 10 000 sessions, dans les deux passes |
| M4, création cumulée de 1 000 sessions | 28,4 s ; 27,8 s | 3,04 s ; 3,17 s |
| M4, `derniere_session` p50 à 1 000 sessions | 1 292 119 ; 1 268 779 ns | 671 415 ; 667 784 ns |
| M4, taille à 10 000 sessions | non atteint | `.db` 401 408 + `-wal` 4 120 032 ouverts ; `.db` 405 504 fermé |
| M5a, `verifier` p50 pour 1 000 modules (chaîne ; inverse) | 29,2 ms ; 24,2 ms (chaîne), 32,0 ms ; 25,5 ms (inverse) | 12,2 ms ; 12,3 ms (chaîne), 12,6 ms ; 13,5 ms (inverse) |
| M5b, profondeur à 8 000 inscriptions | 1,62 s | 0,85 s |
| M5b, débordement de la pile de 2 Mio | entre 8 000 et 16 000, `SIGABRT` | entre 8 000 et 16 000, `SIGABRT` |
| Durée d'une passe | 359 s ; 357 s | 176 s ; 171 s |
| Crête `VmHWM` (passe 1 ; passe 2) | 26 755 072 ; 32 362 496 octets | 32 735 232 ; 28 381 184 octets |

Ce que la comparaison montre, sans l'expliquer :

- **Ce qui ne bouge pas.** La latence de réception (1,09 ms au premier palier) et le dernier palier atteint en réception (512 000) sont les mêmes (latence à 0,2 % près) : la minuterie de `virtuel.rs` les fixe, pas la charge du poste. De même les tailles de base de l'enregistreur (50, 57, 58 octets par trame ; 577 536, 5 836 800, 5 033 984 et 58 961 920 octets pour la base), la limite de pile de M5b (entre 8 000 et 16 000) et l'absence de perte à l'émission.
- **Ce qui change de beaucoup.** Les écritures du journal (de 3 à 4 fois plus de trames par seconde en M2), la création de sessions (environ neuf fois plus vite en M4, ce qui fait atteindre le palier de 10 000 sessions), la durée de `verifier` à 1 000 modules (environ deux fois plus courte), la durée de M5b à 8 000 inscriptions (environ deux fois plus courte), la disparition de l'écart strict et télémétrie en M2.
- **Ce qui change peu ou dans l'autre sens.** M1 en émission : le décrochage se déplace (de 64 000 à entre 64 000 et 128 000 offertes) mais reste dispersé ; l'obtenu à 128 000 (39 874) est proche de celui de la première campagne à 64 000. M1 en réception : le débit obtenu à 512 000 est plus bas (de 363 299 à 367 672 contre de 377 151 à 401 824) et les trames saturées plus nombreuses. M3 : le lien en aller simple à capacité 16 et 8 octets est plus lent qu'avant (1 110 457 et 1 171 237 contre 1 403 308 et 1 350 057), la chaîne Pico n'est pas plus rapide (`echo_0` et `compter` plus bas en échanges par seconde). Ces trois dernières observations vont dans le sens contraire d'une machine plus libre ; la cause n'est pas établie.
- **Charge et commit.** La charge du poste a changé, le commit aussi (D-09a fusionné avec D-10, outil de mesure complété) ; rien dans cette comparaison ne dit laquelle de ces deux différences porte un écart donné.

## 7. Limites de la méthode

- Pas d'outil statistique : minimum, médiane, maximum sur 3 répétitions (une seule pour 1 000 000 de trames, M4, M5a et M5b) ; pas d'intervalle de confiance.
- Latence comptée depuis l'envoi réel de la trame, donc sous-estimée au-delà du décrochage : quand l'émission prend du retard sur le débit offert, le retard n'est pas dans la latence.
- Pas de temps d'un tic de tokio sous la milliseconde : l'offert est tenu par rafales d'un tic de 1 ms.
- Un seul abonné, un seul bus, un seul émetteur ; pas de filtre ; trames de 8 octets.
- Machine plus calme mais pas isolée : charge d'environ 1,4 pour 8 processeurs logiques, processus présents non relevés, gouverneur et mémoire non relevés (voir §1).
- Deux passes de 3 répétitions par point : l'arrêt des paliers peut différer d'une passe à l'autre (M1 émission, §3) ; la règle des 90 % est celle de l'outil.
- L'enregistreur est arrêté par `Ferme`, pas par signal (JRN-24) ; les durées de clôture ne disent rien d'un arrêt sur signal.
- Bus sans arbitrage ni débit binaire : « débit » est un nombre de trames par seconde du logiciel, pas une charge de bus.
- `VmHWM` est une crête du processus entier, lue de façon approchée (voir §1) ; aucune mesure du processeur.
- **D09A-01.** M1 en réception n'est pas exploitable pour un profil en l'état. Cause : `NoeudVirtuel::recv` (`crates/runtime/src/virtuel.rs:388-393`) attend toujours `tokio::time::sleep_until(remise.echeance)`, même quand la latence est nulle ; la roue de minuterie de tokio arrondit à la milliseconde supérieure et l'outil émet sur un `interval` d'1 ms, donc chaque trame attend le tic suivant. La campagne au calme retrouve la même latence de 1,09 ms au premier palier et le même dernier palier de 512 000 offertes, ce qui est cohérent avec cette cause ; elle ne la démontre pas de nouveau. L'expérience hors dépôt de la première campagne (sans la minuterie : p50 de 28 à 32 µs à 1 000 par seconde ; dernier palier de 1 024 000) n'a pas été refaite. Constat produit sur `virtuel.rs` ouvert pour D-09b.
- **D09A-05.** M1 réception : `obtenu_par_s` compte des trames tirées pendant le drain, après la fenêtre d'émission (biais de vidange). Le biais est d'au plus 1 024 trames par seconde (capacité de file du réseau), soit environ 0,28 % des 363 299 à 367 672 obtenus au décrochage.
- **D09A-06.** M2 : `ecrites_par_s` inclut l'ouverture de la base et de la session. D'après M4, créer une session prend de 2,9 à 4,3 ms dans cette campagne (1 session : `creation_cumulee_ns` 2 869 781 et 4 251 591), contre 25 à 29 ms à la première. Le coût pèse encore à N = 10 000 (de 39 318 à 62 495 trames par seconde) plus qu'à N = 100 000 (de 52 437 à 66 378).
- M4 : `taille_db_octets` est celle du `.db` seul, base ouverte ; avec `taille_wal_octets` elle donne l'espace occupé base ouverte, et la ligne `base_close=true` donne la taille après fermeture (mesurée à 10 000 sessions seulement : pas de taille fermée aux paliers de 1 à 1 000 sessions dans cette sortie).
- M5b : la chaîne fabriquée par `Box::leak` est de dépendance simple ; l'ordre inverse est celui qui descend en profondeur (d'après la lecture de `visiter`, un parcours en ordre direct reste à une profondeur de 1 ; non mesuré) ; le temps de `verifier` croît plus vite que `N`, ce qui fixerait de toute façon la durée du doublement.

## 8. Constats repris

- **D07A1-04** (`derniere_session` charge toutes les sessions du flux). Mesuré en M4 : la durée de `derniere_session` et celle de `sessions` sont proches l'une de l'autre à chaque taille, et croissent avec le nombre de sessions, jusqu'à 10 000 (§4.6 : 6,6 ms en médiane à 10 000 sessions). `derniere_session` est appelée à l'ouverture d'une capture, une fois (`reprendre`, dans le fichier du jour) ; un fichier du jour reçoit une session par lancement de capture. Mesuré, non décidé : décision en D-09b.
- **D02-05** (parcours récursif du registre). Mesuré en M5a (durée de `verifier` selon `N`, §4.7) et M5b (une pile de 2 Mio déborde entre 8 000 et 16 000 inscriptions en ordre inverse, mort du processus par `SIGABRT`, §4.8). Mesuré, non décidé : décision en D-09b.

## 9. Ce qui reste à mesurer

- Familles laissées (A19) : isolation multi-bus (2), éventail d'abonnés (3), échelle du runtime (6), isolation des pannes (7), montée en capacité (8), endurance (9) ; coût de copie de `CanFrame` (Q-18).
- Non obtenu faute de crochet (A17) : savoir si le décrochage en émission vient de l'émetteur ou de la tâche du bus.
- Non obtenu faute de temps ou d'outil : la pile du fil principal d'`app` (8 Mio) ; la taille de la base fermée aux paliers de 1 à 1 000 sessions ; la profondeur de débordement précise entre 8 000 et 16 000 ; une mesure statistique de la dispersion (A1) ; une campagne sur un poste isolé (liste des processus, gouverneur, mémoire relevés).
- Non refait : l'expérience de D09A-01 sans la minuterie ; M4 au-delà de 10 000 sessions.
- Plafonds de durée (Q-40, Q-46), bornes de `open` et `close` (Q-36) : non mesurés ici.

## 10. Matière pour D-09b

| Sujet à proposer en D-09b | Mesure |
|---|---|
| Profils léger, nominal, lourd, stress (Q-06) ; latences (Q-07) | M1 (§3, §4.1) |
| Capacité des files d'abonnés ; plafond de 65 536 (Q-37) | M1 capacité (§4.2) |
| Capacité de file et débit du journal, délai d'arrêt (JRN-08, JRN-24), quota (Q-41, Q-09) | M2 (§4.3) |
| Limites de sessions et de travail en cours ; échéances des packs | M3 (§4.4, §4.5) |
| `derniere_session` (D07A1-04) | M4 (§4.6) |
| Parcours du registre (D02-05) | M5 (§4.7, §4.8) |
| Plafonds de durée (Q-40, Q-46), bornes de `open` et `close` (Q-36) | non mesuré ici |
